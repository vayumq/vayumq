// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Minimal Kafka client used by the `vayu` CLI, `vayu bench`, the console and connectors: one TCP
//! connection, ApiVersions negotiation, TLS and SASL, request/response framing, and RecordBatch
//! v2 encode/decode via the kafka-protocol crate, plus a transactional producer (`txn`). Not a
//! general client library.
//!
//! Limit: one connection; callers route to partition leaders themselves (the broker's cli.rs
//! `Leaders`, which also retries a leader change).

pub mod scram;
pub mod tls;
pub mod txn;

/// The wire-protocol crate this client speaks (vayumq-protocol), so dependents use the same
/// version without depending on it separately.
pub use kafka_protocol;

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use anyhow::{Context, Result, anyhow, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;

/// Highest version we speak per API. Fetch/Produce stay below the topic-id-only
/// versions (13+) so requests can name topics.
const CAPS: &[(ApiKey, i16)] = &[
    (ApiKey::Produce, 11),
    (ApiKey::Fetch, 12),
    (ApiKey::ListOffsets, 8),
    (ApiKey::Metadata, 12),
    (ApiKey::CreateTopics, 7),
    (ApiKey::DeleteTopics, 6),
    (ApiKey::DescribeConfigs, 4),
    // Group inspection for `vayu mcp`; capped below the batched-groups versions (OffsetFetch 8+).
    (ApiKey::ListGroups, 4),
    (ApiKey::DescribeGroups, 5),
    (ApiKey::OffsetFetch, 7),
    (ApiKey::SaslHandshake, 1),
    (ApiKey::SaslAuthenticate, 2),
    (ApiKey::CreateAcls, 3),
    (ApiKey::DescribeAcls, 3),
    (ApiKey::DeleteAcls, 3),
    (ApiKey::DescribeUserScramCredentials, 0),
    (ApiKey::AlterUserScramCredentials, 0),
    (ApiKey::DescribeClientQuotas, 1),
    // VayuMQ Console (`vayu-console`): admin views and edits of any Kafka-compatible cluster.
    (ApiKey::FindCoordinator, 4),
    (ApiKey::OffsetCommit, 9), // 9: commits by KIP-848 members (HTTP Proxy)
    (ApiKey::DeleteGroups, 2),
    (ApiKey::IncrementalAlterConfigs, 1),
    (ApiKey::CreatePartitions, 3),
    (ApiKey::DescribeCluster, 1),
    (ApiKey::DescribeLogDirs, 4),
    (ApiKey::DeleteRecords, 2),
    (ApiKey::OffsetDelete, 0),
    // `vayu cluster`: membership, reassignment.
    (ApiKey::DescribeQuorum, 2),
    (ApiKey::AddRaftVoter, 0),
    (ApiKey::RemoveRaftVoter, 0),
    (ApiKey::AlterPartitionReassignments, 0),
    (ApiKey::ListPartitionReassignments, 0),
    // `vayu produce`: an idempotent producer id.
    (ApiKey::InitProducerId, 4),
    // HTTP Proxy consumer instances: group membership through the coordinator (KIP-848).
    (ApiKey::ConsumerGroupHeartbeat, 1),
    // Transactional producer (txn.rs), transactions V1: the versions before KIP-890's V2 forms.
    (ApiKey::AddPartitionsToTxn, 3),
    (ApiKey::AddOffsetsToTxn, 3),
    (ApiKey::TxnOffsetCommit, 3),
    (ApiKey::EndTxn, 4),
];

/// Client-side security flags (global on every `vayu` client command). Kafka client.properties
/// equivalents: security.protocol (from --tls and --sasl-mechanism), ssl.truststore (--ca),
/// sasl.mechanism, and the user/password of sasl.jaas.config.
#[derive(clap::Args, Clone, Default)]
pub struct SecurityArgs {
    /// Connect with TLS (security.protocol SSL or SASL_SSL)
    #[arg(long, global = true, env = "VAYU_TLS")]
    pub tls: bool,
    /// CA certificate (PEM) to verify the broker with; implies --tls (default: the public web CAs)
    #[arg(long, global = true, env = "VAYU_CA", value_name = "PEM")]
    pub ca: Option<String>,
    /// Client certificate (PEM) for brokers that require mTLS
    #[arg(long, global = true, env = "VAYU_CERT", value_name = "PEM", requires = "key")]
    pub cert: Option<String>,
    /// Client private key (PEM)
    #[arg(long, global = true, env = "VAYU_KEY", value_name = "PEM", requires = "cert")]
    pub key: Option<String>,
    /// SASL mechanism: SCRAM-SHA-512, SCRAM-SHA-256 or PLAIN (security.protocol SASL_*)
    #[arg(long, global = true, env = "VAYU_SASL_MECHANISM", requires = "username")]
    pub sasl_mechanism: Option<String>,
    /// SASL user name
    #[arg(long, global = true, env = "VAYU_USERNAME")]
    pub username: Option<String>,
    /// SASL password (prefer the VAYU_PASSWORD environment variable: flags show up in `ps`)
    #[arg(long, global = true, env = "VAYU_PASSWORD", hide_env_values = true)]
    pub password: Option<String>,
}

/// How to secure a connection: TLS (config + server name) and SASL (mechanism, user, password).
#[derive(Clone, Default)]
pub struct Security {
    pub tls: Option<Arc<rustls::ClientConfig>>,
    pub sasl: Option<(String, String, String)>,
}

static SECURITY: OnceLock<Security> = OnceLock::new();

pub fn security_from(a: &SecurityArgs) -> Result<Security> {
    let tls = if a.tls || a.ca.is_some() {
        Some(tls::client_config(a.ca.as_deref(), a.cert.as_deref(), a.key.as_deref())?)
    } else {
        None
    };
    let sasl = match (&a.sasl_mechanism, &a.username) {
        (Some(m), Some(u)) => {
            let m = m.to_ascii_uppercase();
            if m != "PLAIN" && scram::Mechanism::from_name(&m).is_none() {
                bail!("unsupported --sasl-mechanism {m} (use SCRAM-SHA-512, SCRAM-SHA-256 or PLAIN)");
            }
            let p =
                a.password.clone().ok_or_else(|| anyhow!("--sasl-mechanism needs a password: set VAYU_PASSWORD"))?;
            Some((m, u.clone(), p))
        }
        _ => None,
    };
    Ok(Security { tls, sasl })
}

/// Set once by `main` from the global flags; `Conn::connect` uses it.
pub fn set_security(a: &SecurityArgs) -> Result<()> {
    let _ = SECURITY.set(security_from(a)?);
    Ok(())
}

/// The process-wide settings from the global flags (default: plaintext, no SASL).
pub fn security() -> Security {
    SECURITY.get().cloned().unwrap_or_default()
}

pub type Rd = Box<dyn AsyncRead + Unpin + Send>;
pub type Wr = Box<dyn AsyncWrite + Unpin + Send>;

pub struct Writer {
    wr: BufWriter<Wr>,
    next_id: i32,
    /// Negotiated version per API key (absent = broker doesn't support it).
    versions: HashMap<i16, i16>,
}

pub struct Reader {
    rd: BufReader<Rd>,
}

/// A request in flight: what the reader needs to decode its response.
pub struct Pending {
    correlation_id: i32,
    version: i16,
}

pub struct Conn {
    pub wr: Writer,
    pub rd: Reader,
}

impl Conn {
    pub async fn connect(addr: &str) -> Result<Conn> {
        Self::connect_with(addr, SECURITY.get().unwrap_or(&Security::default())).await
    }

    /// `addr`: host:port, or several with commas between them, of which the first that answers is used.
    pub async fn connect_with(addr: &str, sec: &Security) -> Result<Conn> {
        let mut first = None;
        for a in addr.split(',').map(str::trim).filter(|a| !a.is_empty()) {
            match Self::connect_one(a, sec).await {
                Ok(c) => return Ok(c),
                Err(e) => first = first.or(Some(e)),
            }
        }
        Err(first.unwrap_or_else(|| anyhow!("no address to connect to")))
    }

    async fn connect_one(addr: &str, sec: &Security) -> Result<Conn> {
        let sock = TcpStream::connect(addr).await.with_context(|| format!("connect to {addr}"))?;
        sock.set_nodelay(true)?;
        let (rd, wr): (Rd, Wr) = match &sec.tls {
            None => {
                let (rd, wr) = sock.into_split();
                (Box::new(rd), Box::new(wr))
            }
            Some(cfg) => {
                let host = addr.rsplit_once(':').map_or(addr, |(h, _)| h).trim_matches(['[', ']']);
                let name = rustls_pki_types::ServerName::try_from(host.to_string())
                    .map_err(|_| anyhow!("bad TLS server name {host}"))?;
                let tls = tokio_rustls::TlsConnector::from(cfg.clone())
                    .connect(name, sock)
                    .await
                    .with_context(|| format!("TLS handshake with {addr}"))?;
                let (rd, wr) = tokio::io::split(tls);
                (Box::new(rd), Box::new(wr))
            }
        };
        Self::over(rd, wr, sec, addr).await
    }

    /// The Kafka handshake (ApiVersions, then SASL if configured) on an open stream.
    pub async fn over(rd: Rd, wr: Wr, sec: &Security, addr: &str) -> Result<Conn> {
        let mut c = Conn {
            wr: Writer { wr: BufWriter::new(wr), next_id: 0, versions: HashMap::new() },
            rd: Reader { rd: BufReader::new(rd) },
        };
        let req = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("vayu"))
            .with_client_software_version(StrBytes::from_static_str(env!("CARGO_PKG_VERSION")));
        let p = c.wr.send_at(req, 3).await?;
        c.wr.flush().await?;
        let resp: ApiVersionsResponse = c.rd.recv::<ApiVersionsRequest>(p).await?;
        if resp.error_code != 0 {
            bail!("ApiVersions failed with error {}", resp.error_code);
        }
        for k in resp.api_keys {
            if let Some((_, cap)) = CAPS.iter().find(|(key, _)| *key as i16 == k.api_key) {
                let v = (*cap).min(k.max_version);
                if v >= k.min_version {
                    c.wr.versions.insert(k.api_key, v);
                }
            }
        }
        if let Some((mech, user, pass)) = &sec.sasl {
            c.authenticate(mech, user, pass).await.with_context(|| format!("SASL {mech} login as {user} at {addr}"))?;
        }
        Ok(c)
    }

    /// SaslHandshake v1 + SaslAuthenticate (Kafka SaslClientAuthenticator).
    pub async fn authenticate(&mut self, mech: &str, user: &str, pass: &str) -> Result<()> {
        if !self.supports::<SaslHandshakeRequest>() || !self.supports::<SaslAuthenticateRequest>() {
            bail!("broker does not offer SASL (SaslHandshake v1 / SaslAuthenticate)");
        }
        let hs =
            self.call(SaslHandshakeRequest::default().with_mechanism(StrBytes::from_string(mech.to_string()))).await?;
        if hs.error_code != 0 {
            let offered: Vec<String> = hs.mechanisms.iter().map(|m| m.to_string()).collect();
            bail!("broker refused mechanism {mech} (error {}), it offers: {}", hs.error_code, offered.join(", "));
        }
        match scram::Mechanism::from_name(mech) {
            None => {
                self.sasl_step(format!("\0{user}\0{pass}").into_bytes()).await?;
            }
            Some(m) => {
                let (mut sc, first) = scram::ScramClient::new(m, user, pass);
                let server_first = self.sasl_step(first).await?;
                let fin = sc.final_message(&server_first).map_err(|e| anyhow!(e))?;
                let server_final = self.sasl_step(fin).await?;
                sc.verify(&server_final).map_err(|e| anyhow!(e))?;
            }
        }
        Ok(())
    }

    async fn sasl_step(&mut self, bytes: Vec<u8>) -> Result<Bytes> {
        let r = self.call(SaslAuthenticateRequest::default().with_auth_bytes(bytes.into())).await?;
        if r.error_code != 0 {
            bail!("{}", r.error_message.as_deref().unwrap_or("authentication failed"));
        }
        Ok(r.auth_bytes)
    }

    pub fn supports<R: Request>(&self) -> bool {
        self.wr.versions.contains_key(&R::KEY)
    }

    /// The version this connection speaks for `R` (None = the broker doesn't offer it).
    pub fn version<R: Request>(&self) -> Option<i16> {
        self.wr.versions.get(&R::KEY).copied()
    }

    /// API keys the broker offers that we speak.
    pub fn api_keys(&self) -> Vec<i16> {
        let mut v: Vec<i16> = self.wr.versions.keys().copied().collect();
        v.sort_unstable();
        v
    }

    /// Send one request and wait for its response.
    pub async fn call<R: Request>(&mut self, req: R) -> Result<R::Response> {
        let p = self.wr.send(req).await?;
        self.wr.flush().await?;
        self.rd.recv::<R>(p).await
    }

    pub async fn metadata(&mut self, topics: Option<&[&str]>) -> Result<MetadataResponse> {
        self.metadata_auto(topics, false).await
    }

    async fn metadata_auto(&mut self, topics: Option<&[&str]>, auto_create: bool) -> Result<MetadataResponse> {
        let topics = topics.map(|ts| {
            ts.iter()
                .map(|t| metadata_request::MetadataRequestTopic::default().with_name(Some(topic_name(t))))
                .collect()
        });
        let resp = self
            .call(MetadataRequest::default().with_topics(topics).with_allow_auto_topic_creation(auto_create))
            .await?;
        Ok(resp)
    }

    /// Partition count of a topic; `auto_create` asks the broker to create it
    /// if it allows that (as Kafka producers do).
    pub async fn partitions(&mut self, topic: &str, auto_create: bool) -> Result<i32> {
        let md = self.metadata_auto(Some(&[topic]), auto_create).await?;
        let t = md.topics.first().ok_or_else(|| anyhow!("no metadata for {topic}"))?;
        check(t.error_code, &format!("topic {topic}"))?;
        Ok(t.partitions.len() as i32)
    }

    /// `ts` is -2 (earliest) or -1 (latest). Returns one offset per partition, in order.
    pub async fn list_offsets(&mut self, topic: &str, parts: &[i32], ts: i64) -> Result<Vec<i64>> {
        self.list_offsets_isolated(topic, parts, ts, false).await
    }

    /// `list_offsets` as a read_committed consumer sees them (`committed`): latest is then the
    /// last stable offset, before any open transaction.
    pub async fn list_offsets_isolated(
        &mut self,
        topic: &str,
        parts: &[i32],
        ts: i64,
        committed: bool,
    ) -> Result<Vec<i64>> {
        let resp = self.call(list_offsets_request(topic, parts, ts, committed)).await?;
        listed_offsets(topic, parts, resp)
    }

    /// Fetch from several partitions at once.
    pub async fn fetch(&mut self, topic: &str, at: &[(i32, i64)], max_wait_ms: i32) -> Result<Vec<Fetched>> {
        self.fetch_isolated(topic, at, max_wait_ms, false).await
    }

    /// `fetch` as a read_committed consumer: records up to the last stable offset (in `end`),
    /// without those of aborted transactions.
    pub async fn fetch_committed(&mut self, topic: &str, at: &[(i32, i64)], max_wait_ms: i32) -> Result<Vec<Fetched>> {
        self.fetch_isolated(topic, at, max_wait_ms, true).await
    }

    async fn fetch_isolated(
        &mut self,
        topic: &str,
        at: &[(i32, i64)],
        max_wait_ms: i32,
        committed: bool,
    ) -> Result<Vec<Fetched>> {
        let resp = self.call(fetch_request(topic, at, max_wait_ms, committed)).await?;
        fetched(topic, at, committed, resp)
    }

    /// Create a topic (-1 = broker default for partitions / replication factor) with config
    /// overrides. Returns the broker's error code and message so callers can treat
    /// TOPIC_ALREADY_EXISTS (36) as they like.
    pub async fn create_topic(
        &mut self,
        topic: &str,
        partitions: i32,
        replication_factor: i16,
        configs: &[(String, String)],
    ) -> Result<(i16, Option<String>)> {
        let configs = configs
            .iter()
            .map(|(k, v)| {
                create_topics_request::CreatableTopicConfig::default()
                    .with_name(StrBytes::from_string(k.clone()))
                    .with_value(Some(StrBytes::from_string(v.clone())))
            })
            .collect();
        let req = CreateTopicsRequest::default().with_timeout_ms(30_000).with_topics(vec![
            create_topics_request::CreatableTopic::default()
                .with_name(topic_name(topic))
                .with_num_partitions(partitions)
                .with_replication_factor(replication_factor)
                .with_configs(configs),
        ]);
        let resp = self.call(req).await?;
        let t = resp.topics.into_iter().next().ok_or_else(|| anyhow!("empty CreateTopics response"))?;
        Ok((t.error_code, t.error_message.map(|m| m.to_string())))
    }

    pub async fn delete_topic(&mut self, topic: &str) -> Result<()> {
        if !self.supports::<DeleteTopicsRequest>() {
            bail!("this broker does not support deleting topics (DeleteTopics is not advertised)");
        }
        let resp = self
            .call(
                DeleteTopicsRequest::default()
                    .with_timeout_ms(30_000)
                    .with_topic_names(vec![topic_name(topic)])
                    .with_topics(vec![
                        delete_topics_request::DeleteTopicState::default().with_name(Some(topic_name(topic))),
                    ]),
            )
            .await?;
        let r = resp.responses.first().ok_or_else(|| anyhow!("empty DeleteTopics response"))?;
        check(r.error_code, &format!("delete topic {topic}"))
    }

    /// Topic configs that differ from the broker default (as kafka-topics shows them).
    /// None if the broker doesn't support DescribeConfigs.
    pub async fn topic_configs(&mut self, topic: &str) -> Result<Option<Vec<(String, String)>>> {
        let all = self.describe_topic_configs(topic).await?;
        Ok(all.map(|v| {
            v.into_iter()
                .filter(|(_, _, source)| *source != 5) // 5 = DEFAULT_CONFIG
                .map(|(k, v, _)| (k, v.unwrap_or_default()))
                .collect()
        }))
    }

    /// Every config of a topic as (name, value, Kafka ConfigSource: 1 topic, 4 static broker,
    /// 5 default, ...); the value is None for sensitive ones. None if the broker doesn't support
    /// DescribeConfigs.
    pub async fn describe_topic_configs(&mut self, topic: &str) -> Result<Option<Vec<(String, Option<String>, i8)>>> {
        if !self.supports::<DescribeConfigsRequest>() {
            return Ok(None);
        }
        let resp = self
            .call(DescribeConfigsRequest::default().with_resources(vec![
                describe_configs_request::DescribeConfigsResource::default()
                    .with_resource_type(2) // TOPIC
                    .with_resource_name(StrBytes::from_string(topic.to_string())),
            ]))
            .await?;
        let r = resp.results.into_iter().next().ok_or_else(|| anyhow!("empty DescribeConfigs response"))?;
        check(r.error_code, &format!("describe configs {topic}"))?;
        Ok(Some(
            r.configs
                .into_iter()
                .map(|c| (c.name.to_string(), c.value.map(|v| v.to_string()), c.config_source))
                .collect(),
        ))
    }

    /// An idempotent producer id and epoch (InitProducerId without a transactional id).
    pub async fn init_producer_id(&mut self) -> Result<(i64, i16)> {
        let r = self
            .call(InitProducerIdRequest::default().with_transactional_id(None).with_transaction_timeout_ms(60_000))
            .await?;
        check(r.error_code, "init producer id")?;
        Ok((r.producer_id.0, r.producer_epoch))
    }

    /// Produce one batch to one partition; returns the base offset (or -1 for acks=0).
    pub async fn produce(&mut self, topic: &str, partition: i32, batch: Bytes, acks: i16) -> Result<i64> {
        let req = produce_request(topic, vec![(partition, batch)], acks);
        if acks == 0 {
            self.wr.send(req).await?;
            self.wr.flush().await?;
            return Ok(-1);
        }
        base_offset(&self.call(req).await?, topic, partition)
    }
}

/// The base offset of a one-batch produce, or the partition's error.
fn base_offset(resp: &ProduceResponse, topic: &str, partition: i32) -> Result<i64> {
    let r = resp
        .responses
        .first()
        .and_then(|t| t.partition_responses.first())
        .ok_or_else(|| anyhow!("empty produce response"))?;
    let msg = r.error_message.as_deref().map(|m| format!(" ({m})")).unwrap_or_default();
    check(r.error_code, &format!("produce {topic}-{partition}{msg}"))?;
    Ok(r.base_offset)
}

impl Writer {
    pub async fn send<R: Request>(&mut self, req: R) -> Result<Pending> {
        let v = *self.versions.get(&R::KEY).ok_or_else(|| anyhow!("broker does not support {:?}", api(R::KEY)))?;
        self.send_at(req, v).await
    }

    async fn send_at<R: Request>(&mut self, req: R, version: i16) -> Result<Pending> {
        let correlation_id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let mut buf = BytesMut::new();
        buf.put_i32(0);
        RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(correlation_id)
            .with_client_id(Some(StrBytes::from_static_str("vayu")))
            .encode(&mut buf, R::header_version(version))?;
        req.encode(&mut buf, version)?;
        let len = (buf.len() - 4) as i32;
        buf[..4].copy_from_slice(&len.to_be_bytes());
        self.wr.write_all(&buf).await?;
        Ok(Pending { correlation_id, version })
    }

    pub async fn flush(&mut self) -> Result<()> {
        Ok(self.wr.flush().await?)
    }
}

impl Reader {
    pub async fn recv<R: Request>(&mut self, p: Pending) -> Result<R::Response> {
        let len = self
            .rd
            .read_i32()
            .await
            .context("broker closed the connection (wrong security settings? see --tls, --sasl-mechanism)")?
            as usize;
        let mut frame = vec![0u8; len];
        self.rd.read_exact(&mut frame).await?;
        let mut frame = Bytes::from(frame);
        let header = ResponseHeader::decode(&mut frame, R::Response::header_version(p.version))?;
        if header.correlation_id != p.correlation_id {
            bail!("correlation id mismatch: got {}, want {}", header.correlation_id, p.correlation_id);
        }
        R::Response::decode(&mut frame, p.version)
    }
}

/// One partition of a fetch response.
#[derive(Debug)]
pub struct Fetched {
    pub partition: i32,
    /// The high watermark, or for `fetch_committed` the last stable offset.
    pub end: i64,
    /// Where the next fetch starts: past the last whole batch returned, also when that batch held
    /// only control records or an aborted transaction's (None: no whole batch came back).
    pub next: Option<i64>,
    pub records: Vec<Record>,
}

/// The Fetch `Conn::fetch` sends: from each `(partition, offset)`, without a fetch session;
/// `committed`: read_committed.
pub fn fetch_request(topic: &str, at: &[(i32, i64)], max_wait_ms: i32, committed: bool) -> FetchRequest {
    FetchRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_isolation_level(committed as i8)
        .with_max_wait_ms(max_wait_ms)
        .with_min_bytes(1)
        .with_max_bytes(50 << 20)
        .with_session_epoch(-1) // no fetch session
        .with_topics(vec![
            fetch_request::FetchTopic::default().with_topic(topic_name(topic)).with_partitions(
                at.iter()
                    .map(|(p, off)| {
                        fetch_request::FetchPartition::default()
                            .with_partition(*p)
                            .with_fetch_offset(*off)
                            .with_partition_max_bytes(1 << 20)
                    })
                    .collect(),
            ),
        ])
}

/// The records of a `fetch_request` response, aborted transactions dropped (when `committed`).
pub fn fetched(topic: &str, at: &[(i32, i64)], committed: bool, resp: FetchResponse) -> Result<Vec<Fetched>> {
    check(resp.error_code, "fetch")?;
    let mut out = Vec::new();
    for t in resp.responses {
        for p in t.partitions {
            check(p.error_code, &format!("fetch {topic}-{}", p.partition_index))?;
            let from = at.iter().find(|(q, _)| *q == p.partition_index).map_or(0, |a| a.1);
            let (recs, next) = decode_all(p.records.unwrap_or_default())?;
            let aborted: Vec<(i64, i64)> =
                p.aborted_transactions.iter().flatten().map(|a| (a.first_offset, a.producer_id.0)).collect();
            let recs = drop_aborted(recs, aborted).into_iter().filter(|r| r.offset >= from).collect();
            let end = if committed { p.last_stable_offset } else { p.high_watermark };
            out.push(Fetched { partition: p.partition_index, end, next, records: recs });
        }
    }
    Ok(out)
}

/// The ListOffsets `Conn::list_offsets_isolated` sends.
pub fn list_offsets_request(topic: &str, parts: &[i32], ts: i64, committed: bool) -> ListOffsetsRequest {
    ListOffsetsRequest::default().with_replica_id(BrokerId(-1)).with_isolation_level(committed as i8).with_topics(vec![
        list_offsets_request::ListOffsetsTopic::default().with_name(topic_name(topic)).with_partitions(
            parts
                .iter()
                .map(|p| {
                    list_offsets_request::ListOffsetsPartition::default().with_partition_index(*p).with_timestamp(ts)
                })
                .collect(),
        ),
    ])
}

/// One offset per partition of `parts`, in order, from a `list_offsets_request` response.
pub fn listed_offsets(topic: &str, parts: &[i32], resp: ListOffsetsResponse) -> Result<Vec<i64>> {
    let t = resp.topics.into_iter().next().ok_or_else(|| anyhow!("empty ListOffsets response"))?;
    parts
        .iter()
        .map(|p| {
            let r = t
                .partitions
                .iter()
                .find(|r| r.partition_index == *p)
                .ok_or_else(|| anyhow!("partition {p} missing"))?;
            check(r.error_code, &format!("list offsets {topic}-{p}"))?;
            Ok(r.offset)
        })
        .collect()
}

pub fn produce_request(topic: &str, batches: Vec<(i32, Bytes)>, acks: i16) -> ProduceRequest {
    ProduceRequest::default().with_acks(acks).with_timeout_ms(30_000).with_topic_data(vec![
        produce_request::TopicProduceData::default().with_name(topic_name(topic)).with_partition_data(
            batches
                .into_iter()
                .map(|(p, b)| produce_request::PartitionProduceData::default().with_index(p).with_records(Some(b)))
                .collect(),
        ),
    ])
}

pub type Headers = IndexMap<StrBytes, Option<Bytes>>;

/// Encode (key, value) pairs as one uncompressed, non-idempotent RecordBatch v2 (CRC32C included).
pub fn encode_batch(
    records: impl IntoIterator<Item = (Option<Bytes>, Option<Bytes>)>,
    timestamp_ms: i64,
) -> Result<Bytes> {
    encode_records(records.into_iter().map(|(k, v)| (k, v, Headers::new())), timestamp_ms)
}

/// `encode_batch` with the same headers on every record (used by scheduled produce), from an
/// idempotent producer when `producer` is (id, epoch, base sequence).
pub fn encode_batch_headers(
    records: impl IntoIterator<Item = (Option<Bytes>, Option<Bytes>)>,
    timestamp_ms: i64,
    headers: &[(&str, String)],
    producer: Option<(i64, i16, i32)>,
) -> Result<Bytes> {
    let h: Headers =
        headers.iter().map(|(k, v)| (StrBytes::from_string(k.to_string()), Some(Bytes::from(v.clone())))).collect();
    encode_with_producer(records.into_iter().map(|(k, v)| (k, v, h.clone())), timestamp_ms, producer, false)
}

pub fn encode_records(
    records: impl IntoIterator<Item = (Option<Bytes>, Option<Bytes>, Headers)>,
    timestamp_ms: i64,
) -> Result<Bytes> {
    encode_with_producer(records, timestamp_ms, None, false)
}

fn encode_with_producer(
    records: impl IntoIterator<Item = (Option<Bytes>, Option<Bytes>, Headers)>,
    timestamp_ms: i64,
    producer: Option<(i64, i16, i32)>,
    transactional: bool,
) -> Result<Bytes> {
    let (pid, epoch, base) = producer.unwrap_or((-1, -1, -1));
    let records: Vec<Record> = records
        .into_iter()
        .enumerate()
        .map(|(i, (key, value, headers))| Record {
            transactional,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: pid,
            producer_epoch: epoch,
            timestamp_type: TimestampType::Creation,
            offset: i as i64,
            // The encoder splits batches where offset - sequence changes; without a producer
            // i - 1 keeps it constant and writes base sequence -1, as Java does. Sequences wrap
            // at i32::MAX (DefaultRecordBatch.incrementSequence). ponytail: the encoder splits
            // a batch that crosses the wrap in two, which a produce request refuses; that takes
            // 2^31 records to one partition from one producer. Encode the header ourselves then.
            sequence: if pid < 0 { i as i32 - 1 } else { base.wrapping_add(i as i32) & i32::MAX },
            timestamp: timestamp_ms,
            key,
            value,
            headers,
        })
        .collect();
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        &records,
        &RecordEncodeOptions { version: 2, compression: Compression::None },
    )?;
    Ok(buf.freeze())
}

/// Decode the complete batches in a fetch response, dropping a truncated tail batch
/// (brokers may cut the last batch at the partition byte limit) and control records.
pub fn decode(data: Bytes) -> Result<Vec<Record>> {
    Ok(decode_with_end(data)?.0)
}

/// Return the next fetch offset even for compacted batches with no surviving records.
/// Kafka DefaultRecordBatch.lastOffset is baseOffset + lastOffsetDelta.
pub fn decode_with_end(data: Bytes) -> Result<(Vec<Record>, Option<i64>)> {
    let (records, next) = decode_all(data)?;
    Ok((records.into_iter().filter(|r| !r.control).collect(), next))
}

/// `decode_with_end` keeping control records (transaction markers).
fn decode_all(mut data: Bytes) -> Result<(Vec<Record>, Option<i64>)> {
    let mut next = None;
    let mut whole = 0;
    while data.len() - whole >= 12 {
        let len = usize::try_from((&data[whole + 8..whole + 12]).get_i32())?;
        if whole + 12 + len > data.len() {
            break;
        }
        if len >= 15 {
            let base = (&data[whole..]).get_i64();
            let delta = (&data[whole + 23..]).get_i32();
            next = base.checked_add(i64::from(delta) + 1);
        }
        whole += 12 + len;
    }
    data.truncate(whole);
    let mut out = Vec::new();
    while data.has_remaining() {
        let set = RecordBatchDecoder::decode_with_custom_compression(&mut data, Some(decompress))?;
        out.extend(set.records);
    }
    Ok((out, next))
}

/// Records a read_committed consumer keeps (Kafka CompletedFetch.nextFetchedRecord): a
/// transactional record is dropped while its producer has an aborted transaction open, from that
/// transaction's first offset (Fetch `aborted_transactions`: first offset, producer id) to the
/// producer's next control record (the abort marker). Control records are dropped too.
fn drop_aborted(records: Vec<Record>, mut aborted: Vec<(i64, i64)>) -> Vec<Record> {
    aborted.sort_unstable();
    let mut aborted = aborted.into_iter().peekable();
    let mut aborting = std::collections::HashSet::new();
    let mut out = Vec::new();
    for r in records {
        while let Some((_, pid)) = aborted.next_if(|(first, _)| *first <= r.offset) {
            aborting.insert(pid);
        }
        if r.control {
            aborting.remove(&r.producer_id);
        } else if !(r.transactional && aborting.contains(&r.producer_id)) {
            out.push(r);
        }
    }
    out
}

/// Every record of the whole batches in a produce request, decompressing any codec clients use
/// (gzip, snappy, lz4, zstd). Unlike [`decode`] a truncated batch is an error, not dropped.
pub fn decode_produced(mut data: Bytes) -> Result<Vec<Record>> {
    let mut out = Vec::new();
    while data.has_remaining() {
        out.extend(RecordBatchDecoder::decode_with_custom_compression(&mut data, Some(decompress))?.records);
    }
    Ok(out)
}

/// Largest decompressed batch we accept (a compression bomb stops here).
const MAX_DECOMPRESSED: u64 = 64 << 20;

/// Batches compressed by other clients (Java, librdkafka): gzip, snappy (raw or xerial-framed,
/// Kafka's SnappyFactory), lz4 frame, zstd.
fn decompress(buf: &mut Bytes, c: Compression) -> Result<Bytes> {
    use std::io::Read;
    let src = std::mem::take(buf);
    let mut out = Vec::new();
    let read = |r: &mut dyn Read, out: &mut Vec<u8>| -> Result<()> {
        r.take(MAX_DECOMPRESSED + 1).read_to_end(out)?;
        if out.len() as u64 > MAX_DECOMPRESSED {
            bail!("record batch decompresses to more than {MAX_DECOMPRESSED} bytes");
        }
        Ok(())
    };
    match c {
        Compression::None => return Ok(src),
        Compression::Gzip => read(&mut flate2::read::GzDecoder::new(&src[..]), &mut out)?,
        Compression::Lz4 => read(&mut lz4_flex::frame::FrameDecoder::new(&src[..]), &mut out)?,
        Compression::Zstd => read(&mut zstd::stream::read::Decoder::new(&src[..])?, &mut out)?,
        Compression::Snappy => {
            const XERIAL: &[u8] = b"\x82SNAPPY\0";
            let mut rest = &src[..];
            let blocks: Vec<&[u8]> = if rest.starts_with(XERIAL) && rest.len() >= 16 {
                rest = &rest[16..]; // magic + version + compatible version
                let mut v = vec![];
                while rest.len() >= 4 {
                    let n = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
                    let b = rest.get(4..4 + n).ok_or_else(|| anyhow!("truncated snappy block"))?;
                    v.push(b);
                    rest = &rest[4 + n..];
                }
                v
            } else {
                vec![rest]
            };
            for b in blocks {
                let n = snap::raw::decompress_len(b)?;
                if (out.len() + n) as u64 > MAX_DECOMPRESSED {
                    bail!("record batch decompresses to more than {MAX_DECOMPRESSED} bytes");
                }
                out.extend(snap::raw::Decoder::new().decompress_vec(b)?);
            }
        }
    }
    Ok(Bytes::from(out))
}

pub fn topic_name(s: &str) -> TopicName {
    TopicName(StrBytes::from_string(s.to_string()))
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64) // a clock before 1970 is not worth a panic
}

fn api(key: i16) -> String {
    ApiKey::try_from(key).map(|k| format!("{k:?}")).unwrap_or_else(|_| key.to_string())
}

/// A broker's error code for a request; `error_code` finds it in an error chain.
#[derive(Debug)]
pub struct BrokerError {
    pub code: i16,
    msg: String,
}

impl std::fmt::Display for BrokerError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for BrokerError {}

pub fn error_code(e: &anyhow::Error) -> Option<i16> {
    e.chain().find_map(|c| c.downcast_ref::<BrokerError>()).map(|b| b.code)
}

pub fn check(code: i16, what: &str) -> Result<()> {
    if code == 0 {
        return Ok(());
    }
    let name = match code {
        1 => "OFFSET_OUT_OF_RANGE",
        2 => "CORRUPT_MESSAGE",
        3 => "UNKNOWN_TOPIC_OR_PARTITION",
        5 => "LEADER_NOT_AVAILABLE",
        6 => "NOT_LEADER_OR_FOLLOWER",
        7 => "REQUEST_TIMED_OUT",
        14 => "COORDINATOR_LOAD_IN_PROGRESS",
        19 => "NOT_ENOUGH_REPLICAS",
        20 => "NOT_ENOUGH_REPLICAS_AFTER_APPEND",
        45 => "OUT_OF_ORDER_SEQUENCE_NUMBER",
        47 => "INVALID_PRODUCER_EPOCH",
        48 => "INVALID_TXN_STATE",
        49 => "INVALID_PRODUCER_ID_MAPPING",
        51 => "CONCURRENT_TRANSACTIONS",
        59 => "UNKNOWN_PRODUCER_ID",
        90 => "PRODUCER_FENCED",
        74 => "FENCED_LEADER_EPOCH",
        75 => "UNKNOWN_LEADER_EPOCH",
        10 => "MESSAGE_TOO_LARGE",
        17 => "INVALID_TOPIC_EXCEPTION",
        35 => "UNSUPPORTED_VERSION",
        36 => "TOPIC_ALREADY_EXISTS",
        37 => "INVALID_PARTITIONS",
        38 => "INVALID_REPLICATION_FACTOR",
        39 => "INVALID_REPLICA_ASSIGNMENT",
        41 => "NOT_CONTROLLER",
        42 => "INVALID_REQUEST",
        126 => "DUPLICATE_VOTER",
        56 => "KAFKA_STORAGE_ERROR",
        15 => "COORDINATOR_NOT_AVAILABLE",
        29 => "TOPIC_AUTHORIZATION_FAILED",
        30 => "GROUP_AUTHORIZATION_FAILED",
        31 => "CLUSTER_AUTHORIZATION_FAILED",
        53 => "TRANSACTIONAL_ID_AUTHORIZATION_FAILED",
        54 => "SECURITY_DISABLED",
        58 => "SASL_AUTHENTICATION_FAILED",
        91 => "RESOURCE_NOT_FOUND",
        93 => "UNACCEPTABLE_CREDENTIAL",
        16 => "NOT_COORDINATOR",
        69 => "GROUP_ID_NOT_FOUND",
        87 => "INVALID_RECORD",
        _ => "",
    };
    Err(BrokerError { code, msg: format!("{what}: broker error {code} {name}") }.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One idempotent batch per call, starting at the given sequence. Broker error codes
    /// survive `context`.
    #[test]
    fn idempotent_batches_and_error_codes() {
        let recs = || [(None, Some(Bytes::from("a"))), (None, Some(Bytes::from("b"))), (None, Some(Bytes::from("c")))];
        for (base, last) in [(0, 2), (7, 9), (i32::MAX - 2, i32::MAX)] {
            let b = encode_batch_headers(recs(), 1, &[], Some((42, 3, base))).unwrap();
            let infos = RecordBatchDecoder::decode_batch_info(&mut b.clone()).unwrap();
            assert_eq!(infos.len(), 1);
            let i = &infos[0];
            assert_eq!((i.producer_id, i.producer_epoch, i.base_sequence, i.record_count), (42, 3, base, 3));
            let seqs: Vec<i32> = decode(b).unwrap().iter().map(|r| r.sequence).collect();
            assert_eq!(*seqs.last().unwrap(), last);
        }
        let e = check(6, "produce t-0").unwrap_err().context("retrying");
        assert_eq!(error_code(&e), Some(6));
        assert_eq!(error_code(&anyhow!("connection reset")), None);
    }

    // Kafka DefaultRecordBatch.writeEmptyHeader, also kept by data/compact.rs
    // for the last batch of an idempotent producer.
    #[test]
    fn registry_empty_batch_position() {
        let mut b = encode_batch([(None, Some(Bytes::from("value")))], 1).unwrap().to_vec();
        b.truncate(61);
        b[..8].copy_from_slice(&20_i64.to_be_bytes());
        b[8..12].copy_from_slice(&49_i32.to_be_bytes());
        b[23..27].copy_from_slice(&7_i32.to_be_bytes());
        b[57..61].fill(0);
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        let (records, next) = decode_with_end(b.into()).unwrap();
        assert!(records.is_empty());
        assert_eq!(next, Some(28));
    }

    /// Kafka FetcherTest.testReadCommittedWithCommittedAndAbortedTransactions, in short: producer 1
    /// aborts (offsets 0-1, marker 2), producer 2 commits around it (1 at offset 3, marker 5),
    /// producer 1's next transaction (offset 4) commits; non-transactional records always stay.
    #[test]
    fn read_committed_drops_aborted_transactions() {
        let rec = |offset: i64, pid: i64, transactional: bool, control: bool| Record {
            transactional,
            control,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: pid,
            producer_epoch: 0,
            timestamp_type: TimestampType::Creation,
            offset,
            sequence: 0,
            timestamp: 0,
            key: None,
            value: None,
            headers: Headers::new(),
        };
        let records = vec![
            rec(0, 1, true, false),
            rec(1, 1, true, false),
            rec(2, 1, true, true), // abort marker
            rec(3, 2, true, false),
            rec(4, 1, true, false),
            rec(5, 2, true, true), // commit marker
            rec(6, -1, false, false),
        ];
        let kept = |aborted| drop_aborted(records.clone(), aborted).iter().map(|r| r.offset).collect::<Vec<_>>();
        assert_eq!(kept(vec![(0, 1)]), [3, 4, 6]);
        assert_eq!(kept(vec![]), [0, 1, 3, 4, 6]);
    }

    #[test]
    fn batch_roundtrip_and_truncated_tail() {
        let one = encode_batch([(Some(Bytes::from("k")), Some(Bytes::from("v1")))], 7).unwrap();
        let two = encode_batch([(None, Some(Bytes::from("v2"))), (None, Some(Bytes::from("v3")))], 8).unwrap();
        let mut all = BytesMut::new();
        all.extend_from_slice(&one);
        all.extend_from_slice(&two);
        // One batch, not one per record: Kafka rejects multi-batch produce data.
        assert_eq!(RecordBatchDecoder::decode_batch_info(&mut two.clone()).unwrap().len(), 1);
        let info = &RecordBatchDecoder::decode_batch_info(&mut two.clone()).unwrap()[0];
        assert_eq!((info.record_count, info.base_sequence, info.producer_id), (2, -1, -1));
        let recs = decode(all.clone().freeze()).unwrap();
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0].key.as_deref(), Some(&b"k"[..]));
        assert_eq!(recs[2].value.as_deref(), Some(&b"v3"[..]));
        all.truncate(one.len() + 20); // second batch cut mid-way
        assert_eq!(decode(all.freeze()).unwrap().len(), 1);
    }
}
