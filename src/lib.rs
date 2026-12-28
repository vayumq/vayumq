// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! `vayu`: the broker (`vayu start`) and its client tools in one binary (`main.rs` only calls
//! `vayumq::main`; other builds add features through `ext`). This file parses the
//! command line (clap) and wires the broker together: data dir -> `data::Store`, groups ->
//! `group::Coordinator`, security -> `auth::Security`, then `server::run` for the Kafka
//! listeners plus the optional scheduler, registry, HTTP Proxy, admin API and MCP server. See CONTRIBUTING.md for the
//! code map (file -> responsibility -> Kafka class).

mod admin;
mod admin_api;
mod audit;
mod auth;
mod banner_art;
mod bench;
mod cli;
mod cluster;
mod coord_log;
mod data;
pub mod ext;
mod group;
mod mcp;
mod metrics;
mod proxy;
mod quota;
mod registry;
mod schedule;
mod server;
mod share;
mod syscheck;
mod txn;

use std::sync::Arc;

use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
/// The Kafka client (crates/vayumq-client), as `crate::client` for the CLI, MCP and tests.
use vayumq_client as client;

/// VayuMQ - Kafka-compatible streaming. One binary: broker, CLI and benchmark.
#[derive(Parser)]
#[command(
    name = "vayu",
    version,
    arg_required_else_help = true,
    after_help = "© 2026 Cubiconix Technologies Private Limited · AGPL-3.0 · https://vayumq.com"
)]
struct Cli {
    /// Broker to connect to (client commands; default localhost:9092)
    #[arg(short, long, global = true, visible_alias = "bootstrap-server", env = "VAYU_BOOTSTRAP", action = clap::ArgAction::Append)]
    bootstrap: Vec<String>,
    #[command(flatten)]
    security: client::SecurityArgs,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the broker
    Start(Box<Start>),
    /// Create, list, describe and delete topics
    #[command(subcommand)]
    Topic(cli::Topic),
    /// Send lines from stdin to a topic, one record per line
    Produce(cli::Produce),
    /// Print records of a topic to stdout
    Consume(cli::Consume),
    /// MCP server for AI agents on stdio, or Streamable HTTP with --http (read-only unless --allow-writes)
    Mcp(mcp::Mcp),
    /// Load-test any Kafka-compatible broker: throughput and latency percentiles
    Bench(bench::Bench),
    /// Add, list and delete SASL/SCRAM users
    #[command(subcommand)]
    User(auth::cli::User),
    /// Show cluster status, manage maintenance and add, remove or retain a node
    #[command(subcommand)]
    Cluster(cluster::cli::ClusterCmd),
    /// Add, list and remove ACLs (like kafka-acls.sh)
    #[command(subcommand)]
    Acl(auth::cli::Acl),
    /// Removed in 0.6 (CDC runs as vayu-connect); kept only to refuse it with that hint
    #[command(hide = true)]
    Cdc {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Removed in 0.6 (the console runs as vayu-console); kept only to refuse it with that hint
    #[command(hide = true)]
    Console {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Print the version
    Version,
}

#[derive(clap::Args)]
struct Start {
    /// Addresses to listen on for Kafka clients, comma-separated [NAME://]host:port (Kafka
    /// `listeners`). NAME is a protocol, PLAINTEXT (default), SSL, SASL_PLAINTEXT or SASL_SSL,
    /// or a name from --listener-security-protocol-map,
    /// e.g. SASL_SSL://0.0.0.0:9093,PLAINTEXT://127.0.0.1:9092
    #[arg(long, env = "VAYUMQ_LISTEN", default_value = "0.0.0.0:9092")]
    listen: String,
    /// What clients of each listener are told to connect to, comma-separated NAME://host:port with
    /// names from --listen (Kafka `advertised.listeners`), e.g.
    /// INTERNAL://pod-0.svc:9092,EXTERNAL://lb.example.com:31094. A listener left out advertises
    /// --advertised-host and its own port
    #[arg(long, env = "VAYUMQ_ADVERTISED_LISTENERS", default_value = "")]
    advertised_listeners: String,
    /// Each listener name's protocol, comma-separated NAME:PROTOCOL (Kafka
    /// `listener.security.protocol.map`), e.g. INTERNAL:PLAINTEXT,EXTERNAL:SASL_SSL
    #[arg(long, env = "VAYUMQ_LISTENER_SECURITY_PROTOCOL_MAP", default_value = "")]
    listener_security_protocol_map: String,
    /// TLS certificate chain (PEM) for SSL / SASL_SSL listeners and the HTTPS servers
    #[arg(long, env = "VAYUMQ_SSL_CERT", requires = "ssl_key")]
    ssl_cert: Option<String>,
    /// TLS private key (PEM: PKCS#8, PKCS#1 or SEC1)
    #[arg(long, env = "VAYUMQ_SSL_KEY", requires = "ssl_cert")]
    ssl_key: Option<String>,
    /// CA (PEM) that signs client certificates, for --ssl-client-auth
    #[arg(long, env = "VAYUMQ_SSL_CA")]
    ssl_ca: Option<String>,
    /// Client certificates on TLS listeners (Kafka ssl.client.auth); on SSL listeners the
    /// certificate's subject DN becomes the principal, e.g. User:CN=alice,O=Acme
    #[arg(long, env = "VAYUMQ_SSL_CLIENT_AUTH", value_enum, default_value = "none")]
    ssl_client_auth: auth::tls::ClientAuth,
    /// SSL client and cluster certificate mapping (Kafka ssl.principal.mapping.rules)
    #[arg(long, env = "VAYUMQ_SSL_PRINCIPAL_MAPPING_RULES", default_value = "DEFAULT")]
    ssl_principal_mapping_rules: String,
    /// SASL mechanisms offered on SASL listeners (Kafka sasl.enabled.mechanisms): any of
    /// SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, OAUTHBEARER, GSSAPI (Kerberos, in builds with the
    /// `gssapi` feature). Use SASL_SSL for PLAIN and OAUTHBEARER.
    #[arg(
        long,
        env = "VAYUMQ_SASL_ENABLED_MECHANISMS",
        default_value = "SCRAM-SHA-256,SCRAM-SHA-512",
        value_delimiter = ','
    )]
    sasl_enabled_mechanisms: Vec<String>,
    #[command(flatten)]
    oauthbearer: auth::oauthbearer::Options,
    /// Keytab with the broker's Kerberos key, for GSSAPI (Kafka JAAS keyTab)
    #[arg(long, env = "VAYUMQ_SASL_KERBEROS_KEYTAB")]
    sasl_kerberos_keytab: Option<String>,
    /// The broker's Kerberos principal, e.g. kafka/broker1.example.com@EXAMPLE.COM (Kafka JAAS
    /// principal). Its first part is the service name clients set (sasl.kerberos.service.name)
    #[arg(long, env = "VAYUMQ_SASL_KERBEROS_PRINCIPAL")]
    sasl_kerberos_principal: Option<String>,
    /// Kerberos name to user name rules, comma-separated (Kafka
    /// sasl.kerberos.principal.to.local.rules), e.g. RULE:[2:$1@$0](.*@EXAMPLE.COM)s/@.*//,DEFAULT
    #[arg(
        long,
        env = "VAYUMQ_SASL_KERBEROS_PRINCIPAL_TO_LOCAL_RULES",
        default_value = "DEFAULT",
        value_delimiter = ','
    )]
    sasl_kerberos_principal_to_local_rules: Vec<String>,
    /// Enforce ACLs (Kafka authorizer.class.name=StandardAuthorizer). Manage them with
    /// `vayu acl` or kafka-acls.sh
    #[arg(long, env = "VAYUMQ_AUTHORIZER")]
    authorizer: bool,
    /// Principals that bypass ACLs, semicolon-separated (Kafka super.users), e.g. User:admin
    #[arg(long, env = "VAYUMQ_SUPER_USERS", value_delimiter = ';')]
    super_users: Vec<String>,
    /// Allow an action on a resource that has no ACLs at all (Kafka allow.everyone.if.no.acl.found)
    #[arg(long, env = "VAYUMQ_ALLOW_EVERYONE_IF_NO_ACL_FOUND")]
    allow_everyone_if_no_acl_found: bool,
    /// SASL session lifetime; clients must re-authenticate before it ends (Kafka
    /// connections.max.reauth.ms, KIP-368). 0 = no broker limit, OAuth tokens still expire
    #[arg(long, env = "VAYUMQ_CONNECTIONS_MAX_REAUTH_MS", default_value_t = 0)]
    connections_max_reauth_ms: i64,
    /// Secret that signs delegation tokens, the same on every node (Kafka
    /// delegation.token.secret.key). Without it delegation tokens are off. Prefer the variable:
    /// a flag shows in the process list
    #[arg(long, env = "VAYUMQ_DELEGATION_TOKEN_SECRET_KEY", hide_env_values = true)]
    delegation_token_secret_key: Option<String>,
    /// Longest a delegation token can live, renewals included (Kafka delegation.token.max.lifetime.ms)
    #[arg(long, env = "VAYUMQ_DELEGATION_TOKEN_MAX_LIFETIME_MS", default_value_t = auth::token::DEFAULT_MAX_LIFETIME_MS,
        value_parser = clap::value_parser!(i64).range(1..))]
    delegation_token_max_lifetime_ms: i64,
    /// How long a delegation token is valid before it must be renewed (Kafka delegation.token.expiry.time.ms)
    #[arg(long, env = "VAYUMQ_DELEGATION_TOKEN_EXPIRY_TIME_MS", default_value_t = auth::token::DEFAULT_EXPIRY_MS,
        value_parser = clap::value_parser!(i64).range(1..))]
    delegation_token_expiry_time_ms: i64,
    /// How often expired delegation tokens are removed (Kafka delegation.token.expiry.check.interval.ms)
    #[arg(long, env = "VAYUMQ_DELEGATION_TOKEN_EXPIRY_CHECK_INTERVAL_MS", default_value_t = auth::token::DEFAULT_CHECK_INTERVAL_MS,
        value_parser = clap::value_parser!(i64).range(1..))]
    delegation_token_expiry_check_interval_ms: i64,
    /// Most client connections open at once; new ones are closed beyond it (Kafka
    /// max.connections). Default: no limit
    #[arg(long, env = "VAYUMQ_MAX_CONNECTIONS")]
    max_connections: Option<u32>,
    /// Most client connections open at once from one IP (Kafka max.connections.per.ip).
    /// Default: no limit
    #[arg(long, env = "VAYUMQ_MAX_CONNECTIONS_PER_IP")]
    max_connections_per_ip: Option<u32>,
    /// Per-IP exceptions, e.g. 10.0.0.5:500,::1:0 (Kafka max.connections.per.ip.overrides)
    #[arg(long, env = "VAYUMQ_MAX_CONNECTIONS_PER_IP_OVERRIDES", default_value = "")]
    max_connections_per_ip_overrides: String,
    /// Close a client connection after this long without a request or reply (Kafka
    /// connections.max.idle.ms); -1 never closes
    #[arg(long, env = "VAYUMQ_CONNECTIONS_MAX_IDLE_MS", default_value_t = server::DEFAULT_CONNECTIONS_MAX_IDLE_MS, allow_negative_numbers = true)]
    connections_max_idle_ms: i64,
    /// Bytes of client requests held in memory at once, over all connections; beyond it the
    /// broker reads no more requests until replies go out (Kafka queued.max.request.bytes)
    #[arg(long, env = "VAYUMQ_QUEUED_MAX_REQUEST_BYTES", default_value_t = server::DEFAULT_QUEUED_MAX_REQUEST_BYTES)]
    queued_max_request_bytes: usize,
    /// Where topics and offsets are stored
    #[arg(long, env = "VAYUMQ_DATA_DIR", default_value = "./data")]
    data_dir: String,
    /// Several data dirs, one per disk, comma-separated (Kafka log.dirs with JBOD): new partitions
    /// go to the dir with the fewest, and a failed disk takes only its partitions offline. The
    /// first holds the metadata (topics, Raft, offsets) and must stay first. Replaces --data-dir
    #[arg(long, env = "VAYUMQ_DATA_DIRS", conflicts_with = "data_dir", value_delimiter = ',')]
    data_dirs: Vec<String>,
    /// Host name clients are told to connect to
    #[arg(long, env = "VAYUMQ_ADVERTISED_HOST", default_value = "localhost")]
    advertised_host: String,
    /// Port clients are told to connect to (default: the --listen port; set it when
    /// a container maps the port, e.g. `-p 9393:9092` needs 9393). With several listeners
    /// it applies to the first; the others advertise their own port
    #[arg(long, env = "VAYUMQ_ADVERTISED_PORT")]
    advertised_port: Option<i32>,
    /// This node's id in a cluster (Kafka node.id); needs --peers
    #[arg(long, env = "VAYUMQ_NODE_ID", requires = "peers")]
    node_id: Option<i32>,
    /// Every node of the cluster with its internal (Raft + replication) address, this one included,
    /// e.g. 1@host1:9193,2@host2:9193,3@host3:9193. Without it the broker runs as a single node
    #[arg(long, env = "VAYUMQ_PEERS", requires = "node_id")]
    peers: Option<String>,
    /// Address to bind for cluster traffic when it differs from this node's --peers entry (that
    /// entry is what the other nodes dial), e.g. 0.0.0.0:9193 behind NAT or a proxy (Kafka:
    /// listeners vs advertised.listeners for the controller)
    #[arg(long, env = "VAYUMQ_CLUSTER_LISTEN", requires = "peers")]
    cluster_listen: Option<String>,
    /// Certificate (PEM) this node shows the other nodes. With --cluster-ssl-key and
    /// --cluster-ssl-ca, node-to-node traffic is mutual TLS (default: --ssl-cert/--ssl-key/--ssl-ca
    /// when all three are given). Each node's certificate needs its --peers host name or IP
    /// (subjectAltName) and both serverAuth and clientAuth key usage
    #[arg(long, env = "VAYUMQ_CLUSTER_SSL_CERT", requires_all = ["cluster_ssl_key", "cluster_ssl_ca"])]
    cluster_ssl_cert: Option<String>,
    /// Private key (PEM) of --cluster-ssl-cert
    #[arg(long, env = "VAYUMQ_CLUSTER_SSL_KEY", requires = "cluster_ssl_cert")]
    cluster_ssl_key: Option<String>,
    /// CA (PEM) that signs every node's certificate; only nodes with such a certificate connect.
    /// With --authorizer, a node's principal (User:<mapped certificate subject>) must also be in
    /// --super-users or be allowed ClusterAction on the cluster, as in Kafka
    #[arg(long, env = "VAYUMQ_CLUSTER_SSL_CA", requires = "cluster_ssl_cert")]
    cluster_ssl_ca: Option<String>,
    /// Join a running cluster instead of forming one: start with an empty --data-dir, then run
    /// `vayu cluster add-node ID HOST:PORT` against the cluster (Kafka: a controller formatted
    /// with --no-initial-controllers, then kafka-metadata-quorum.sh add-controller)
    #[arg(long, env = "VAYUMQ_JOIN", requires = "node_id")]
    join: bool,
    /// This broker's rack or availability zone (Kafka broker.rack): new partitions spread their
    /// replicas over as many racks as they can
    #[arg(long, env = "VAYUMQ_BROKER_RACK", value_parser = parse_rack)]
    broker_rack: Option<String>,
    /// Which replica consumers read from (Kafka replica.selector.class): "leader", or "rack-aware"
    /// (RackAwareReplicaSelector, KIP-392) to send a consumer with client.rack to a replica in its
    /// rack
    #[arg(long, env = "VAYUMQ_REPLICA_SELECTOR", default_value = "leader", value_parser = parse_selector)]
    replica_selector: String,
    /// Give partitions on a broker that has been down this many seconds a new replica on a live
    /// broker, so they get back to their replication factor (0 = off; 900 is Redpanda's default
    /// for its continuous mode)
    #[arg(long, env = "VAYUMQ_AUTO_REPAIR_AFTER_SECS", default_value_t = 0)]
    auto_repair_after_secs: u64,
    /// Move partition leadership back to each partition's preferred (first) replica when it
    /// drifted (Kafka auto.leader.rebalance.enable)
    #[arg(long, env = "VAYUMQ_AUTO_LEADER_REBALANCE_ENABLE", default_value_t = true, action = clap::ArgAction::Set)]
    auto_leader_rebalance_enable: bool,
    /// How often the controller checks leader balance (Kafka leader.imbalance.check.interval.seconds)
    #[arg(long, env = "VAYUMQ_LEADER_IMBALANCE_CHECK_INTERVAL_SECONDS", default_value_t = 300)]
    leader_imbalance_check_interval_seconds: u64,
    /// Rebalance a broker's partitions once more than this percentage of those it should lead
    /// are led elsewhere (Kafka leader.imbalance.per.broker.percentage)
    #[arg(long, env = "VAYUMQ_LEADER_IMBALANCE_PER_BROKER_PERCENTAGE", default_value_t = 10)]
    leader_imbalance_per_broker_percentage: u32,
    /// Refuse produce (KAFKA_STORAGE_ERROR, retriable) while the data dir's disk has less than
    /// this many bytes free, and accept it again once space is back; 0 disables the guard
    #[arg(long, env = "VAYUMQ_MIN_FREE_DISK_BYTES", default_value_t = 256 << 20)]
    min_free_disk_bytes: u64,
    /// What is fsynced before a produce is acked (topics with flush.messages above 1 ack before
    /// fsync either way): "partition" fsyncs each partition written, "journal" appends every batch
    /// to one node journal as well and fsyncs only that, once for all partitions in a round
    /// (docs/design/journal.md)
    #[arg(long, env = "VAYUMQ_DURABILITY_LOG", default_value = "partition", value_parser = ["partition", "journal"])]
    durability_log: String,
    /// Tiered storage: the S3 bucket (or S3-compatible store) that topics with
    /// remote.storage.enable=true copy closed segments to; off when unset. Credentials come from
    /// the AWS environment variables, web identity, ECS or the EC2 instance role
    #[arg(long, env = "VAYUMQ_REMOTE_STORAGE_BUCKET")]
    remote_storage_bucket: Option<String>,
    /// Tiered storage: key prefix for every object in the bucket
    #[arg(long, env = "VAYUMQ_REMOTE_STORAGE_PREFIX", default_value = "", requires = "remote_storage_bucket")]
    remote_storage_prefix: String,
    /// Tiered storage: the bucket's region (default: AWS_REGION, else us-east-1)
    #[arg(long, env = "VAYUMQ_REMOTE_STORAGE_REGION", requires = "remote_storage_bucket")]
    remote_storage_region: Option<String>,
    /// Tiered storage: endpoint of an S3-compatible store, e.g. http://localhost:9000 for MinIO
    #[arg(long, env = "VAYUMQ_REMOTE_STORAGE_ENDPOINT", requires = "remote_storage_bucket")]
    remote_storage_endpoint: Option<String>,
    /// Replication factor of topics created without one (default: 3, or the node count if smaller)
    #[arg(long, env = "VAYUMQ_DEFAULT_REPLICATION_FACTOR")]
    default_replication_factor: Option<i32>,
    /// Forget a producer id idle this long with no open transaction (Kafka producer.id.expiration.ms)
    #[arg(long, env = "VAYUMQ_PRODUCER_ID_EXPIRATION_MS", default_value_t = 86_400_000)]
    producer_id_expiration_ms: i64,
    /// How often idle producer ids are looked for (Kafka producer.id.expiration.check.interval.ms)
    #[arg(long, env = "VAYUMQ_PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS", default_value_t = 600_000)]
    producer_id_expiration_check_interval_ms: i64,
    /// Finalized transaction.version feature: 2 lets clients use transactions V2 (KIP-890),
    /// 0 keeps them on V1
    #[arg(long, env = "VAYUMQ_TRANSACTION_VERSION", default_value_t = 2, value_parser = clap::value_parser!(i16).range(0..=2))]
    transaction_version: i16,
    /// Partitions for auto-created topics and CreateTopics with no count
    #[arg(long, env = "VAYUMQ_DEFAULT_PARTITIONS", default_value_t = 1)]
    default_partitions: i32,
    /// Consumer group protocol (KIP-848) server-side assignors, the first is the default
    /// (Kafka's group.consumer.assignors)
    #[arg(long, env = "VAYUMQ_GROUP_CONSUMER_ASSIGNORS", value_delimiter = ',', default_value = "uniform,range")]
    group_consumer_assignors: Vec<String>,
    /// Converting groups between the classic and the consumer protocol (Kafka's
    /// group.consumer.migration.policy)
    #[arg(long, env = "VAYUMQ_GROUP_CONSUMER_MIGRATION_POLICY", value_enum, default_value = "bidirectional")]
    group_consumer_migration_policy: group::Migration,
    /// Consumer protocol session timeout (Kafka's group.consumer.session.timeout.ms)
    #[arg(long, env = "VAYUMQ_GROUP_CONSUMER_SESSION_TIMEOUT_MS", default_value_t = 45_000)]
    group_consumer_session_timeout_ms: i32,
    /// Consumer protocol heartbeat interval (Kafka's group.consumer.heartbeat.interval.ms)
    #[arg(long, env = "VAYUMQ_GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS", default_value_t = 5_000)]
    group_consumer_heartbeat_interval_ms: i32,
    /// Kafka Streams groups (KIP-1071) session timeout (Kafka's group.streams.session.timeout.ms)
    #[arg(long, env = "VAYUMQ_GROUP_STREAMS_SESSION_TIMEOUT_MS", default_value_t = 45_000)]
    group_streams_session_timeout_ms: i32,
    /// Streams groups heartbeat interval (Kafka's group.streams.heartbeat.interval.ms)
    #[arg(long, env = "VAYUMQ_GROUP_STREAMS_HEARTBEAT_INTERVAL_MS", default_value_t = 5_000)]
    group_streams_heartbeat_interval_ms: i32,
    /// Standby replicas of each stateful task in streams groups, 0-2 (Kafka's
    /// group.streams.num.standby.replicas)
    #[arg(long, env = "VAYUMQ_GROUP_STREAMS_NUM_STANDBY_REPLICAS", default_value_t = 0)]
    group_streams_num_standby_replicas: i32,
    /// Append broker audit events as JSON lines (off by default)
    #[arg(long, value_name = "FILE", env = "VAYUMQ_AUDIT_LOG", conflicts_with = "audit_topic")]
    audit_log: Option<std::path::PathBuf>,
    /// Write broker audit events to the internal __vayu_audit topic
    #[arg(long, env = "VAYUMQ_AUDIT_TOPIC")]
    audit_topic: bool,
    /// Removed in 0.6 (MCP runs as `vayu mcp --http`); kept only to refuse it with that hint
    #[arg(long = "mcp", hide = true, aliases = ["mcp-allow-writes", "mcp-audit-log"], num_args = 0..=1,
          default_missing_value = "", action = clap::ArgAction::Append)]
    removed_mcp: Vec<String>,
    /// Serve the Schema Registry for Avro, Protobuf and JSON Schema (default 127.0.0.1:8081). HTTP Basic with SASL users.
    /// Non-loopback addresses require --ssl-cert, --ssl-key and a login
    #[arg(long, env = "VAYUMQ_SCHEMA_REGISTRY", value_name = "ADDR", num_args = 0..=1, default_missing_value = "127.0.0.1:8081")]
    schema_registry: Option<String>,
    /// Serve the HTTP Proxy (REST Proxy v2 API: produce, consume, metadata) at ADDR (default 127.0.0.1:8082).
    /// HTTP Basic with SASL users; requests run as that user, so ACLs apply. Non-loopback addresses
    /// require --ssl-cert, --ssl-key and a login
    #[arg(long, env = "VAYUMQ_HTTP_PROXY", value_name = "ADDR", num_args = 0..=1, default_missing_value = "127.0.0.1:8082")]
    http_proxy: Option<String>,
    /// Serve the read-only HTTP admin API at ADDR (default 127.0.0.1:9644): Prometheus /metrics and
    /// JSON /v1/overview, /v1/schedule, /v1/live. HTTP Basic with SASL users once users exist; a
    /// non-loopback ADDR needs --ssl-cert (HTTPS) and a login, or --admin-insecure-no-auth
    #[arg(long, env = "VAYUMQ_ADMIN", value_name = "ADDR", num_args = 0..=1, default_missing_value = "127.0.0.1:9644")]
    admin: Option<String>,
    /// Serve the admin API without login or TLS, on any address (trusted networks only)
    #[arg(long, requires = "admin")]
    admin_insecure_no_auth: bool,
    /// Removed in 0.6 (the console runs separately); kept only to refuse it with that hint
    #[arg(long = "console", hide = true, aliases = ["console-allow-writes", "console-insecure-no-auth", "console-config"],
          num_args = 0..=1, default_missing_value = "", action = clap::ArgAction::Append)]
    removed_console: Vec<String>,
}

/// Mutual TLS on the internal port when cluster certificates are given; else a loud warning.
fn cluster_tls(s: &Start, sec: &Arc<auth::Security>) -> anyhow::Result<()> {
    let certs = match (&s.cluster_ssl_cert, &s.cluster_ssl_key, &s.cluster_ssl_ca) {
        (Some(c), Some(k), Some(ca)) => Some((c, k, ca)),
        _ => match (&s.ssl_cert, &s.ssl_key, &s.ssl_ca) {
            (Some(c), Some(k), Some(ca)) => Some((c, k, ca)),
            _ => None,
        },
    };
    let Some((cert, key, ca)) = certs else {
        tracing::warn!(
            "cluster: node-to-node traffic is NOT encrypted or authenticated: anyone who reaches a --peers port can read data or act as a node. Give --cluster-ssl-cert, --cluster-ssl-key and --cluster-ssl-ca, or keep these ports on a private network"
        );
        return Ok(());
    };
    let sec = sec.clone();
    cluster::rpc::use_tls(cluster::rpc::Tls {
        server: auth::tls::server_config(cert, key, Some(ca), auth::tls::ClientAuth::Required)?,
        client: auth::tls::client_config(Some(ca), Some(cert), Some(key))?,
        mapper: sec.cfg.ssl_mapper.clone(),
        authorize: Box::new(move |principal, ip| {
            sec.allowed(
                principal,
                &ip.to_string(),
                auth::acl::CLUSTER_ACTION,
                auth::acl::CLUSTER,
                auth::acl::CLUSTER_NAME,
            )
        }),
    });
    tracing::info!("cluster: node-to-node traffic is mutual TLS (certificate {cert}, CA {ca})");
    Ok(())
}

/// Startup banner: the logo when stderr is a terminal (without colours under NO_COLOR), where
/// the broker listens and where to find the community. Plain text when piped or logged.
/// `leader`, or `rack-aware` (also given as Kafka's class name).
fn parse_selector(s: &str) -> Result<String, String> {
    match s.trim() {
        "" | "leader" | "org.apache.kafka.common.replica.LeaderSelector" => Ok("leader".into()),
        "rack-aware" | "org.apache.kafka.common.replica.RackAwareReplicaSelector" => Ok("rack-aware".into()),
        o => Err(format!("unknown replica selector {o:?}: leader or rack-aware")),
    }
}

/// A rack name: printable, no surrounding spaces, at most 255 bytes.
fn parse_rack(s: &str) -> Result<String, String> {
    let r = s.trim();
    if r.is_empty() || r.len() > 255 || r.chars().any(char::is_control) {
        return Err("a rack is 1 to 255 printable characters".into());
    }
    Ok(r.to_string())
}

fn banner(listen: &str, admin: Option<&str>, registry: Option<&str>, proxy: Option<&str>, data_dirs: &[String]) {
    use std::io::Write;
    let (tty, b, d, r) = style();
    let mut err = std::io::stderr().lock();
    if tty {
        let strip = |l: &str| l.split('\x1b').map(|p| p.find('m').map_or(p, |i| &p[i + 1..])).collect::<String>();
        let _ = writeln!(err);
        for line in banner_art::ART {
            let _ = if b.is_empty() { writeln!(err, "  {}", strip(line)) } else { writeln!(err, "  {line}") };
        }
    }
    let ver = env!("CARGO_PKG_VERSION");
    let edition = ext::edition();
    let licence = ext::licence_summary(data_dirs[0].as_ref()).unwrap_or_else(|| "AGPL-3.0".into());
    let welcome = match ext::get() {
        None => "Welcome to the VayuMQ community!".to_string(),
        Some(_) => format!("Welcome to VayuMQ {edition}."),
    };
    let data_dir = data_dirs.join(", ");
    let registry = registry.map(|url| format!("\n   {d}Registry{r}    {b}{url}{r}")).unwrap_or_default();
    let proxy = proxy.map(|url| format!("\n   {d}HTTP Proxy{r}  {b}{url}{r}")).unwrap_or_default();
    let admin = admin.map(|c| format!("\n   {d}Admin API{r}   {b}{c}{r}")).unwrap_or_default();
    let _ = writeln!(
        err,
        r#"
   {b}VayuMQ {edition} {ver}{r} {d}·{r} Kafka-compatible streaming

   {d}Kafka API{r}   {b}{listen}{r}{admin}{registry}{proxy}
   {d}Data dir{r}    {data_dir}
   {d}License{r}     {licence}
   {d}By{r}          Cubiconix Technologies Private Limited

   {b}{welcome}{r}

   {d}Docs{r}          https://vayumq.github.io
   {d}Discussions{r}   https://github.com/vayumq/vayumq/discussions
   {d}Issues{r}        https://github.com/vayumq/vayumq/issues
   {d}Discord{r}       https://vayumq.com/discord
   {d}Slack{r}         https://vayumq.com/slack
"#
    );
}

/// (stderr is a terminal, bold, dim, reset); no escapes when piped or under NO_COLOR.
fn style() -> (bool, &'static str, &'static str, &'static str) {
    use std::io::IsTerminal;
    let tty = std::io::stderr().is_terminal();
    match tty && std::env::var_os("NO_COLOR").is_none() {
        true => (tty, "\x1b[1m", "\x1b[2m", "\x1b[0m"),
        false => (tty, "", "", ""),
    }
}

/// Prints the success line once every port answers on loopback, so it never claims a broker
/// that is not accepting connections yet.
async fn announce_ready(addrs: Vec<String>, kafka_port: i32) {
    for a in addrs {
        let a = a.replace("0.0.0.0:", "127.0.0.1:").replace("[::]:", "[::1]:");
        while tokio::net::TcpStream::connect(&a).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    let (_, b, d, r) = style();
    let g = if b.is_empty() { "" } else { "\x1b[32m" };
    let flag = if kafka_port == 9092 { String::new() } else { format!(" -b localhost:{kafka_port}") };
    // The binary's own name: `vayu-enterprise` when only the Enterprise package is installed.
    let me = std::env::args_os()
        .next()
        .and_then(|a| std::path::Path::new(&a).file_name().map(|n| n.to_string_lossy().into_owned()))
        .unwrap_or_else(|| "vayu".into());
    eprintln!(
        "\n   {g}{b}✓ Successfully started VayuMQ!{r}\n\n   {d}Try it:{r}  echo hi | {me} produce hello{flag}\n            {me} consume hello{flag} --from-beginning\n"
    );
}

/// Runs `vayu` with the process's arguments. Call `ext::register` first to add an extension.
pub async fn main() -> anyhow::Result<()> {
    run(std::env::args_os()).await
}

/// `main` with these arguments (the first is the program name).
pub async fn run(args: impl IntoIterator<Item = std::ffi::OsString>) -> anyhow::Result<()> {
    // --version says the edition: "VayuMQ Community 0.8.1".
    let matches = Cli::command().display_name(format!("VayuMQ {}", ext::edition())).get_matches_from(args);
    let cli = Cli::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    let b = cli.bootstrap.first().map_or("localhost:9092", String::as_str);
    if !matches!(cli.cmd, Cmd::Start(_)) {
        client::set_security(&cli.security)?;
    }
    match cli.cmd {
        Cmd::Start(s) => start(*s).await,
        Cmd::Topic(t) => cli::topic(b, t).await,
        Cmd::Produce(p) => cli::produce(b, p).await,
        Cmd::Consume(c) => cli::consume(b, c).await,
        Cmd::Mcp(m) => mcp::run(b, m).await,
        Cmd::Bench(x) => bench::run(b, x).await,
        Cmd::User(u) => auth::cli::user(b, u).await,
        Cmd::Acl(a) => auth::cli::acl(b, a).await,
        Cmd::Cluster(c) => cluster::cli::run(b, c).await,
        Cmd::Cdc { .. } => anyhow::bail!(CDC_MOVED),
        Cmd::Console { .. } => anyhow::bail!(CONSOLE_MOVED),
        Cmd::Version => {
            println!("VayuMQ {} {}", ext::edition(), env!("CARGO_PKG_VERSION"));
            Ok(())
        }
    }
}

async fn start(mut s: Start) -> anyhow::Result<()> {
    s.data_dirs.retain(|d| !d.trim().is_empty());
    if let Some(first) = s.data_dirs.first() {
        s.data_dir = first.trim().to_string();
    }
    let data_dirs: Vec<std::path::PathBuf> = match s.data_dirs.is_empty() {
        true => vec![s.data_dir.clone().into()],
        false => s.data_dirs.iter().map(|d| d.trim().into()).collect(),
    };
    refuse_removed(&s, std::env::var_os("VAYUMQ_MCP_AUDIT_LOG").is_some())?;
    refuse_removed_console(&s, std::env::var_os("VAYU_CONSOLE_CONFIG").is_some())?;
    // openraft logs every vote and heartbeat at info.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,openraft=warn".into()),
        )
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout())) // no color codes in log files
        .init();
    let port_of = |addr: &str| -> anyhow::Result<i32> {
        addr.rsplit(':').next().unwrap_or_default().parse().map_err(|_| anyhow::anyhow!("bad listen address {addr}"))
    };
    let ssl_mapper = auth::principal::Mapper::parse(&s.ssl_principal_mapping_rules)
        .map_err(|e| e.context("--ssl-principal-mapping-rules"))?;
    let listeners = server::listeners(&server::ListenerFlags {
        listen: &s.listen,
        advertised: &s.advertised_listeners,
        protocol_map: &s.listener_security_protocol_map,
        host: &s.advertised_host,
        port: s.advertised_port,
    })?;
    let (host, port) = (listeners[0].host.clone(), listeners[0].port);
    for m in &s.sasl_enabled_mechanisms {
        anyhow::ensure!(
            matches!(m.as_str(), "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512" | auth::oauthbearer::MECHANISM | "GSSAPI"),
            "unsupported SASL mechanism {m} (use PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER, GSSAPI)"
        );
    }
    let sasl = listeners.iter().any(|l| l.protocol.sasl());
    let gssapi = sasl && s.sasl_enabled_mechanisms.iter().any(|m| m == "GSSAPI");
    #[cfg(not(feature = "gssapi"))]
    anyhow::ensure!(!gssapi, "this vayu was built without GSSAPI (Kerberos): build it with `--features gssapi`");
    #[cfg(feature = "gssapi")]
    let kerberos = match (gssapi, &s.sasl_kerberos_keytab, &s.sasl_kerberos_principal) {
        (false, ..) => None,
        (true, Some(keytab), Some(principal)) => {
            Some(Arc::new(auth::gssapi::Kerberos::new(keytab, principal, &s.sasl_kerberos_principal_to_local_rules)?))
        }
        _ => anyhow::bail!("GSSAPI needs --sasl-kerberos-keytab and --sasl-kerberos-principal"),
    };
    let oauthbearer = s
        .oauthbearer
        .validator(sasl && s.sasl_enabled_mechanisms.iter().any(|m| m == auth::oauthbearer::MECHANISM))
        .await?;
    server::set_queued_max_request_bytes(s.queued_max_request_bytes);
    server::set_connections_max_idle_ms(s.connections_max_idle_ms);
    anyhow::Context::with_context(std::fs::create_dir_all(&s.data_dir), || {
        format!("creating data dir {}", s.data_dir)
    })?;
    needs_extension(&data_dirs[0])?;
    syscheck::startup(s.data_dir.as_ref(), s.queued_max_request_bytes);
    data::set_follower_fetching(s.replica_selector == "rack-aware");
    let sec = Arc::new(auth::Security::open(
        s.data_dir.as_ref(),
        auth::Config {
            authorizer: s.authorizer,
            ssl_mapper,
            super_users: s.super_users.iter().map(|u| u.trim().to_string()).filter(|u| !u.is_empty()).collect(),
            allow_if_no_acl: s.allow_everyone_if_no_acl_found,
            mechanisms: s.sasl_enabled_mechanisms.clone(),
            reauth_ms: s.connections_max_reauth_ms.max(0),
            oauthbearer,
            #[cfg(feature = "gssapi")]
            kerberos,
            connections: quota::ConnectionLimits {
                max: s.max_connections,
                per_ip: s.max_connections_per_ip,
                per_ip_overrides: quota::parse_ip_overrides(&s.max_connections_per_ip_overrides)
                    .map_err(|e| e.context("--max-connections-per-ip-overrides"))?,
            },
            // DelegationTokenManagerConfigs: an empty key disables tokens too.
            tokens: s.delegation_token_secret_key.as_ref().filter(|k| !k.is_empty()).map(|k| {
                auth::token::TokenConfig {
                    secret: k.as_bytes().to_vec(),
                    max_lifetime_ms: s.delegation_token_max_lifetime_ms,
                    expiry_ms: s.delegation_token_expiry_time_ms,
                    check_interval_ms: s.delegation_token_expiry_check_interval_ms,
                }
            }),
        },
    )?);
    auth::token::spawn_expiry(sec.clone());
    let tls = match (&s.ssl_cert, &s.ssl_key) {
        (Some(c), Some(k)) => Some(auth::tls::server_config(c, k, s.ssl_ca.as_deref(), s.ssl_client_auth)?),
        _ => None,
    };
    // Fail before the banner, so a busy port is the last thing on screen, not hidden above the logo.
    for l in &listeners {
        if let Err(e) = std::net::TcpListener::bind(&l.addr) {
            anyhow::bail!(
                "cannot listen on {}: {e}\n\nSomething else (another vayu, or Kafka) is using that port. Stop it, or pick another port:\n  vayu start --listen 0.0.0.0:{}",
                l.addr,
                port_of(&l.addr)? + 1
            );
        }
    }
    let admin_url = s.admin.as_deref().map(|a| {
        let a = a.replace("0.0.0.0:", "localhost:");
        format!("{}://{a}", if tls.is_some() { "https" } else { "http" })
    });
    let registry_url =
        s.schema_registry.as_ref().map(|addr| format!("{}://{addr}", if tls.is_some() { "https" } else { "http" }));
    let proxy_url =
        s.http_proxy.as_ref().map(|addr| format!("{}://{addr}", if tls.is_some() { "https" } else { "http" }));
    let dirs_label: Vec<String> = data_dirs.iter().map(|d| d.display().to_string()).collect();
    banner(&s.listen, admin_url.as_deref(), registry_url.as_deref(), proxy_url.as_deref(), &dirs_label);
    let mut ready: Vec<String> = listeners.iter().map(|l| l.addr.clone()).collect();
    ready.extend(s.admin.clone());
    ready.extend(s.schema_registry.clone());
    ready.extend(s.http_proxy.clone());
    tokio::spawn(announce_ready(ready, port));
    if sasl
        && !sec.has_users()
        && s.sasl_enabled_mechanisms.iter().any(|m| m != auth::oauthbearer::MECHANISM && m != "GSSAPI")
    {
        tracing::warn!(
            "SASL listener but no users yet: add one with `vayu user add NAME --data-dir {}` (broker stopped) or kafka-configs.sh",
            s.data_dir
        );
    }
    if listeners.iter().any(|l| l.protocol == server::Protocol::SaslPlaintext)
        && s.sasl_enabled_mechanisms.iter().any(|m| m == "PLAIN")
    {
        tracing::warn!("PLAIN on a SASL_PLAINTEXT listener sends passwords in clear text; prefer SASL_SSL or SCRAM");
    }
    if sec.cfg.oauthbearer.is_some() && listeners.iter().any(|l| l.protocol == server::Protocol::SaslPlaintext) {
        tracing::warn!("OAUTHBEARER on a SASL_PLAINTEXT listener sends bearer tokens in clear text; use SASL_SSL");
    }
    if s.authorizer && sec.cfg.super_users.is_empty() {
        tracing::warn!(
            "--authorizer without --super-users: only ACLs grant access, and none can be added without an ACL allowing ALTER on the cluster"
        );
    }
    anyhow::ensure!(
        s.producer_id_expiration_ms > 0 && s.producer_id_expiration_check_interval_ms > 0,
        "--producer-id-expiration-ms and --producer-id-expiration-check-interval-ms must be > 0"
    );
    {
        use std::sync::atomic::Ordering::Relaxed;
        data::PRODUCER_ID_EXPIRATION_MS.store(s.producer_id_expiration_ms, Relaxed);
        data::PRODUCER_ID_EXPIRATION_CHECK_MS.store(s.producer_id_expiration_check_interval_ms, Relaxed);
        txn::TRANSACTION_VERSION.store(s.transaction_version, Relaxed);
    }
    // The marker is in the first dir, with the metadata (Store::shutdown_cleanly).
    let clean = data::take_clean_shutdown(&data_dirs[0])?;
    let mut store = data::Store::open_with(&data_dirs, s.durability_log == "journal")?;
    store.audit_topic = s.audit_topic;
    if let Some(bucket) = &s.remote_storage_bucket {
        let cfg = data::remote::RemoteConfig {
            bucket: bucket.clone(),
            prefix: s.remote_storage_prefix.clone(),
            region: s.remote_storage_region.clone(),
            endpoint: s.remote_storage_endpoint.clone(),
        };
        store.remote = Some(Arc::new(
            data::remote::Remote::s3(&cfg).map_err(|e| anyhow::anyhow!("--remote-storage-bucket {bucket}: {e}"))?,
        ));
        tracing::info!("tiered storage: bucket {bucket}");
    }
    data::disk::spawn(store.dirs(), s.min_free_disk_bytes);
    if s.peers.is_none() {
        store.recreate_lost()?;
    }
    let (cluster, internal) = match (&s.peers, s.node_id) {
        (Some(peers), Some(me)) => {
            let peers = cluster::parse_peers(peers)?;
            let rf = s.default_replication_factor.unwrap_or(3).clamp(1, peers.len() as i32);
            cluster_tls(&s, &sec)?;
            store.enter_cluster_mode(me)?;
            let rebalance = cluster::Rebalance {
                enable: s.auto_leader_rebalance_enable,
                interval: std::time::Duration::from_secs(s.leader_imbalance_check_interval_seconds.max(1)),
                imbalance_pct: s.leader_imbalance_per_broker_percentage,
                repair_after: (s.auto_repair_after_secs > 0)
                    .then(|| std::time::Duration::from_secs(s.auto_repair_after_secs)),
            };
            let (c, l) =
                cluster::Cluster::open(me, peers, s.cluster_listen.clone(), s.data_dir.as_ref(), rf, s.join, rebalance)
                    .await?;
            if let Some(r) = &s.broker_rack {
                let _ = c.rack.set(r.clone());
            }
            (Some(c), Some(l))
        }
        _ => (None, None),
    };
    let consumer_cfg = group::ConsumerConfig {
        assignors: s.group_consumer_assignors.iter().map(|a| a.trim().to_string()).collect(),
        migration: s.group_consumer_migration_policy,
        session_ms: s.group_consumer_session_timeout_ms,
        heartbeat_ms: s.group_consumer_heartbeat_interval_ms,
    };
    consumer_cfg.validate().map_err(anyhow::Error::msg)?;
    let groups = group::Coordinator::open(s.data_dir.as_ref())?;
    groups.configure(consumer_cfg);
    let streams_cfg = group::StreamsConfig {
        session_ms: s.group_streams_session_timeout_ms,
        heartbeat_ms: s.group_streams_heartbeat_interval_ms,
        num_standby: s.group_streams_num_standby_replicas,
        ..Default::default()
    };
    streams_cfg.validate().map_err(anyhow::Error::msg)?;
    groups.configure_streams(streams_cfg);
    let broker = Arc::new(server::Broker {
        store,
        groups,
        txn: txn::Coordinator::open(s.data_dir.as_ref())?,
        node_id: s.node_id.unwrap_or(0),
        host,
        port,
        listeners: listeners.clone(),
        default_partitions: s.default_partitions,
        cluster,
    });
    let audit = if s.audit_topic {
        Some(audit::Audit::topic(broker.clone())?)
    } else {
        s.audit_log.as_deref().map(audit::Audit::file).transpose()?
    };
    if let Some(audit) = audit {
        let audit = Arc::new(audit);
        let _ = schedule::AUDIT.set(audit.clone());
        let _ = sec.audit.set(audit);
    }
    if let Some(e) = ext::get() {
        e.started(ext::Node(broker.clone()));
    }
    share::spawn(broker.clone());
    data::remote::spawn(broker.clone());
    match internal {
        Some(l) => {
            cluster::run(broker.clone(), l, sec.clone(), clean);
            schedule::spawn_cluster(broker.clone());
        }
        None => schedule::spawn(broker.clone())?,
    }
    warn_cdc_moved(&broker);
    txn::spawn(broker.clone());
    let admin = async {
        match s.admin.as_deref() {
            Some(addr) => {
                admin_api::serve(broker.clone(), addr, sec.clone(), tls.clone(), s.admin_insecure_no_auth).await
            }
            None => std::future::pending().await,
        }
    };
    let registry = async {
        match s.schema_registry.as_deref() {
            Some(addr) => registry::serve(broker.clone(), addr, sec.clone(), tls.clone()).await,
            None => std::future::pending().await,
        }
    };
    let http_proxy = async {
        match s.http_proxy.as_deref() {
            Some(addr) => proxy::serve(broker.clone(), addr, sec.clone(), tls.clone()).await,
            None => std::future::pending().await,
        }
    };
    let serve = async {
        tokio::try_join!(server::run(broker.clone(), listeners, sec.clone(), tls.clone()), admin, registry, http_proxy)
            .map(|_| ())
    };
    use tokio::signal::unix::{SignalKind, signal};
    let (mut term, mut int) = (signal(SignalKind::terminate())?, signal(SignalKind::interrupt())?);
    tokio::select! {
        r = serve => r,
        _ = term.recv() => stop(&broker).await,
        _ = int.recv() => stop(&broker).await,
    }
}

/// SIGTERM or Ctrl-C: in a cluster, a controlled shutdown first, so clients move to the other
/// replicas at once instead of after the session timeout. Then the logs are fsynced and marked
/// clean, so a restart keeps this node's eligible leader replicas (KIP-966).
async fn stop(broker: &server::Broker) -> anyhow::Result<()> {
    tracing::info!("stopping");
    if let Some(c) = &broker.cluster {
        c.controlled_shutdown().await;
    }
    if let Err(e) = broker.store.shutdown_cleanly() {
        tracing::error!("clean shutdown: {e}; the next start counts as unclean");
    }
    std::process::exit(0)
}

/// Refuses a data dir an extension marked (`ext::NEEDS_EXTENSION`) when this build has none:
/// its sealed batches would go out as garbage records.
fn needs_extension(dir: &std::path::Path) -> anyhow::Result<()> {
    let file = dir.join(ext::NEEDS_EXTENSION);
    match std::fs::read_to_string(&file) {
        Ok(edition) if ext::get().is_none() => anyhow::bail!(
            "{} holds data only VayuMQ {} can read: start that build on it. Remove {} only if no topic ever used its features.",
            dir.display(),
            edition.trim(),
            file.display()
        ),
        _ => Ok(()),
    }
}

/// `vayu console` was removed when the console moved out of the broker.
const CONSOLE_MOVED: &str = "the console now runs separately: vayu-console (vayumq/console)";

/// `vayu cdc` was removed when CDC moved out of the broker.
const CDC_MOVED: &str = "CDC now runs separately: vayu-connect (vayumq/connect), see docs/cdc.md";

/// A data dir from 0.5 or older may hold in-broker CDC connectors: say once where CDC went.
/// Their topics stay, readable, for vayu-connect's one-time import.
fn warn_cdc_moved(b: &server::Broker) {
    if b.store.partition_stats(server::CDC_CONNECTORS).is_some_and(|p| p.iter().any(|p| p.end > 0)) {
        tracing::warn!("{CDC_MOVED}; connectors in {} are no longer run", server::CDC_CONNECTORS);
    }
}

/// `vayu start --console`, its flags and `VAYU_CONSOLE_CONFIG` were removed when the console
/// moved out of the broker process. Refuse them so nobody silently loses the console or metrics.
fn refuse_removed_console(s: &Start, console_config_env: bool) -> anyhow::Result<()> {
    anyhow::ensure!(
        s.removed_console.is_empty() && !console_config_env,
        "The console now runs separately (vayumq/console); broker metrics are on --admin ADDR"
    );
    Ok(())
}

/// `vayu start --mcp`, its flags and `VAYUMQ_MCP_AUDIT_LOG` were removed when MCP moved out of
/// the broker process. Refuse them so nobody silently loses MCP or its audit trail.
fn refuse_removed(s: &Start, mcp_audit_env: bool) -> anyhow::Result<()> {
    anyhow::ensure!(
        s.removed_mcp.is_empty() && !mcp_audit_env,
        "MCP now runs separately: vayu mcp --http 127.0.0.1:9090 --bootstrap HOST:9092"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_flags() {
        for (args, expected) in [
            (vec!["--schema-registry"], "127.0.0.1:8081"),
            (vec!["--schema-registry", "127.0.0.1:39531"], "127.0.0.1:39531"),
        ] {
            let cli = Cli::try_parse_from(["vayu", "start"].into_iter().chain(args)).unwrap();
            let Cmd::Start(start) = cli.cmd else { unreachable!() };
            assert_eq!(start.schema_registry.as_deref(), Some(expected));
        }
    }

    #[test]
    fn admin_flags_and_console_refused() {
        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(["vayu", "start"].into_iter().chain(args.iter().copied()))?;
            let Cmd::Start(start) = cli.cmd else { unreachable!() };
            Ok::<_, clap::Error>(start)
        };
        assert_eq!(parse(&["--admin"]).unwrap().admin.as_deref(), Some("127.0.0.1:9644"));
        assert!(parse(&["--admin", "0.0.0.0:9644", "--admin-insecure-no-auth"]).unwrap().admin_insecure_no_auth);
        assert!(parse(&["--admin-insecure-no-auth"]).is_err());
        let plain = parse(&["--listen", "127.0.0.1:9092"]).unwrap();
        assert!(refuse_removed_console(&plain, false).is_ok());
        let msg = "The console now runs separately (vayumq/console); broker metrics are on --admin ADDR";
        assert_eq!(refuse_removed_console(&plain, true).unwrap_err().to_string(), msg);
        for args in [
            &["--console"][..],
            &["--console", "127.0.0.1:9080", "--listen", "127.0.0.1:9092"],
            &["--console", "--console-allow-writes"],
            &["--console-insecure-no-auth"],
            &["--console-config", "console.toml"],
        ] {
            assert_eq!(refuse_removed_console(&parse(args).unwrap(), false).unwrap_err().to_string(), msg, "{args:?}");
        }
    }

    #[test]
    fn audit_flags() {
        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(["vayu", "start"].into_iter().chain(args.iter().copied()))?;
            let Cmd::Start(start) = cli.cmd else { unreachable!() };
            Ok::<_, clap::Error>(start)
        };
        let off = parse(&[]).unwrap();
        assert!(!off.audit_topic && off.audit_log.is_none());
        let file = parse(&["--audit-log", "events.jsonl"]).unwrap();
        assert_eq!(file.audit_log.unwrap(), std::path::Path::new("events.jsonl"));
        assert!(parse(&["--audit-topic"]).unwrap().audit_topic);
        assert!(parse(&["--audit-log", "events", "--audit-topic"]).is_err());
        assert!(parse(&["--audit-log"]).is_err());
    }

    #[test]
    fn version_names_the_edition() {
        let v = Cli::command().display_name(format!("VayuMQ {}", ext::edition())).render_version();
        assert_eq!(v, format!("VayuMQ Community {}\n", env!("CARGO_PKG_VERSION")));
    }

    #[test]
    fn data_marked_for_an_extension_is_refused() {
        let dir = std::env::temp_dir().join(format!("vayu-needs-ext-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        assert!(needs_extension(&dir).is_ok());
        std::fs::write(dir.join(ext::NEEDS_EXTENSION), "Enterprise\n").unwrap();
        let e = needs_extension(&dir).unwrap_err().to_string();
        assert!(e.contains("only VayuMQ Enterprise can read"), "{e}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cdc_refused() {
        for args in [&["vayu", "cdc"][..], &["vayu", "cdc", "add", "shop", "postgres://db/app", "--tables", "t"]] {
            assert!(matches!(Cli::try_parse_from(args).unwrap().cmd, Cmd::Cdc { .. }), "{args:?}");
        }
    }

    #[test]
    fn console_refused() {
        for args in [&["vayu", "console"][..], &["vayu", "console", "-b", "local=localhost:9092", "--allow-writes"]] {
            assert!(matches!(Cli::try_parse_from(args).unwrap().cmd, Cmd::Console { .. }), "{args:?}");
        }
    }

    #[test]
    fn start_refuses_mcp_flags() {
        let start = |args: &[&str]| {
            let cli = Cli::try_parse_from(["vayu", "start"].into_iter().chain(args.iter().copied())).unwrap();
            let Cmd::Start(start) = cli.cmd else { unreachable!() };
            refuse_removed(&start, false)
        };
        assert!(start(&["--listen", "127.0.0.1:9092"]).is_ok());
        let Cmd::Start(plain) = Cli::try_parse_from(["vayu", "start"]).unwrap().cmd else { unreachable!() };
        assert!(refuse_removed(&plain, true).unwrap_err().to_string().contains("vayu mcp --http"));
        for args in [
            &["--mcp"][..],
            &["--mcp", "127.0.0.1:9093", "--listen", "127.0.0.1:9092"],
            &["--mcp", "--mcp-allow-writes"],
            &["--mcp-audit-log", "mcp.jsonl"],
        ] {
            let e = start(args).unwrap_err().to_string();
            assert_eq!(e, "MCP now runs separately: vayu mcp --http 127.0.0.1:9090 --bootstrap HOST:9092", "{args:?}");
        }
    }
}
