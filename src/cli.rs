// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! `vayu topic|produce|consume`: the everyday client commands. Flag names follow
//! Kafka's kafka-topics / kafka-console-producer / kafka-console-consumer where
//! they map, so existing Kafka users already know them.

use std::io::{self, Write};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::{Args, Subcommand};
use kafka_protocol::messages::*;

use crate::client::{self, Conn, check};

#[derive(Subcommand)]
pub enum Topic {
    /// Create a topic
    Create {
        topic: String,
        /// Partition count (default: the broker's default)
        #[arg(short, long)]
        partitions: Option<i32>,
        /// Replication factor (default: the broker's default)
        #[arg(long)]
        replication_factor: Option<i16>,
        /// Succeed if the topic already exists
        #[arg(long)]
        if_not_exists: bool,
        /// Topic config override, repeatable (kafka-topics --config), e.g. --config retention.ms=3600000
        #[arg(long = "config", value_name = "KEY=VALUE", value_parser = parse_config)]
        configs: Vec<(String, String)>,
    },
    /// List topics
    List,
    /// Show partitions, leaders and configs of a topic
    Describe { topic: String },
    /// Delete a topic
    Delete { topic: String },
}

#[derive(Args)]
pub struct Produce {
    pub topic: String,
    /// Write every record to this partition (default: by key hash, like Kafka's partitioner)
    #[arg(short, long)]
    partition: Option<i32>,
    /// Parse each line as KEY<sep>VALUE (Kafka: parse.key=true)
    #[arg(long)]
    parse_key: bool,
    /// Separator between key and value when --parse-key is set
    #[arg(long, default_value = "\t")]
    key_separator: String,
    /// 0 = no ack, 1 = leader, -1/all = all in-sync replicas
    #[arg(long, default_value = "-1", value_parser = parse_acks)]
    acks: i16,
    /// Deliver each record to TOPIC this long from now (e.g. 1500ms, 30s, 5m, 2h, 1d), via vayu.schedule
    #[arg(long, value_parser = parse_duration_ms, conflicts_with = "deliver_at")]
    deliver_after: Option<i64>,
    /// Deliver each record to TOPIC at this time: epoch ms or ISO-8601 (2026-01-31T09:30:00Z)
    #[arg(long)]
    deliver_at: Option<String>,
}

/// `1500ms`, `30s`, `5m`, `2h`, `1d`, or bare milliseconds.
pub fn parse_duration_ms(s: &str) -> Result<i64, String> {
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (n, unit) = s.split_at(split);
    let n: i64 = n.parse().map_err(|_| format!("bad duration {s:?}"))?;
    let mul = match unit {
        "" | "ms" => 1,
        "s" => 1000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return Err(format!("bad duration unit in {s:?} (use ms, s, m, h or d)")),
    };
    n.checked_mul(mul).ok_or_else(|| format!("duration {s:?} too large"))
}

#[derive(Args)]
pub struct Consume {
    pub topic: String,
    /// Start at the earliest offset (default: only new records)
    #[arg(long)]
    from_beginning: bool,
    /// Read only this partition (default: all)
    #[arg(short, long)]
    partition: Option<i32>,
    /// Start at this offset (needs --partition)
    #[arg(long, requires = "partition")]
    offset: Option<i64>,
    /// Exit after this many records
    #[arg(long)]
    max_messages: Option<u64>,
    /// Exit if no record arrives for this long
    #[arg(long)]
    timeout_ms: Option<u64>,
    /// Print KEY<tab>VALUE
    #[arg(long)]
    print_key: bool,
    /// Print partition and offset before each record
    #[arg(long)]
    print_offset: bool,
}

/// `KEY=VALUE` for --config.
fn parse_config(s: &str) -> Result<(String, String), String> {
    match s.split_once('=') {
        Some((k, v)) if !k.trim().is_empty() => Ok((k.trim().to_string(), v.to_string())),
        _ => Err(format!("expected KEY=VALUE, got {s:?}")),
    }
}

pub fn parse_acks(s: &str) -> Result<i16, String> {
    match s {
        "all" | "-1" => Ok(-1),
        "0" => Ok(0),
        "1" => Ok(1),
        _ => Err("acks must be 0, 1, -1 or all".into()),
    }
}

pub async fn topic(bootstrap: &str, cmd: Topic) -> Result<()> {
    let mut c = Conn::connect(bootstrap).await?;
    match cmd {
        Topic::Create { topic, partitions, replication_factor, if_not_exists, configs } => {
            let (code, msg) =
                c.create_topic(&topic, partitions.unwrap_or(-1), replication_factor.unwrap_or(-1), &configs).await?;
            if code == 36 && if_not_exists {
                return Ok(());
            }
            // The broker's message with the error name and code kept (scripts and error_code() use them).
            check(code, &format!("create topic {topic}{}", msg.map(|m| format!(": {m}")).unwrap_or_default()))?;
            println!("Created topic {topic}.");
        }
        Topic::List => {
            let mut names: Vec<String> =
                c.metadata(None).await?.topics.into_iter().filter_map(|t| t.name.map(|n| n.0.to_string())).collect();
            names.sort();
            for n in names {
                println!("{n}");
            }
        }
        Topic::Describe { topic } => {
            let md = c.metadata(Some(&[&topic])).await?;
            let t = &md.topics[0];
            check(t.error_code, &format!("topic {topic}"))?;
            let rf = t.partitions.first().map_or(0, |p| p.replica_nodes.len());
            let configs = match c.topic_configs(&topic).await {
                Ok(Some(cs)) => cs.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(","),
                Ok(None) => "(DescribeConfigs not supported by this broker)".into(),
                Err(e) => format!("({e})"),
            };
            println!(
                "Topic: {topic}\tTopicId: {}\tPartitionCount: {}\tReplicationFactor: {rf}\tConfigs: {configs}",
                t.topic_id,
                t.partitions.len()
            );
            let ids = |v: &[BrokerId]| v.iter().map(|b| b.0.to_string()).collect::<Vec<_>>().join(",");
            let mut parts: Vec<_> = t.partitions.iter().collect();
            parts.sort_by_key(|p| p.partition_index);
            for p in parts {
                println!(
                    "\tTopic: {topic}\tPartition: {}\tLeader: {}\tReplicas: {}\tIsr: {}",
                    p.partition_index,
                    p.leader_id.0,
                    ids(&p.replica_nodes),
                    ids(&p.isr_nodes)
                );
            }
        }
        Topic::Delete { topic } => {
            c.delete_topic(&topic).await?;
            println!("Deleted topic {topic}.");
        }
    }
    Ok(())
}

/// Lines from stdin, one record each. Lines that are already buffered go out
/// together in one batch per partition; an interactive line goes out at once.
/// Connections to partition leaders: the bootstrap connection on a single node, one per leader
/// in a cluster (a Kafka client's metadata cache). `refresh` re-reads it after a failure.
pub(crate) struct Leaders {
    boot: Conn,
    topic: String,
    /// The bootstrap address, then every broker seen in metadata: where `refresh` looks.
    known: Vec<String>,
    /// partition -> leader address; empty on a single node.
    leader: std::collections::HashMap<i32, String>,
    conns: std::collections::HashMap<String, Conn>,
}

/// How long a produce or fetch keeps retrying a leader change (a Kafka client's
/// delivery.timeout.ms is 2 minutes; a VayuMQ failover takes seconds).
const RETRY_FOR: Duration = Duration::from_secs(30);
const BACKOFF: Duration = Duration::from_millis(250);

/// Errors a broker returns before it appends anything: the partition is unknown, has no leader
/// or another leader epoch. Not NOT_LEADER_OR_FOLLOWER: it also ends a write that leadership
/// moved under while it waited for replicas, and that record can survive on the new leader.
fn not_applied(code: i16) -> bool {
    matches!(code, 3 | 5 | 74 | 75)
}

/// Errors worth retrying when a repeat is harmless (reads, idempotent writes): the leader
/// changed or the write timed out, or the connection broke mid-request (no broker code).
fn retriable(e: &anyhow::Error) -> bool {
    client::error_code(e).is_none_or(|c| not_applied(c) || matches!(c, 6 | 7 | 19 | 20))
}

impl Leaders {
    pub(crate) async fn new(boot: Conn, bootstrap: &str, topic: &str) -> Result<Leaders> {
        let mut l = Leaders {
            boot,
            topic: topic.to_string(),
            known: vec![bootstrap.to_string()],
            leader: Default::default(),
            conns: Default::default(),
        };
        let md = l.boot.metadata(Some(&[topic])).await?;
        l.learn(md);
        Ok(l)
    }

    fn learn(&mut self, md: MetadataResponse) {
        self.leader.clear();
        if md.brokers.len() > 1 {
            let addr: std::collections::HashMap<i32, String> =
                md.brokers.iter().map(|b| (b.node_id.0, format!("{}:{}", b.host, b.port))).collect();
            for p in md.topics.iter().flat_map(|t| &t.partitions) {
                if let Some(a) = addr.get(&p.leader_id.0) {
                    self.leader.insert(p.partition_index, a.clone());
                }
            }
            for a in addr.into_values() {
                if !self.known.contains(&a) {
                    self.known.push(a);
                }
            }
        }
    }

    /// After a failure: drop the leader connections and read the metadata again, from the
    /// bootstrap connection or else from any broker that answers.
    async fn refresh(&mut self) -> Result<()> {
        self.conns.clear();
        let topic = self.topic.clone();
        if let Ok(md) = self.boot.metadata(Some(&[&topic])).await {
            self.learn(md);
            return Ok(());
        }
        for addr in self.known.clone() {
            let Ok(mut c) = Conn::connect(&addr).await else { continue };
            if let Ok(md) = c.metadata(Some(&[&topic])).await {
                self.boot = c;
                self.learn(md);
                return Ok(());
            }
        }
        bail!("no broker answered ({})", self.known.join(", "))
    }

    /// Waits, then refreshes; Err when `since` is more than RETRY_FOR ago.
    async fn back_off(&mut self, since: Instant, e: anyhow::Error) -> Result<()> {
        if since.elapsed() > RETRY_FOR {
            return Err(e.context(format!("still failing after {} s of retries", RETRY_FOR.as_secs())));
        }
        tokio::time::sleep(BACKOFF).await;
        if let Err(r) = self.refresh().await {
            tracing::debug!("refreshing metadata: {r:#}");
        }
        Ok(())
    }

    /// Produce one batch to partition `p`, retrying leader changes. An idempotent batch
    /// (`idempotent`) is retried after any retriable error: the leader drops a repeat. Otherwise
    /// only after errors that prove nothing was written, so a retry can't duplicate records.
    async fn produce(&mut self, topic: &str, p: i32, batch: Bytes, acks: i16, idempotent: bool) -> Result<()> {
        let since = Instant::now();
        loop {
            // `sent`: the request went out (a connect failure sent nothing).
            let (e, sent) = match self.conn(p).await {
                Err(e) => (e, false),
                Ok(c) => match c.produce(topic, p, batch.clone(), acks).await {
                    Ok(_) => return Ok(()),
                    Err(e) => (e, true),
                },
            };
            let safe = !sent || client::error_code(&e).is_some_and(not_applied) || (idempotent && retriable(&e));
            if !safe || acks == 0 {
                return Err(e);
            }
            self.back_off(since, e).await?;
        }
    }

    /// The `ts` offset (-2 earliest, -1 latest) of partition `p`, retrying leader changes.
    async fn list_offset(&mut self, topic: &str, p: i32, ts: i64) -> Result<i64> {
        let since = Instant::now();
        loop {
            let r = match self.conn(p).await {
                Ok(c) => c.list_offsets(topic, &[p], ts).await,
                Err(e) => Err(e),
            };
            match r {
                Ok(o) => return Ok(o[0]),
                Err(e) if retriable(&e) => self.back_off(since, e).await?,
                Err(e) => return Err(e),
            }
        }
    }

    pub(crate) async fn conn(&mut self, p: i32) -> Result<&mut Conn> {
        let Some(addr) = self.leader.get(&p) else { return Ok(&mut self.boot) };
        if !self.conns.contains_key(addr) {
            self.conns.insert(addr.clone(), Conn::connect(addr).await?);
        }
        Ok(self.conns.get_mut(addr).expect("invariant: inserted above"))
    }

    /// Partitions grouped by the connection that serves them.
    fn by_leader(&self, parts: &[(i32, i64)]) -> Vec<Vec<(i32, i64)>> {
        let mut groups: std::collections::BTreeMap<Option<&String>, Vec<(i32, i64)>> = Default::default();
        for &(p, o) in parts {
            groups.entry(self.leader.get(&p)).or_default().push((p, o));
        }
        groups.into_values().collect()
    }
}

pub async fn produce(bootstrap: &str, a: Produce) -> Result<()> {
    let mut c = Conn::connect(bootstrap).await?;
    let mut n = c.partitions(&a.topic, true).await?;
    // Scheduled: the records go to vayu.schedule, headed for the topic given.
    let headers = match (a.deliver_after, &a.deliver_at) {
        (Some(ms), _) => vec![(crate::schedule::H_TARGET, a.topic.clone()), (crate::schedule::H_AFTER, ms.to_string())],
        (_, Some(at)) => vec![(crate::schedule::H_TARGET, a.topic.clone()), (crate::schedule::H_AT, at.clone())],
        _ => vec![],
    };
    let dest = if headers.is_empty() { a.topic.clone() } else { crate::schedule::TOPIC.to_string() };
    if !headers.is_empty() {
        n = c.partitions(&dest, false).await?;
    }
    let mut route = Leaders::new(c, bootstrap, &dest).await?;
    // Idempotent with acks=all, as Kafka's console producer (enable.idempotence): retries after
    // a leader change can't duplicate. Without IDEMPOTENT_WRITE, plain batches.
    let producer = match a.acks {
        -1 => match route.boot.init_producer_id().await {
            Ok(id) => Some(id),
            Err(e) => {
                eprintln!("warning: not idempotent ({e:#}); a send that may have been written is not retried");
                None
            }
        },
        _ => None,
    };
    let mut seq = vec![0i32; n as usize];
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(10_000);
    std::thread::spawn(move || {
        for line in std::io::stdin().lines() {
            let Ok(line) = line else { break };
            if tx.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let mut round_robin = 0;
    while let Some(first) = rx.recv().await {
        // Stay well under the default max.message.bytes (1 MiB) per round; one bigger line
        // still goes alone and gets the broker's MESSAGE_TOO_LARGE, like kafka-console-producer.
        let mut bytes = first.len();
        let mut lines = vec![first];
        while lines.len() < 10_000 && bytes < 512 * 1024 {
            match rx.try_recv() {
                Ok(l) => {
                    bytes += l.len();
                    lines.push(l)
                }
                Err(_) => break,
            }
        }
        let mut by_part: Vec<Vec<(Option<Bytes>, Option<Bytes>)>> = vec![Vec::new(); n as usize];
        for line in lines {
            let (key, value) = match line.split_once(a.key_separator.as_str()) {
                Some((k, v)) if a.parse_key => (Some(Bytes::from(k.to_string())), v.to_string()),
                _ if a.parse_key => bail!("no key separator {:?} in line: {line}", a.key_separator),
                _ => (None, line),
            };
            let p = match (a.partition, &key) {
                (Some(p), _) => p,
                (None, Some(k)) => (murmur2(k) & 0x7fff_ffff) % n,
                (None, None) => round_robin,
            };
            if p < 0 || p >= n {
                bail!("partition {p} does not exist ({dest} has {n})");
            }
            by_part[p as usize].push((key, Some(Bytes::from(value))));
        }
        round_robin = (round_robin + 1) % n;
        for (p, recs) in by_part.into_iter().enumerate() {
            if !recs.is_empty() {
                let count = recs.len() as i32;
                let id = producer.map(|(pid, epoch)| (pid, epoch, seq[p]));
                let batch = client::encode_batch_headers(recs, client::now_ms(), &headers, id)?;
                route.produce(&dest, p as i32, batch, a.acks, id.is_some()).await?;
                seq[p] = seq[p].wrapping_add(count) & i32::MAX;
            }
        }
    }
    Ok(())
}

/// Flushes what is left and prints the summary; a reader that closed the pipe is not an error.
fn finish(out: &mut impl Write, seen: u64) -> Result<()> {
    match out.flush() {
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => return Ok(()),
        r => r.context("flush stdout")?,
    }
    eprintln!("Processed a total of {seen} messages");
    Ok(())
}

pub async fn consume(bootstrap: &str, a: Consume) -> Result<()> {
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    tokio::spawn(async move {
        interrupt.recv().await;
        // The main thread can be blocked writing to a full pipe. Exit from a runtime
        // worker so an interrupt needs neither a stdout flush nor runtime shutdown.
        std::process::exit(128 + libc::SIGINT);
    });

    let mut c = Conn::connect(bootstrap).await?;
    let n = c.partitions(&a.topic, false).await?;
    let parts: Vec<i32> = match a.partition {
        Some(p) if p < 0 || p >= n => bail!("partition {p} does not exist ({} has {n})", a.topic),
        Some(p) => vec![p],
        None => (0..n).collect(),
    };
    let mut route = Leaders::new(c, bootstrap, &a.topic).await?;
    let mut offsets = vec![];
    for &p in &parts {
        offsets.push(match a.offset {
            Some(o) => o,
            None => route.list_offset(&a.topic, p, if a.from_beginning { -2 } else { -1 }).await?,
        });
    }
    let mut failing: Option<Instant> = None;
    let mut at: Vec<(i32, i64)> = parts.into_iter().zip(offsets).collect();
    let (mut seen, mut last) = (0u64, Instant::now());
    let mut out = io::stdout().lock();
    loop {
        let mut got = vec![];
        for group in route.by_leader(&at) {
            let wait = if route.leader.is_empty() { 500 } else { 100 };
            let r = match route.conn(group[0].0).await {
                Ok(c) => c.fetch(&a.topic, &group, wait).await,
                Err(e) => Err(e),
            };
            match r {
                Ok(recs) => {
                    got.extend(recs);
                    failing = None;
                }
                // A leader change: refresh and fetch again (the positions in `at` are kept).
                Err(e) if retriable(&e) => {
                    route.back_off(*failing.get_or_insert_with(Instant::now), e).await?;
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        for client::Fetched { partition: p, records: recs, .. } in got {
            for r in recs {
                let written = (|| -> io::Result<()> {
                    if a.print_offset {
                        write!(out, "{p}\t{}\t", r.offset)?;
                    }
                    if a.print_key {
                        write!(out, "{}\t", r.key.as_deref().map_or("null".into(), String::from_utf8_lossy))?;
                    }
                    out.write_all(r.value.as_deref().unwrap_or(b"null"))?;
                    out.write_all(b"\n")
                })();
                // Like Kafka's ConsoleConsumer.checkErr, stop when the output closes.
                // Rust ignores SIGPIPE, so a closed pipe is reported as BrokenPipe.
                if let Err(e) = written {
                    if e.kind() == io::ErrorKind::BrokenPipe {
                        return Ok(());
                    }
                    return Err(e)
                        .with_context(|| format!("write stdout for {} partition {p} offset {}", a.topic, r.offset));
                }
                if let Some(x) = at.iter_mut().find(|x| x.0 == p) {
                    x.1 = r.offset + 1; // a partition we didn't ask for is ignored, not a panic
                }
                seen += 1;
                last = Instant::now();
                if a.max_messages.is_some_and(|m| seen >= m) {
                    return finish(&mut out, seen);
                }
            }
        }
        // One flush per poll, not per record.
        match out.flush() {
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => return Ok(()),
            r => r.with_context(|| format!("flush stdout for {}", a.topic))?,
        }
        if a.timeout_ms.is_some_and(|t| last.elapsed() >= Duration::from_millis(t)) {
            eprintln!("Processed a total of {seen} messages");
            return Ok(());
        }
    }
}

/// Kafka's murmur2 (clients/.../common/utils/Utils.java), so keyed records land in
/// the same partition as with Kafka's default partitioner.
pub fn murmur2(data: &[u8]) -> i32 {
    const M: u32 = 0x5bd1_e995;
    let mut h: u32 = 0x9747_b28c ^ data.len() as u32;
    let (chunks, rest) = data.as_chunks::<4>();
    for c in chunks {
        let mut k = u32::from_le_bytes(*c).wrapping_mul(M);
        k ^= k >> 24;
        h = h.wrapping_mul(M) ^ k.wrapping_mul(M);
    }
    if !rest.is_empty() {
        for (i, b) in rest.iter().enumerate() {
            h ^= (*b as u32) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    (h ^ (h >> 15)) as i32
}

#[cfg(test)]
mod tests {
    #[test]
    fn murmur2_matches_kafka() {
        // Vectors from Kafka's UtilsTest.testMurmur2.
        for (k, h) in [
            ("21", -973932308),
            ("foobar", -790332482),
            ("a-little-bit-long-string", -985981536),
            ("a-little-bit-longer-string", -1486304829),
            ("lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
            ("abc", 479470107),
        ] {
            assert_eq!(super::murmur2(k.as_bytes()), h, "{k}");
        }
    }
}
