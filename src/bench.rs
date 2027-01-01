// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

//! `vayu bench`: producer (and optional consumer) load generator for any
//! Kafka-compatible broker.
//!
//! Semantics follow Kafka's ProducerPerformance (tools/ProducerPerformance.java) so
//! numbers are comparable with kafka-producer-perf-test: a record's latency runs
//! from the moment it is handed to the producer until its batch is acknowledged,
//! so it includes time spent waiting in the accumulator; batching follows the Java
//! producer defaults (batch.size 16 KiB, linger.ms 5, max.in.flight 5, buffer.memory
//! 32 MiB, sticky partitioner, one batch per partition per request). With
//! --throughput, latency is measured from each record's scheduled send time, not
//! when the generator got to it, which avoids coordinated omission (OpenMessaging
//! Benchmark's "publish delay" idea). End-to-end latency, like OMB and Kafka's
//! EndToEndLatency, compares the producer's wall clock stamp with the consumer's
//! clock, so it is only meaningful with producer and consumer on one host.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use bytes::{BufMut, Bytes, BytesMut};
use clap::Args;
use kafka_protocol::messages::*;
use tokio::sync::mpsc;

use crate::client::{self, Conn, check, topic_name};

#[derive(Args, Clone)]
pub struct Bench {
    /// Topic to write to; created with --partitions if missing
    #[arg(long, default_value = "vayu-bench")]
    topic: String,
    /// Partitions when the topic has to be created
    #[arg(long, default_value_t = 8)]
    partitions: i32,
    /// Concurrent producers, each with its own connection (like separate KafkaProducers)
    #[arg(long, default_value_t = 1)]
    producers: u32,
    /// Concurrent consumers (0 = produce only). Partitions are split between them
    /// and end-to-end latency is reported.
    #[arg(long, default_value_t = 0)]
    consumers: u32,
    /// Total records to send (all producers together)
    #[arg(long, default_value_t = 1_000_000, conflicts_with = "duration")]
    num_records: u64,
    /// Run for this many seconds instead of --num-records
    #[arg(long)]
    duration: Option<u64>,
    /// Exclude the first N seconds from the results
    #[arg(long, default_value_t = 0)]
    warmup: u64,
    /// Record value size in bytes
    #[arg(long, default_value_t = 1024)]
    record_size: usize,
    /// Target records/sec over all producers (-1 = as fast as possible)
    #[arg(long, default_value_t = -1, allow_negative_numbers = true)]
    throughput: i64,
    /// 0, 1, -1/all
    #[arg(long, default_value = "all", value_parser = crate::cli::parse_acks)]
    acks: i16,
    /// Codec for the batches (Kafka compression.type): none, gzip, snappy, lz4 or zstd.
    /// --batch-size still counts uncompressed bytes (Java fills to an estimated compressed size)
    #[arg(long, default_value = "none", value_parser = parse_codec)]
    compression: i16,
    /// Max bytes per partition batch (Kafka batch.size)
    #[arg(long, default_value_t = 16384)]
    batch_size: usize,
    /// Max wait for a batch to fill (Kafka linger.ms)
    #[arg(long, default_value_t = 5)]
    linger_ms: u64,
    /// Requests in flight per connection (Kafka max.in.flight.requests.per.connection)
    #[arg(long, default_value_t = 5)]
    max_in_flight: usize,
    /// Bytes a producer may hold unacknowledged before it stops generating (Kafka buffer.memory)
    #[arg(long, default_value_t = 32 << 20)]
    buffer_memory: usize,
    /// Progress report interval in ms
    #[arg(long, default_value_t = 5000)]
    reporting_interval: u64,
}

const MAX_REQUEST: usize = 1 << 20; // Kafka max.request.size

pub async fn run(bootstrap: &str, b: Bench) -> Result<()> {
    if b.consumers > 0 && b.record_size < 8 {
        bail!("--record-size must be at least 8 with --consumers (the send time is stored in the value)");
    }
    let leaders = ensure_topic(bootstrap, &b).await?;
    let parts: i32 = leaders.iter().map(|(_, ps)| ps.len() as i32).sum();
    // One connection per leader, like a Kafka client: at least one producer (and consumer) for
    // each broker that leads partitions of the topic.
    let mut b = b;
    b.producers = b.producers.max(leaders.len() as u32);
    if b.consumers > 0 {
        b.consumers = b.consumers.max(leaders.len() as u32);
    }
    let share = |i: u32, of: u32| -> (&str, Vec<i32>) {
        let g = leaders.len() as u32;
        let (addr, ps) = &leaders[(i % g) as usize];
        let (k, n) = (i / g, of / g + u32::from(i % g < of % g));
        (addr, ps.iter().enumerate().filter(|(j, _)| *j as u32 % n == k).map(|(_, p)| *p).collect())
    };
    eprintln!(
        "bench: {bootstrap} topic={} partitions={parts} producers={} consumers={} record-size={} acks={} batch-size={} linger-ms={} compression={} {}",
        b.topic,
        b.producers,
        b.consumers,
        b.record_size,
        b.acks,
        b.batch_size,
        b.linger_ms,
        CODECS[b.compression as usize],
        match b.duration {
            Some(d) => format!("duration={d}s"),
            None => format!("num-records={}", b.num_records),
        }
    );

    let shared = Arc::new(Shared {
        prod: Mutex::new(Stats::new()),
        cons: Mutex::new(Stats::new()),
        acked: AtomicU64::new(0),
        consumed: AtomicU64::new(0),
        producers_done: AtomicBool::new(false),
    });

    // Consumers first, positioned at the log end, so they see every benchmark record.
    let mut consumers = Vec::new();
    for c in 0..b.consumers {
        let (addr, mine) = share(c, b.consumers);
        if mine.is_empty() {
            continue;
        }
        let mut conn = Conn::connect(addr).await?;
        let offs = conn.list_offsets(&b.topic, &mine, -1).await?;
        consumers.push((conn, mine.into_iter().zip(offs).collect::<Vec<_>>()));
    }

    // One time base: Instant for latency, wall clock for the stamp end-to-end uses.
    let start = Instant::now();
    let wall0 = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as i64;
    let consumers: Vec<_> = consumers
        .into_iter()
        .map(|(conn, at)| tokio::spawn(consumer(conn, b.topic.clone(), at, start, wall0, shared.clone())))
        .collect();
    let measure_from = start + Duration::from_secs(b.warmup);
    for s in [&shared.prod, &shared.cons] {
        s.lock().unwrap().reset(measure_from);
    }
    let deadline = b.duration.map(|d| measure_from + Duration::from_secs(d));
    let reporter = tokio::spawn(report(shared.clone(), b.reporting_interval));
    let mut producers = Vec::new();
    for i in 0..b.producers as u64 {
        let quota = if b.duration.is_some() {
            u64::MAX
        } else {
            b.num_records / b.producers as u64 + u64::from(i < b.num_records % b.producers as u64)
        };
        let (addr, mine) = share(i as u32, b.producers);
        let conn = Conn::connect(addr).await?;
        producers.push(tokio::spawn(producer(
            conn,
            b.clone(),
            mine,
            i as i32,
            quota,
            (start, wall0),
            deadline,
            shared.clone(),
        )));
    }
    for p in producers {
        p.await??;
    }
    shared.producers_done.store(true, Relaxed);
    let produced = shared.acked.load(Relaxed);
    for c in consumers {
        c.await??;
    }
    reporter.abort();

    let p = shared.prod.lock().unwrap();
    println!("{} records sent, {:.1} records/sec ({:.2} MB/sec), {} errors", p.count, p.rate(), p.mb_rate(), p.errors);
    println!("Publish latency (ms): {}", p.hist.summary());
    if b.consumers > 0 {
        let c = shared.cons.lock().unwrap();
        println!("{} records consumed, {:.1} records/sec ({:.2} MB/sec)", c.count, c.rate(), c.mb_rate());
        println!("End-to-end latency (ms): {}", c.hist.summary());
        let got = shared.consumed.load(Relaxed);
        if got < produced {
            println!("WARNING: consumed {got} of {produced} acknowledged records");
        }
    }
    Ok(())
}

/// Returns the topic's partitions grouped by leader address, creating the topic if needed and
/// waiting until every partition's leader serves it.
async fn ensure_topic(bootstrap: &str, b: &Bench) -> Result<Vec<(String, Vec<i32>)>> {
    let mut c = Conn::connect(bootstrap).await?;
    let req = CreateTopicsRequest::default().with_timeout_ms(30_000).with_topics(vec![
        create_topics_request::CreatableTopic::default()
            .with_name(topic_name(&b.topic))
            .with_num_partitions(b.partitions)
            .with_replication_factor(-1),
    ]);
    let code = c.call(req).await?.topics.first().map_or(0, |t| t.error_code);
    if code != 36 {
        check(code, &format!("create topic {}", b.topic))?;
    }
    for _ in 0..100 {
        let md = c.metadata(Some(&[&b.topic])).await?;
        let t = &md.topics[0];
        if t.error_code == 0
            && !t.partitions.is_empty()
            && t.partitions.iter().all(|p| p.error_code == 0 && p.leader_id.0 >= 0)
        {
            let mut leaders: Vec<(String, Vec<i32>)> = Vec::new();
            for p in &t.partitions {
                let Some(br) = md.brokers.iter().find(|br| br.node_id == p.leader_id) else { continue };
                let addr = format!("{}:{}", br.host, br.port);
                match leaders.iter_mut().find(|(a, _)| *a == addr) {
                    Some((_, ps)) => ps.push(p.partition_index),
                    None => leaders.push((addr, vec![p.partition_index])),
                }
            }
            // Kafka lists a leader before it serves the partition; ListOffsets only
            // succeeds once it does.
            let mut served = leaders.iter().map(|(_, ps)| ps.len()).sum::<usize>() == t.partitions.len();
            for (addr, ps) in &leaders {
                if !served {
                    break;
                }
                served = match Conn::connect(addr).await {
                    Ok(mut l) => l.list_offsets(&b.topic, ps, -1).await.is_ok(),
                    Err(_) => false,
                };
            }
            if served {
                leaders.sort();
                return Ok(leaders);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("topic {} has no leader after 10s", b.topic)
}

struct Shared {
    prod: Mutex<Stats>,
    cons: Mutex<Stats>,
    acked: AtomicU64,
    consumed: AtomicU64,
    producers_done: AtomicBool,
}

struct Batch {
    partition: i32,
    created: Vec<Instant>,
    bytes: usize,
}

#[allow(clippy::too_many_arguments)]
async fn producer(
    conn: Conn,
    b: Bench,
    ids: Vec<i32>,
    id: i32,
    quota: u64,
    (start, wall0): (Instant, i64),
    deadline: Option<Instant>,
    shared: Arc<Shared>,
) -> Result<()> {
    let Conn { mut wr, mut rd } = conn;
    let rate = (b.throughput > 0).then(|| b.throughput as f64 / b.producers as f64);
    let linger = Duration::from_millis(b.linger_ms);
    let stamp = b.consumers > 0;
    let payload = random_payload(b.record_size, id as u64);
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<usize>();

    // Responses come back in order on the connection, so a reader task pairs each
    // with its request from this queue.
    let (fly_tx, mut fly_rx) = mpsc::unbounded_channel::<(Option<client::Pending>, Vec<Batch>)>();
    let reader_shared = shared.clone();
    let size = b.record_size;
    let reader = tokio::spawn(async move {
        while let Some((pending, batches)) = fly_rx.recv().await {
            let mut errors = Vec::new();
            if let Some(p) = pending {
                let resp = rd.recv::<ProduceRequest>(p).await?;
                for t in resp.responses {
                    errors.extend(
                        t.partition_responses.iter().filter(|r| r.error_code != 0).map(|r| (r.index, r.error_code)),
                    );
                }
            }
            let now = Instant::now();
            let freed = batches.iter().map(|x| x.bytes).sum();
            let mut s = reader_shared.prod.lock().unwrap();
            for batch in &batches {
                if let Some((_, code)) = errors.iter().find(|(p, _)| *p == batch.partition) {
                    s.errors += batch.created.len() as u64;
                    if s.errors == batch.created.len() as u64 {
                        eprintln!(
                            "first produce error: {:#}",
                            check(*code, &format!("partition {}", batch.partition)).unwrap_err()
                        );
                    }
                    continue;
                }
                reader_shared.acked.fetch_add(batch.created.len() as u64, Relaxed);
                for c in &batch.created {
                    s.record(*c, now, now - *c, size);
                }
            }
            drop(s);
            let _ = done_tx.send(freed);
        }
        anyhow::Ok(())
    });

    let n = ids.len();
    let mut open: Vec<Option<Batch>> = (0..n).map(|_| None).collect();
    let mut ready: Vec<VecDeque<Batch>> = (0..n).map(|_| VecDeque::new()).collect();
    let mut sticky = id as usize % n;
    let mut drain_at = 0;
    let (mut generated, mut outstanding, mut inflight) = (0u64, 0usize, 0usize);
    loop {
        let now = Instant::now();
        let generating = generated < quota && deadline.is_none_or(|d| now < d);
        if generating {
            let due = match rate {
                Some(r) => (((now - start).as_secs_f64() * r) as u64 + 1).saturating_sub(generated),
                None => u64::MAX,
            };
            let room = (b.buffer_memory.saturating_sub(outstanding) / b.record_size) as u64;
            for _ in 0..due.min(room).min(quota - generated) {
                let created = match rate {
                    Some(r) => start + Duration::from_secs_f64(generated as f64 / r),
                    None => now,
                };
                let batch =
                    open[sticky].get_or_insert_with(|| Batch { partition: ids[sticky], created: Vec::new(), bytes: 0 });
                batch.created.push(created);
                batch.bytes += b.record_size;
                outstanding += b.record_size;
                generated += 1;
                if batch.bytes + b.record_size > b.batch_size {
                    ready[sticky]
                        .push_back(open[sticky].take().expect("invariant: the record was just added to this batch"));
                    sticky = (sticky + 1) % n;
                }
            }
        }
        for p in 0..n {
            if open[p].as_ref().is_some_and(|x| !generating || now >= x.created[0] + linger) {
                ready[p].push_back(open[p].take().expect("invariant: is_some checked above"));
            }
        }
        while inflight < b.max_in_flight && ready.iter().any(|q| !q.is_empty()) {
            let batches = drain(&mut ready, &mut drain_at);
            let mut data = Vec::with_capacity(batches.len());
            for x in &batches {
                let recs = x.created.iter().map(|c| {
                    let value = if stamp {
                        let mut v = BytesMut::from(&payload[..]);
                        let wall = wall0 + c.duration_since(start).as_micros() as i64;
                        v[..8].copy_from_slice(&wall.to_be_bytes());
                        v.freeze()
                    } else {
                        payload.clone()
                    };
                    (None, Some(value))
                });
                let ts = (wall0 + x.created[0].duration_since(start).as_micros() as i64) / 1000;
                data.push((x.partition, compress_batch(client::encode_batch(recs, ts)?, b.compression)?));
            }
            let p = wr.send(client::produce_request(&b.topic, data, b.acks)).await?;
            inflight += 1;
            // acks=0 has no response: like the Java client, complete on send.
            if fly_tx.send(((b.acks != 0).then_some(p), batches)).is_err() {
                break;
            }
        }
        wr.flush().await?;
        if !generating && inflight == 0 && open.iter().all(Option::is_none) && ready.iter().all(VecDeque::is_empty) {
            break;
        }
        let mut wake =
            open.iter().flatten().map(|x| x.created[0] + linger).min().unwrap_or(now + Duration::from_secs(1));
        if generating {
            if let Some(r) = rate {
                wake = wake.min(start + Duration::from_secs_f64(generated as f64 / r));
            }
            if let Some(d) = deadline {
                wake = wake.min(d);
            }
        }
        tokio::select! {
            freed = done_rx.recv() => {
                let Some(mut freed) = freed else { break };
                inflight -= 1;
                while let Ok(f) = done_rx.try_recv() {
                    inflight -= 1;
                    freed += f;
                }
                outstanding -= freed;
            }
            _ = tokio::time::sleep_until(wake.into()) => {}
        }
    }
    drop(fly_tx);
    reader.await?
}

/// One request's batches, like the Java Sender's: at most one per partition, up to MAX_REQUEST,
/// starting at the partition where the previous request stopped (RecordAccumulator's drainIndex).
/// Starting at partition 0 every time starved the others whenever only a few batches fit in a
/// request (batch.size 256 KiB: four), so those partitions waited behind the queue.
fn drain(ready: &mut [VecDeque<Batch>], at: &mut usize) -> Vec<Batch> {
    let n = ready.len();
    let start = *at % n;
    let (mut batches, mut size) = (Vec::new(), 0);
    for i in 0..n {
        let p = (start + i) % n;
        *at = p;
        let Some(x) = ready[p].front() else { continue };
        if !batches.is_empty() && size + x.bytes > MAX_REQUEST {
            break;
        }
        size += x.bytes;
        batches.push(ready[p].pop_front().expect("invariant: front() was Some"));
    }
    batches
}

async fn consumer(
    mut conn: Conn,
    topic: String,
    mut at: Vec<(i32, i64)>,
    start: Instant,
    wall0: i64,
    shared: Arc<Shared>,
) -> Result<()> {
    let mut idle_since = None;
    loop {
        let fetched = conn.fetch(&topic, &at, 100).await?;
        let now_us = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as i64;
        let now = Instant::now();
        let mut got = 0;
        {
            let mut s = shared.cons.lock().unwrap();
            for client::Fetched { partition: p, records: recs, .. } in fetched {
                for r in recs {
                    let v = r.value.unwrap_or_default();
                    if v.len() >= 8 {
                        let sent_us = i64::from_be_bytes(v[..8].try_into().expect("invariant: len >= 8 checked"));
                        let lat = Duration::from_micros((now_us - sent_us).max(0) as u64);
                        let created = start + Duration::from_micros((sent_us - wall0).max(0) as u64);
                        s.record(created, now, lat, v.len());
                    }
                    if let Some(x) = at.iter_mut().find(|x| x.0 == p) {
                        x.1 = r.offset + 1;
                    }
                    got += 1;
                }
            }
        }
        shared.consumed.fetch_add(got, Relaxed);
        if shared.producers_done.load(Relaxed) {
            if shared.consumed.load(Relaxed) >= shared.acked.load(Relaxed) {
                return Ok(());
            }
            // Limit: fixed 10s drain timeout, make it a flag if slow brokers need more
            let since = *idle_since.get_or_insert(now);
            if got > 0 {
                idle_since = Some(now);
            } else if now - since > Duration::from_secs(10) {
                return Ok(());
            }
        }
    }
}

async fn report(shared: Arc<Shared>, every_ms: u64) {
    let mut tick = tokio::time::interval(Duration::from_millis(every_ms));
    tick.tick().await;
    loop {
        tick.tick().await;
        let mut s = shared.prod.lock().unwrap();
        let w = std::mem::replace(&mut s.window, Window::new());
        drop(s);
        let secs = w.start.elapsed().as_secs_f64();
        if w.count > 0 {
            eprintln!(
                "{} records sent, {:.1} records/sec ({:.2} MB/sec), {:.1} ms avg latency, {:.1} ms max latency.",
                w.count,
                w.count as f64 / secs,
                w.bytes as f64 / secs / (1024.0 * 1024.0),
                w.sum_us as f64 / w.count as f64 / 1000.0,
                w.max_us as f64 / 1000.0
            );
        }
    }
}

/// By Kafka codec id.
const CODECS: [&str; 5] = ["none", "gzip", "snappy", "lz4", "zstd"];

fn parse_codec(s: &str) -> Result<i16, String> {
    CODECS
        .iter()
        .position(|c| *c == s)
        .map(|i| i as i16)
        .ok_or_else(|| format!("compression must be one of {CODECS:?}"))
}

/// An uncompressed batch with its records compressed by `codec` (as the Java producer writes it):
/// new records section, length, attributes and CRC.
fn compress_batch(batch: Bytes, codec: i16) -> Result<Bytes> {
    if codec == 0 {
        return Ok(batch);
    }
    Ok(crate::data::recompress(&batch, codec, None)?.into())
}

/// Uppercase letters, as kafka-producer-perf-test generates.
fn random_payload(size: usize, seed: u64) -> Bytes {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut v = BytesMut::with_capacity(size);
    for _ in 0..size {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.put_u8(b'A' + (x % 26) as u8);
    }
    v.freeze()
}

struct Window {
    start: Instant,
    count: u64,
    bytes: u64,
    sum_us: u64,
    max_us: u64,
}

impl Window {
    fn new() -> Window {
        Window { start: Instant::now(), count: 0, bytes: 0, sum_us: 0, max_us: 0 }
    }
}

struct Stats {
    /// Records created before this are warmup and not counted.
    from: Instant,
    last: Instant,
    count: u64,
    bytes: u64,
    errors: u64,
    hist: Hist,
    window: Window,
}

impl Stats {
    fn new() -> Stats {
        let now = Instant::now();
        Stats { from: now, last: now, count: 0, bytes: 0, errors: 0, hist: Hist::new(), window: Window::new() }
    }

    fn reset(&mut self, from: Instant) {
        *self = Stats::new();
        self.from = from;
    }

    fn record(&mut self, created: Instant, done: Instant, lat: Duration, bytes: usize) {
        let us = lat.as_micros() as u64;
        self.window.count += 1;
        self.window.bytes += bytes as u64;
        self.window.sum_us += us;
        self.window.max_us = self.window.max_us.max(us);
        if created < self.from {
            return;
        }
        self.count += 1;
        self.bytes += bytes as u64;
        self.last = self.last.max(done);
        self.hist.record(us);
    }

    fn rate(&self) -> f64 {
        self.count as f64 / self.last.saturating_duration_since(self.from).as_secs_f64().max(1e-9)
    }

    fn mb_rate(&self) -> f64 {
        self.rate() * (self.bytes as f64 / self.count.max(1) as f64) / (1024.0 * 1024.0)
    }
}

/// Log-linear latency histogram in microseconds: exact below 1024us, then 512
/// sub-buckets per power of two (~0.2% error), like HdrHistogram with 3 digits.
struct Hist {
    counts: Vec<u64>,
    n: u64,
    sum: u64,
    max: u64,
}

impl Hist {
    fn new() -> Hist {
        Hist { counts: vec![0; 64 * 512], n: 0, sum: 0, max: 0 }
    }

    fn index(v: u64) -> usize {
        if v < 1024 {
            return v as usize;
        }
        let shift = 63 - v.leading_zeros() - 9;
        ((shift as usize) << 9) + (v >> shift) as usize
    }

    fn value(i: usize) -> u64 {
        if i < 1024 {
            return i as u64;
        }
        let shift = (i >> 9) - 1;
        ((i - (shift << 9)) as u64) << shift
    }

    fn record(&mut self, us: u64) {
        self.counts[Self::index(us)] += 1;
        self.n += 1;
        self.sum += us;
        self.max = self.max.max(us);
    }

    fn percentile(&self, p: f64) -> u64 {
        let rank = ((p / 100.0 * self.n as f64).ceil() as u64).max(1);
        let mut seen = 0;
        for (i, c) in self.counts.iter().enumerate() {
            seen += c;
            if seen >= rank {
                return Self::value(i).min(self.max);
            }
        }
        self.max
    }

    fn summary(&self) -> String {
        let ms = |us: u64| us as f64 / 1000.0;
        format!(
            "avg {:.2}  p50 {:.2}  p95 {:.2}  p99 {:.2}  p99.9 {:.2}  max {:.2}",
            self.sum as f64 / self.n.max(1) as f64 / 1000.0,
            ms(self.percentile(50.0)),
            ms(self.percentile(95.0)),
            ms(self.percentile(99.0)),
            ms(self.percentile(99.9)),
            ms(self.max)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compressed_batches_decode_to_the_same_records() {
        let values: Vec<Bytes> = (0..20).map(|i| random_payload(1024, i)).collect();
        let plain = client::encode_batch(values.iter().map(|v| (None, Some(v.clone()))), 1_700_000_000_000).unwrap();
        for codec in 1..5 {
            let b = compress_batch(plain.clone(), codec).unwrap();
            assert_eq!(i16::from_be_bytes([b[21], b[22]]) & 7, codec);
            assert_eq!(crc32c::crc32c(&b[21..]), u32::from_be_bytes(b[17..21].try_into().unwrap()));
            let got: Vec<_> = client::decode(b).unwrap().into_iter().map(|r| r.value.unwrap()).collect();
            assert_eq!(got, values, "{}", CODECS[codec as usize]);
        }
    }

    #[test]
    fn requests_drain_every_partition_in_turn() {
        // Three 300 KB batches fit in a 1 MiB request: partitions go 0-2, 3-5, 6,7,0, ...
        let mut ready: Vec<VecDeque<Batch>> = (0..8)
            .map(|p| (0..3).map(|_| Batch { partition: p, created: vec![Instant::now()], bytes: 300_000 }).collect())
            .collect();
        let mut at = 0;
        let mut order = vec![];
        while ready.iter().any(|q| !q.is_empty()) {
            order.push(drain(&mut ready, &mut at).iter().map(|x| x.partition).collect::<Vec<_>>());
        }
        assert_eq!(&order[..3], [vec![0, 1, 2], vec![3, 4, 5], vec![6, 7, 0]]);
        assert_eq!(order.len(), 8, "{order:?}");
        // Small batches: one per partition per request, all of them.
        let mut ready: Vec<VecDeque<Batch>> =
            (0..8).map(|p| VecDeque::from([Batch { partition: p, created: vec![], bytes: 16_384 }])).collect();
        assert_eq!(drain(&mut ready, &mut at).len(), 8);
    }

    #[test]
    fn histogram_buckets_and_percentiles() {
        for v in [0, 1, 1023, 1024, 1025, 2047, 2048, 123_456, 10_000_000_000] {
            let back = Hist::value(Hist::index(v));
            assert!(back <= v && v - back <= v / 512, "{v} -> {back}");
        }
        let mut h = Hist::new();
        for us in 1..=10_000 {
            h.record(us);
        }
        let p99 = h.percentile(99.0);
        assert!((9_880..=9_900).contains(&p99), "{p99}");
        assert_eq!(h.percentile(100.0), 10_000);
        assert_eq!(h.percentile(50.0), 5_000);
    }
}
