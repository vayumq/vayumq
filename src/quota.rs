// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Client quotas (KIP-13, KIP-55; Kafka's ClientQuotaControlManager, ClientQuotasImage and
//! ClientQuotaManager): `producer_byte_rate` and `consumer_byte_rate` per user, client id or both,
//! each with defaults. AlterClientQuotas changes them (through Raft in a cluster, like ACLs),
//! DescribeClientQuotas lists them, and Produce/Fetch are throttled: the response carries
//! `throttle_time_ms` and the connection reads nothing more until it has passed (KIP-219). A fetch
//! is capped at one second of its quota and still delivered when it puts the client over; the
//! throttle that follows keeps the rate (Kafka answers a fetch that is over quota empty, which
//! needs its larger window to avoid starving).
//!
//! Connection quotas (ConnectionQuotas in SocketServer.scala, KIP-402, KIP-612): `--max-connections`
//! (max.connections), `--max-connections-per-ip` and its overrides (max.connections.per.ip,
//! max.connections.per.ip.overrides), and `connection_creation_rate` per IP or for the default IP,
//! set with AlterClientQuotas. A connection over a count limit is closed at once; one over its IP's
//! creation rate is held, unread, for its throttle time and then closed, as Kafka's Acceptor does.
//! The accept loop never waits: Kafka's acceptor blocks while the broker is at max.connections,
//! VayuMQ closes the new connection instead.
//!
//! `request_percentage` (KIP-124, ClientRequestQuotaManager): Kafka charges the time a request
//! handler thread spends on a request (Request.requestThreadTimeNanos), as a percentage of one
//! thread. VayuMQ has no handler threads: it charges the time tokio spends polling the request's
//! futures (decode, authorization, the handler) until the response is built ([`Busy`]). Waits
//! (replication acks, long polls, Raft) are not polled time, as purgatory time is not thread time
//! in Kafka. Encoding and sending the response are not counted (Kafka records its network thread
//! time without throttling). The throttle is capped at the one-second quota window, as Kafka's.
// Limits: no broker-wide
// max.connection.creation.rate; rates are token buckets holding one second of quota, not Kafka's
// 11 one-second samples (the same long-run rate, smaller bursts); quotas are per broker, as in
// Kafka. IP quota entities must be addresses (Kafka also resolves host names).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use kafka_protocol::messages::alter_client_quotas_response::{EntityData, EntryData as AlterClientQuotasEntryResponse};
use kafka_protocol::messages::describe_client_quotas_response::{EntityData as DescEntity, EntryData, ValueData};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use serde::{Deserialize, Serialize};

pub const PRODUCER_BYTE_RATE: &str = "producer_byte_rate";
pub const CONSUMER_BYTE_RATE: &str = "consumer_byte_rate";
pub const CONNECTION_CREATION_RATE: &str = "connection_creation_rate";
pub const REQUEST_PERCENTAGE: &str = "request_percentage";
pub const CONTROLLER_MUTATION_RATE: &str = "controller_mutation_rate";
/// Quota keys added in 0.7: a cluster takes them only from metadata level 9 (`Cmd::level`), so
/// a quota is never set that a 0.6 node would keep but not enforce.
pub const NEW_KEYS: &[&str] = &[REQUEST_PERCENTAGE, CONTROLLER_MUTATION_RATE];
const THROTTLING_QUOTA_EXCEEDED: i16 = 89;
/// Kafka's controller.quota.window.num (11) times controller.quota.window.size.seconds (1): the
/// controller_mutation_rate bucket holds 11 seconds of quota (TokenBucket.burst).
const MUTATION_BURST_SECS: f64 = 11.0;
const USER: &str = "user";
const CLIENT_ID: &str = "client-id";
const IP: &str = "ip";
const INVALID_REQUEST: i16 = 42;
const UNSUPPORTED_VERSION: i16 = 35;
const MATCH_EXACT: i8 = 0;
const MATCH_DEFAULT: i8 = 1;
const MATCH_SPECIFIED: i8 = 2;

/// Entity type ("user", "client-id") to name; None is the default for that type.
pub type Entity = BTreeMap<String, Option<String>>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Quota {
    pub entity: Entity,
    pub values: BTreeMap<String, f64>,
}

/// Set (Some) or remove (None) one quota of one entity.
pub type Op = (Entity, String, Option<f64>);

/// Apply ops to the quota list; entities left without a quota disappear.
pub fn apply(quotas: &mut Vec<Quota>, ops: &[Op]) {
    for (entity, key, value) in ops {
        let i = match quotas.iter().position(|q| &q.entity == entity) {
            Some(i) => i,
            None => {
                quotas.push(Quota { entity: entity.clone(), values: BTreeMap::new() });
                quotas.len() - 1
            }
        };
        match value {
            Some(v) => quotas[i].values.insert(key.clone(), *v),
            None => quotas[i].values.remove(key),
        };
    }
    quotas.retain(|q| !q.values.is_empty());
}

fn s(v: impl Into<String>) -> StrBytes {
    StrBytes::from_string(v.into())
}

/// AlterClientQuotas validation (ClientQuotaControlManager.validateEntity, configKeysForEntityType,
/// validateQuotaKeyValue): the ops of a valid entry, or its error.
fn validate(e: &alter_client_quotas_request::EntryData) -> Result<Vec<Op>, (i16, String)> {
    let bad = |m: String| Err((INVALID_REQUEST, m));
    if e.entity.is_empty() {
        return bad("Invalid empty client quota entity".into());
    }
    let mut entity = Entity::new();
    for c in &e.entity {
        let t = c.entity_type.to_string();
        if entity.contains_key(&t) {
            return bad(format!("Invalid client quota entity, duplicate entity entry {t}"));
        }
        if t != USER && t != CLIENT_ID && t != IP {
            return bad(format!("Unhandled client quota entity type: {t}"));
        }
        if c.entity_name.as_deref() == Some("") {
            return bad(format!("Empty {t} not supported"));
        }
        entity.insert(t, c.entity_name.as_ref().map(|n| n.to_string()));
    }
    // configKeysForEntityType: an IP stands alone and takes only connection_creation_rate (INT).
    let ip = entity.contains_key(IP);
    if ip && entity.len() > 1 {
        return bad("Invalid quota entity combination, IP entity should not be combined with User or ClientId".into());
    }
    if let Some(Some(n)) = entity.get(IP)
        && n.parse::<IpAddr>().is_err()
    {
        return bad(format!("{n} is not a valid IP or resolvable host."));
    }
    let keys: &[&str] = if ip {
        &[CONNECTION_CREATION_RATE]
    } else {
        &[PRODUCER_BYTE_RATE, CONSUMER_BYTE_RATE, REQUEST_PERCENTAGE, CONTROLLER_MUTATION_RATE]
    };
    let mut ops = vec![];
    for op in &e.ops {
        let key = op.key.to_string();
        if op.remove {
            ops.push((entity.clone(), key, None));
            continue;
        }
        if !keys.contains(&key.as_str()) {
            return bad(format!("Invalid configuration key {key} (supported: {})", keys.join(", ")));
        }
        let v = op.value;
        if !v.is_finite() {
            return bad(format!("Quota {key} must be a finite number"));
        }
        if v <= 0.0 {
            return bad(format!("Quota {key} must be greater than 0"));
        }
        // QuotaConfig: request_percentage and controller_mutation_rate are DOUBLEs (any finite
        // value > 0); the byte rates are LONGs and connection_creation_rate an INT, whole numbers.
        if key != REQUEST_PERCENTAGE && key != CONTROLLER_MUTATION_RATE {
            if ip && v > i32::MAX as f64 {
                return bad(format!("Proposed value for {key} is too large for an INT."));
            }
            if v > i64::MAX as f64 {
                return bad(format!("Proposed value for {key} is too large for a LONG."));
            }
            if (v % 1.0).abs() > 1e-6 {
                return bad(format!("{key} cannot be a fractional value."));
            }
        }
        ops.push((entity.clone(), key, Some(v)));
    }
    Ok(ops)
}

/// AlterClientQuotas: the entries' answers and the ops of the valid ones (to apply unless
/// validate_only). Authorization (ALTER_CONFIGS on the cluster) is the caller's.
pub fn alter(r: &AlterClientQuotasRequest) -> (Vec<AlterClientQuotasEntryResponse>, Vec<Op>) {
    let mut answers = vec![];
    let mut all = vec![];
    for e in &r.entries {
        let (code, msg) = match validate(e) {
            Ok(ops) => {
                all.extend(ops);
                (0, None)
            }
            Err((c, m)) => (c, Some(s(m))),
        };
        answers.push(
            AlterClientQuotasEntryResponse::default().with_error_code(code).with_error_message(msg).with_entity(
                e.entity
                    .iter()
                    .map(|c| {
                        EntityData::default()
                            .with_entity_type(c.entity_type.clone())
                            .with_entity_name(c.entity_name.clone())
                    })
                    .collect(),
            ),
        );
    }
    (answers, all)
}

/// DescribeClientQuotas (ClientQuotasImage.describe): EXACT names a value (or the default with a
/// null match), DEFAULT the default, SPECIFIED any entity with that type; `strict` also requires
/// the entity to have no other types.
pub fn describe(quotas: &[Quota], r: &DescribeClientQuotasRequest) -> DescribeClientQuotasResponse {
    let fail = |code: i16, m: String| {
        DescribeClientQuotasResponse::default().with_error_code(code).with_error_message(Some(s(m))).with_entries(None)
    };
    let mut exact: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut typed: Vec<String> = vec![];
    for c in &r.components {
        let t = c.entity_type.to_string();
        if t.is_empty() {
            return fail(INVALID_REQUEST, "Invalid empty entity type.".into());
        }
        if exact.contains_key(&t) || typed.contains(&t) {
            return fail(INVALID_REQUEST, format!("Entity type {t} cannot appear more than once in the filter."));
        }
        if t != USER && t != CLIENT_ID && t != IP {
            return fail(UNSUPPORTED_VERSION, format!("Unsupported entity type {t}"));
        }
        let m = c._match.as_ref().map(|x| x.to_string());
        match (c.match_type, m) {
            (MATCH_EXACT, Some(m)) => drop(exact.insert(t, Some(m))),
            (MATCH_DEFAULT, None) => drop(exact.insert(t, None)),
            (MATCH_SPECIFIED, None) => typed.push(t),
            (MATCH_EXACT, None) => {
                return fail(
                    INVALID_REQUEST,
                    "Request specified MATCH_TYPE_EXACT, but set match string to null.".into(),
                );
            }
            (MATCH_DEFAULT | MATCH_SPECIFIED, Some(_)) => {
                return fail(
                    INVALID_REQUEST,
                    "Request specified a match type without a name, but also a match string.".into(),
                );
            }
            (t, _) => return fail(INVALID_REQUEST, format!("Unknown match type {t}")),
        }
    }
    let has = |t: &str| exact.contains_key(t) || typed.iter().any(|x| x == t);
    if has(IP) && (has(USER) || has(CLIENT_ID)) {
        return fail(
            INVALID_REQUEST,
            "Invalid entity filter component combination. IP filter component should not be used with user or clientId filter component.".into(),
        );
    }
    let wanted = r.components.len();
    let entries = quotas
        .iter()
        .filter(|q| {
            exact.iter().all(|(t, n)| q.entity.get(t) == Some(n))
                && typed.iter().all(|t| q.entity.contains_key(t))
                && (!r.strict || q.entity.len() == wanted)
        })
        .map(|q| {
            EntryData::default()
                .with_entity(
                    q.entity
                        .iter()
                        .map(|(t, n)| DescEntity::default().with_entity_type(s(t)).with_entity_name(n.clone().map(s)))
                        .collect(),
                )
                .with_values(q.values.iter().map(|(k, v)| ValueData::default().with_key(s(k)).with_value(*v)).collect())
        })
        .collect();
    DescribeClientQuotasResponse::default().with_error_message(None).with_entries(Some(entries))
}

/// The quota that applies to (user, client id) for `key`, in Kafka's precedence order
/// (DefaultQuotaCallback): user+client, user+default client, user, default user+client,
/// default user+default client, default user, client, default client. Also returns the bucket
/// it is counted in: the matched entity with defaults filled by the actual names, so a default
/// user quota is per user and a user quota is shared by all that user's clients.
pub fn resolve(quotas: &[Quota], user: &str, client: &str, key: &str) -> Option<(f64, (String, String))> {
    if quotas.is_empty() {
        return None;
    }
    // (user part, client part): None = type absent, Some(None) = default, Some(Some(name)).
    let order: [(Option<Option<&str>>, Option<Option<&str>>); 8] = [
        (Some(Some(user)), Some(Some(client))),
        (Some(Some(user)), Some(None)),
        (Some(Some(user)), None),
        (Some(None), Some(Some(client))),
        (Some(None), Some(None)),
        (Some(None), None),
        (None, Some(Some(client))),
        (None, Some(None)),
    ];
    for (u, c) in order {
        let mut e = Entity::new();
        if let Some(u) = u {
            e.insert(USER.into(), u.map(str::to_string));
        }
        if let Some(c) = c {
            e.insert(CLIENT_ID.into(), c.map(str::to_string));
        }
        if let Some(v) = quotas.iter().find(|q| q.entity == e).and_then(|q| q.values.get(key)) {
            let bucket = (if u.is_some() { user } else { "" }, if c.is_some() { client } else { "" });
            return Some((*v, (bucket.0.to_string(), bucket.1.to_string())));
        }
    }
    None
}

/// Byte buckets by (quota key, user, client id) and connections muted until a time.
#[derive(Default)]
struct Limiter {
    buckets: HashMap<(&'static str, String, String), (f64, f64, Instant)>, // (rate, tokens, at)
    /// Bucket count at which idle buckets are swept next.
    sweep_at: usize,
    muted: HashMap<u64, Instant>,
}

static LIMITER: LazyLock<Mutex<Limiter>> = LazyLock::new(Mutex::default);

/// Throttles by quota (produce, fetch, request): how many and their total milliseconds (Kafka's
/// per-client throttle-time sensors, summed over clients).
pub static THROTTLES: [(AtomicU64, AtomicU64); 4] = [const { (AtomicU64::new(0), AtomicU64::new(0)) }; 4];
pub const THROTTLE_LABELS: [&str; 4] = ["produce", "fetch", "request", "controller_mutation"];
/// Request handler time in nanoseconds: [counted against request quotas, exempt] (Kafka's
/// request-time and exempt-request-time).
pub static REQUEST_TIME_NS: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];

fn note_throttle(key: &str, t: Duration) {
    let i = match key {
        PRODUCER_BYTE_RATE => 0,
        CONSUMER_BYTE_RATE => 1,
        REQUEST_PERCENTAGE => 2,
        CONTROLLER_MUTATION_RATE => 3,
        _ => return,
    };
    if !t.is_zero() {
        crate::metrics::add(&THROTTLES[i].0, 1);
        crate::metrics::add(&THROTTLES[i].1, t.as_millis() as u64);
    }
}

/// Count `amount` (bytes, or percent-seconds for request_percentage) against the quota for
/// (user, client) and return the throttle time: how long until the bucket is back to zero
/// (Kafka: (rate - quota) / quota * window, the same excess over the quota). Zero without a quota.
pub fn record(quotas: &[Quota], key: &'static str, user: &str, client: &str, amount: f64) -> Duration {
    let t = take(quotas, key, user, client, amount);
    note_throttle(key, t);
    t
}

fn take(quotas: &[Quota], key: &'static str, user: &str, client: &str, amount: f64) -> Duration {
    let Some((rate, (bu, bc))) = resolve(quotas, user, client, key) else { return Duration::ZERO };
    with_bucket(key, bu, bc, rate, |tokens| {
        *tokens -= amount;
        if *tokens >= 0.0 { Duration::ZERO } else { Duration::from_secs_f64(-*tokens / rate) }
    })
}

/// Most tokens a bucket holds: one second of quota, 11 for controller_mutation_rate.
fn burst(key: &str, rate: f64) -> f64 {
    if key == CONTROLLER_MUTATION_RATE { rate * MUTATION_BURST_SECS } else { rate }
}

/// Run `f` on the tokens of (key, user, client)'s bucket, refilled to now.
fn with_bucket<R>(key: &'static str, bu: String, bc: String, rate: f64, f: impl FnOnce(&mut f64) -> R) -> R {
    let now = Instant::now();
    let mut l = LIMITER.lock().unwrap();
    if l.buckets.len() >= l.sweep_at.max(1024) {
        // A bucket that refilled is the same as none (a new one starts full): drop those, as
        // Kafka expires idle quota sensors. Amortized: the next sweep waits for twice as many.
        l.buckets.retain(|k, (rate, tokens, at)| *tokens + (now - *at).as_secs_f64() * *rate < burst(k.0, *rate));
        l.sweep_at = 2 * l.buckets.len();
    }
    let full = burst(key, rate);
    let b = l.buckets.entry((key, bu, bc)).or_insert((rate, full, now));
    if b.0 != rate {
        *b = (rate, full, now); // a changed quota starts afresh
    }
    b.1 = (b.1 + (now - b.2).as_secs_f64() * rate).min(full);
    b.2 = now;
    f(&mut b.1)
}

/// TokenBucket with StrictControllerMutationQuota.record (check, then record) or
/// PermissiveControllerMutationQuota.record (record, then check): Ok(throttle), or Err(throttle)
/// when strict refuses because the bucket is already below zero. The throttle is the deficit
/// over the rate (ControllerMutationQuotaManager.throttleTimeMs).
fn mutate(tokens: &mut f64, permits: f64, rate: f64, strict: bool) -> Result<Duration, Duration> {
    let deficit = |t: f64| Duration::from_secs_f64((-t).max(0.0) / rate);
    if strict && *tokens < 0.0 {
        return Err(deficit(*tokens));
    }
    *tokens -= permits;
    Ok(if strict { Duration::ZERO } else { deficit(*tokens) })
}

/// One request's ControllerMutationQuota (KIP-599): partitions created or deleted by CreateTopics,
/// CreatePartitions and DeleteTopics count against controller_mutation_rate. Strict for request
/// versions that know THROTTLING_QUOTA_EXCEEDED (a mutation is refused while the bucket is below
/// zero), permissive before them (recorded, only throttled).
pub struct Mutations {
    quota: Option<(f64, (String, String))>,
    strict: bool,
    /// Throttle time and when it was recorded (AbstractControllerMutationQuota.lastThrottleTimeMs).
    throttle: Option<(Duration, Instant)>,
}

impl Mutations {
    /// ControllerMutationQuotaManager.newQuotaFor(session, header, strictSinceVersion).
    pub fn new(quotas: &[Quota], user: &str, client: &str, strict: bool) -> Mutations {
        Mutations { quota: resolve(quotas, user, client, CONTROLLER_MUTATION_RATE), strict, throttle: None }
    }

    #[cfg(test)]
    pub fn unbounded() -> Mutations {
        Mutations { quota: None, strict: false, throttle: None }
    }

    /// Charge `partitions` (ControllerRequestContext.applyPartitionChangeQuota): the error a
    /// strict quota answers for this topic, THROTTLING_QUOTA_EXCEEDED.
    pub fn record(&mut self, partitions: i32) -> Result<(), (i16, String)> {
        let Some((rate, (bu, bc))) = self.quota.clone() else { return Ok(()) };
        let r =
            with_bucket(CONTROLLER_MUTATION_RATE, bu, bc, rate, |t| mutate(t, partitions as f64, rate, self.strict));
        let (Ok(t) | Err(t)) = r;
        if !t.is_zero() {
            self.throttle = Some((t, Instant::now()));
        }
        r.map(drop).map_err(|_| (THROTTLING_QUOTA_EXCEEDED, "The throttling quota has been exceeded.".into()))
    }

    /// The throttle for the response, less the time since it was recorded
    /// (AbstractControllerMutationQuota.throttleTime); mutes the connection for it.
    pub fn finish(&self, conn: u64) -> i32 {
        let t = self.throttle.map_or(Duration::ZERO, |(t, at)| t.saturating_sub(at.elapsed()));
        note_throttle(CONTROLLER_MUTATION_RATE, t);
        mute(conn, t);
        t.as_millis().min(i32::MAX as u128) as i32
    }
}

/// Time spent polling one request's futures ([`timed`]): VayuMQ's stand-in for Kafka's request
/// handler thread time. (total, start of the poll running now).
#[derive(Default)]
pub struct Busy(Mutex<(Duration, Option<Instant>)>);

impl Busy {
    pub fn so_far(&self) -> Duration {
        let g = self.0.lock().unwrap();
        g.0 + g.1.map_or(Duration::ZERO, |s| s.elapsed())
    }
}

/// Run `f`, adding the time spent inside its polls to `busy`.
pub async fn timed<F: Future>(busy: &Busy, f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    std::future::poll_fn(|cx| {
        busy.0.lock().unwrap().1 = Some(Instant::now());
        let r = f.as_mut().poll(cx);
        let mut g = busy.0.lock().unwrap();
        if let Some(s) = g.1.take() {
            g.0 += s.elapsed();
        }
        r
    })
    .await
}

/// ClientRequestQuotaManager.maybeRecordAndGetThrottleTimeMs: `used` handler time as a percentage
/// of one second (NANOS_TO_PERCENTAGE_PER_SECOND) against request_percentage; the throttle is
/// capped at the quota window, one second (boundedThrottleTime). `exempt` requests (produce with
/// acks=0) are only counted (maybeRecordExempt).
pub fn charge_request(quotas: &[Quota], user: &str, client: &str, used: Duration, exempt: bool) -> Duration {
    crate::metrics::add(&REQUEST_TIME_NS[exempt as usize], used.as_nanos().min(u64::MAX as u128) as u64);
    if exempt {
        return Duration::ZERO;
    }
    let t = take(quotas, REQUEST_PERCENTAGE, user, client, used.as_secs_f64() * 100.0).min(Duration::from_secs(1));
    note_throttle(REQUEST_PERCENTAGE, t);
    t
}

/// Set a response's throttle_time_ms to at least `ms` (AbstractResponse.maybeSetThrottleTimeMs);
/// responses without the field are left alone.
pub fn set_throttle(resp: &mut ResponseKind, ms: i32) {
    macro_rules! each {
        ($($v:ident),*) => {
            match resp {
                $(ResponseKind::$v(r) => r.throttle_time_ms = r.throttle_time_ms.max(ms),)*
                _ => {}
            }
        };
    }
    each!(
        AddOffsetsToTxn,
        AddPartitionsToTxn,
        AddRaftVoter,
        AlterClientQuotas,
        AlterConfigs,
        AlterPartitionReassignments,
        AlterReplicaLogDirs,
        AlterShareGroupOffsets,
        AlterUserScramCredentials,
        ApiVersions,
        ConsumerGroupDescribe,
        ConsumerGroupHeartbeat,
        CreateAcls,
        CreateDelegationToken,
        CreatePartitions,
        CreateTopics,
        DeleteAcls,
        DeleteGroups,
        DeleteRecords,
        DeleteShareGroupOffsets,
        DeleteTopics,
        DescribeAcls,
        DescribeClientQuotas,
        DescribeCluster,
        DescribeConfigs,
        DescribeDelegationToken,
        DescribeGroups,
        DescribeLogDirs,
        DescribeProducers,
        DescribeShareGroupOffsets,
        DescribeTopicPartitions,
        DescribeTransactions,
        DescribeUserScramCredentials,
        ElectLeaders,
        EndTxn,
        ExpireDelegationToken,
        Fetch,
        FindCoordinator,
        Heartbeat,
        IncrementalAlterConfigs,
        InitProducerId,
        JoinGroup,
        LeaveGroup,
        ListGroups,
        ListOffsets,
        ListPartitionReassignments,
        ListTransactions,
        Metadata,
        OffsetCommit,
        OffsetDelete,
        OffsetFetch,
        OffsetForLeaderEpoch,
        Produce,
        RemoveRaftVoter,
        RenewDelegationToken,
        ShareAcknowledge,
        ShareFetch,
        ShareGroupDescribe,
        ShareGroupHeartbeat,
        SyncGroup,
        TxnOffsetCommit
    );
}

/// Mute a connection for `d` (KIP-219: the throttled response goes out at once, the channel then
/// reads nothing until the throttle time has passed).
pub fn mute(conn: u64, d: Duration) {
    if !d.is_zero() {
        let now = Instant::now();
        let until = now + d;
        let mut l = LIMITER.lock().unwrap();
        if l.muted.len() >= 1024 {
            // Connections that never read again (forwarded, in-process) leave entries: drop the
            // ones already over.
            l.muted.retain(|_, t| *t > now);
        }
        let e = l.muted.entry(conn).or_insert(until);
        *e = (*e).max(until);
    }
}

/// Wait until the connection is no longer muted.
pub async fn unmuted(conn: u64) {
    let until = LIMITER.lock().unwrap().muted.remove(&conn);
    if let Some(t) = until {
        tokio::time::sleep_until(t.into()).await;
    }
}

pub fn disconnected(conn: u64) {
    LIMITER.lock().unwrap().muted.remove(&conn);
}

/// Broker connection limits (Kafka max.connections, max.connections.per.ip,
/// max.connections.per.ip.overrides). None is no limit (Kafka's Int.MaxValue default).
#[derive(Clone, Debug, Default)]
pub struct ConnectionLimits {
    pub max: Option<u32>,
    pub per_ip: Option<u32>,
    pub per_ip_overrides: HashMap<IpAddr, u32>,
}

/// `max.connections.per.ip.overrides`: `ip:count,ip:count`. The last colon splits, so IPv6
/// addresses work; host names are not accepted (Kafka resolves them once at startup).
pub fn parse_ip_overrides(s: &str) -> anyhow::Result<HashMap<IpAddr, u32>> {
    s.split(',')
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .map(|e| {
            let (ip, n) = e.rsplit_once(':').ok_or_else(|| anyhow::anyhow!("{e:?}: expected ip:count"))?;
            let ip: IpAddr = ip.trim_matches(['[', ']']).parse().map_err(|_| anyhow::anyhow!("{ip:?} is not an IP"))?;
            Ok((ip.to_canonical(), n.parse().map_err(|_| anyhow::anyhow!("{n:?} is not a count"))?))
        })
        .collect()
}

/// IPs whose creation-rate bucket is kept; idle (refilled) buckets are dropped beyond this.
const MAX_RATE_IPS: usize = 10_000;
/// Throttled connections held open at once; beyond this they are closed at once.
const MAX_DELAYED_CLOSE: usize = 1_000;

/// Open connections and creation-rate buckets of one broker's listeners (ConnectionQuotas).
pub struct Connections {
    limits: ConnectionLimits,
    state: Mutex<ConnectionState>,
    delayed: AtomicUsize,
}

#[derive(Default)]
struct ConnectionState {
    total: u32,
    per_ip: HashMap<IpAddr, u32>,
    rates: HashMap<IpAddr, (f64, f64, Instant)>, // (rate, tokens, at)
}

/// What to do with a new connection.
pub enum Admission {
    /// Serve it; the slot is given back when dropped.
    Accept(Slot),
    /// Close it now (the named limit is reached).
    Close(&'static str),
    /// Hold it unread for this long, then close it (connection_creation_rate).
    Throttle(Duration),
}

/// One counted connection (ConnectionQuotas.dec on drop).
pub struct Slot {
    conns: Arc<Connections>,
    ip: IpAddr,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut st = self.conns.state.lock().unwrap();
        st.total -= 1;
        if let Some(n) = st.per_ip.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                st.per_ip.remove(&self.ip);
            }
        }
    }
}

/// The IP's connection_creation_rate: its own entity, else the default IP entity
/// (ConnectionQuotas.connectionRateForIp). Int.MaxValue means no quota, as in Kafka.
fn ip_rate(quotas: &[Quota], ip: IpAddr) -> Option<f64> {
    let ip = ip.to_canonical();
    // Some(None) is the default IP entity; IP entities stand alone (validate).
    let ip_of = |q: &Quota| match q.entity.get(IP)? {
        None => Some(None),
        Some(n) => n.parse::<IpAddr>().ok().map(|a| Some(a.to_canonical())),
    };
    let rate = |want| quotas.iter().find(|q| ip_of(q) == Some(want))?.values.get(CONNECTION_CREATION_RATE).copied();
    rate(Some(ip)).or_else(|| rate(None)).filter(|r| *r < i32::MAX as f64)
}

impl Connections {
    pub fn new(limits: ConnectionLimits) -> Arc<Connections> {
        Arc::new(Connections { limits, state: Mutex::default(), delayed: AtomicUsize::new(0) })
    }

    /// ConnectionQuotas.inc, in its order: the broker limit, then the IP's creation rate (a
    /// throttled connection is not counted in it), then the IP's limit. Never waits.
    pub fn admit(self: &Arc<Self>, ip: IpAddr, quotas: &[Quota]) -> Admission {
        let ip = ip.to_canonical();
        let mut st = self.state.lock().unwrap();
        if self.limits.max.is_some_and(|m| st.total >= m) {
            return Admission::Close("max.connections");
        }
        if let Some(rate) = ip_rate(quotas, ip) {
            let wait = st.take(ip, rate, Instant::now());
            if !wait.is_zero() {
                return Admission::Throttle(wait);
            }
        }
        let open = st.per_ip.get(&ip).copied().unwrap_or(0);
        let max = self.limits.per_ip_overrides.get(&ip).copied().or(self.limits.per_ip);
        if max.is_some_and(|m| open >= m) {
            return Admission::Close("max.connections.per.ip");
        }
        st.total += 1;
        *st.per_ip.entry(ip).or_default() += 1;
        Admission::Accept(Slot { conns: self.clone(), ip })
    }

    /// SocketServer.Acceptor's throttled sockets: keep `conn` open, unread, for `d`, then close it.
    /// At most MAX_DELAYED_CLOSE at once, so a flood cannot pin file descriptors.
    pub fn close_later<T: Send + 'static>(self: &Arc<Self>, conn: T, d: Duration) {
        if self.delayed.fetch_add(1, Ordering::Relaxed) >= MAX_DELAYED_CLOSE {
            self.delayed.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        let me = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(d).await;
            drop(conn);
            me.delayed.fetch_sub(1, Ordering::Relaxed);
        });
    }
}

impl ConnectionState {
    /// Take one connection from the IP's bucket (one second of `rate`); the wait if empty.
    fn take(&mut self, ip: IpAddr, rate: f64, now: Instant) -> Duration {
        if self.rates.len() >= MAX_RATE_IPS && !self.rates.contains_key(&ip) {
            // A refilled bucket is the same as none: drop those.
            self.rates.retain(|_, (r, tokens, at)| *tokens + (now - *at).as_secs_f64() * *r < *r);
            if self.rates.len() >= MAX_RATE_IPS {
                // ponytail: more than MAX_RATE_IPS addresses within one second; forgetting all
                // buckets bounds memory, an LRU would keep the busiest if this ever matters.
                self.rates.clear();
            }
        }
        let b = self.rates.entry(ip).or_insert((rate, rate, now));
        if b.0 != rate {
            *b = (rate, rate, now);
        }
        b.1 = (b.1 + (now - b.2).as_secs_f64() * rate).min(rate);
        b.2 = now;
        // The rate is a whole number >= 1 (validate), so the wait is at most one second, Kafka's
        // cap (the quota window). The epsilon keeps float rounding from refusing a full token.
        if b.1 >= 1.0 - 1e-9 {
            b.1 -= 1.0;
            Duration::ZERO
        } else {
            Duration::from_secs_f64((1.0 - b.1) / rate)
        }
    }
}

/// Kafka's quota user: the principal name without its type ("User:alice" -> "alice").
pub fn user_of(principal: &str) -> &str {
    principal.split_once(':').map_or(principal, |(_, n)| n)
}

#[cfg(test)]
mod tests {
    //! ClientQuotaControlManagerTest / ClientQuotasImageTest / ClientQuotaManagerTest
    //! (testQuotaParsing precedence) edges.
    use super::*;
    use kafka_protocol::messages::alter_client_quotas_request::{EntityData as AE, EntryData as AEntry, OpData};
    use kafka_protocol::messages::describe_client_quotas_request::ComponentData;

    fn ent(parts: &[(&str, Option<&str>)]) -> Entity {
        parts.iter().map(|(t, n)| (t.to_string(), n.map(str::to_string))).collect()
    }

    fn entry(parts: &[(&str, Option<&str>)], ops: &[(&str, f64, bool)]) -> AEntry {
        AEntry::default()
            .with_entity(
                parts.iter().map(|(t, n)| AE::default().with_entity_type(s(*t)).with_entity_name(n.map(s))).collect(),
            )
            .with_ops(
                ops.iter()
                    .map(|(k, v, rm)| OpData::default().with_key(s(*k)).with_value(*v).with_remove(*rm))
                    .collect(),
            )
    }

    #[test]
    fn alter_validates_like_kafka() {
        let code = |e: AEntry| {
            let r = AlterClientQuotasRequest::default().with_entries(vec![e]);
            alter(&r).0[0].error_code
        };
        assert_eq!(code(entry(&[("user", Some("a"))], &[(PRODUCER_BYTE_RATE, 1024.0, false)])), 0);
        assert_eq!(code(entry(&[], &[(PRODUCER_BYTE_RATE, 1024.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("user", Some(""))], &[(PRODUCER_BYTE_RATE, 1.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("user", Some("a")), ("user", Some("b"))], &[])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("group", Some("g"))], &[])), INVALID_REQUEST);
        // IP entities (configKeysForEntityType): alone, an address, only connection_creation_rate (INT).
        assert_eq!(code(entry(&[("ip", Some("1.2.3.4"))], &[(CONNECTION_CREATION_RATE, 5.0, false)])), 0);
        assert_eq!(code(entry(&[("ip", Some("2001:db8::1"))], &[(CONNECTION_CREATION_RATE, 5.0, false)])), 0);
        assert_eq!(code(entry(&[("ip", None)], &[(CONNECTION_CREATION_RATE, 5.0, false)])), 0);
        assert_eq!(code(entry(&[("ip", Some("1.2.3.4")), ("user", Some("a"))], &[])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("ip", Some("not-an-ip"))], &[])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("ip", Some(""))], &[])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("ip", None)], &[(PRODUCER_BYTE_RATE, 5.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("user", None)], &[(CONNECTION_CREATION_RATE, 5.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("ip", None)], &[(CONNECTION_CREATION_RATE, 2.5, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("ip", None)], &[(CONNECTION_CREATION_RATE, 3e9, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("ip", None)], &[(CONNECTION_CREATION_RATE, 0.0, false)])), INVALID_REQUEST);
        // request_percentage (KIP-124) is a DOUBLE: fractions are fine, an IP may not have it.
        assert_eq!(code(entry(&[("user", None)], &[(REQUEST_PERCENTAGE, 50.5, false)])), 0);
        assert_eq!(code(entry(&[("user", None)], &[(REQUEST_PERCENTAGE, 1e300, false)])), 0);
        assert_eq!(code(entry(&[("user", None)], &[(REQUEST_PERCENTAGE, 0.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("ip", None)], &[(REQUEST_PERCENTAGE, 50.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("user", None)], &[(CONTROLLER_MUTATION_RATE, 0.5, false)])), 0);
        assert_eq!(code(entry(&[("ip", None)], &[(CONTROLLER_MUTATION_RATE, 5.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("user", None)], &[(CONSUMER_BYTE_RATE, 0.0, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("user", None)], &[(CONSUMER_BYTE_RATE, 1.5, false)])), INVALID_REQUEST);
        assert_eq!(code(entry(&[("user", None)], &[(CONSUMER_BYTE_RATE, f64::INFINITY, false)])), INVALID_REQUEST);
        // removing a key that is not set is fine
        assert_eq!(code(entry(&[("client-id", Some("c"))], &[("anything", 0.0, true)])), 0);
    }

    #[test]
    fn precedence_and_buckets() {
        let mut q = vec![];
        apply(
            &mut q,
            &[
                (ent(&[("client-id", None)]), PRODUCER_BYTE_RATE.into(), Some(8.0)),
                (ent(&[("client-id", Some("c"))]), PRODUCER_BYTE_RATE.into(), Some(7.0)),
                (ent(&[("user", None)]), PRODUCER_BYTE_RATE.into(), Some(6.0)),
                (ent(&[("user", Some("u"))]), PRODUCER_BYTE_RATE.into(), Some(3.0)),
                (ent(&[("user", Some("u")), ("client-id", Some("c"))]), PRODUCER_BYTE_RATE.into(), Some(1.0)),
            ],
        );
        let r = |q: &[Quota], u: &str, c: &str| resolve(q, u, c, PRODUCER_BYTE_RATE).map(|(v, b)| (v, b.0, b.1));
        assert_eq!(r(&q, "u", "c"), Some((1.0, "u".into(), "c".into())));
        assert_eq!(r(&q, "u", "x"), Some((3.0, "u".into(), "".into()))); // shared by all u's clients
        assert_eq!(r(&q, "v", "c"), Some((6.0, "v".into(), "".into()))); // default user: per user
        assert_eq!(resolve(&q, "u", "c", CONSUMER_BYTE_RATE), None);
        apply(&mut q, &[(ent(&[("user", None)]), PRODUCER_BYTE_RATE.into(), None)]);
        assert_eq!(r(&q, "v", "c"), Some((7.0, "".into(), "c".into())));
        assert_eq!(r(&q, "v", "z"), Some((8.0, "".into(), "z".into())));
        assert_eq!(q.len(), 4, "an entity without quotas is dropped");
    }

    #[test]
    fn describe_filters_like_kafka() {
        let mut q = vec![];
        for (e, k, v) in [
            (ent(&[("user", Some("a"))]), PRODUCER_BYTE_RATE, 1.0),
            (ent(&[("user", None)]), PRODUCER_BYTE_RATE, 2.0),
            (ent(&[("user", Some("a")), ("client-id", Some("c"))]), PRODUCER_BYTE_RATE, 3.0),
            (ent(&[("client-id", Some("c"))]), PRODUCER_BYTE_RATE, 4.0),
            (ent(&[("ip", Some("10.0.0.1"))]), CONNECTION_CREATION_RATE, 5.0),
        ] {
            apply(&mut q, &[(e, k.into(), Some(v))]);
        }
        let d = |comps: &[(&str, i8, Option<&str>)], strict: bool| {
            let r = DescribeClientQuotasRequest::default().with_strict(strict).with_components(
                comps
                    .iter()
                    .map(|(t, m, n)| {
                        ComponentData::default().with_entity_type(s(*t)).with_match_type(*m).with_match(n.map(s))
                    })
                    .collect(),
            );
            let resp = describe(&q, &r);
            if resp.error_code != 0 {
                return vec![-(resp.error_code as i64)];
            }
            let mut v: Vec<i64> = resp.entries.unwrap().iter().map(|e| e.values[0].value as i64).collect();
            v.sort();
            v
        };
        assert_eq!(d(&[], false), vec![1, 2, 3, 4, 5]);
        assert_eq!(d(&[], true), Vec::<i64>::new());
        assert_eq!(d(&[("user", MATCH_EXACT, Some("a"))], false), vec![1, 3]);
        assert_eq!(d(&[("user", MATCH_EXACT, Some("a"))], true), vec![1]);
        assert_eq!(d(&[("user", MATCH_DEFAULT, None)], false), vec![2]);
        assert_eq!(d(&[("client-id", MATCH_SPECIFIED, None)], false), vec![3, 4]);
        assert_eq!(d(&[("user", MATCH_EXACT, None)], false), vec![-(INVALID_REQUEST as i64)]);
        assert_eq!(
            d(&[("user", MATCH_EXACT, Some("a")), ("user", MATCH_DEFAULT, None)], false),
            vec![-(INVALID_REQUEST as i64)]
        );
        // IP filters stand alone.
        assert_eq!(d(&[("ip", MATCH_SPECIFIED, None)], false), vec![5]);
        assert_eq!(d(&[("ip", MATCH_EXACT, Some("10.0.0.1"))], true), vec![5]);
        assert_eq!(
            d(&[("ip", MATCH_DEFAULT, None), ("user", MATCH_SPECIFIED, None)], false),
            vec![-(INVALID_REQUEST as i64)]
        );
        assert_eq!(d(&[("group", MATCH_SPECIFIED, None)], false), vec![-(UNSUPPORTED_VERSION as i64)]);
    }

    #[test]
    fn throttle_is_excess_bytes_over_quota() {
        let mut q = vec![];
        apply(&mut q, &[(ent(&[("client-id", Some("throttle-test"))]), PRODUCER_BYTE_RATE.into(), Some(1000.0))]);
        assert_eq!(record(&q, PRODUCER_BYTE_RATE, "u", "throttle-test", 1000.0), Duration::ZERO); // one second of burst
        let t = record(&q, PRODUCER_BYTE_RATE, "u", "throttle-test", 500.0);
        assert!(t > Duration::from_millis(450) && t <= Duration::from_millis(500), "{t:?}");
        assert_eq!(record(&q, PRODUCER_BYTE_RATE, "u", "other", 1e9), Duration::ZERO, "no quota, no throttle");
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn rate_quotas(parts: &[(Option<&str>, f64)]) -> Vec<Quota> {
        let mut q = vec![];
        for (n, v) in parts {
            apply(&mut q, &[(ent(&[("ip", *n)]), CONNECTION_CREATION_RATE.into(), Some(*v))]);
        }
        q
    }

    /// ConnectionQuotasTest testMaxConnectionsPerIp / testMaxConnectionsPerIpOverrides /
    /// testNoConnectionLimitsByDefault / testBrokerConnectionLimit: counts, overrides and release.
    #[test]
    fn connection_count_limits() {
        let none = Connections::new(ConnectionLimits::default());
        let held: Vec<_> = (0..1000).map(|_| none.admit(ip("10.0.0.1"), &[])).collect();
        assert!(held.iter().all(|a| matches!(a, Admission::Accept(_))), "no limits by default");
        drop(held);
        assert_eq!(none.state.lock().unwrap().total, 0);

        let limits = ConnectionLimits {
            max: Some(5),
            per_ip: Some(2),
            per_ip_overrides: parse_ip_overrides("10.0.0.9:3, [::1]:0").unwrap(),
        };
        let c = Connections::new(limits);
        let accept = |a: Admission| match a {
            Admission::Accept(s) => Some(s),
            _ => None,
        };
        let a1 = accept(c.admit(ip("10.0.0.1"), &[])).unwrap();
        let _a2 = accept(c.admit(ip("::ffff:10.0.0.1"), &[])).unwrap(); // the same client
        assert!(matches!(c.admit(ip("10.0.0.1"), &[]), Admission::Close("max.connections.per.ip")));
        drop(a1);
        let _a3 = accept(c.admit(ip("10.0.0.1"), &[])).unwrap(); // a slot came back
        let o: Vec<_> = (0..3).map(|_| accept(c.admit(ip("10.0.0.9"), &[])).unwrap()).collect();
        assert!(matches!(c.admit(ip("::1"), &[]), Admission::Close("max.connections"))); // 5 open
        drop(o);
        assert!(matches!(c.admit(ip("::1"), &[]), Admission::Close("max.connections.per.ip"))); // override 0
        let st = c.state.lock().unwrap();
        assert_eq!((st.total, st.per_ip.len()), (2, 1), "IPs without connections are forgotten");
    }

    #[test]
    fn overrides_parse() {
        let o = parse_ip_overrides("127.0.0.1:200, 2001:db8::1:5,").unwrap();
        assert_eq!((o[&ip("127.0.0.1")], o[&ip("2001:db8::1")]), (200, 5));
        assert!(parse_ip_overrides("localhost:5").is_err());
        assert!(parse_ip_overrides("1.2.3.4").is_err());
        assert!(parse_ip_overrides("1.2.3.4:-1").is_err());
        assert!(parse_ip_overrides("").unwrap().is_empty());
    }

    /// connection_creation_rate (KIP-612): the IP's own quota, else the default IP's; a burst of
    /// one second, then the rate; a throttled connection is not counted.
    #[test]
    fn connection_rate_window() {
        let q = rate_quotas(&[(None, 2.0), (Some("10.0.0.5"), 1.0), (Some("10.0.0.6"), i32::MAX as f64)]);
        assert_eq!(ip_rate(&q, ip("10.0.0.1")), Some(2.0));
        assert_eq!(ip_rate(&q, ip("::ffff:10.0.0.5")), Some(1.0));
        assert_eq!(ip_rate(&q, ip("10.0.0.6")), None, "Int.MaxValue is no quota");
        assert_eq!(ip_rate(&[], ip("10.0.0.1")), None);

        let mut st = ConnectionState::default();
        let t0 = Instant::now();
        let at = |ms| t0 + Duration::from_millis(ms);
        let a = ip("10.0.0.1");
        assert!(st.take(a, 2.0, at(0)).is_zero() && st.take(a, 2.0, at(0)).is_zero());
        let secs = |d: Duration| d.as_secs_f64();
        assert!((secs(st.take(a, 2.0, at(0))) - 0.5).abs() < 1e-6);
        assert!((secs(st.take(a, 2.0, at(100))) - 0.4).abs() < 1e-6, "the throttled one was not counted");
        assert!(st.take(a, 2.0, at(600)).is_zero());
        assert!(!st.take(a, 2.0, at(600)).is_zero());
        // Another IP has its own bucket; at rate 1 the wait is at most the one-second window.
        assert!(st.take(ip("10.0.0.2"), 2.0, at(600)).is_zero());
        assert!(st.take(ip("10.0.0.3"), 1.0, at(0)).is_zero());
        assert!((secs(st.take(ip("10.0.0.3"), 1.0, at(0))) - 1.0).abs() < 1e-6);
        // A changed quota starts afresh.
        assert!(st.take(a, 3.0, at(600)).is_zero());

        // Through admit: throttled, then accepted once the bucket refills.
        let c = Connections::new(ConnectionLimits::default());
        let q = rate_quotas(&[(Some("10.0.0.7"), 1.0)]);
        let _s = c.admit(ip("10.0.0.7"), &q);
        assert!(matches!(c.admit(ip("10.0.0.7"), &q), Admission::Throttle(d) if d > Duration::ZERO));
        assert!(matches!(c.admit(ip("10.0.0.8"), &q), Admission::Accept(_)), "no quota for this IP");
    }

    /// Bounded memory under many source addresses: idle buckets go, and a flood of fresh ones
    /// cannot grow the map past MAX_RATE_IPS.
    #[test]
    fn rate_buckets_are_evicted() {
        let t0 = Instant::now();
        let t2 = t0 + Duration::from_secs(2);
        let many = |i: usize| IpAddr::from(std::net::Ipv6Addr::from(0x2001_0db8_u128 << 96 | i as u128));
        let fill = |st: &mut ConnectionState, ips: std::ops::Range<usize>, now| {
            for i in ips {
                assert!(st.take(many(i), 1.0, now).is_zero());
            }
        };
        let mut st = ConnectionState::default();
        fill(&mut st, 0..MAX_RATE_IPS, t0);
        assert_eq!(st.rates.len(), MAX_RATE_IPS);
        // All still refilling: the map is reset instead of growing.
        st.take(many(MAX_RATE_IPS), 1.0, t0);
        assert_eq!(st.rates.len(), 1);
        // Two seconds later the first half is full again (idle) and dropped, the rest kept.
        let mut st = ConnectionState::default();
        fill(&mut st, 0..MAX_RATE_IPS / 2, t0);
        fill(&mut st, MAX_RATE_IPS / 2..MAX_RATE_IPS, t2);
        st.take(many(MAX_RATE_IPS), 1.0, t2);
        assert_eq!(st.rates.len(), MAX_RATE_IPS / 2 + 1);
    }

    /// Kafka removes idle quota sensors (inactiveSensorExpirationTimeSeconds). Before, a client
    /// rotating its client id under a client-id=<default> quota added a bucket per id for ever.
    #[test]
    fn idle_quota_buckets_are_dropped() {
        let mut entity = Entity::new();
        entity.insert(CLIENT_ID.into(), None);
        let quotas = vec![Quota { entity, values: [(PRODUCER_BYTE_RATE.to_string(), 1e9)].into_iter().collect() }];
        for i in 0..100_000 {
            record(&quotas, PRODUCER_BYTE_RATE, "User:ANONYMOUS", &format!("rotating-{i}"), 1.0);
        }
        let n = LIMITER.lock().unwrap().buckets.len();
        assert!(n < 10_000, "{n} buckets retained");
    }

    /// ClientRequestQuotaManagerTest: request time is a percentage of one second, the throttle
    /// is the excess over the quota and at most the one-second window; exempt time is not charged.
    #[test]
    fn request_percentage_throttles() {
        let mut q = vec![];
        apply(&mut q, &[(ent(&[("client-id", Some("busy"))]), REQUEST_PERCENTAGE.into(), Some(10.0))]);
        let ms = |d: Duration| d.as_millis();
        // 10% of a thread = 100 ms of handler time per second; the first 100 ms are the burst.
        assert_eq!(charge_request(&q, "u", "busy", Duration::from_millis(100), false), Duration::ZERO);
        let t = charge_request(&q, "u", "busy", Duration::from_millis(50), false);
        assert!((490..=500).contains(&ms(t)), "{t:?}");
        assert_eq!(charge_request(&q, "u", "busy", Duration::from_secs(10), false), Duration::from_secs(1), "capped");
        assert_eq!(charge_request(&q, "u", "busy", Duration::from_secs(10), true), Duration::ZERO, "exempt");
        assert_eq!(charge_request(&q, "u", "idle", Duration::from_secs(10), false), Duration::ZERO, "no quota");
    }

    /// Only polled time counts: a future that sleeps is not busy while it waits.
    #[tokio::test]
    async fn busy_counts_polls_not_waits() {
        let busy = Busy::default();
        timed(&busy, async {
            std::thread::sleep(Duration::from_millis(30));
            tokio::time::sleep(Duration::from_millis(200)).await;
            std::thread::sleep(Duration::from_millis(30));
        })
        .await;
        let b = busy.so_far();
        assert!(b >= Duration::from_millis(60) && b < Duration::from_millis(150), "{b:?}");
    }

    #[test]
    fn throttle_is_set_on_responses() {
        let mut r = ResponseKind::Metadata(MetadataResponse::default().with_throttle_time_ms(5));
        set_throttle(&mut r, 300);
        set_throttle(&mut r, 100);
        assert!(matches!(r, ResponseKind::Metadata(m) if m.throttle_time_ms == 300));
    }

    /// ControllerMutationQuotaManagerTest testStrict/testPermissiveControllerMutationQuotaViolation:
    /// rate 10, a bucket of 100, three records of 90.
    #[test]
    fn mutation_quota_strict_and_permissive() {
        let ms = |r: Result<Duration, Duration>| r.map(|d| d.as_millis()).map_err(|d| d.as_millis());
        let mut t = 100.0;
        assert_eq!(ms(mutate(&mut t, 90.0, 10.0, true)), Ok(0));
        assert_eq!(ms(mutate(&mut t, 90.0, 10.0, true)), Ok(0), "accepted: the bucket was not below zero");
        assert_eq!(ms(mutate(&mut t, 90.0, 10.0, true)), Err(8000));
        assert_eq!(t, -80.0, "a refused mutation is not recorded");
        let mut t = 100.0;
        assert_eq!(ms(mutate(&mut t, 90.0, 10.0, false)), Ok(0));
        assert_eq!(ms(mutate(&mut t, 90.0, 10.0, false)), Ok(8000));
        assert_eq!(ms(mutate(&mut t, 90.0, 10.0, false)), Ok(17000), "permissive never refuses");
    }

    /// Through Mutations: the burst is 11 seconds of quota, then strict requests get
    /// THROTTLING_QUOTA_EXCEEDED; no quota, no limit.
    #[test]
    fn mutations_per_client() {
        let mut q = vec![];
        apply(&mut q, &[(ent(&[("client-id", Some("mut-test"))]), CONTROLLER_MUTATION_RATE.into(), Some(1.0))]);
        let mut m = Mutations::new(&q, "u", "mut-test", true);
        assert!(m.record(11).is_ok() && m.record(1).is_ok(), "11 tokens, then one below zero is still allowed");
        assert_eq!(m.record(1).unwrap_err().0, THROTTLING_QUOTA_EXCEEDED);
        assert!(m.finish(0) > 900, "about one second to get back to zero");
        let mut free = Mutations::new(&q, "u", "other", true);
        assert!((0..100).all(|_| free.record(1000).is_ok()) && free.finish(0) == 0);
    }
}
