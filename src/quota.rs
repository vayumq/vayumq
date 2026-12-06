// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Client quotas (KIP-13, KIP-55; Kafka's ClientQuotaControlManager, ClientQuotasImage and
//! ClientQuotaManager): `producer_byte_rate` and `consumer_byte_rate` per user, client id or both,
//! each with defaults. AlterClientQuotas changes them (through Raft in a cluster, like ACLs),
//! DescribeClientQuotas lists them, and Produce/Fetch are throttled: the response carries
//! `throttle_time_ms` and the connection reads nothing more until it has passed (KIP-219). A fetch
//! is capped at one second of its quota and still delivered when it puts the client over; the
//! throttle that follows keeps the rate (Kafka answers a fetch that is over quota empty, which
//! needs its larger window to avoid starving).
// Limits: no `request_percentage`, `controller_mutation_rate` or IP (connection rate) quotas; the
// rate is a token bucket holding one second of quota, not Kafka's 11 one-second samples (the same
// long-run rate, smaller bursts); quotas are per broker, as in Kafka.

use std::collections::{BTreeMap, HashMap};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use kafka_protocol::messages::alter_client_quotas_response::{EntityData, EntryData as AlterClientQuotasEntryResponse};
use kafka_protocol::messages::describe_client_quotas_response::{EntityData as DescEntity, EntryData, ValueData};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use serde::{Deserialize, Serialize};

pub const PRODUCER_BYTE_RATE: &str = "producer_byte_rate";
pub const CONSUMER_BYTE_RATE: &str = "consumer_byte_rate";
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
        if t == IP {
            return Err((UNSUPPORTED_VERSION, "IP (connection rate) quotas are not supported".into()));
        }
        if t != USER && t != CLIENT_ID {
            return bad(format!("Unhandled client quota entity type: {t}"));
        }
        if c.entity_name.as_deref() == Some("") {
            return bad(format!("Empty {t} not supported"));
        }
        entity.insert(t, c.entity_name.as_ref().map(|n| n.to_string()));
    }
    let mut ops = vec![];
    for op in &e.ops {
        let key = op.key.to_string();
        if op.remove {
            ops.push((entity.clone(), key, None));
            continue;
        }
        if key != PRODUCER_BYTE_RATE && key != CONSUMER_BYTE_RATE {
            return bad(format!(
                "Invalid configuration key {key} (supported: {PRODUCER_BYTE_RATE}, {CONSUMER_BYTE_RATE})"
            ));
        }
        let v = op.value;
        if !v.is_finite() {
            return bad(format!("Quota {key} must be a finite number"));
        }
        if v <= 0.0 {
            return bad(format!("Quota {key} must be greater than 0"));
        }
        if v > i64::MAX as f64 {
            return bad(format!("Proposed value for {key} is too large for a LONG."));
        }
        if (v % 1.0).abs() > 1e-6 {
            return bad(format!("{key} cannot be a fractional value."));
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
    muted: HashMap<u64, Instant>,
}

static LIMITER: LazyLock<Mutex<Limiter>> = LazyLock::new(Mutex::default);

/// Count `bytes` against the quota for (user, client) and return the throttle time: how long
/// until the bucket is back to zero (Kafka: (rate - quota) / quota * window, the same excess bytes
/// over the quota). Zero without a quota.
pub fn record(quotas: &[Quota], key: &'static str, user: &str, client: &str, bytes: usize) -> Duration {
    let Some((rate, (bu, bc))) = resolve(quotas, user, client, key) else { return Duration::ZERO };
    let now = Instant::now();
    let mut l = LIMITER.lock().unwrap();
    let b = l.buckets.entry((key, bu, bc)).or_insert((rate, rate, now));
    if b.0 != rate {
        *b = (rate, rate, now); // a changed quota starts afresh
    }
    b.1 = (b.1 + (now - b.2).as_secs_f64() * rate).min(rate);
    b.2 = now;
    b.1 -= bytes as f64;
    if b.1 >= 0.0 { Duration::ZERO } else { Duration::from_secs_f64(-b.1 / rate) }
}

/// Mute a connection for `d` (KIP-219: the throttled response goes out at once, the channel then
/// reads nothing until the throttle time has passed).
pub fn mute(conn: u64, d: Duration) {
    if !d.is_zero() {
        let until = Instant::now() + d;
        let mut l = LIMITER.lock().unwrap();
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
        assert_eq!(code(entry(&[("ip", Some("1.2.3.4"))], &[])), UNSUPPORTED_VERSION);
        assert_eq!(code(entry(&[("user", None)], &[("request_percentage", 50.0, false)])), INVALID_REQUEST);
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
        for (e, v) in [
            (ent(&[("user", Some("a"))]), 1.0),
            (ent(&[("user", None)]), 2.0),
            (ent(&[("user", Some("a")), ("client-id", Some("c"))]), 3.0),
            (ent(&[("client-id", Some("c"))]), 4.0),
        ] {
            apply(&mut q, &[(e, PRODUCER_BYTE_RATE.into(), Some(v))]);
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
        assert_eq!(d(&[], false), vec![1, 2, 3, 4]);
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
    }

    #[test]
    fn throttle_is_excess_bytes_over_quota() {
        let mut q = vec![];
        apply(&mut q, &[(ent(&[("client-id", Some("throttle-test"))]), PRODUCER_BYTE_RATE.into(), Some(1000.0))]);
        assert_eq!(record(&q, PRODUCER_BYTE_RATE, "u", "throttle-test", 1000), Duration::ZERO); // one second of burst
        let t = record(&q, PRODUCER_BYTE_RATE, "u", "throttle-test", 500);
        assert!(t > Duration::from_millis(450) && t <= Duration::from_millis(500), "{t:?}");
        assert_eq!(record(&q, PRODUCER_BYTE_RATE, "u", "other", 1 << 30), Duration::ZERO, "no quota, no throttle");
    }
}
