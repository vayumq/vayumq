//! Incremental fetch sessions (KIP-227; Kafka's `FetchSession.java`, `FetchManager.newContext`).
//! A consumer sends its whole partition list once (epoch 0), the broker keeps it under a session
//! id, and later fetches (epoch 1, 2, ...) carry only partitions whose fetch position changed,
//! plus partitions to forget. The response then holds only partitions with something to say: new
//! records, a new high watermark or log start offset, or an error. Without a session (epoch -1)
//! nothing changes from a plain fetch.
//!
//! `begin` turns any request into a plain one over the session's partitions (so authorization,
//! quotas and the fetch itself are unchanged) and `finish` trims the response and updates the
//! cache. Sessions are per broker, bounded (`MAX_SESSIONS`; see `Cache::make_room` for eviction), and
//! belong to the principal that created them.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::{FetchRequest, FetchResponse, TopicName};
use kafka_protocol::protocol::StrBytes;

/// Kafka's max.incremental.fetch.session.cache.slots.
const MAX_SESSIONS: usize = 1000;
/// Kafka's min.incremental.fetch.session.eviction.ms.
const EVICTION: Duration = Duration::from_secs(120);
const FINAL_EPOCH: i32 = -1;
const INITIAL_EPOCH: i32 = 0;
pub const FETCH_SESSION_ID_NOT_FOUND: i16 = 70;
pub const INVALID_FETCH_SESSION_EPOCH: i16 = 71;

/// What a request is, and what `finish` does with its response.
#[derive(Debug, PartialEq)]
pub enum Ctx {
    /// No session: answer as a plain fetch, session id 0.
    Sessionless,
    /// A new session with every partition of the request; the response lists them all.
    Full(i32),
    /// An existing session: the response lists only partitions with news.
    Incremental(i32),
    /// Answer with this top-level error and nothing else.
    Error(i16),
}

#[derive(Clone)]
struct Cached {
    req: FetchPartition,
    high_watermark: i64,
    log_start: i64,
}

struct Session {
    principal: String,
    /// The epoch the next request must carry.
    epoch: i32,
    parts: BTreeMap<(String, i32), Cached>,
    created: Instant,
    used: Instant,
}

#[derive(Default)]
struct Cache {
    sessions: HashMap<i32, Session>,
}

impl Cache {
    /// FetchSessionCacheShard.tryEvict: when full, a new session of `size` partitions may evict
    /// a stale one (idle over EVICTION) or, among sessions older than EVICTION, the smallest if
    /// it is smaller. No follower sessions here (replication has its own RPC), so no privileged
    /// class. Returns whether there is room.
    fn make_room(&mut self, size: usize, now: Instant) -> bool {
        if self.sessions.len() < MAX_SESSIONS {
            return true;
        }
        let age = |t: Instant| now.saturating_duration_since(t);
        let lru = self.sessions.iter().min_by_key(|(_, s)| s.used).filter(|(_, s)| age(s.used) > EVICTION);
        let victim = lru.or_else(|| {
            self.sessions
                .iter()
                .filter(|(_, s)| age(s.created) > EVICTION)
                .min_by_key(|(id, s)| (s.parts.len(), **id))
                .filter(|(_, s)| size > s.parts.len())
        });
        let Some(id) = victim.map(|(id, _)| *id) else { return false };
        self.sessions.remove(&id);
        true
    }
}

static CACHE: Mutex<Option<Cache>> = Mutex::new(None);

fn next_epoch(e: i32) -> i32 {
    if e == i32::MAX { 1 } else { e + 1 }
}

fn key(t: &FetchTopic, p: &FetchPartition) -> (String, i32) {
    (t.topic.to_string(), p.partition)
}

/// Rewrites `req` into a plain fetch over the session's partitions (see the module docs).
pub fn begin(req: &mut FetchRequest, principal: &str) -> Ctx {
    let mut guard = CACHE.lock().unwrap();
    begin_in(guard.get_or_insert_with(Cache::default), Instant::now(), req, principal)
}

fn begin_in(cache: &mut Cache, now: Instant, req: &mut FetchRequest, principal: &str) -> Ctx {
    let (id, epoch) = (req.session_id, req.session_epoch);
    if epoch == FINAL_EPOCH || epoch == INITIAL_EPOCH {
        if id != 0 {
            cache.sessions.remove(&id); // closing it (or replacing it with a new one)
        }
        if epoch == FINAL_EPOCH {
            return Ctx::Sessionless;
        }
        let new_id = loop {
            let id = uuid::Uuid::new_v4().as_u128() as i32;
            if id > 0 && !cache.sessions.contains_key(&id) {
                break id;
            }
        };
        let mut parts = BTreeMap::new();
        for t in &req.topics {
            for p in &t.partitions {
                parts.insert(key(t, p), Cached { req: p.clone(), high_watermark: -1, log_start: -1 });
            }
        }
        if !cache.make_room(parts.len(), now) {
            return Ctx::Sessionless; // answered in full, session id 0
        }
        let s = Session {
            principal: principal.to_string(),
            epoch: next_epoch(INITIAL_EPOCH),
            parts,
            created: now,
            used: now,
        };
        tracing::debug!("fetch session {new_id}: {} partitions for {principal}", s.parts.len());
        cache.sessions.insert(new_id, s);
        return Ctx::Full(new_id);
    }
    let Some(s) = cache.sessions.get_mut(&id).filter(|s| s.principal == principal) else {
        return Ctx::Error(FETCH_SESSION_ID_NOT_FOUND);
    };
    if s.epoch != epoch {
        tracing::debug!("fetch session {id}: epoch {epoch}, expected {}", s.epoch);
        return Ctx::Error(INVALID_FETCH_SESSION_EPOCH);
    }
    tracing::trace!("fetch session {id}: incremental epoch {epoch}");
    s.epoch = next_epoch(epoch);
    s.used = now;
    for t in &req.topics {
        for p in &t.partitions {
            let c = s.parts.entry(key(t, p)).or_insert(Cached { req: p.clone(), high_watermark: -1, log_start: -1 });
            c.req = p.clone();
        }
    }
    for f in &req.forgotten_topics_data {
        for p in &f.partitions {
            s.parts.remove(&(f.topic.to_string(), *p));
        }
    }
    req.forgotten_topics_data.clear();
    let mut topics: BTreeMap<&str, Vec<FetchPartition>> = BTreeMap::new();
    for ((topic, _), c) in &s.parts {
        topics.entry(topic).or_default().push(c.req.clone());
    }
    req.topics = topics
        .into_iter()
        .map(|(t, parts)| {
            FetchTopic::default().with_topic(TopicName(StrBytes::from_string(t.into()))).with_partitions(parts)
        })
        .collect();
    Ctx::Incremental(id)
}

/// Sets the session id, records what each partition last said, and for an incremental session
/// drops partitions that have nothing new (Kafka's `CachedPartition.maybeUpdateResponseData`).
pub fn finish(ctx: &Ctx, resp: &mut FetchResponse) {
    let id = match ctx {
        Ctx::Sessionless => return,
        Ctx::Error(code) => {
            resp.error_code = *code;
            resp.responses.clear();
            return;
        }
        Ctx::Full(id) | Ctx::Incremental(id) => *id,
    };
    resp.session_id = id;
    let incremental = matches!(ctx, Ctx::Incremental(_));
    let mut guard = CACHE.lock().unwrap();
    // Evicted or closed meanwhile: the next request will find out.
    let Some(s) = guard.as_mut().and_then(|c| c.sessions.get_mut(&id)) else { return };
    for t in &mut resp.responses {
        let topic = t.topic.to_string();
        t.partitions.retain(|p| {
            let Some(c) = s.parts.get_mut(&(topic.clone(), p.partition_index)) else { return true };
            let mut respond = p.records.as_ref().is_some_and(|r| !r.is_empty());
            if c.high_watermark != p.high_watermark {
                c.high_watermark = p.high_watermark;
                respond = true;
            }
            if c.log_start != p.log_start_offset {
                c.log_start = p.log_start_offset;
                respond = true;
            }
            if p.error_code != 0 {
                c.high_watermark = -1; // so the partition is sent again once the error clears
                respond = true;
            }
            respond || !incremental
        });
    }
    resp.responses.retain(|t| !t.partitions.is_empty());
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use kafka_protocol::messages::fetch_request::ForgottenTopic;
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};

    fn part(p: i32, offset: i64) -> FetchPartition {
        FetchPartition::default().with_partition(p).with_fetch_offset(offset).with_partition_max_bytes(1 << 20)
    }
    fn topic(name: &str, parts: Vec<FetchPartition>) -> FetchTopic {
        FetchTopic::default().with_topic(TopicName(StrBytes::from_string(name.into()))).with_partitions(parts)
    }
    fn resp(parts: &[(i32, i64, bool)]) -> FetchResponse {
        let ps = parts
            .iter()
            .map(|(p, hw, data)| {
                PartitionData::default()
                    .with_partition_index(*p)
                    .with_high_watermark(*hw)
                    .with_records(data.then(|| Bytes::from_static(b"x")))
            })
            .collect();
        FetchResponse::default().with_responses(vec![
            FetchableTopicResponse::default().with_topic(TopicName(StrBytes::from_static_str("t"))).with_partitions(ps),
        ])
    }
    fn listed(r: &FetchResponse) -> Vec<i32> {
        r.responses.iter().flat_map(|t| t.partitions.iter().map(|p| p.partition_index)).collect()
    }

    /// FetchSessionTest-style walk through a session's life: full, incremental (only changed
    /// partitions answered, positions remembered), forgotten partitions, wrong epoch, wrong
    /// principal, closing.
    #[test]
    fn incremental_session_lifecycle() {
        let mut full =
            FetchRequest::default().with_session_epoch(0).with_topics(vec![topic("t", vec![part(0, 5), part(1, 7)])]);
        let Ctx::Full(id) = begin(&mut full, "alice") else { panic!("full session") };
        let mut r = resp(&[(0, 10, true), (1, 7, false)]);
        finish(&Ctx::Full(id), &mut r);
        assert_eq!((r.session_id, listed(&r)), (id, vec![0, 1]), "a full response lists every partition");

        // Epoch 1: partition 0 moved on; partition 1 is unchanged and not in the request.
        let mut inc = FetchRequest::default()
            .with_session_id(id)
            .with_session_epoch(1)
            .with_topics(vec![topic("t", vec![part(0, 10)])]);
        assert_eq!(begin(&mut inc, "alice"), Ctx::Incremental(id));
        let offsets: Vec<_> = inc.topics[0].partitions.iter().map(|p| (p.partition, p.fetch_offset)).collect();
        assert_eq!(offsets, [(0, 10), (1, 7)], "the fetch covers the whole session, positions remembered");
        let mut r = resp(&[(0, 10, false), (1, 9, false)]);
        finish(&Ctx::Incremental(id), &mut r);
        assert_eq!(listed(&r), [1], "only the partition whose high watermark moved");

        // Epoch 2: nothing changed at all -> empty response; then forget partition 1.
        let mut inc = FetchRequest::default().with_session_id(id).with_session_epoch(2);
        begin(&mut inc, "alice");
        let mut r = resp(&[(0, 10, false), (1, 9, false)]);
        finish(&Ctx::Incremental(id), &mut r);
        assert!(r.responses.is_empty());
        let forget =
            ForgottenTopic::default().with_topic(TopicName(StrBytes::from_static_str("t"))).with_partitions(vec![1]);
        let mut inc =
            FetchRequest::default().with_session_id(id).with_session_epoch(3).with_forgotten_topics_data(vec![forget]);
        begin(&mut inc, "alice");
        assert_eq!(inc.topics[0].partitions.len(), 1);

        // An error is always reported, and the partition is reported again once it clears.
        let mut r = resp(&[(0, 10, false)]);
        r.responses[0].partitions[0].error_code = 6;
        finish(&Ctx::Incremental(id), &mut r);
        assert_eq!(listed(&r), [0]);
        let mut inc = FetchRequest::default().with_session_id(id).with_session_epoch(4);
        begin(&mut inc, "alice");
        let mut r = resp(&[(0, 10, false)]);
        finish(&Ctx::Incremental(id), &mut r);
        assert_eq!(listed(&r), [0], "re-sent after the error");

        // Wrong epoch, someone else's session, unknown id.
        let mut bad = FetchRequest::default().with_session_id(id).with_session_epoch(9);
        assert_eq!(begin(&mut bad, "alice"), Ctx::Error(INVALID_FETCH_SESSION_EPOCH));
        let mut other = FetchRequest::default().with_session_id(id).with_session_epoch(5);
        assert_eq!(begin(&mut other, "mallory"), Ctx::Error(FETCH_SESSION_ID_NOT_FOUND));
        let mut r = resp(&[(0, 10, true)]);
        finish(&Ctx::Error(FETCH_SESSION_ID_NOT_FOUND), &mut r);
        assert_eq!((r.error_code, r.responses.len()), (FETCH_SESSION_ID_NOT_FOUND, 0));

        // Epoch -1 closes it and fetches without a session.
        let mut close = FetchRequest::default()
            .with_session_id(id)
            .with_session_epoch(-1)
            .with_topics(vec![topic("t", vec![part(0, 10)])]);
        assert_eq!(begin(&mut close, "alice"), Ctx::Sessionless);
        let mut again = FetchRequest::default().with_session_id(id).with_session_epoch(5);
        assert_eq!(begin(&mut again, "alice"), Ctx::Error(FETCH_SESSION_ID_NOT_FOUND));
        assert_eq!(next_epoch(i32::MAX), 1);
    }

    /// D12, FetchSessionTest.testFetchSessionExpiration/testPrivilegedSessionHandling-style: a
    /// full cache only gives way to a stale session (idle over 2 minutes) or, among sessions
    /// older than that, a smaller one. A client opening sessions in a loop gets none, and the
    /// consumers keep theirs.
    #[test]
    fn full_cache_evicts_only_stale_or_smaller_sessions() {
        let t0 = Instant::now();
        let mut cache = Cache::default();
        let open = |cache: &mut Cache, now, n: i32| {
            let parts = (0..n).map(|p| part(p, 0)).collect();
            let mut req = FetchRequest::default().with_session_epoch(0).with_topics(vec![topic("t", parts)]);
            begin_in(cache, now, &mut req, "u")
        };
        for _ in 0..MAX_SESSIONS {
            assert!(matches!(open(&mut cache, t0, 2), Ctx::Full(_)));
        }
        let ids: Vec<i32> = cache.sessions.keys().copied().collect();
        let soon = t0 + Duration::from_secs(1);
        assert_eq!(open(&mut cache, soon, 2), Ctx::Sessionless, "nothing evictable yet");
        assert_eq!(open(&mut cache, soon, 3), Ctx::Sessionless, "fresh sessions are not evictable");
        assert!(ids.iter().all(|id| cache.sessions.contains_key(id)));
        // Old but still used: only a bigger session may take a slot.
        let later = t0 + EVICTION + Duration::from_secs(1);
        for s in cache.sessions.values_mut() {
            s.used = later;
        }
        assert_eq!(open(&mut cache, later, 2), Ctx::Sessionless, "same size does not evict");
        assert!(matches!(open(&mut cache, later, 3), Ctx::Full(_)));
        // Idle for longer than EVICTION: stale, evicted for anyone.
        let much_later = later + EVICTION + Duration::from_secs(1);
        assert!(matches!(open(&mut cache, much_later, 1), Ctx::Full(_)));
        assert_eq!(cache.sessions.len(), MAX_SESSIONS);
    }
}
