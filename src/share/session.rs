// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Share sessions on a partition leader (KIP-932): which partitions a member fetches here and
//! the epoch of its next request. Follows Kafka's SharePartitionManager.newContext /
//! acknowledgeSessionUpdate, server/.../share/session/ShareSessionCache.java and ShareSession.java:
//!
//! - epoch 0 opens a session (replacing any old one) with the request's partitions;
//!   acknowledgements are not allowed in it (INVALID_REQUEST);
//! - epoch -1 closes it (acknowledgements only, then the member's records are released);
//! - any other epoch must equal the session's (INVALID_SHARE_SESSION_EPOCH; SHARE_SESSION_NOT_FOUND
//!   without a session), adds/forgets partitions and moves the epoch on (wrapping to 1);
//! - a session belongs to the connection that opened it: when that connection closes the session
//!   ends and the member's records are released at once (ClientConnectionDisconnectListener).

use std::collections::HashMap;

use uuid::Uuid;

const INVALID_REQUEST: i16 = 42;
const SHARE_SESSION_NOT_FOUND: i16 = 122;
const INVALID_SHARE_SESSION_EPOCH: i16 = 123;
const SHARE_SESSION_LIMIT_REACHED: i16 = 133;

/// Kafka's group.share.max.share.sessions default.
const MAX_SESSIONS: usize = 2000;

pub type Part = (Uuid, i32);

pub struct Session {
    pub epoch: i32,
    pub parts: Vec<Part>,
    pub conn: u64,
}

/// What one ShareFetch does with the session.
#[derive(Debug, PartialEq)]
pub enum Ctx {
    /// New session: fetch these partitions, answer every one of them.
    Full(Vec<Part>),
    /// Existing session: fetch all its partitions, answer only those with something to say.
    Incremental(Vec<Part>),
    /// Closing: acknowledge, release, fetch nothing.
    Final,
}

fn next_epoch(e: i32) -> i32 {
    if e < 0 {
        0
    } else if e == i32::MAX {
        1
    } else {
        e + 1
    }
}

#[derive(Default)]
pub struct Sessions {
    map: HashMap<(String, String), Session>,
}

impl Sessions {
    #[allow(clippy::too_many_arguments)]
    pub fn fetch(
        &mut self,
        group: &str,
        member: &str,
        epoch: i32,
        want: &[Part],
        forget: &[Part],
        has_acks: bool,
        conn: u64,
    ) -> Result<Ctx, i16> {
        let key = (group.to_string(), member.to_string());
        match epoch {
            0 => {
                if has_acks {
                    return Err(INVALID_REQUEST);
                }
                self.map.remove(&key);
                if self.map.len() >= MAX_SESSIONS {
                    return Err(SHARE_SESSION_LIMIT_REACHED);
                }
                let mut parts = want.to_vec();
                parts.dedup();
                self.map.insert(key, Session { epoch: 1, parts: parts.clone(), conn });
                Ok(Ctx::Full(parts))
            }
            -1 => self.map.get(&key).map(|_| Ctx::Final).ok_or(SHARE_SESSION_NOT_FOUND),
            e => {
                let s = self.map.get_mut(&key).ok_or(SHARE_SESSION_NOT_FOUND)?;
                if s.epoch != e {
                    return Err(INVALID_SHARE_SESSION_EPOCH);
                }
                for p in want {
                    if !s.parts.contains(p) {
                        s.parts.push(*p);
                    }
                }
                s.parts.retain(|p| !forget.contains(p));
                s.epoch = next_epoch(s.epoch);
                Ok(Ctx::Incremental(s.parts.clone()))
            }
        }
    }

    /// ShareAcknowledge: the epoch must be the session's (not 0); -1 leaves it for `remove`.
    pub fn acknowledge(&mut self, group: &str, member: &str, epoch: i32) -> Result<(), i16> {
        if epoch == 0 {
            return Err(INVALID_SHARE_SESSION_EPOCH);
        }
        let s = self.map.get_mut(&(group.to_string(), member.to_string())).ok_or(SHARE_SESSION_NOT_FOUND)?;
        if epoch == -1 {
            return Ok(());
        }
        if s.epoch != epoch {
            return Err(INVALID_SHARE_SESSION_EPOCH);
        }
        s.epoch = next_epoch(s.epoch);
        Ok(())
    }

    pub fn remove(&mut self, group: &str, member: &str) -> Option<Session> {
        self.map.remove(&(group.to_string(), member.to_string()))
    }

    /// The connection closed: its sessions end. Returns (group, member, partitions) of each.
    pub fn disconnected(&mut self, conn: u64) -> Vec<(String, String, Vec<Part>)> {
        let gone: Vec<(String, String)> =
            self.map.iter().filter(|(_, s)| s.conn == conn).map(|(k, _)| k.clone()).collect();
        gone.into_iter().filter_map(|k| self.map.remove(&k).map(|s| (k.0, k.1, s.parts))).collect()
    }

    /// Does any member of the group still have a session here?
    pub fn group_active(&self, group: &str) -> bool {
        self.map.keys().any(|(g, _)| g == group)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SharePartitionManagerTest.testNewContext* / testAcknowledgeSessionUpdate*: the session
    /// epoch rules of KIP-932.
    #[test]
    fn epochs() {
        let (a, b) = ((Uuid::new_v4(), 0), (Uuid::new_v4(), 1));
        let mut s = Sessions::default();
        assert_eq!(s.fetch("g", "m", 1, &[a], &[], false, 7), Err(SHARE_SESSION_NOT_FOUND));
        assert_eq!(s.fetch("g", "m", -1, &[], &[], false, 7), Err(SHARE_SESSION_NOT_FOUND));
        assert_eq!(s.fetch("g", "m", 0, &[a], &[], true, 7), Err(INVALID_REQUEST), "acks in an initial fetch");
        assert_eq!(s.fetch("g", "m", 0, &[a], &[], false, 7), Ok(Ctx::Full(vec![a])));
        assert_eq!(s.fetch("g", "m", 2, &[], &[], false, 7), Err(INVALID_SHARE_SESSION_EPOCH));
        assert_eq!(s.fetch("g", "m", 1, &[b], &[], true, 7), Ok(Ctx::Incremental(vec![a, b])));
        assert_eq!(s.acknowledge("g", "m", 0), Err(INVALID_SHARE_SESSION_EPOCH));
        assert_eq!(s.acknowledge("g", "m", 1), Err(INVALID_SHARE_SESSION_EPOCH), "already used");
        assert_eq!(s.acknowledge("g", "m", 2), Ok(()));
        assert_eq!(s.fetch("g", "m", 3, &[], &[a], false, 7), Ok(Ctx::Incremental(vec![b])));
        assert_eq!(s.acknowledge("g", "m", -1), Ok(()));
        assert_eq!(s.fetch("g", "m", -1, &[], &[], true, 7), Ok(Ctx::Final));
        assert_eq!(s.remove("g", "m").map(|x| x.parts), Some(vec![b]));
        assert_eq!(s.acknowledge("g", "m", 4), Err(SHARE_SESSION_NOT_FOUND));
        // A new initial epoch replaces a session; epochs wrap to 1.
        s.fetch("g", "m", 0, &[a], &[], false, 7).unwrap();
        s.map.get_mut(&("g".into(), "m".into())).unwrap().epoch = i32::MAX;
        s.fetch("g", "m", i32::MAX, &[], &[], false, 7).unwrap();
        assert_eq!(s.fetch("g", "m", 1, &[], &[], false, 7), Ok(Ctx::Incremental(vec![a])));
        s.fetch("g", "m", 0, &[b], &[], false, 7).unwrap();
        assert_eq!(s.fetch("g", "m", 1, &[], &[], false, 7), Ok(Ctx::Incremental(vec![b])));
    }

    /// A closed connection ends the sessions it opened, not one re-opened on another connection.
    #[test]
    fn disconnect() {
        let a = (Uuid::new_v4(), 0);
        let mut s = Sessions::default();
        s.fetch("g", "m1", 0, &[a], &[], false, 1).unwrap();
        s.fetch("g", "m2", 0, &[a], &[], false, 1).unwrap();
        s.fetch("g", "m2", 0, &[a], &[], false, 2).unwrap();
        assert_eq!(s.disconnected(1), vec![("g".into(), "m1".into(), vec![a])]);
        assert!(s.group_active("g"));
        assert_eq!(s.disconnected(2).len(), 1);
        assert!(!s.group_active("g"));
    }
}
