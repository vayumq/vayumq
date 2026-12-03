// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Cluster metadata: what every node replicates through Raft, and the pure rules that change it.
//! The role of Kafka's KRaft metadata log (BrokerRegistrationRecord, TopicRecord, PartitionRecord,
//! PartitionChangeRecord) and of the controller code that writes it:
//! `metadata/.../ReplicationControlManager.java` (createTopic, handleBrokerFenced /
//! handleBrokerUnfenced, alterPartition), `PartitionChangeBuilder.java` (electLeader: the first
//! replica, in replica order, that is in the ISR and not fenced; unclean election never) and
//! `StripedReplicaPlacer.java` (replicas spread round-robin over live brokers).
//!
//! No I/O here. `Meta::apply` runs with the same commands in the same order on every node, so
//! every node ends with the same state; it must stay deterministic (no clocks, no randomness:
//! topic ids are chosen by the proposer and travel in the command).
//!
//! Invariants: a partition's leader is in its ISR or is NO_LEADER; the ISR is never empty (the
//! last member stays, leaderless, until it comes back: KIP-966's "last known leader"); the leader
//! epoch grows on every leader change, the partition epoch on every change.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::Users;
use crate::auth::acl::{Acl, Filter};
use crate::auth::scram::{Credential, Mechanism};

pub const NO_LEADER: i32 = -1;

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const TOPIC_ALREADY_EXISTS: i16 = 36;
const INVALID_PARTITIONS: i16 = 37;
const INVALID_REPLICATION_FACTOR: i16 = 38;
const INVALID_REQUEST: i16 = 42;
const FENCED_LEADER_EPOCH: i16 = 74;
const INELIGIBLE_REPLICA: i16 = 107;
const INVALID_UPDATE_VERSION: i16 = 108;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Meta {
    pub brokers: BTreeMap<i32, Broker>,
    pub topics: BTreeMap<String, Topic>,
    /// Ids of deleted topics, so a node that was down drops its local copy (and only that).
    pub deleted: BTreeSet<Uuid>,
    /// SCRAM users and ACLs, the same on every node (Kafka keeps them in the metadata log as
    /// UserScramCredentialRecord / AccessControlEntryRecord). Only salted keys, never passwords.
    #[serde(default)]
    pub users: Users,
    #[serde(default)]
    pub acls: Vec<Acl>,
    /// Nodes that have imported their pre-cluster `users.json` / `acls.json` (once each, so a
    /// node restarting with an old file never brings back a user or ACL deleted since).
    #[serde(default)]
    pub imported: BTreeSet<i32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Broker {
    pub host: String,
    pub port: i32,
    /// Missed its heartbeats: leads nothing, in no ISR it could leave.
    pub fenced: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Topic {
    pub id: Uuid,
    /// Config overrides (as `<topic>.topic` stores them).
    pub configs: BTreeMap<String, String>,
    pub parts: Vec<Part>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Part {
    pub replicas: Vec<i32>,
    pub leader: i32,
    pub leader_epoch: i32,
    pub isr: Vec<i32>,
    /// Bumped on every change (Kafka's partition epoch), so a stale ISR change is refused.
    pub epoch: i32,
}

/// A change to the metadata. Proposed to the Raft leader (the controller), applied everywhere.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Cmd {
    /// A broker registers or comes back from being fenced (BrokerRegistration + unfence).
    BrokerUp {
        node: i32,
        host: String,
        port: i32,
    },
    /// A broker missed its heartbeats (BrokerHeartbeat session timeout).
    Fence {
        node: i32,
    },
    CreateTopic {
        name: String,
        id: Uuid,
        partitions: i32,
        replication_factor: i32,
        configs: BTreeMap<String, String>,
    },
    DeleteTopic {
        name: String,
    },
    AddPartitions {
        name: String,
        total: i32,
    },
    /// Replaces the topic's config overrides.
    SetConfigs {
        name: String,
        configs: BTreeMap<String, String>,
    },
    /// A partition leader changes its ISR (AlterPartition); epochs guard against stale requests.
    AlterIsr {
        topic: String,
        partition: i32,
        leader: i32,
        leader_epoch: i32,
        epoch: i32,
        isr: Vec<i32>,
    },
    /// Add, replace (Some) or remove (None) SCRAM credentials (AlterUserScramCredentials).
    AlterUsers {
        ops: Vec<(String, Mechanism, Option<Credential>)>,
    },
    /// CreateAcls adds exact entries; DeleteAcls sends its filters, matched here against the
    /// replicated ACLs (as Kafka's controller does), so an ACL another node added a moment ago
    /// is not missed by a node whose copy is behind.
    AlterAcls {
        add: Vec<Acl>,
        remove_matching: Vec<Filter>,
    },
    /// A node's local users/ACLs from before it joined the cluster, merged in once per node;
    /// what the cluster already has wins.
    ImportSecurity {
        node: i32,
        users: Users,
        acls: Vec<Acl>,
    },
}

/// Ok, or a Kafka error code and message.
pub type Reply = Result<(), (i16, String)>;

fn err(code: i16, msg: impl Into<String>) -> Reply {
    Err((code, msg.into()))
}

impl Meta {
    /// Unfenced brokers, by id.
    pub fn live(&self) -> Vec<i32> {
        self.brokers.iter().filter(|(_, b)| !b.fenced).map(|(id, _)| *id).collect()
    }

    pub fn apply(&mut self, cmd: &Cmd) -> Reply {
        match cmd {
            Cmd::BrokerUp { node, host, port } => {
                self.brokers.insert(*node, Broker { host: host.clone(), port: *port, fenced: false });
                // Leaderless partitions whose last ISR member is back get it as leader.
                for p in self.parts_mut() {
                    if p.leader == NO_LEADER && p.isr.contains(node) {
                        p.leader = *node;
                        p.leader_epoch += 1;
                        p.epoch += 1;
                    }
                }
                Ok(())
            }
            Cmd::Fence { node } => {
                let Some(b) = self.brokers.get_mut(node) else { return Ok(()) };
                b.fenced = true;
                let fenced: BTreeSet<i32> = self.brokers.iter().filter(|(_, b)| b.fenced).map(|(id, _)| *id).collect();
                for p in self.parts_mut() {
                    let mut changed = false;
                    if p.isr.len() > 1 && p.isr.contains(node) {
                        p.isr.retain(|r| r != node);
                        changed = true;
                    }
                    if p.leader == *node {
                        p.leader = elect(p, &fenced);
                        p.leader_epoch += 1;
                        changed = true;
                    }
                    if changed {
                        p.epoch += 1;
                    }
                }
                Ok(())
            }
            Cmd::CreateTopic { name, id, partitions, replication_factor, configs } => {
                if self.topics.contains_key(name) {
                    return err(TOPIC_ALREADY_EXISTS, format!("Topic '{name}' already exists."));
                }
                if *partitions < 1 {
                    return err(INVALID_PARTITIONS, "Number of partitions was set to an invalid non-positive value.");
                }
                let parts = self.place(name, 0, *partitions, *replication_factor)?;
                self.topics.insert(name.clone(), Topic { id: *id, configs: configs.clone(), parts });
                Ok(())
            }
            Cmd::DeleteTopic { name } => {
                let Some(t) = self.topics.remove(name) else {
                    return err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown topic {name}"));
                };
                self.deleted.insert(t.id);
                Ok(())
            }
            Cmd::AddPartitions { name, total } => {
                let Some(t) = self.topics.get(name) else {
                    return err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown topic {name}"));
                };
                let have = t.parts.len() as i32;
                if *total <= have {
                    return err(
                        INVALID_PARTITIONS,
                        format!("Topic currently has {have} partitions, {total} would not be an increase."),
                    );
                }
                let rf = t.parts[0].replicas.len() as i32;
                let new = self.place(name, have, total - have, rf)?;
                self.topics.get_mut(name).expect("invariant: looked up above").parts.extend(new);
                Ok(())
            }
            Cmd::SetConfigs { name, configs } => match self.topics.get_mut(name) {
                Some(t) => {
                    t.configs = configs.clone();
                    Ok(())
                }
                None => err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown topic {name}")),
            },
            Cmd::AlterIsr { topic, partition, leader, leader_epoch, epoch, isr } => {
                let fenced: BTreeSet<i32> = self.brokers.iter().filter(|(_, b)| b.fenced).map(|(id, _)| *id).collect();
                let Some(p) = self.topics.get_mut(topic).and_then(|t| t.parts.get_mut(*partition as usize)) else {
                    return err(UNKNOWN_TOPIC_OR_PARTITION, format!("unknown partition {topic}-{partition}"));
                };
                if p.leader != *leader {
                    return err(NOT_LEADER_OR_FOLLOWER, format!("{leader} is not the leader"));
                }
                if p.leader_epoch != *leader_epoch {
                    return err(FENCED_LEADER_EPOCH, format!("leader epoch {leader_epoch} is not {}", p.leader_epoch));
                }
                if p.epoch != *epoch {
                    return err(INVALID_UPDATE_VERSION, format!("partition epoch {epoch} is not {}", p.epoch));
                }
                if !isr.contains(leader) || isr.iter().any(|r| !p.replicas.contains(r)) {
                    return err(INVALID_REQUEST, format!("ISR {isr:?} must hold the leader and only replicas"));
                }
                if let Some(r) = isr.iter().find(|r| !p.isr.contains(r) && fenced.contains(r)) {
                    return err(INELIGIBLE_REPLICA, format!("broker {r} is fenced"));
                }
                p.isr = isr.clone();
                p.epoch += 1;
                Ok(())
            }
            Cmd::AlterUsers { ops } => {
                for (name, m, cred) in ops {
                    let creds = self.users.entry(name.clone()).or_default();
                    match cred {
                        Some(c) => creds.insert(*m, c.clone()),
                        None => creds.remove(m),
                    };
                }
                self.users.retain(|_, c| !c.is_empty());
                Ok(())
            }
            Cmd::AlterAcls { add, remove_matching } => {
                self.acls.retain(|a| !remove_matching.iter().any(|f| f.matches(a)));
                for a in add {
                    if !self.acls.contains(a) {
                        self.acls.push(a.clone());
                    }
                }
                Ok(())
            }
            Cmd::ImportSecurity { node, users, acls } => {
                if self.imported.insert(*node) {
                    for (name, creds) in users {
                        let have = self.users.entry(name.clone()).or_default();
                        for (m, c) in creds {
                            have.entry(*m).or_insert_with(|| c.clone());
                        }
                    }
                    self.users.retain(|_, c| !c.is_empty());
                    for a in acls {
                        if !self.acls.contains(a) {
                            self.acls.push(a.clone());
                        }
                    }
                }
                Ok(())
            }
        }
    }

    fn parts_mut(&mut self) -> impl Iterator<Item = &mut Part> {
        self.topics.values_mut().flat_map(|t| t.parts.iter_mut())
    }

    /// `count` new partitions numbered from `first`, replicas striped over the live brokers: the
    /// leaders (first replica) rotate so each broker leads its share. Starts at a point derived
    /// from the topic name so topics don't all put partition 0 on the same broker.
    fn place(&self, name: &str, first: i32, count: i32, rf: i32) -> Result<Vec<Part>, (i16, String)> {
        let live = self.live();
        if rf < 1 || rf as usize > live.len() {
            return Err((
                INVALID_REPLICATION_FACTOR,
                format!(
                    "Unable to replicate the partition {rf} time(s): The target replication factor of {rf} cannot be reached because only {} broker(s) are registered.",
                    live.len()
                ),
            ));
        }
        let start = crc32c::crc32c(name.as_bytes()) as usize;
        Ok((first..first + count)
            .map(|p| {
                let replicas: Vec<i32> =
                    (0..rf as usize).map(|i| live[(start + p as usize + i) % live.len()]).collect();
                Part { leader: replicas[0], leader_epoch: 0, isr: replicas.clone(), replicas, epoch: 0 }
            })
            .collect())
    }
}

/// PartitionChangeBuilder.electLeader without unclean election: the first replica that is in the
/// ISR and not fenced, else none.
fn elect(p: &Part, fenced: &BTreeSet<i32>) -> i32 {
    p.replicas.iter().copied().find(|r| p.isr.contains(r) && !fenced.contains(r)).unwrap_or(NO_LEADER)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cluster(n: i32) -> Meta {
        let mut m = Meta::default();
        for id in 1..=n {
            m.apply(&Cmd::BrokerUp { node: id, host: "h".into(), port: 9000 + id }).unwrap();
        }
        m
    }

    fn create(m: &mut Meta, name: &str, parts: i32, rf: i32) -> Reply {
        let id = Uuid::new_v4();
        m.apply(&Cmd::CreateTopic {
            name: name.into(),
            id,
            partitions: parts,
            replication_factor: rf,
            configs: Default::default(),
        })
    }

    fn part(m: &Meta, t: &str, p: usize) -> Part {
        m.topics[t].parts[p].clone()
    }

    fn cred(pw: &str) -> Credential {
        crate::auth::scram::new_credential(Mechanism::Sha512, pw, 4096)
    }

    fn acl(principal: &str, op: i8) -> Acl {
        use crate::auth::acl::*;
        Acl {
            resource_type: TOPIC,
            name: "t".into(),
            pattern: LITERAL,
            principal: principal.into(),
            host: "*".into(),
            operation: op,
            permission: ALLOW,
        }
    }

    fn users(pairs: &[(&str, &Credential)]) -> Users {
        pairs.iter().map(|(n, c)| (n.to_string(), [(Mechanism::Sha512, (*c).clone())].into())).collect()
    }

    /// ScramControlManager.replay: upsert and remove per (user, mechanism); a user with no
    /// mechanism left is gone. Replayed on another copy, the result is the same.
    #[test]
    fn users_replicate_deterministically() {
        let (a, b) = (cred("a"), cred("b"));
        let cmds = [
            Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, Some(a.clone()))] },
            Cmd::AlterUsers { ops: vec![("bob".into(), Mechanism::Sha512, Some(b.clone()))] },
            Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, None)] },
        ];
        let (mut m1, mut m2) = (Meta::default(), Meta::default());
        for c in &cmds {
            m1.apply(c).unwrap();
            m2.apply(c).unwrap();
        }
        assert_eq!(m1, m2);
        assert_eq!(m1.users, users(&[("bob", &b)]));
    }

    /// A node merges its pre-cluster files once; the cluster's entries win, and a node that
    /// restarts with an old file can't bring back a user deleted since.
    #[test]
    fn import_once_per_node_and_no_resurrection() {
        let (old, new) = (cred("old"), cred("new"));
        let mut m = Meta::default();
        m.apply(&Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, Some(new.clone()))] }).unwrap();
        let file = users(&[("alice", &old), ("carol", &old)]);
        m.apply(&Cmd::ImportSecurity { node: 2, users: file.clone(), acls: vec![acl("User:carol", 3)] }).unwrap();
        assert_eq!(m.users, users(&[("alice", &new), ("carol", &old)]), "cluster's alice wins, carol is merged");
        assert_eq!(m.acls, vec![acl("User:carol", 3)]);

        m.apply(&Cmd::AlterUsers { ops: vec![("carol".into(), Mechanism::Sha512, None)] }).unwrap();
        m.apply(&Cmd::AlterAcls { add: vec![], remove_matching: vec![filter("User:carol")] }).unwrap();
        m.apply(&Cmd::ImportSecurity { node: 2, users: file, acls: vec![acl("User:carol", 3)] }).unwrap();
        assert_eq!(m.users, users(&[("alice", &new)]), "second import from node 2 is ignored");
        assert!(m.acls.is_empty());
        assert_eq!(m.imported, BTreeSet::from([2]));
    }

    fn filter(principal: &str) -> crate::auth::acl::Filter {
        use crate::auth::acl::*;
        Filter {
            resource_type: ANY,
            name: None,
            pattern: ANY,
            principal: Some(principal.into()),
            host: None,
            operation: ANY,
            permission: ANY,
        }
    }

    /// DeleteAcls filters are matched against the replicated ACLs at apply time, so an ACL
    /// added by another node just before is removed too; adds are deduplicated.
    #[test]
    fn acl_filters_match_replicated_state() {
        let mut m = Meta::default();
        m.apply(&Cmd::AlterAcls { add: vec![acl("User:x", 3), acl("User:y", 3)], remove_matching: vec![] }).unwrap();
        m.apply(&Cmd::AlterAcls { add: vec![acl("User:x", 4), acl("User:x", 3)], remove_matching: vec![] }).unwrap();
        assert_eq!(m.acls.len(), 3);
        m.apply(&Cmd::AlterAcls { add: vec![], remove_matching: vec![filter("User:x")] }).unwrap();
        assert_eq!(m.acls, vec![acl("User:y", 3)]);
    }

    /// Metadata snapshots from before users/ACLs were replicated still load.
    #[test]
    fn old_snapshot_loads() {
        let m: Meta = serde_json::from_str(r#"{"brokers":{},"topics":{},"deleted":[]}"#).unwrap();
        assert!(m.users.is_empty() && m.acls.is_empty() && m.imported.is_empty());
    }

    /// Credentials never reach logs: Display of a security command shows names only.
    #[test]
    fn security_commands_log_no_keys() {
        let c = cred("secret");
        let key = serde_json::to_value(&c).unwrap()["stored_key"].as_str().unwrap().to_string();
        let shown = format!(
            "{} {} {:?}",
            Cmd::AlterUsers { ops: vec![("alice".into(), Mechanism::Sha512, Some(c.clone()))] },
            Cmd::ImportSecurity { node: 1, users: users(&[("alice", &c)]), acls: vec![] },
            c
        );
        assert!(shown.contains("alice") && !shown.contains(&key), "{shown}");
    }

    /// StripedReplicaPlacerTest-style: every partition gets rf distinct live replicas, leaders spread.
    #[test]
    fn placement_spreads_leaders_and_checks_rf() {
        let mut m = cluster(3);
        create(&mut m, "t", 6, 3).unwrap();
        let mut leaders = BTreeMap::new();
        for p in &m.topics["t"].parts {
            let set: BTreeSet<_> = p.replicas.iter().collect();
            assert_eq!(set.len(), 3);
            assert_eq!(p.isr, p.replicas);
            assert_eq!(p.leader, p.replicas[0]);
            *leaders.entry(p.leader).or_insert(0) += 1;
        }
        assert_eq!(leaders.values().copied().collect::<Vec<_>>(), [2, 2, 2]);
        assert_eq!(create(&mut m, "big", 1, 4).unwrap_err().0, INVALID_REPLICATION_FACTOR);
        assert_eq!(create(&mut m, "t", 1, 1).unwrap_err().0, TOPIC_ALREADY_EXISTS);
        assert_eq!(create(&mut m, "z", 0, 1).unwrap_err().0, INVALID_PARTITIONS);
        // A fenced broker gets no new replicas.
        m.apply(&Cmd::Fence { node: 2 }).unwrap();
        create(&mut m, "two", 4, 2).unwrap();
        assert!(m.topics["two"].parts.iter().all(|p| !p.replicas.contains(&2)));
        assert_eq!(create(&mut m, "three", 1, 3).unwrap_err().0, INVALID_REPLICATION_FACTOR);
        m.apply(&Cmd::AddPartitions { name: "two".into(), total: 6 }).unwrap();
        assert_eq!(m.topics["two"].parts.len(), 6);
        assert_eq!(m.apply(&Cmd::AddPartitions { name: "two".into(), total: 6 }).unwrap_err().0, INVALID_PARTITIONS);
    }

    /// ReplicationControlManagerTest.testHandleBrokerFenced / PartitionChangeBuilderTest.testElectLeader:
    /// a fenced leader is replaced by the next ISR member in replica order; the epoch moves.
    #[test]
    fn fencing_elects_from_isr_and_keeps_the_last_member() {
        let mut m = cluster(3);
        create(&mut m, "t", 1, 3).unwrap();
        let p0 = part(&m, "t", 0);
        let [a, b, c] = [p0.replicas[0], p0.replicas[1], p0.replicas[2]];
        m.apply(&Cmd::Fence { node: a }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch, p.epoch), (b, 1, 1));
        assert_eq!(p.isr, [b, c]);
        // A follower fenced: out of the ISR, leader epoch unchanged.
        m.apply(&Cmd::Fence { node: c }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch, p.epoch, p.isr.clone()), (b, 1, 2, vec![b]));
        // The last ISR member fenced: no leader (no unclean election), but it stays in the ISR.
        m.apply(&Cmd::Fence { node: b }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.isr.clone()), (NO_LEADER, vec![b]));
        // A, which is not in the ISR, coming back elects nothing.
        m.apply(&Cmd::BrokerUp { node: a, host: "h".into(), port: 1 }).unwrap();
        assert_eq!(part(&m, "t", 0).leader, NO_LEADER);
        // B coming back leads again with a new epoch.
        m.apply(&Cmd::BrokerUp { node: b, host: "h".into(), port: 1 }).unwrap();
        let p = part(&m, "t", 0);
        assert_eq!((p.leader, p.leader_epoch), (b, 3));
        // Fencing an unknown broker is a no-op.
        let before = m.clone();
        m.apply(&Cmd::Fence { node: 99 }).unwrap();
        assert_eq!(m, before);
    }

    /// ReplicationControlManagerTest.testAlterPartitionHandleUnknownTopic / InvalidUpdateVersion /
    /// FencedLeaderEpoch / IneligibleReplica.
    #[test]
    fn alter_isr_checks_epochs_and_eligibility() {
        let mut m = cluster(3);
        create(&mut m, "t", 1, 3).unwrap();
        let p = part(&m, "t", 0);
        let (l, f1, f2) = (p.replicas[0], p.replicas[1], p.replicas[2]);
        let alter = |isr: Vec<i32>, le: i32, e: i32| Cmd::AlterIsr {
            topic: "t".into(),
            partition: 0,
            leader: l,
            leader_epoch: le,
            epoch: e,
            isr,
        };
        m.apply(&alter(vec![l, f1], 0, 0)).unwrap();
        assert_eq!((part(&m, "t", 0).isr, part(&m, "t", 0).epoch), (vec![l, f1], 1));
        assert_eq!(m.apply(&alter(vec![l], 0, 0)).unwrap_err().0, INVALID_UPDATE_VERSION);
        assert_eq!(m.apply(&alter(vec![l], 1, 1)).unwrap_err().0, FENCED_LEADER_EPOCH);
        assert_eq!(m.apply(&alter(vec![f1], 0, 1)).unwrap_err().0, INVALID_REQUEST);
        assert_eq!(m.apply(&alter(vec![l, 7], 0, 1)).unwrap_err().0, INVALID_REQUEST);
        m.apply(&Cmd::Fence { node: f2 }).unwrap();
        let e = part(&m, "t", 0).epoch;
        assert_eq!(m.apply(&alter(vec![l, f1, f2], 0, e)).unwrap_err().0, INELIGIBLE_REPLICA);
        m.apply(&Cmd::BrokerUp { node: f2, host: "h".into(), port: 1 }).unwrap();
        m.apply(&alter(vec![l, f1, f2], 0, e)).unwrap();
        assert_eq!(part(&m, "t", 0).isr, [l, f1, f2]);
        let other =
            Cmd::AlterIsr { topic: "t".into(), partition: 0, leader: f1, leader_epoch: 0, epoch: e + 1, isr: vec![f1] };
        assert_eq!(m.apply(&other).unwrap_err().0, NOT_LEADER_OR_FOLLOWER);
        assert_eq!(
            m.apply(&Cmd::AlterIsr {
                topic: "x".into(),
                partition: 0,
                leader: l,
                leader_epoch: 0,
                epoch: 0,
                isr: vec![l]
            })
            .unwrap_err()
            .0,
            UNKNOWN_TOPIC_OR_PARTITION
        );
    }

    #[test]
    fn delete_leaves_a_tombstone_and_state_round_trips() {
        let mut m = cluster(2);
        create(&mut m, "t", 2, 2).unwrap();
        let id = m.topics["t"].id;
        m.apply(&Cmd::SetConfigs { name: "t".into(), configs: [("retention.ms".into(), "5".into())].into() }).unwrap();
        assert_eq!(m.topics["t"].configs["retention.ms"], "5");
        m.apply(&Cmd::DeleteTopic { name: "t".into() }).unwrap();
        assert!(m.deleted.contains(&id) && !m.topics.contains_key("t"));
        assert_eq!(m.apply(&Cmd::DeleteTopic { name: "t".into() }).unwrap_err().0, UNKNOWN_TOPIC_OR_PARTITION);
        let json = serde_json::to_vec(&m).unwrap();
        assert_eq!(serde_json::from_slice::<Meta>(&json).unwrap(), m);
    }
}
