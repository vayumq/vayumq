// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! `vayu cluster status|add-node|remove-node`: operating a running cluster through standard
//! Kafka APIs (DescribeQuorum, AddRaftVoter, RemoveRaftVoter, AlterPartitionReassignments,
//! ListPartitionReassignments, IncrementalAlterConfigs), the way `kafka-metadata-quorum.sh` and
//! `kafka-reassign-partitions.sh` do.
//!
//! `remove-node` drains first: every partition with a replica on the node is reassigned to the
//! live broker holding the fewest replicas (keeping the replica's position, so the preferred
//! leader order stays), optionally throttled; once nothing is left on the node it is removed
//! from the quorum. Re-running it after an interruption picks up where it stopped.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use clap::Subcommand;
use kafka_protocol::messages::add_raft_voter_request::Listener;
use kafka_protocol::messages::alter_partition_reassignments_request::{ReassignablePartition, ReassignableTopic};
use kafka_protocol::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;

use crate::client::{Conn, check};

#[derive(Subcommand)]
pub enum ClusterCmd {
    /// Show the controller, the quorum's voters and learners with their log ends, the brokers
    /// and any partition being reassigned
    Status,
    /// Add a node that was started with --join: its id and internal (--peers) address
    AddNode { id: i32, addr: String },
    /// Decommission a node: move its replicas to the other brokers, then remove it from the quorum
    RemoveNode {
        id: i32,
        /// Limit replication traffic of the moves to this many bytes/s per broker
        #[arg(long)]
        throttle: Option<u64>,
        /// Give up after this many seconds (run the command again to continue)
        #[arg(long, default_value_t = 3600)]
        timeout_secs: u64,
    },
}

fn s(v: impl Into<String>) -> StrBytes {
    StrBytes::from_string(v.into())
}

/// The first bootstrap address that answers.
async fn connect(bootstrap: &str) -> Result<Conn> {
    let mut last = None;
    for addr in bootstrap.split(',').map(str::trim).filter(|a| !a.is_empty()) {
        match Conn::connect(addr).await {
            Ok(c) => return Ok(c),
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| anyhow::anyhow!("no bootstrap address")))
}

pub async fn run(bootstrap: &str, cmd: ClusterCmd) -> Result<()> {
    let mut c = connect(bootstrap).await?;
    match cmd {
        ClusterCmd::Status => status(&mut c).await,
        ClusterCmd::AddNode { id, addr } => {
            let (host, port) = addr.rsplit_once(':').ok_or_else(|| anyhow::anyhow!("address needs host:port"))?;
            let l = Listener::default()
                .with_name(s("INTERNAL"))
                .with_host(s(host.trim_matches(['[', ']'])))
                .with_port(port.parse()?);
            println!("adding node {id} ({addr}): learner, catch up, then voter...");
            let r = c
                .call(AddRaftVoterRequest::default().with_timeout_ms(120_000).with_voter_id(id).with_listeners(vec![l]))
                .await?;
            check(r.error_code, r.error_message.as_deref().unwrap_or("add node"))?;
            println!("node {id} is a voter");
            Ok(())
        }
        ClusterCmd::RemoveNode { id, throttle, timeout_secs } => {
            remove_node(&mut c, id, throttle, Duration::from_secs(timeout_secs)).await
        }
    }
}

async fn status(c: &mut Conn) -> Result<()> {
    let q = c.call(DescribeQuorumRequest::default()).await?;
    check(q.error_code, "describe quorum")?;
    let Some(p) = q.topics.first().and_then(|t| t.partitions.first()) else { bail!("empty quorum description") };
    let addr: BTreeMap<i32, String> = q
        .nodes
        .iter()
        .filter_map(|n| Some((n.node_id.0, n.listeners.first().map(|l| format!("{}:{}", l.host, l.port))?)))
        .collect();
    println!("controller: {}  term: {}  committed: {}", p.leader_id.0, p.leader_epoch, p.high_watermark);
    let md = c.metadata(None).await?;
    let brokers: BTreeMap<i32, String> =
        md.brokers.iter().map(|b| (b.node_id.0, format!("{}:{}", b.host, b.port))).collect();
    println!("{:<6} {:<8} {:<22} {:>9}  broker", "node", "role", "internal", "log-end");
    for (role, list) in [("voter", &p.current_voters), ("learner", &p.observers)] {
        for r in list {
            let id = r.replica_id.0;
            println!(
                "{id:<6} {role:<8} {:<22} {:>9}  {}",
                addr.get(&id).map_or("?", String::as_str),
                r.log_end_offset,
                brokers.get(&id).map_or("not serving", String::as_str)
            );
        }
    }
    let lr = c.call(ListPartitionReassignmentsRequest::default().with_timeout_ms(30_000)).await?;
    check(lr.error_code, "list reassignments")?;
    for t in &lr.topics {
        for p in &t.partitions {
            let ids = |v: &[BrokerId]| v.iter().map(|b| b.0.to_string()).collect::<Vec<_>>().join(",");
            println!(
                "reassigning {}-{}: replicas {} adding {} removing {}",
                t.name.as_str(),
                p.partition_index,
                ids(&p.replicas),
                ids(&p.adding_replicas),
                ids(&p.removing_replicas)
            );
        }
    }
    Ok(())
}

/// Sets (Some) or clears (None) the throttle: rates on every broker, and "*" throttled replicas
/// on the given topics.
async fn set_throttle(c: &mut Conn, rate: Option<u64>, topics: &[String]) -> Result<()> {
    let op = |name: &str, v: Option<String>| {
        AlterableConfig::default()
            .with_name(s(name))
            .with_config_operation(if v.is_some() { 0 } else { 1 })
            .with_value(v.map(s))
    };
    let rate = rate.map(|r| r.to_string());
    let mut res = vec![
        AlterConfigsResource::default()
            .with_resource_type(4)
            .with_resource_name(s(""))
            .with_configs(vec![op(super::LEADER_RATE, rate.clone()), op(super::FOLLOWER_RATE, rate.clone())]),
    ];
    for t in topics {
        let all = rate.as_ref().map(|_| "*".to_string());
        res.push(
            AlterConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(s(t))
                .with_configs(vec![op(super::LEADER_REPLICAS, all.clone()), op(super::FOLLOWER_REPLICAS, all)]),
        );
    }
    let r = c.call(IncrementalAlterConfigsRequest::default().with_resources(res)).await?;
    for x in r.responses {
        check(x.error_code, x.error_message.as_deref().unwrap_or("set throttle"))?;
    }
    Ok(())
}

async fn remove_node(c: &mut Conn, id: i32, throttle: Option<u64>, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    let mut throttled: Vec<String> = vec![];
    let mut last_print = None;
    loop {
        let md = c.metadata(None).await?;
        let lr = c.call(ListPartitionReassignmentsRequest::default().with_timeout_ms(30_000)).await?;
        check(lr.error_code, "list reassignments")?;
        let moving: Vec<(String, i32)> = lr
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter().map(|p| (t.name.to_string(), p.partition_index)))
            .collect();
        // Limit: load = replica count (not bytes, not racks); a plan file and kafka-reassign-partitions.sh
        // give full control.
        // Replicas per live broker, to place each moved replica on the least loaded one.
        let mut load: BTreeMap<i32, usize> =
            md.brokers.iter().map(|b| b.node_id.0).filter(|b| *b != id).map(|b| (b, 0)).collect();
        for t in &md.topics {
            for p in &t.partitions {
                for r in &p.replica_nodes {
                    if let Some(n) = load.get_mut(&r.0) {
                        *n += 1;
                    }
                }
            }
        }
        let mut moves: BTreeMap<String, Vec<ReassignablePartition>> = BTreeMap::new();
        let mut left = 0;
        for t in &md.topics {
            let name = t.name.as_ref().map(|n| n.to_string()).unwrap_or_default();
            for p in t.partitions.iter().filter(|p| p.replica_nodes.iter().any(|r| r.0 == id)) {
                left += 1;
                if moving.contains(&(name.clone(), p.partition_index)) {
                    continue;
                }
                let have: Vec<i32> = p.replica_nodes.iter().map(|r| r.0).collect();
                let Some((&to, _)) = load.iter().filter(|(b, _)| !have.contains(b)).min_by_key(|(b, n)| (**n, **b))
                else {
                    bail!(
                        "{name}-{}: no live broker left to take node {id}'s replica (replicas {have:?})",
                        p.partition_index
                    );
                };
                *load.get_mut(&to).expect("invariant: picked from load") += 1;
                let target: Vec<BrokerId> = have.iter().map(|r| BrokerId(if *r == id { to } else { *r })).collect();
                moves.entry(name.clone()).or_default().push(
                    ReassignablePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_replicas(Some(target)),
                );
            }
        }
        if !moves.is_empty() {
            if let Some(rate) = throttle {
                let new: Vec<String> = moves.keys().filter(|t| !throttled.contains(t)).cloned().collect();
                set_throttle(c, Some(rate), &new).await?;
                throttled.extend(new);
            }
            let n: usize = moves.values().map(Vec::len).sum();
            let topics = moves
                .into_iter()
                .map(|(t, ps)| ReassignableTopic::default().with_name(TopicName(s(t))).with_partitions(ps));
            let r = c
                .call(
                    AlterPartitionReassignmentsRequest::default().with_timeout_ms(30_000).with_topics(topics.collect()),
                )
                .await?;
            check(r.error_code, r.error_message.as_deref().unwrap_or("reassign"))?;
            for t in &r.responses {
                for p in &t.partitions {
                    if p.error_code != 0 {
                        eprintln!(
                            "{}-{}: {}",
                            t.name.as_str(),
                            p.partition_index,
                            p.error_message.as_deref().unwrap_or("reassignment refused")
                        );
                    }
                }
            }
            println!("moving {n} replica(s) off node {id}");
        }
        if left == 0 {
            let r = c.call(RemoveRaftVoterRequest::default().with_voter_id(id)).await?;
            if r.error_code == 0 {
                if !throttled.is_empty() {
                    set_throttle(c, None, &throttled).await?;
                }
                println!("node {id} holds no replicas and is out of the quorum: stop it now");
                return Ok(());
            }
            // A topic created on it meanwhile: drain again.
            eprintln!("remove node {id}: {}", r.error_message.as_deref().unwrap_or("refused"));
        } else if last_print.is_none_or(|t: Instant| t.elapsed() > Duration::from_secs(5)) {
            println!("waiting: {left} partition(s) still have a replica on node {id}");
            last_print = Some(Instant::now());
        }
        if Instant::now() > deadline {
            bail!("node {id} still holds replicas after {timeout:?}; run the command again to continue");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
