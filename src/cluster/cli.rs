// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! `vayu cluster`: operating a running cluster through standard
//! Kafka APIs (DescribeQuorum, AddRaftVoter, RemoveRaftVoter, AlterPartitionReassignments,
//! ListPartitionReassignments, IncrementalAlterConfigs), the way `kafka-metadata-quorum.sh` and
//! `kafka-reassign-partitions.sh` do.
//!
//! `remove-node` drains first: every partition with a replica on the node is reassigned to the
//! live broker holding the fewest replicas (keeping the replica's position, so the preferred
//! leader order stays), optionally throttled; once nothing is left on the node it is removed
//! from the quorum. Re-running it after an interruption picks up where it stopped.
//!
//! `recover` and `force-quorum` are for brokers lost for good (docs/replication.md, "Recovering
//! from losing nodes"): the first needs a working controller, the second (offline, on a stopped
//! survivor) gives the survivors back a quorum when a majority of the voters is gone.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::{
    apis::{BROKER_ONLY_TAG, DRAIN_TAG, RECOVER_TAG},
    meta::{DRAIN, Drain, MAINTENANCE},
};
use anyhow::{Context, Result, bail, ensure};
use clap::Subcommand;
use kafka_protocol::messages::add_raft_voter_request::Listener;
use kafka_protocol::messages::alter_partition_reassignments_request::{ReassignablePartition, ReassignableTopic};
use kafka_protocol::messages::incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use uuid::Uuid;

use crate::client::{Conn, check};

#[derive(Subcommand)]
pub enum ClusterCmd {
    /// Show the controller, the quorum's voters and broker-only nodes with their log ends, the brokers
    /// with their maintenance state, drain rates and active reassignments
    Status,
    /// Add a node that was started with --join: its id and internal (--peers) address. Run it
    /// again on a member to promote it to voter, or with --broker-only to demote it
    AddNode {
        id: i32,
        addr: String,
        /// Broker only: stores and serves partitions but never votes or becomes controller
        /// (Kafka's process.roles=broker). Needs metadata level 9
        #[arg(long)]
        broker_only: bool,
    },
    /// Turn maintenance on (wait for zero leaders) or off (allow preferred leadership again)
    Maintenance {
        #[arg(value_enum)]
        mode: Mode,
        id: i32,
        /// Maximum seconds to wait for the change and leadership transfers
        #[arg(long, default_value_t = 60)]
        timeout: u64,
    },
    /// Cancel moves off a voter and clear its drain throttle. Completed moves stay in place
    CancelRemove { id: i32 },
    /// Brokers lost for good (their disks are gone): give their partitions live replicas, then
    /// remove them. Partitions that kept no in-sync replica can lose acknowledged records
    Recover {
        /// The lost brokers' ids, e.g. --dead 2,3. Each must have been down for a whole session
        #[arg(long, value_delimiter = ',', required = true)]
        dead: Vec<i32>,
        /// Print what would happen and change nothing
        #[arg(long)]
        dry_run: bool,
        /// Don't ask before possibly losing data
        #[arg(long)]
        yes: bool,
    },
    /// Offline, on a stopped node whose cluster lost a majority of its voters for good: make the
    /// given surviving voters the whole quorum. Run it on the most up-to-date survivor
    ForceQuorum {
        /// The stopped node's --data-dir
        #[arg(long)]
        data_dir: std::path::PathBuf,
        /// The stopped node's --node-id
        #[arg(long)]
        node_id: i32,
        /// The surviving voters that form the new quorum (this node included), e.g. --voters 1
        #[arg(long, value_delimiter = ',', required = true)]
        voters: Vec<i32>,
        /// Don't ask before rewriting the membership
        #[arg(long)]
        yes: bool,
    },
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

#[derive(Clone, Copy, clap::ValueEnum)]
pub enum Mode {
    On,
    Off,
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
    if let ClusterCmd::ForceQuorum { data_dir, node_id, voters, yes } = cmd {
        return force_quorum(&data_dir, node_id, &voters, yes);
    }
    run_on(&mut connect(bootstrap).await?, cmd).await
}

/// Asks on the terminal: anything but `yes` cancels.
fn confirm(question: &str) -> Result<()> {
    use std::io::{BufRead, Write};
    print!("{question} Type yes to continue: ");
    std::io::stdout().flush()?;
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    ensure!(line.trim() == "yes", "cancelled; nothing was changed");
    Ok(())
}

fn force_quorum(dir: &std::path::Path, me: i32, voters: &[i32], yes: bool) -> Result<()> {
    let plan = super::raft::force_quorum_plan(&dir.join("raft"), me, voters)?;
    println!("{plan}");
    if !yes {
        confirm(
            "Metadata changes that only the lost voters committed are lost. The lost voters must never \
             start again with their old data.",
        )?;
    }
    super::raft::force_quorum(&dir.join("raft"), me, voters)?;
    println!(
        "Done. Start node {me} as before; it becomes the controller. Start the other survivors in --voters the same \
         way after running this command on them too. Then: vayu cluster recover --dead <the lost ids>, and add new \
         nodes with --join and vayu cluster add-node."
    );
    Ok(())
}

/// What `recover` does to each partition, from the metadata (live brokers only).
async fn recover(c: &mut Conn, dead: &[i32], dry_run: bool, yes: bool) -> Result<()> {
    let md = c.metadata(None).await?;
    let live: Vec<i32> = md.brokers.iter().map(|b| b.node_id.0).collect();
    if let Some(d) = dead.iter().find(|d| live.contains(d)) {
        bail!("node {d} is alive (it is in the metadata's broker list); only declare brokers that are gone for good");
    }
    let (mut moved, mut unclean, mut waiting, mut lost) = (0, vec![], vec![], vec![]);
    for t in &md.topics {
        let name = t.name.as_ref().map(|n| n.to_string()).unwrap_or_default();
        for p in &t.partitions {
            let replicas: Vec<i32> = p.replica_nodes.iter().map(|r| r.0).collect();
            if !replicas.iter().any(|r| dead.contains(r)) {
                continue;
            }
            let id = format!("{name}-{}", p.partition_index);
            let survivors: Vec<i32> = replicas.iter().copied().filter(|r| !dead.contains(r)).collect();
            if p.isr_nodes.iter().any(|r| !dead.contains(&r.0) && live.contains(&r.0)) {
                moved += 1;
            } else if let Some(r) = survivors.iter().find(|r| live.contains(r)) {
                unclean.push(format!("{id}: node {r} leads with what it has (it was not in sync)"));
            } else if let Some(r) = survivors.first() {
                waiting.push(format!("{id}: offline until node {r} returns"));
            } else {
                lost.push(format!("{id}: no replica survived; starts empty"));
            }
        }
    }
    println!("Recovering from losing node(s) {dead:?}:");
    println!("  {moved} partition(s) keep an in-sync replica: new replicas copy from it, nothing is lost");
    for (what, list) in
        [("may lose acknowledged records", &unclean), ("stay offline", &waiting), ("lose all their records", &lost)]
    {
        if !list.is_empty() {
            println!("  {} partition(s) {what}:", list.len());
            for l in list {
                println!("    {l}");
            }
        }
    }
    if dry_run {
        println!("Dry run: nothing changed.");
        return Ok(());
    }
    if !yes && !(unclean.is_empty() && lost.is_empty()) {
        confirm("Records listed above will be lost.")?;
    }
    let r = c
        .call(
            RemoveRaftVoterRequest::default()
                .with_voter_id(dead[0])
                .with_unknown_tagged_field(RECOVER_TAG, serde_json::to_vec(dead)?.into()),
        )
        .await?;
    check(r.error_code, r.error_message.as_deref().unwrap_or("recover"))?;
    // Fewer live brokers than a replication factor: those partitions run with fewer replicas.
    let after = c.metadata(None).await?;
    let short: Vec<String> = after
        .topics
        .iter()
        .flat_map(|t| {
            let name = t.name.as_ref().map(|n| n.to_string()).unwrap_or_default();
            let before = md.topics.iter().find(|b| b.name == t.name);
            t.partitions.iter().filter_map(move |p| {
                let rf =
                    before?.partitions.iter().find(|b| b.partition_index == p.partition_index)?.replica_nodes.len();
                (p.replica_nodes.len() < rf)
                    .then(|| format!("{name}-{} ({} of {rf})", p.partition_index, p.replica_nodes.len()))
            })
        })
        .collect();
    if !short.is_empty() {
        println!(
            "{} partition(s) have fewer replicas than before, as fewer brokers are left: {}. Add brokers, then \
             restore the replicas with kafka-reassign-partitions.sh. Until then acks=all fails where \
             min.insync.replicas exceeds the replicas left.",
            short.len(),
            short.join(", ")
        );
    }
    println!(
        "Node(s) {dead:?} removed from the cluster and the quorum; their partitions have live replicas. \
         Consumers whose committed offset is past a partition's new end follow auto.offset.reset. \
         Never start the removed nodes with their old data: to reuse one, empty its data dir and add it with --join."
    );
    Ok(())
}

pub(crate) async fn run_on(c: &mut Conn, cmd: ClusterCmd) -> Result<()> {
    match cmd {
        ClusterCmd::Status => status(c).await,
        ClusterCmd::AddNode { id, addr, broker_only } => {
            let (host, port) = addr.rsplit_once(':').ok_or_else(|| anyhow::anyhow!("address needs host:port"))?;
            let l = Listener::default()
                .with_name(s("INTERNAL"))
                .with_host(s(host.trim_matches(['[', ']'])))
                .with_port(port.parse()?);
            let mut req =
                AddRaftVoterRequest::default().with_timeout_ms(120_000).with_voter_id(id).with_listeners(vec![l]);
            if broker_only {
                println!("adding node {id} ({addr}) as broker-only: learner, catch up...");
                req = req.with_unknown_tagged_field(BROKER_ONLY_TAG, vec![1].into());
            } else {
                println!("adding node {id} ({addr}): learner, catch up, then voter...");
            }
            let r = c.call(req).await?;
            check(r.error_code, r.error_message.as_deref().unwrap_or("add node"))?;
            // A broker older than level 9 ignores the tag and makes the node a voter.
            let q = c.call(DescribeQuorumRequest::default()).await?;
            check(q.error_code, "describe quorum")?;
            let voter = q
                .topics
                .first()
                .and_then(|t| t.partitions.first())
                .is_some_and(|p| p.current_voters.iter().any(|r| r.replica_id.0 == id));
            match (broker_only, voter) {
                (false, true) => println!("node {id} is a voter"),
                (true, false) => println!("node {id} is broker-only"),
                (false, false) => bail!("node {id} is not a voter yet; run add-node again"),
                (true, true) => bail!(
                    "node {id} is a voter: the broker that took the request is older than 0.7. Finish the \
                     upgrade, then run add-node --broker-only again"
                ),
            }
            Ok(())
        }
        ClusterCmd::RemoveNode { id, throttle, timeout_secs } => {
            tokio::select! {
                result = remove_node(c, id, throttle, Duration::from_secs(timeout_secs)) => result,
                _ = tokio::signal::ctrl_c() => bail!("remove-node interrupted. Run vayu cluster cancel-remove {id} to cancel pending moves and clear the throttle, or rerun remove-node to continue. Check cluster status if voter removal was already submitted."),
            }
        }
        ClusterCmd::CancelRemove { id } => cancel_remove(c, id).await,
        ClusterCmd::Recover { dead, dry_run, yes } => recover(c, &dead, dry_run, yes).await,
        ClusterCmd::ForceQuorum { .. } => bail!("force-quorum runs offline on a stopped node, not over the network"),
        ClusterCmd::Maintenance { mode, id, timeout } => {
            tokio::time::timeout(Duration::from_secs(timeout), maintenance(c, id, matches!(mode, Mode::On)))
                .await
                .context("maintenance timed out. Check vayu cluster status before stopping the node")?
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
    let states = broker_states(c, p.current_voters.iter().chain(&p.observers).map(|r| r.replica_id.0)).await?;
    println!("{:<6} {:<11} {:<22} {:>9}  broker  maintenance  drain", "node", "role", "internal", "log-end");
    for (role, list) in [("voter", &p.current_voters), ("broker-only", &p.observers)] {
        for r in list {
            let id = r.replica_id.0;
            let state = states.get(&id);
            let maintenance = match state.and_then(|s| s.maintenance) {
                Some(true) => "on",
                Some(false) => "off",
                None => "unknown",
            };
            let drain = state.and_then(|s| s.drain.as_ref()).map_or_else(|| "-".into(), |d| format!("{} B/s", d.rate));
            println!(
                "{id:<6} {role:<11} {:<22} {:>9}  {}  maintenance={maintenance}  drain={drain}",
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

#[derive(Default)]
struct BrokerState {
    maintenance: Option<bool>,
    drain: Option<Drain>,
}

async fn broker_states(c: &mut Conn, ids: impl Iterator<Item = i32>) -> Result<BTreeMap<i32, BrokerState>> {
    let resources = ids
        .map(|id| {
            describe_configs_request::DescribeConfigsResource::default()
                .with_resource_type(4)
                .with_resource_name(s(id.to_string()))
                .with_configuration_keys(Some(vec![s(MAINTENANCE), s(DRAIN)]))
        })
        .collect();
    let r = c.call(DescribeConfigsRequest::default().with_resources(resources)).await?;
    let mut states = BTreeMap::new();
    for res in r.results {
        if res.error_code != 0 {
            continue;
        } // Older brokers or no DESCRIBE_CONFIGS.
        let mut state = BrokerState::default();
        for cfg in res.configs {
            match (cfg.name.as_str(), cfg.value.as_deref()) {
                (MAINTENANCE, Some(v)) => state.maintenance = Some(v.parse()?),
                (DRAIN, Some(v)) => state.drain = Some(serde_json::from_str(v)?),
                _ => {}
            }
        }
        states.insert(res.resource_name.parse()?, state);
    }
    Ok(states)
}

/// The S3 topics (vayu.storage=s3) among `names`: they have no replicas to move, though Metadata
/// lists every live broker as one (data/s3.rs).
async fn s3_topics(c: &mut Conn, names: impl Iterator<Item = String>) -> Result<std::collections::BTreeSet<String>> {
    let resources: Vec<_> = names
        .map(|n| {
            describe_configs_request::DescribeConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(s(n))
                .with_configuration_keys(Some(vec![s("vayu.storage".to_string())]))
        })
        .collect();
    if resources.is_empty() {
        return Ok(Default::default());
    }
    let r = c.call(DescribeConfigsRequest::default().with_resources(resources)).await?;
    Ok(r.results
        .into_iter()
        .filter(|res| {
            res.configs.iter().any(|cfg| cfg.name.as_str() == "vayu.storage" && cfg.value.as_deref() == Some("s3"))
        })
        .map(|res| res.resource_name.to_string())
        .collect())
}

async fn set_broker(c: &mut Conn, id: i32, key: &str, value: Option<String>) -> Result<()> {
    let op = AlterableConfig::default()
        .with_name(s(key))
        .with_config_operation(if value.is_some() { 0 } else { 1 })
        .with_value(value.map(s));
    let res = AlterConfigsResource::default()
        .with_resource_type(4)
        .with_resource_name(s(id.to_string()))
        .with_configs(vec![op]);
    let r = c.call(IncrementalAlterConfigsRequest::default().with_resources(vec![res])).await?;
    let result = r.responses.first().context("missing broker config response")?;
    check(result.error_code, result.error_message.as_deref().unwrap_or(key))
}

async fn maintenance(c: &mut Conn, id: i32, on: bool) -> Result<()> {
    set_broker(c, id, MAINTENANCE, Some(on.to_string())).await?;
    loop {
        let states = broker_states(c, std::iter::once(id)).await?;
        let active = states
            .get(&id)
            .and_then(|s| s.maintenance)
            .context("cannot read vayu.maintenance (requires DESCRIBE_CONFIGS on the cluster)")?;
        if active == on {
            if !on {
                println!("node {id} is out of maintenance and eligible for preferred leadership");
                return Ok(());
            }
            // The flag and all elections commit together, including topics hidden by ACLs.
            let md = c.metadata(None).await?;
            if md.topics.iter().flat_map(|t| &t.partitions).all(|p| p.leader_id.0 != id) {
                println!("node {id} is in maintenance and leads 0 partitions. It is safe to stop it.");
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn reassign(c: &mut Conn, id: i32, token: Option<Uuid>, topics: Vec<ReassignableTopic>) -> Result<()> {
    let guard = serde_json::to_vec(&(id, token))?;
    let r = c
        .call(
            AlterPartitionReassignmentsRequest::default()
                .with_timeout_ms(30_000)
                .with_unknown_tagged_field(DRAIN_TAG, guard.into())
                .with_topics(topics),
        )
        .await?;
    check(r.error_code, r.error_message.as_deref().unwrap_or("reassign"))?;
    for t in r.responses {
        for p in t.partitions {
            // Completion between list and cancel is success.
            if token.is_none() && matches!(p.error_code, 3 | 85) {
                continue;
            }
            check(p.error_code, p.error_message.as_deref().unwrap_or("reassignment refused"))
                .with_context(|| format!("{}-{}", t.name.as_str(), p.partition_index))?;
        }
    }
    Ok(())
}

async fn cancel_remove(c: &mut Conn, id: i32) -> Result<()> {
    // Invalidate running clients before taking the list. The controller checks
    // membership under the same lock as RemoveRaftVoter.
    set_broker(c, id, DRAIN, None).await?;
    let lr = c.call(ListPartitionReassignmentsRequest::default().with_timeout_ms(30_000)).await?;
    check(lr.error_code, "list reassignments")?;
    let topics: Vec<_> = lr
        .topics
        .into_iter()
        .filter_map(|t| {
            let parts: Vec<_> = t
                .partitions
                .into_iter()
                .filter(|p| p.removing_replicas.contains(&BrokerId(id)))
                .map(|p| ReassignablePartition::default().with_partition_index(p.partition_index).with_replicas(None))
                .collect();
            (!parts.is_empty()).then(|| ReassignableTopic::default().with_name(t.name).with_partitions(parts))
        })
        .collect();
    if !topics.is_empty() {
        reassign(c, id, None, topics).await?;
    }
    println!(
        "Removal cancelled. Node {id} stays in the cluster. Replicas already moved stay moved. Use kafka-reassign-partitions.sh to rebalance replicas. The preferred-leader rebalancer balances leadership."
    );
    Ok(())
}

async fn remove_node(c: &mut Conn, id: i32, throttle: Option<u64>, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    let drain = Drain { token: Uuid::new_v4(), rate: throttle.unwrap_or(0) };
    let mut started = false;
    let mut last_print = None;
    loop {
        let md = c.metadata(None).await?;
        let states = broker_states(
            c,
            md.brokers
                .iter()
                .map(|b| b.node_id.0)
                .chain(std::iter::once(id))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter(),
        )
        .await?;
        if started {
            ensure!(
                states.get(&id).and_then(|s| s.drain.as_ref()) == Some(&drain),
                "drain of node {id} cancelled or superseded"
            );
        }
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
        let mut load: BTreeMap<i32, usize> = md
            .brokers
            .iter()
            .map(|b| b.node_id.0)
            .filter(|b| *b != id && !states.get(b).is_some_and(|s| s.maintenance == Some(true)))
            .map(|b| (b, 0))
            .collect();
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
        let names = md.topics.iter().filter_map(|t| t.name.as_ref().map(|n| n.to_string()));
        let s3 = s3_topics(c, names).await?;
        for t in &md.topics {
            let name = t.name.as_ref().map(|n| n.to_string()).unwrap_or_default();
            if s3.contains(&name) {
                continue;
            }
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
        if !started {
            set_broker(c, id, DRAIN, Some(serde_json::to_string(&drain)?)).await?;
            started = true;
        }
        if !moves.is_empty() {
            let n: usize = moves.values().map(Vec::len).sum();
            let topics = moves
                .into_iter()
                .map(|(t, ps)| ReassignableTopic::default().with_name(TopicName(s(t))).with_partitions(ps));
            reassign(c, id, Some(drain.token), topics.collect()).await?;
            println!("moving {n} replica(s) off node {id}");
        }
        if left == 0 {
            let r = c
                .call(
                    RemoveRaftVoterRequest::default()
                        .with_voter_id(id)
                        .with_unknown_tagged_field(DRAIN_TAG, bytes::Bytes::copy_from_slice(drain.token.as_bytes())),
                )
                .await?;
            if r.error_code == 0 {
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
