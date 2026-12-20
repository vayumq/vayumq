// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Plain-language diagnosis for the MCP tools `cluster_health` and `diagnose_group`. Pure
//! functions over metadata and group snapshots, so every rule is unit-tested here.
//!
//! Partition health uses Kafka's own definitions (tools/.../TopicCommand.java,
//! PartitionDescription): unavailable = no leader or the leader is not a live broker;
//! under-replicated = ISR smaller than the replica set; under-min-ISR = no leader or ISR smaller
//! than min.insync.replicas (acks=all writes fail); at-min-ISR = ISR equals min.insync.replicas
//! (one more failure stops acks=all writes).

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value, json};

/// Partitions listed per category; the counts are always complete.
const LISTED: usize = 50;

pub struct Part {
    pub topic: String,
    pub p: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

/// Cluster health from metadata. `min_isr` holds min.insync.replicas per topic (missing = 1).
pub fn health(brokers: &[i32], controller: i32, parts: &[Part], min_isr: &HashMap<String, usize>) -> Value {
    let row = |x: &Part| json!({"topic": x.topic, "partition": x.p, "leader": x.leader, "replicas": x.replicas, "isr": x.isr});
    let (mut unavailable, mut under_min, mut at_min, mut under_rep) = (vec![], vec![], vec![], vec![]);
    for x in parts {
        let has_leader = x.leader >= 0;
        let min = min_isr.get(&x.topic).copied().unwrap_or(1);
        if !has_leader || !brokers.contains(&x.leader) {
            unavailable.push(x);
        }
        if !has_leader || x.isr.len() < min {
            under_min.push(x);
        } else if x.isr.len() == min && x.replicas.len() > 1 {
            // RF=1 topics are always "at min ISR"; Kafka lists them too, but it is noise here.
            at_min.push(x);
        }
        if x.isr.len() < x.replicas.len() {
            under_rep.push(x);
        }
    }
    let mut findings = vec![];
    if !unavailable.is_empty() {
        findings.push(finding(
            "critical",
            format!(
                "{} partition(s) have no live leader: clients can neither read nor write them. Bring the replica brokers back.",
                unavailable.len()
            ),
        ));
    }
    let blocked = under_min.iter().filter(|x| x.leader >= 0).count();
    if blocked > 0 {
        findings.push(finding(
            "critical",
            format!(
                "{blocked} partition(s) are below min.insync.replicas: acks=all producers get NOT_ENOUGH_REPLICAS."
            ),
        ));
    }
    if !at_min.is_empty() {
        findings.push(finding(
            "warning",
            format!(
                "{} partition(s) are at min.insync.replicas: one more broker failure stops acks=all writes to them.",
                at_min.len()
            ),
        ));
    }
    if !under_rep.is_empty() {
        findings.push(finding(
            "warning",
            format!("{} partition(s) are under-replicated (ISR smaller than the replica set).", under_rep.len()),
        ));
    }
    if controller < 0 {
        findings.push(finding("warning", "No active controller reported.".into()));
    }
    let status = if !unavailable.is_empty() || blocked > 0 {
        "critical"
    } else if findings.is_empty() {
        "healthy"
    } else {
        "degraded"
    };
    if findings.is_empty() {
        findings.push(finding("info", format!("All {} partitions have a live leader and a full ISR.", parts.len())));
    }
    let list = |v: &[&Part]| v.iter().take(LISTED).map(|x| row(x)).collect::<Vec<_>>();
    json!({
        "status": status, "brokers": brokers, "controller": controller, "partitions": parts.len(),
        "findings": findings,
        "unavailable": {"count": unavailable.len(), "partitions": list(&unavailable)},
        "under_min_isr": {"count": under_min.len(), "partitions": list(&under_min)},
        "at_min_isr": {"count": at_min.len(), "partitions": list(&at_min)},
        "under_replicated": {"count": under_rep.len(), "partitions": list(&under_rep)},
    })
}

fn finding(severity: &str, message: String) -> Value {
    json!({"severity": severity, "message": message})
}

/// One partition of a group snapshot (the console's group view).
#[derive(Clone, Debug, PartialEq)]
struct Row {
    committed: i64,
    end: Option<i64>,
    lag: i64,
    member: Option<String>,
}

fn rows(g: &Value) -> BTreeMap<(String, i64), Row> {
    let arr = g["offsets"].as_array().map(Vec::as_slice).unwrap_or_default();
    arr.iter()
        .filter_map(|o| {
            let k = (o["topic"].as_str()?.to_string(), o["partition"].as_i64()?);
            Some((
                k,
                Row {
                    committed: o["committed"].as_i64()?,
                    end: o["end"].as_i64(),
                    lag: o["lag"].as_i64().unwrap_or(0),
                    member: o["member"].as_str().map(str::to_string),
                },
            ))
        })
        .collect()
}

/// Diagnose a consumer group from one snapshot, or two taken `secs` apart (then with rates and
/// a trend). Snapshots are the console's group view: state, members[].assigned, offsets[].
pub fn group(first: &Value, second: Option<(&Value, f64)>) -> Value {
    let now = second.map_or(first, |s| s.0);
    let state = now["state"].as_str().unwrap_or("");
    let members = now["members"].as_array().map(Vec::as_slice).unwrap_or_default();
    let cur = rows(now);
    let lag: i64 = cur.values().map(|r| r.lag).sum();
    let mut findings = vec![];

    let rebalancing = |g: &Value| {
        g["state"].as_str().is_some_and(|s| s.contains("Rebalance") || s == "Assigning" || s == "Reconciling")
    };
    if state == "Empty" || state == "Dead" {
        findings.push(if lag > 0 {
            finding(
                "critical",
                format!("No consumers are running (group is {state}) while {lag} records wait. Start the consumers."),
            )
        } else {
            finding("info", format!("No consumers are running (group is {state}); nothing is waiting."))
        });
    } else if rebalancing(now) {
        let msg = if second.is_some() && rebalancing(first) {
            "The group stayed in a rebalance for the whole sample: consumption is paused. Look for consumers that crash-loop, or that exceed max.poll.interval.ms between polls."
        } else {
            "The group is rebalancing; consumption pauses until it settles."
        };
        findings.push(finding("warning", msg.into()));
    }

    let unowned: Vec<&(String, i64)> = cur.iter().filter(|(_, r)| r.member.is_none()).map(|(k, _)| k).collect();
    if !members.is_empty() && !rebalancing(now) && !unowned.is_empty() {
        findings.push(finding(
            "warning",
            format!(
                "{} partition(s) with committed offsets have no consumer (e.g. {}-{}): their topic may no longer be subscribed, so their lag never shrinks.",
                unowned.len(),
                unowned[0].0,
                unowned[0].1
            ),
        ));
    }
    let idle = members.iter().filter(|m| m["assigned"].as_array().is_none_or(|a| a.is_empty())).count();
    if idle > 0 && !rebalancing(now) && state == "Stable" {
        findings.push(finding(
            "info",
            format!(
                "{idle} of {} consumers have no partitions (more consumers than partitions); they add no throughput.",
                members.len()
            ),
        ));
    }
    if let Some((k, r)) = cur.iter().max_by_key(|(_, r)| r.lag)
        && cur.len() > 1
        && lag > 0
        && r.lag * 2 >= lag
        && r.lag > cur.values().filter(|o| o.lag > 0).count() as i64
    {
        findings.push(finding(
            "warning",
            format!(
                "Partition {}-{} holds {}% of the lag ({} of {lag}){}: a hot key or a slow consumer.",
                k.0,
                k.1,
                r.lag * 100 / lag,
                r.lag,
                r.member.as_deref().map(|m| format!(", owned by {m}")).unwrap_or_default()
            ),
        ));
    }
    let no_end: Vec<_> = cur.iter().filter(|(_, r)| r.end.is_none()).map(|(k, _)| format!("{}-{}", k.0, k.1)).collect();
    if !no_end.is_empty() {
        findings.push(finding(
            "warning",
            format!("Can't read the end offset of {} (no leader?); their lag is unknown.", no_end.join(", ")),
        ));
    }

    let mut out = json!({"group": now["group"], "state": state, "members": members.len(), "lag": lag});
    if let Some((_, secs)) = second {
        let before = rows(first);
        let secs = secs.max(0.001);
        let (mut consumed, mut produced) = (0i64, 0i64);
        let mut stalled = vec![];
        for (k, r) in &cur {
            let Some(b) = before.get(k) else { continue };
            consumed += (r.committed - b.committed).max(0);
            if let (Some(e1), Some(e0)) = (r.end, b.end) {
                produced += (e1 - e0).max(0);
            }
            if r.lag > 0 && r.member.is_some() && r.committed == b.committed {
                stalled.push(format!("{}-{}", k.0, k.1));
            }
        }
        let lag_before: i64 = before.values().map(|r| r.lag).sum();
        let rate = |n: i64| (n as f64 / secs * 10.0).round() / 10.0;
        out["sample_seconds"] = json!(secs);
        out["rates"] = json!({"produced_per_s": rate(produced), "consumed_per_s": rate(consumed), "lag_change_per_s": rate(lag - lag_before)});
        if state == "Stable" && !stalled.is_empty() {
            let shown: Vec<_> = stalled.iter().take(10).cloned().collect();
            findings.push(finding(
                "critical",
                format!(
                    "{} assigned partition(s) have lag but no new commits in {secs:.0}s ({}): the consumer is stuck or slow, or does not commit offsets.",
                    stalled.len(),
                    shown.join(", ")
                ),
            ));
        } else if lag > lag_before && lag > 0 {
            findings.push(finding(
                "warning",
                format!(
                    "Falling behind: {} records/s produced, {} records/s consumed. Add consumers (up to the partition count) or speed up processing.",
                    rate(produced),
                    rate(consumed)
                ),
            ));
        } else if lag < lag_before && lag > 0 {
            let per_s = (lag_before - lag) as f64 / secs;
            findings.push(finding(
                "info",
                format!(
                    "Catching up: lag falls by {:.1} records/s, about {:.0}s to zero at this pace.",
                    per_s,
                    lag as f64 / per_s
                ),
            ));
        }
    }
    if findings.is_empty() {
        findings.push(finding(
            "info",
            if lag == 0 { "Healthy: caught up." } else { "Consuming; no problem found." }.into(),
        ));
    }
    let mut top: Vec<(&(String, i64), &Row)> = cur.iter().collect();
    top.sort_by_key(|(_, r)| std::cmp::Reverse(r.lag));
    out["findings"] = json!(findings);
    out["partitions"] = json!(
        top.iter()
            .take(20)
            .map(|(k, r)| json!({"topic": k.0, "partition": k.1, "committed": r.committed, "end": r.end, "lag": r.lag, "member": r.member}))
            .collect::<Vec<_>>()
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(topic: &str, p: i32, leader: i32, replicas: &[i32], isr: &[i32]) -> Part {
        Part { topic: topic.into(), p, leader, replicas: replicas.to_vec(), isr: isr.to_vec() }
    }

    fn sev(v: &Value) -> Vec<String> {
        v["findings"].as_array().unwrap().iter().map(|f| f["severity"].as_str().unwrap().to_string()).collect()
    }

    #[test]
    fn health_follows_kafka_definitions() {
        let min = HashMap::from([("t".to_string(), 2)]);
        let parts = [
            part("t", 0, 1, &[1, 2, 3], &[1, 2, 3]), // healthy
            part("t", 1, 1, &[1, 2, 3], &[1, 2]),    // under-replicated, at min ISR
            part("t", 2, 2, &[1, 2, 3], &[2]),       // under min ISR
            part("t", 3, -1, &[1, 2, 3], &[]),       // no leader
            part("t", 4, 9, &[9, 2, 3], &[9, 2, 3]), // leader not live
            part("u", 0, 1, &[1], &[1]),             // RF=1, min 1: not listed as at-min
        ];
        let h = health(&[1, 2, 3], 1, &parts, &min);
        assert_eq!(h["status"], "critical");
        assert_eq!(h["unavailable"]["count"], 2);
        assert_eq!(h["under_min_isr"]["count"], 2);
        assert_eq!(h["at_min_isr"]["count"], 1);
        assert_eq!(h["under_replicated"]["count"], 3);
        assert_eq!(h["at_min_isr"]["partitions"][0]["partition"], 1);
    }

    #[test]
    fn health_healthy_and_degraded() {
        let parts = [part("t", 0, 1, &[1, 2, 3], &[1, 2, 3])];
        let h = health(&[1, 2, 3], 1, &parts, &HashMap::new());
        assert_eq!(h["status"], "healthy");
        assert_eq!(sev(&h), ["info"]);
        let parts = [part("t", 0, 1, &[1, 2, 3], &[1, 2])];
        let h = health(&[1, 2, 3], 1, &parts, &HashMap::from([("t".into(), 1)]));
        assert_eq!(h["status"], "degraded");
        assert_eq!(h["under_replicated"]["count"], 1);
        assert_eq!(h["at_min_isr"]["count"], 0);
    }

    fn snap(state: &str, members: Value, offsets: Value) -> Value {
        json!({"group": "g", "state": state, "members": members, "offsets": offsets})
    }

    fn off(t: &str, p: i64, committed: i64, end: i64, member: Option<&str>) -> Value {
        json!({"topic": t, "partition": p, "committed": committed, "end": end, "lag": (end - committed).max(0), "member": member})
    }

    fn msgs(v: &Value) -> String {
        v["findings"].as_array().unwrap().iter().map(|f| f["message"].as_str().unwrap()).collect::<Vec<_>>().join(" | ")
    }

    #[test]
    fn empty_group_with_lag_is_critical() {
        let g = snap("Empty", json!([]), json!([off("t", 0, 5, 15, None)]));
        let d = group(&g, None);
        assert_eq!(d["lag"], 10);
        assert_eq!(sev(&d), ["critical"]);
        assert!(msgs(&d).contains("No consumers are running"));
    }

    #[test]
    fn idle_members_unowned_and_skew() {
        let members = json!([
            {"member_id": "a", "assigned": [{"topic": "t", "partitions": [0, 1]}]},
            {"member_id": "b", "assigned": []}
        ]);
        let offsets =
            json!([off("t", 0, 0, 1000, Some("a")), off("t", 1, 0, 10, Some("a")), off("old", 0, 0, 5, None)]);
        let d = group(&snap("Stable", members, offsets), None);
        let m = msgs(&d);
        assert!(m.contains("1 of 2 consumers have no partitions"), "{m}");
        assert!(m.contains("no consumer (e.g. old-0)"), "{m}");
        assert!(m.contains("Partition t-0 holds 98% of the lag"), "{m}");
        assert_eq!(d["partitions"][0]["partition"], 0);
    }

    #[test]
    fn trend_stalled_falling_behind_catching_up() {
        let m = json!([{"member_id": "a", "assigned": [{"topic": "t", "partitions": [0]}]}]);
        let a = snap("Stable", m.clone(), json!([off("t", 0, 100, 200, Some("a"))]));
        // No commit progress while lagging: stalled.
        let b = snap("Stable", m.clone(), json!([off("t", 0, 100, 300, Some("a"))]));
        let d = group(&a, Some((&b, 10.0)));
        assert!(msgs(&d).contains("no new commits in 10s (t-0)"), "{}", msgs(&d));
        assert_eq!(d["rates"]["produced_per_s"], 10.0);
        // Committing, but slower than produce: falling behind.
        let b = snap("Stable", m.clone(), json!([off("t", 0, 150, 400, Some("a"))]));
        let d = group(&a, Some((&b, 10.0)));
        assert!(msgs(&d).contains("Falling behind: 20 records/s produced, 5 records/s consumed"), "{}", msgs(&d));
        // Lag shrinking: catching up with an ETA.
        let b = snap("Stable", m, json!([off("t", 0, 190, 200, Some("a"))]));
        let d = group(&a, Some((&b, 10.0)));
        assert!(msgs(&d).contains("Catching up: lag falls by 9.0 records/s, about 1s to zero"), "{}", msgs(&d));
    }

    #[test]
    fn rebalance_and_healthy() {
        let a = snap("PreparingRebalance", json!([{"member_id": "a", "assigned": []}]), json!([]));
        assert!(msgs(&group(&a, Some((&a, 5.0)))).contains("stayed in a rebalance"));
        assert!(msgs(&group(&a, None)).contains("is rebalancing"));
        let m = json!([{"member_id": "a", "assigned": [{"topic": "t", "partitions": [0]}]}]);
        let ok = snap("Stable", m, json!([off("t", 0, 50, 50, Some("a"))]));
        assert_eq!(msgs(&group(&ok, Some((&ok, 5.0)))), "Healthy: caught up.");
    }

    #[test]
    fn missing_end_offset_is_reported() {
        let m = json!([{"member_id": "a", "assigned": [{"topic": "t", "partitions": [0]}]}]);
        let g = snap(
            "Stable",
            m,
            json!([{"topic": "t", "partition": 0, "committed": 5, "end": null, "lag": 0, "member": "a"}]),
        );
        assert!(msgs(&group(&g, None)).contains("Can't read the end offset of t-0"));
    }
}
