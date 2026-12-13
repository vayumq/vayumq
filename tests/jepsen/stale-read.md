# Jepsen list-append, 2026-12-12

Run `20261212T160929.262Z`, dev `7120eb7`, assign, earliest, read_committed, RF 3,
idempotent producers, acks=all, kill/partition/pause. Keys 4 and 6 both lost sight of
acknowledged writes when the **same leader restarted in the same epoch**. Both prefixes
grew back without the client rewriting the missing values.

## What the client observed

`run.sh` pins the Jepsen suite to `002187b`. The VayuMQ adapter starts and signals nodes.
In the suite's `workload/list_append.clj`, key k maps to topic `t` followed by floor(k/2)
and partition k mod 2. Each read assigns that partition, seeks to the beginning, asks
`endOffsets` for the latest offset (ListOffsets), then calls `client.clj`'s `poll-up-to`
(Fetch) until the last offset reaches at least end minus one. A short Fetch alone would
make the client keep polling. The successful short read also needed a low end offset.
There were no transactions on these partitions, so the last stable offset (LSO) equalled
the high watermark (HW).

Times below are UTC from `jepsen.log` and `n*/vayu.log`. Operation indices and elapsed
seconds come from `history.edn`, with the values also in `history.txt`. The run has no
per-request broker trace, packet capture or HW checkpoint files. Broker attribution
follows from the leader-only handlers and the epochs bracketing each read. ISR log lines
record proposals. The exact on-disk HW, individual request epochs and failed routing
attempts were not logged. Recovery byte counts refer to the log recovery checkpoint,
which is independent of the HW checkpoint.

| UTC | Evidence |
| --- | --- |
| 16:57:40.187–41.584 | Network heals. n4 proposes ISR [4,1,5] for key 4 (`t2-0`, leader epoch 6, partition epoch 19). n1 proposes [1,3,2] for key 6 (`t3-0`, leader epoch 8, partition epoch 21). See n4 line 867 and n1 line 588. |
| 16:57:42.753–43.792 | Key 6 appends 296, 297 and 298 succeed (#17427, #17450, #17621). Read #17525 sees 296 and 297 at 43.293. |
| 16:57:43.874–45.978 | All five brokers killed. At 16:58:04.878 n1 and n3 are isolated from n2, n4 and n5. |
| 16:58:13.479–20.268 | All restart. n1 recovers 1,140 bytes on `t3-0`. Process 824 starts #17753 at 13.972. The majority serves at 17.290. The network heals at 18.686. n1 and n3 report metadata applied through index 389 at 20.268 (n1 lines 612, 637). |
| 16:58:20.323–20.430 | n1, epoch 8, is the inferred serving leader. #17798 (429.798 s) returns 279 values through 295, 37.569 s after 296 was acknowledged. #17833 returns 282 through 298 just 107 ms later. See `G-nonadjacent-item-realtime` #0. |
| 16:58:22.203–22.461 | Process 856 gets the ack for key 4 value 88 (#18176, 431.678 s). Process 839 reads all 85 values through 88 (#18224, 431.936 s). Value 88 occupies offset 84. |
| 16:58:22.817–52.414 | Pause all. Isolate n1 at 25.203. Kill n4 at 31.040–33.125. Heal at 37.870. Only n4 restarts at 52.248–52.361, recovering 152 bytes on `t2-0` (n4 line 958). Other brokers remain paused. |
| 16:59:05.195–10.431 | Kill n5, isolate it at 07.628. Append 89 starts at 08.063. Resume at 10.246–10.283. n4 reports metadata applied through 426 at 10.431 (line 1026). n5 is still in the ISR and cannot report its durable end. |
| 16:59:10.762–12.036 | Process 867 reads through 87 twice (#18554 and #18576). The second read spans 11.561–12.036 (#18568–18576, 481.036–481.512 s). Both return 84 values. The inferred leader is n4, epoch 6. See `G-single-item-realtime` #0 and `jepsen.log` lines 24052–24100. |
| 16:59:15.556–15.643 | n4 proposes fencing n5 after the five-second session timeout (lines 1075–1076). Removing n5 allows [4,1] to advance HW. Append 89 succeeds at 15.567 (#18597). #18624 sees both 88 and 89 at 15.643. |

The same leader epochs appear again in n1 line 648 and n4 line 1627. There is no
intervening election or truncation explaining either stale prefix. The later n1
`t3-0` truncation at 16:59:53.268 cuts 305 to 303, beyond the affected offsets.
The 49.83 s between #18176 and #18576 includes the outage. The first observed stale key 4
read completed about 0.6 s after n4 started serving.

## Recovery and Kafka comparison

VayuMQ checkpoints HW about every two seconds. Acknowledgements can advance between
checkpoints. On restart `Partition::set_state` restores the saved HW and starts with
unknown follower progress. Applied Raft metadata establishes ownership but says nothing
about the data HW. With the same leader epoch, `Log::assign_epoch` correctly retains the
original first offset for divergence checks. The KIP-207 check mistakenly used that
historical offset. It could pass with a restored HW below an acknowledged end. A second
race allowed HW to advance between reading an old bound and testing it for availability.

The comparison uses Kafka reference `c4cddf0`.

- `Partition.scala`, `makeLeader` and `fetchOffsetForTimestamp` (KIP-207). A fresh
  Partition starts below the first leader epoch. It records the local log end at
  leadership activation in `leaderEpochStartOffsetOpt`, separately from
  `LeaderEpochFileCache`. Until HW reaches that end, latest and unresolved timestamp
  lookups retry. Earliest and matches below the visible bound remain usable.
  `ReplicaManager` maps this to `OFFSET_NOT_AVAILABLE` (78) for ListOffsets v5+
  and `LEADER_NOT_AVAILABLE` (5) for earlier clients.
- `ReplicaManager.readFromLog` calls `Partition.localLogWithEpochOrThrow` and
  `fetchRecords`. `checkCurrentLeaderEpoch` rejects older epochs with
  `FENCED_LEADER_EPOCH` and newer ones with `UNKNOWN_LEADER_EPOCH` (KIP-320).
  Matching or unspecified epochs cannot detect this restart. `UnifiedLog.read` can
  return a prefix bounded by HW or LSO. Fetch does not establish a complete list.
- `Partition.maybeIncrementLeaderHW` uses follower progress and minimum ISR.
  `isFollowerInSync` requires reaching HW and the activation offset before joining.
  `PartitionChangeBuilder.electAnyLeader` prefers eligible in-sync replicas.
  VayuMQ's automatic elections use the ISR. Unclean election requires explicit action.

VayuMQ now records the activation log end in memory, preserves it on ISR-only changes,
and checks leadership, isolation bound and HW together under the log lock. It never
promotes unconfirmed log bytes to committed data. The same boundary protects ISR
expansion and the existing lag check. The restart tests in `src/data/tests.rs` cover
recovery by ISR shrink and by follower progress. Before the fix, restoring HW 1 after
acknowledging end 2 returned success with end 1.

The v0.2.0 tag lacked the ListOffsets guard. Commit `0913b31` added it using the persisted
epoch start. The scheduler and CDC replay paths do not handle ordinary client appends.
The `follow` interruption reacts to a changed topic ID, leader or epoch. Those stayed
stable here. Coordinator creation affects internal topics. Metrics moved the existing
predicate to `Log` without changing its comparison. None introduced this failure.

## Separate deposed leader and workload impact

Key 15 (`t7-1`, `G-single-item-realtime` #1) shows the known stale-leader window.
n5 and n4 were isolated at 17:02:04.395. All paused, then resumed at 17:02:17.473–17.515.
n2 proposed fencing n5 at 17.512. Append 188 succeeded at 17.719. Even after healing
at 18.401, process 1057 saw only through 170 at 21.701 (#34958) while process 1012
saw through 230 at 21.678. n5 still proposed ISR changes as epoch 0 leader at 22.557,
then truncated from 187 to 170 at 22.593. n1 reported leadership in epoch 1 at 22.815.
A client and deposed leader can agree on an obsolete epoch. The restart guard cannot
fence that pair. The later [heartbeat lease](../../docs/replication.md#client-read-and-write-leases)
addresses this separate case. With it, list-append was valid in 2 of 2 15-minute runs
(commit `a099cff`).

Queue and transactional consumers share Fetch and ListOffsets. Polling can return a
short or empty result and later catch up. A stale latest reset can replay records, and
a consumer treating an end snapshot as completion can stop early. Read-committed still
obeys LSO and filters aborted records. These observations show no loss of acknowledged
data or violation of transaction atomicity.
