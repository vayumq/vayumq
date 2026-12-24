#!/bin/bash
# Schedule 2,000 keyed and unkeyed records on three replicated partitions, in five due-time
# waves. Kill and then pause successive leaders of vayu.schedule-0. Check that deposed owners
# are fenced at both destinations, every target record arrives once and after its due time, and
# replicated GC leaves a far-future record pending on all three replicas.
# Run CARGO_BUILD_JOBS=2 cargo build --release before running this test.
# Env: PORT_BASE (see lib-cluster.sh), VAYU_BIN (default: target/release/vayu).
set -uo pipefail
source "$(dirname "$0")/lib-cluster.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-schedule.XXXXXX") || exit 1
DATA=$WORK/data
TOPIC=scheduled-target
START_ARGS="--default-partitions 3 --default-replication-factor 3 --auto-leader-rebalance-enable false"
RUST_LOG=${RUST_LOG:-warn,vayu=info}
B=localhost:$(client_port 1)
read -r started _ < /proc/uptime
started=${started/./}
previous=$started
phase() {
  local now
  read -r now _ < /proc/uptime
  now=${now/./}
  printf '[%s] +%d ms (%d ms total) %s\n' "$(date -u +%FT%T.%3NZ)" "$((10 * (now - previous)))" \
    "$((10 * (now - started)))" "$*"
  previous=$now
}
watch_pid=
cleanup() {
  if [ -n "$watch_pid" ]; then
    kill "$watch_pid" 2>/dev/null
    wait "$watch_pid" 2>/dev/null
  fi
  nodes_kill_all
  rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() {
  phase "FAIL: $*" >&2
  [ ! -s "$WORK/watch.log" ] || cat "$WORK/watch.log" >&2
  for i in $NODES; do [ ! -f "$WORK/n$i.log" ] || tail -25 "$WORK/n$i.log" >&2; done
  exit 1
}

describe() {
  timeout --kill-after=1s 2s "$VAYU" topic describe "$1" -b "localhost:$(client_port "$2")" 2>/dev/null
}
run_cli() { timeout --kill-after=1s 35s "$VAYU" "$@"; }
full_isr() { # topic, node: all three partitions have all three replicas in the ISR
  describe "$1" "$2" |
    awk -F'\t' '$3 ~ /^Partition: / { n++; if ($6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/) ok++ } END { exit !(n == 3 && n == ok) }'
}
schedule_leader() { # topic, partition, [skip-node]
  local i
  for i in $NODES; do
    [ -n "${PID[$i]:-}" ] && [ "$i" != "${3:-}" ] || continue
    describe "$1" "$i" |
      awk -F'\t' -v p="Partition: $2" '$3 == p { sub("Leader: ", "", $4); if ($4 >= 0) { print $4; f=1 } } END { exit !f }' &&
      return 0
  done
  return 1
}
ready() { full_isr vayu.schedule "$1" && full_isr __vayu_schedule_state "$1" && full_isr "$TOPIC" "$1"; }
wait_until() {
  local now end
  read -r now _ < /proc/uptime
  end=$(("${now/./}" + 100 * $1))
  shift
  until "$@"; do
    read -r now _ < /proc/uptime
    [ "${now/./}" -lt "$end" ] || return 1
    sleep 0.2
  done
}

VAYU=${VAYU_BIN:-$VAYU}
[ -f "$VAYU" ] && [ -x "$VAYU" ] ||
  fail "broker binary $VAYU is unavailable; run CARGO_BUILD_JOBS=2 cargo build --release or set VAYU_BIN"
phase "Using prebuilt broker: $VAYU"
for i in $NODES; do
  for port in "$(client_port "$i")" "$(internal_port "$i")"; do
    case "$port" in 5432|8080) fail "reserved port $port";; esac
    if (exec 3<>"/dev/tcp/localhost/$port") 2>/dev/null; then fail "port $port is already in use"; fi
  done
done
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
phase 'All Kafka listeners open'
wait_until 30 full_isr vayu.schedule 1 || fail "schedule topic did not reach full ISR"
phase 'Schedule topic has full ISR'
run_cli topic create "$TOPIC" --partitions 3 --replication-factor 3 -b "$B" || fail "create target"
wait_until 30 ready 1 || fail "topics did not reach full ISR"
phase 'All topics have full ISR'

victim=$(schedule_leader vayu.schedule 0) || fail "no schedule leader"
state=$(schedule_leader __vayu_schedule_state 0) || fail "no state leader"
[ "$victim" != "$state" ] || fail "schedule and state partition 0 need different leaders to exercise RPC"
state_part=
for p in {0..2}; do
  if [ "$(schedule_leader __vayu_schedule_state "$p")" = "$victim" ]; then state_part=$p; break; fi
done
[ -n "$state_part" ] || fail "no state partition on node $victim"
target_part=
for p in {0..2}; do
  if [ "$(schedule_leader "$TOPIC" "$p")" = "$victim" ]; then target_part=$p; break; fi
done
[ -n "$target_part" ] || fail "no target partition on node $victim"
echo "Schedule partition 0 is led by node $victim, state partition 0 by node $state"

python3 -E "$T/schedule-delivery.py" watch "$WORK" "$TOPIC" "$(client_port 1)" "$(client_port 2)" "$(client_port 3)" \
  > "$WORK/watch.log" 2>&1 &
watch_pid=$!
# Hold one record out of the five waves for a due-time probe during SIGSTOP.
first_due=$(( $(date +%s%3N) + 6000 ))
python3 -E - "$WORK" "$first_due" "$state_part" <<'PY' || fail "generate input"
from contextlib import ExitStack
from pathlib import Path
import sys

work, start, state_part = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
with ExitStack() as files:
    inputs = {(w, p, k): files.enter_context((work / f"{w}-{p}-{k}").open("w"))
              for w in range(5) for p in range(3) for k in range(2)}
    expected = files.enter_context((work / "expected").open("w"))
    for i in range(2000):
        if i == 6 + state_part:
            continue
        wave, partition, keyed = i % 5, i % 3, i % 2
        key = f"key-{i}" if keyed else "null"
        value = f"record-{i}"
        print(f"{value}\t{key}\t{start + wave * 5000}", file=expected)
        print(f"{key}\t{value}" if keyed else value, file=inputs[wave, partition, keyed])
PY
for wave in {0..4}; do
  due=$((first_due + wave * 5000))
  for p in {0..2}; do
    run_cli produce "$TOPIC" --partition "$p" --deliver-at "$due" -b "$B" < "$WORK/$wave-$p-0" || fail "produce unkeyed"
    run_cli produce "$TOPIC" --partition "$p" --deliver-at "$due" --parse-key -b "$B" < "$WORK/$wave-$p-1" || fail "produce keyed"
  done
  if [ "$wave" -eq 0 ]; then
    marker_offset=$(cat "$WORK/0-0-0" "$WORK/0-0-1" | wc -l)
    printf 'far-future-marker\n' | run_cli produce "$TOPIC" --partition 0 --deliver-at 9223372036854775807 -b "$B" \
      || fail "produce far-future record"
  fi
done
[ "$(date +%s%3N)" -lt $((first_due - 1000)) ] || fail "produce did not finish before the pre-due check"
phase 'Scheduled all five waves and the far-future marker'
run_cli consume "$TOPIC" --from-beginning --max-messages 1 --timeout-ms 250 -b "$B" > "$WORK/early" ||
  fail "pre-due read"
[ ! -s "$WORK/early" ] || fail "a record was visible before the first due time"
phase 'Pre-due read was empty'

run_cli consume "$TOPIC" --from-beginning --max-messages 400 --timeout-ms 10000 -b "$B" > "$WORK/first" || fail "read first wave"
[ "$(wc -l < "$WORK/first")" -eq 400 ] || fail "first wave did not deliver before the kill"
[ "$(date +%s%3N)" -lt $((first_due + 5000)) ] || fail "missed the window between the first two waves"
node_kill "$victim"
phase "Sent SIGKILL to node $victim after the first 400 deliveries"
successor() { new=$(schedule_leader vayu.schedule 0 "$victim") && [ "$new" != "$victim" ]; }
moved() { local node; node=$(schedule_leader "$1" "$2" "$victim") && [ "$node" != "$victim" ]; }
wait_until 45 successor || fail "schedule partition 0 did not fail over"
phase "Elected node $new for vayu.schedule-0 after SIGKILL"
kill_elected=$((10 * previous))
wait_until 15 moved __vayu_schedule_state "$state_part" || fail "state partition $state_part did not fail over"
wait_until 15 moved "$TOPIC" "$target_part" || fail "target partition $target_part did not fail over"
phase "State partition $state_part and target partition $target_part also moved off node $victim"
wait_until 25 grep -q 'vayu.schedule-0: replayed intent of' "$WORK/n$new.log" || fail "no intent replay on node $new"
phase "Node $new replayed the last intent for vayu.schedule-0"
node_start "$victim"
wait_port "localhost:$(client_port "$victim")" 100 || fail "node $victim did not restart"
phase "Node $victim restarted"
wait_until 60 ready "$new" || fail "topics did not recover full ISR"
phase 'Full ISR restored after SIGKILL'

# Read metadata from the controller and send stale requests to current leaders. Use a real
# record batch and the state partition's current log end so that compare-and-append alone
# would accept the state write.
cat > "$WORK/fence.py" <<'PYTHON'
import json
from pathlib import Path
import socket
import struct
import sys

work = Path(sys.argv[1])
base, controller = map(int, sys.argv[2:4])
target, action = sys.argv[4:]

def request(node, internal, payload):
    with socket.create_connection(("127.0.0.1", base + 100 * node + internal), timeout=5) as conn:
        conn.sendall(struct.pack(">I", len(payload)) + payload)
        with conn.makefile("rb") as stream:
            length, = struct.unpack(">I", stream.read(4))
            return stream.read(length)

def rpc(node, kind, payload):
    return request(node, 1, bytes([kind]) + payload)

def metadata(topic):
    return json.loads(rpc(controller, 16, json.dumps([0, [[topic, 0]]]).encode()))

def owner(fields):
    return dict(zip(("id", "node", "epoch"), fields), p=0)

state = "__vayu_schedule_state"
current = metadata(state)
if action == "save":
    old = owner(current["owner"])
    (work / "owner.json").write_text(json.dumps(old))
elif action == "limit-target":
    # Cmd::SetConfigs through the controller's PROPOSE RPC. Wait for the target
    # leader to apply it before scheduling the record that cannot be delivered.
    cmd = {"SetConfigs": {"name": target, "configs": {
        "min.insync.replicas": "2", "max.message.bytes": "100",
    }}}
    assert json.loads(rpc(controller, 5, json.dumps(cmd).encode())) == {"Ok": {"Ok": None}}
else:
    old = json.loads((work / "owner.json").read_text())
    assert old["epoch"] < current["owner"][2], (old, current)
    dest = owner(current["destinations"][0]["leader"])
    part = work / "data" / f"n{dest['node']}" / f"{state}-0"
    log = sorted(part.glob("*.log"))[-1].read_bytes()
    offset = at = 0
    batch = b""
    while at < len(log):
        offset, size = struct.unpack_from(">qi", log, at)
        batch = log[at:at + 12 + size]
        at += len(batch)
    assert batch and len(batch) == size + 12
    # Produce validates a zero base offset. The stored offset is outside the CRC.
    batch = bytes(8) + batch[8:]
    target_leader = owner(metadata(target)["destinations"][0]["leader"])

    def append(topic, dst, source, end=None, due=None):
        op = {"Append": {"owner": source, "expect_next": end, "due": due, "replay": False}}
        req = json.dumps({"topic": topic, "dest": dst, "op": op}).encode()
        code, = struct.unpack(">h", rpc(dst["node"], 15, struct.pack(">I", len(req)) + req + batch))
        return code

    assert append(state, dest, old, end=offset + 1) == 74
    assert append(target, target_leader, old) == 74
    print(f"Stale state write and delivery returned FENCED_LEADER_EPOCH (74) for node {old['node']}")
    code = append(target, target_leader, owner(current["owner"]), due=2**63 - 1)
    assert code == 7, ("future delivery", code)

    # Kafka DeleteRecords v0, directed to each topic's actual leader. Only scheduler GC
    # should be able to move these log starts, including while a future record is pending.
    for topic, node in [(state, dest["node"]), ("vayu.schedule", current["owner"][1])]:
        name = topic.encode()
        header = struct.pack(">hhihi", 21, 0, 1, -1, 1)
        body = struct.pack(">h", len(name)) + name + struct.pack(">iiqi", 1, 0, -1, 1000)
        reply = request(node, 0, header + body)
        assert struct.unpack_from(">iqh", reply, 18 + len(name)) == (0, -1, 44)
    print("Target leader refused a future delivery and Kafka DeleteRecords protected both scheduler topics")
PYTHON

live_peer() { for i in $NODES; do [ "$i" = "$1" ] || { echo "$i"; return; }; done; }
controller_on() {
  timeout --kill-after=1s 2s "$VAYU" cluster status -b "localhost:$(client_port "$1")" 2>/dev/null |
    awk '/^controller: [1-3]/ { print $2; found=1 } END { exit !found }'
}
victim=$new
peer=$(live_peer "$victim")
controller=$(controller_on "$peer") || fail "no controller before pause"
python3 -E "$WORK/fence.py" "$WORK" "$PB" "$controller" "$TOPIC" save || fail "capture old scheduler epoch"
# Snapshot the replay count in each node's log. The restarted node can already contain
# messages from its first term, which must not satisfy the resumed leadership check.
replays() { grep -c 'vayu.schedule-0: replayed intent of' "$WORK/n$1.log" || true; }
ready_schedulers() { grep -c 'vayu.schedule-0: scheduler ready' "$WORK/n$1.log" || true; }
declare -A BEFORE READY_BEFORE
for i in $NODES; do
  BEFORE[$i]=$(replays "$i")
  READY_BEFORE[$i]=$(ready_schedulers "$i")
done
# Leave a live scheduler with a pending state write to the paused node. The new state
# leader must take it before SIGCONT, while the old RPC can still be waiting for a reply.
[ "$(schedule_leader __vayu_schedule_state "$state_part")" = "$victim" ] ||
  fail "__vayu_schedule_state-$state_part must be led by the node being paused"
[ "$(schedule_leader vayu.schedule "$state_part")" != "$victim" ] ||
  fail "vayu.schedule-$state_part needs a live leader during SIGSTOP"
probe_due=$(( $(date +%s%3N) + 1000 ))
printf 'during-pause\tnull\t%s\n' "$probe_due" >> "$WORK/expected"
printf 'during-pause\n' | run_cli produce "$TOPIC" --partition "$state_part" --deliver-at "$probe_due" \
  -b "localhost:$(client_port "$peer")" || fail "schedule the state failover probe"
[ "$(date +%s%3N)" -lt "$probe_due" ] || fail "missed the state failover probe's pre-due window"
kill -STOP "${PID[$victim]}" || fail "pause node $victim"
phase "Sent SIGSTOP to node $victim while it led schedule partition 0"
wait_until 45 successor || fail "schedule partition 0 did not fail over after SIGSTOP"
phase "Elected node $new for vayu.schedule-0 after SIGSTOP"
pause_elected=$((10 * previous))
replayed() {
  [ "$(replays "$new")" -gt "${BEFORE[$new]}" ] &&
    [ "$(ready_schedulers "$new")" -gt "${READY_BEFORE[$new]}" ]
}
wait_until 5 replayed || fail "vayu.schedule-0 on node $new did not finish replay within 5 s of election"
phase "Node $new replayed its intent and is ready for vayu.schedule-0"
controller=$(controller_on "$peer") || fail "no controller after pause"
python3 -E "$WORK/fence.py" "$WORK" "$PB" "$controller" "$TOPIC" fence || fail "scheduler fence, due time or admin protection check"
phase 'Checked scheduler fencing, future delivery and DeleteRecords'
due=$(( $(date +%s%3N) + 1000 ))
printf 'while-paused\tnull\t%s\n' "$due" >> "$WORK/expected"
printf 'while-paused\n' | run_cli produce "$TOPIC" --partition 0 --deliver-at "$due" \
  -b "localhost:$(client_port "$new")" || fail "schedule on successor while old leader is paused"
pause_delivery() {
  timeout --kill-after=1s 5s "$VAYU" consume "$TOPIC" --from-beginning --timeout-ms 1500 \
    -b "localhost:$(client_port "$new")" > "$WORK/paused" &&
    grep -qx 'while-paused' "$WORK/paused" && grep -qx 'during-pause' "$WORK/paused"
}
wait_until 10 pause_delivery || fail "schedule and state failover probes did not deliver while node $victim was paused"
kill -CONT "${PID[$victim]}" || fail "resume node $victim"
phase "Sent SIGCONT to node $victim after node $new delivered a new record"
wait_until 60 ready "$new" || fail "topics did not recover full ISR after SIGCONT"
phase 'Full ISR restored after SIGCONT'

gc_replicated() {
  local i low
  for i in $NODES; do
    [ -s "$DATA/n$i/vayu.schedule-0/log-start-offset" ] || return 1
    low=$(cat "$DATA/n$i/vayu.schedule-0/log-start-offset") || return 1
    [ "$low" -gt 0 ] && [ "$low" -le "$marker_offset" ] || return 1
  done
}
wait_until 30 gc_replicated || fail "GC did not replicate or passed pending offset $marker_offset"
phase "GC advanced all three log starts without passing pending offset $marker_offset"
for topic in vayu.schedule __vayu_schedule_state; do
  if run_cli topic delete "$topic" -b "localhost:$(client_port "$new")" > "$WORK/delete" 2>&1; then
    fail "Kafka DeleteTopics removed protected topic $topic"
  fi
  grep -iE 'POLICY_VIOLATION|error 44|\(44\)' "$WORK/delete" >/dev/null || fail "unexpected DeleteTopics error for $topic"
done
phase 'Checked DeleteTopics protection'

# A record the target accepted when it was scheduled but refuses when due (its size limit dropped
# in between) is skipped and logged; it does not block the partition, and a recreated target with
# the same name gets only records scheduled for it. (A record the target refuses already when it
# is scheduled is refused at produce time: see the DeleteTopics check above for the error path.)
REPLACED=scheduled-replacement
new_bootstrap=localhost:$(client_port "$new")
run_cli topic create "$REPLACED" --partitions 3 --replication-factor 3 -b "$new_bootstrap" || fail "create replacement target"
wait_until 30 full_isr "$REPLACED" "$new" || fail "replacement target did not reach full ISR"
skip_due=$(($(date +%s%3N) + 30000))
printf '%0256d\n' 0 | run_cli produce "$REPLACED" --partition 0 --deliver-at "$skip_due" -b "$new_bootstrap" ||
  fail "produce record for replacement target"
controller=$(controller_on "$new") || fail "no controller before target replacement"
python3 -E "$WORK/fence.py" "$WORK" "$PB" "$controller" "$REPLACED" limit-target || fail "limit replacement target"
target_limited() {
  local n
  for n in $NODES; do
    describe "$REPLACED" "$n" |
      grep -F 'max.message.bytes=100,' >/dev/null || return 1
  done
}
wait_until 15 target_limited || fail "replacement target did not apply size limit"
[ "$(date +%s%3N)" -lt "$skip_due" ] || fail "size limit applied only after the record was due; raise the delay"
phase 'Replacement target limited before the record was due'
wait_until 75 grep -q "target $REPLACED[^ ]* refuses the scheduled record (error 10); skipping it" "$WORK"/n*.log ||
  fail "the scheduler did not skip the record its target refuses"
phase 'Scheduler skipped the record the target refuses'
run_cli topic delete "$REPLACED" -b "$new_bootstrap" || fail "delete target"
run_cli topic create "$REPLACED" --partitions 3 --replication-factor 3 -b "$new_bootstrap" ||
  fail "recreate target"
wait_until 30 full_isr "$REPLACED" "$new" || fail "recreated target did not reach full ISR"
printf 'after-recreation\n' | run_cli produce "$REPLACED" --partition 0 --deliver-at 0 -b "$new_bootstrap" ||
  fail "produce for recreated target"
wait_until 45 run_cli consume "$REPLACED" --from-beginning --max-messages 1 --timeout-ms 3000 -b "$new_bootstrap" >/dev/null ||
  fail "recreated target got nothing"
run_cli consume "$REPLACED" --from-beginning --timeout-ms 6000 -b "$new_bootstrap" > "$WORK/replaced" ||
  fail "read recreated target"
[ "$(cat "$WORK/replaced")" = after-recreation ] || fail "incorrect records on the recreated target"
phase 'Verified target recreation by consuming to idle'

# Read from the beginning after the final due time. An idle timeout lets extra copies surface.
wait_ms=$((first_due + 20000 - $(date +%s%3N)))
if [ "$wait_ms" -gt 0 ]; then sleep "$(printf '%d.%03d' "$((wait_ms / 1000))" "$((wait_ms % 1000))")"; fi
phase 'Last due time reached'
run_cli consume "$TOPIC" --from-beginning --print-key --print-offset --timeout-ms 6000 \
  -b "localhost:$(client_port "$new")" > "$WORK/received" || fail "read target"
phase 'Read scheduled target to idle'

touch "$WORK/stop-watch"
wait "$watch_pid"
watch_status=$?
watch_pid=
[ "$watch_status" -eq 0 ] || fail "delivery visibility monitor exited with status $watch_status"
python3 -E "$T/schedule-delivery.py" verify "$WORK" "$TOPIC" "$new" "$kill_elected" "$pause_elected" ||
  fail "verify deliveries"
phase 'Verified all scheduled deliveries'
