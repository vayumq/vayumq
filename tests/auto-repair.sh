#!/bin/bash
# Auto-repair (--auto-repair-after-secs): three nodes, a topic with replication factor 2 under an
# idempotent acks=all producer. Node 3 is killed and stays down; after the timeout the controller
# moves each of its replicas to the other live node, so every partition is back to 2 in-sync
# replicas without anyone running reassign. Node 3 then comes back as a non-replica (its old
# partition data removed). Every acked record is there exactly once, and both replicas of each
# partition are byte-identical.
#   PORT_BASE=25092 tests/auto-repair.sh
set -uo pipefail
source "$(dirname "$0")/lib-cluster.sh"
AFTER=${AFTER:-10} RATE=${RATE:-1000}
export RATE RF=2
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-repair.XXXXXX") || exit 1
chmod 777 "$WORK"
DATA=$WORK/data
TOPIC=repair-$$ PRODUCER=vayu-repair-producer-$$
trap 'nodes_kill_all; docker rm -f "$PRODUCER" >/dev/null 2>&1; [ -n "${KEEP:-}" ] || rm -rf "$WORK"' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; for i in $NODES; do echo "--- n$i"; grep -E "auto-repair|moving|WARN|ERROR" "$WORK/n$i.log" | tail -n 6; done; KEEP=1; exit 1; }
describe() { # ask any running node
  local i
  for i in $NODES; do [ -n "${PID[$i]:-}" ] && "$VAYU" topic describe "$1" -b "localhost:$(client_port "$i")" 2>/dev/null && return; done
}
# Every partition: 2 replicas, none of them $1, both in the ISR.
repaired() {
  describe "$TOPIC" | awk -F'\t' -v dead="$1" '$3 ~ /^Partition: / {
      n++; r=$5; sub("Replicas: ", "", r); i=$6; sub("Isr: ", "", i)
      if (split(r, a, ",") == 2 && a[1] != dead && a[2] != dead && split(i, b, ",") == 2) ok++
    } END { exit !(n > 0 && n == ok) }'
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 flock "${BUILD_LOCK:-$ROOT/target/.build.lock}" cargo build -q --release) || exit 1
for i in $NODES; do START_ARGS="--auto-repair-after-secs $AFTER" node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
py_setup || exit 1
for _ in $(seq 100); do py "$PY_IMAGE" python /t/crash.py create "$BOOTSTRAP" "$TOPIC" /work >/dev/null 2>&1 && break; sleep 0.5; done
for _ in $(seq 120); do repaired none && break; sleep 0.5; done
repaired none || fail "initial ISR not full: $(describe "$TOPIC")"
held=$(describe "$TOPIC" | grep -c 'Replicas: \(3,\|[0-9],3	\)')
[ "$held" -gt 0 ] || fail "node 3 holds no replica of $TOPIC"
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
sleep 5

node_kill 3
t0=$SECONDS
echo "killed node 3, which held $held of the partitions"
until repaired 3; do
  [ $((SECONDS - t0)) -gt $((AFTER + 90)) ] && fail "not repaired $((AFTER + 90)) s after node 3 died: $(describe "$TOPIC")"
  sleep 1
done
took=$((SECONDS - t0))
[ "$took" -ge "$AFTER" ] || fail "repaired after ${took}s, before the ${AFTER}s timeout"
echo "every partition back to 2 in-sync replicas without node 3, ${took}s after it died (timeout ${AFTER}s)"

node_start 3
wait_port "localhost:$(client_port 3)" 100 || fail "node 3 did not restart"
# Removed replicas keep their directory but drop their records.
for _ in $(seq 60); do
  left=$(cat "$DATA/n3/$TOPIC"-*/*.log 2>/dev/null | wc -c)
  [ "$left" = 0 ] && break
  sleep 0.5
done
[ "$left" = 0 ] || fail "node 3 still holds $left bytes of $TOPIC"
sleep 3
repaired 3 || fail "node 3's return changed the assignment: $(describe "$TOPIC")"
echo "node 3 came back as a non-replica; its old partition data was removed"

touch "$WORK/stop"
wait "$PRODUCER_JOB" || { cat "$WORK/producer.log"; fail "producer failed"; }
cat "$WORK/producer.log"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
nodes_kill_all
# Both replicas of each partition (all on nodes 1 and 2 now) hold the same bytes.
for d in "$DATA"/n1/"$TOPIC"-*; do
  p=$(basename "$d")
  a=$(cat "$DATA/n1/$p"/*.log | sha256sum) b=$(cat "$DATA/n2/$p"/*.log 2>/dev/null | sha256sum)
  [ "$a" = "$b" ] || fail "$p differs between nodes 1 and 2"
done
echo "PASS: node 3 down ${AFTER}s -> its replicas moved to the live node automatically; 0 lost or duplicated; replicas identical"
