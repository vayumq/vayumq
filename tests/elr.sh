#!/bin/bash
# Eligible leader replicas (KIP-966) on 3 nodes, min.insync.replicas=2, every partition on nodes
# 1,2,3 led by node 1 (Raft needs 2 of the 3 nodes up for any metadata change):
#   1. acks=all producer with the ISR full; SIGTERM node 3 while producing: the ISR is still at
#      min ISR, so node 3 leaves it for good (no ELR) and misses the records acked after it.
#   2. stop the producer; SIGTERM node 2: the ISR drops to [1], below min ISR, so node 2 is
#      in the ELR. acks=all writes now fail. Then kill -9 node 1, the leader.
#   The topic acks before fsync (flush.messages=10000), the case where a crash may lose acked
#   records; a topic that fsyncs before every ack keeps a crashed replica (tests/kill-all.sh).
#   3. restart nodes 1 and 3 (node 2 still down): node 1 crashed, so it leaves ISR and ELR; node 3
#      is stale. No leader may be elected: Isr empty, Elr 2, LastKnownElr 1 (kafka-topics.sh).
#   4. start node 2: it leads from the ELR, nodes 1 and 3 catch up, the ISR fills, the ELR clears.
#   5. every acked record read back once, in order; replicas byte-identical.
#   PORT_BASE=34092 DATA=/var/tmp/vayu-elr-elr tests/elr.sh   (needs docker: confluent-kafka, apache/kafka)
set -uo pipefail
source "$(dirname "$0")/lib-cluster.sh"
RATE=${RATE:-2000} KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.3.1}
export RATE
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-elr.XXXXXX") || exit 1
chmod 777 "$WORK"
DATA=${DATA:-$WORK/data}
rm -rf "$DATA"
TOPIC=elr-$$ PRODUCER=vayu-elr-producer-$$
trap 'nodes_kill_all; docker rm -f "$PRODUCER" >/dev/null 2>&1; [ -n "${KEEP:-}" ] || rm -rf "$WORK" "$DATA"' EXIT
trap 'exit 130' INT TERM
fail() {
  echo "FAIL: $*"
  for i in $NODES; do
    echo "--- n$i"
    tail -n 8 "$WORK/n$i.log"
    [ -n "${PID[$i]:-}" ] && "$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port "$i")" 2>&1 | head -5
  done
  KEEP=1
  exit 1
}
live() { local i b=; for i in $NODES; do [ -n "${PID[$i]:-}" ] && b+=${b:+,}localhost:$(client_port "$i"); done; echo "$b"; }
kafka() { timeout -k 10 120 docker run --rm --network host "$KAFKA_IMAGE" "/opt/kafka/bin/$1" --bootstrap-server "$(live)" "${@:2}"; }
# Partition lines of the topic as one node sees it (vayu topic describe: tab-separated).
parts() { "$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port "$1")" 2>/dev/null | grep $'\tPartition: '; }
isr_of() { parts "$1" | awk -F'\t' '{ i=$6; sub("Isr: ", "", i); print i }' | sort -u | tr '\n' ' '; }
leaders() { parts "$1" | awk -F'\t' '{ l=$4; sub("Leader: ", "", l); print l }' | sort -u | tr '\n' ' '; }
stop_node() { # SIGTERM: controlled shutdown, clean exit
  kill -TERM "${PID[$1]}" && wait "${PID[$1]}"
  local rc=$?
  PID[$1]=
  [ "$rc" = 0 ] || fail "node $1 exited $rc after SIGTERM"
}
wait_for() { # seconds, description, condition (evaluated on every try)
  local start=$SECONDS
  until eval "$3"; do ((SECONDS - start >= $1)) && fail "$2 not within ${1}s"; sleep 0.5; done
}

# VAYU_BIN: a prebuilt broker instead of building this tree.
[ -n "${VAYU_BIN:-}" ] && VAYU=$VAYU_BIN ||
  (cd "$ROOT" && CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2} flock "${BUILD_LOCK:-$ROOT/target/.build.lock}" cargo build -q --release) || exit 1
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
py_setup || exit 1
level=$(sed -n 's/^pub const LEVEL: u32 = \([0-9]*\);$/\1/p' "$ROOT/src/cluster/meta.rs")
wait_for 60 "metadata level $level" 'grep -q "metadata level $level" "$WORK/n1.log" "$WORK/n2.log" "$WORK/n3.log"'
until kafka kafka-topics.sh --create --topic "$TOPIC" --replica-assignment 1:2:3,1:2:3,1:2:3 \
  --config min.insync.replicas=2 --config flush.messages=10000 >/dev/null 2>&1; do
  ((++tries > 20)) && fail "creating $TOPIC"
  sleep 1
done
wait_for 60 "full ISR" '[ "$(isr_of 1)" = "1,2,3 " ]'

echo "1. producing acks=all; SIGTERM node 3 after 5 s (ISR 1,2,3 -> 1,2: at min ISR, no ELR)"
RF=3 py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
sleep 5
stop_node 3
wait_for 30 "ISR 1,2" '[ "$(isr_of 1)" = "1,2 " ]'
sleep 5 # records node 3 never sees
touch "$WORK/stop"
wait "$PRODUCER_JOB" || { cat "$WORK/producer.log"; fail "producer failed"; }
cat "$WORK/producer.log"

echo "2. SIGTERM node 2 (ISR 1,2 -> 1: below min ISR, node 2 is in the ELR); acks=all must fail"
stop_node 2
wait_for 30 "ISR 1" '[ "$(isr_of 1)" = "1 " ]'
kafka kafka-topics.sh --describe --topic "$TOPIC" | tee "$WORK/describe-2" | grep -v '^Topic:'
grep -c $'\tElr: 2\t' "$WORK/describe-2" | grep -qx 3 || fail "node 2 not in every ELR"
py "$PY_IMAGE" python /t/crash.py tryproduce "localhost:$(client_port 1)" "$TOPIC" /work || fail "a write was acked below min ISR"
echo "   kill -9 node 1, the leader"
node_kill 1

echo "3. restart nodes 1 (crashed) and 3 (stale); node 2 stays down: no leader may be elected"
node_start 1
node_start 3
wait_port "localhost:$(client_port 1)" 100 && wait_port "localhost:$(client_port 3)" 100 || fail "restart"
wait_for 60 "node 1 reporting its unclean shutdown" 'grep -q "did not shut down cleanly" "$WORK/n1.log"'
grep -q "did not shut down cleanly" "$WORK/n3.log" && fail "node 3 shut down cleanly but counted as unclean"
wait_for 60 "Isr empty on node 3" '[ "$(isr_of 3)" = " " ]'
sleep 15 # sessions of both restarted nodes long established: any election would have happened
[ "$(leaders 3)" = "-1 " ] || fail "a leader was elected without node 2: $(leaders 3)"
kafka kafka-topics.sh --describe --topic "$TOPIC" | tee "$WORK/describe-3" | grep -v '^Topic:'
[ "$(grep -c $'\tLeader: none\t.*\tIsr: \tElr: 2\tLastKnownElr: 1$' "$WORK/describe-3")" = 3 ] ||
  fail "expected Leader: none, Isr empty, Elr: 2, LastKnownElr: 1 on every partition"

echo "4. start node 2: it leads from the ELR, the others catch up"
node_start 2
wait_port "localhost:$(client_port 2)" 100 || fail "node 2 did not start"
wait_for 60 "node 2 leading" '[ "$(leaders 3)" = "2 " ]'
wait_for 60 "full ISR" '[ "$(isr_of 3 | tr , "\n" | sort | tr -d "\n ")" = 123 ]'
kafka kafka-topics.sh --describe --topic "$TOPIC" | tee "$WORK/describe-4" | grep -v '^Topic:'
[ "$(grep -c $'\tLeader: 2\t.*\tElr: \tLastKnownElr: $' "$WORK/describe-4")" = 3 ] || fail "ELR not cleared"
grep -q "leads from the eligible leader replicas" "$WORK"/n*.log || fail "no ELR election logged"

echo "5. every acked record"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
replicas_identical "$TOPIC" || fail "replicas differ"
echo "PASS: tests/elr.sh"
