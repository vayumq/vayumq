#!/bin/bash
# 3-node cluster test: start 3 local nodes, check they form one cluster (Metadata lists 3 brokers,
# RF=3 topics get 3 replicas and a full ISR, RF=4 is refused), produce with an idempotent acks=all
# producer, read everything back, then check that every replica holds byte-identical logs.
#   tests/cluster.sh          builds target/release/vayu first
# Env: DATA (default /var/tmp/vayu-repl, wiped), SECS of producing (default 8), RATE msgs/s (5000).
set -u
source "$(dirname "$0")/lib-cluster.sh"
SECS=${SECS:-8}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-cluster.XXXXXX")
chmod 777 "$WORK"
TOPIC=repl-$(date +%s)
trap 'nodes_kill_all; docker rm -f vayumq-cluster-producer-$$ >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "3 nodes up (pids ${PID[1]} ${PID[2]} ${PID[3]}), work dir $WORK"

# The cluster forms: a topic with replication factor 3 can be created once all 3 brokers registered.
for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 -b localhost:$(client_port 1) >/dev/null 2>&1 && break
  sleep 0.2
done
"$VAYU" topic describe "$TOPIC" -b localhost:$(client_port 2) > "$WORK/describe" || fail "describe $TOPIC"
cat "$WORK/describe"
grep -q "ReplicationFactor: 3" "$WORK/describe" || fail "topic is not RF=3"
[ "$(grep -c "Isr: [0-9],[0-9],[0-9]" "$WORK/describe")" = 3 ] || fail "not every partition has a full ISR"
"$VAYU" topic describe "$TOPIC" -b localhost:$(client_port 3) | grep -q "min.insync.replicas=2" || fail "min.insync.replicas is not 2"
# Every node answers the same metadata, and too high a replication factor is refused.
for i in 2 3; do
  "$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port "$i")" | tail -n +2 | diff - <(tail -n +2 "$WORK/describe") >/dev/null ||
    fail "node $i disagrees about the topic"
done
out=$("$VAYU" topic create too-many --replication-factor 4 -b localhost:$(client_port 1) 2>&1) && fail "RF=4 accepted on 3 nodes"
echo "$out" | grep -q INVALID_REPLICATION_FACTOR || fail "RF=4 error: $out"
echo "RF=4 refused: INVALID_REPLICATION_FACTOR"

py_setup || exit 1
py --name "vayumq-cluster-producer-$$" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER=$!
sleep "$SECS"
touch "$WORK/stop"
wait $PRODUCER
cat "$WORK/producer.log"
verify_topic "$TOPIC" || fail "verify"

echo "Replica logs:"
for _ in $(seq 50); do replicas_identical "$TOPIC" > "$WORK/identical" && break; sleep 0.2; done
cat "$WORK/identical"
grep -q DIFFERENT "$WORK/identical" && fail "replicas differ"
echo "PASS: 3-node cluster, RF=3, acks=all, all replicas byte-identical"
rm -rf "$WORK" "$DATA"
