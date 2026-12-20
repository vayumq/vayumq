#!/bin/bash
# Losing nodes for good (docs/replication.md, "Recovering from losing nodes"), on 5 nodes:
# A. Nodes 2 and 3 die with their disks. `vayu cluster recover --dead 2,3` gives every partition
#    live replicas: an RF 3 topic loses no acked record, a topic that lived only on {2,3} starts
#    empty and works. Node 2 restarted with its old data takes no part.
# B. Then 4 and 5 die too, a majority of the voters {1,4,5}. `vayu cluster force-quorum` on
#    node 1 and `recover --dead 4,5` bring the cluster back with every acked record of the RF 3
#    topic, and two fresh nodes join.
set -eu -o pipefail
source "$(dirname "$0")/lib-cluster.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayu-majority-loss.XXXXXX")
DATA=$WORK/data
KAFKA_IMAGE=apache/kafka:4.3.1 # same pin as compat/
echo "Majority-loss logs in $WORK"
ALL="1 2 3 4 5 6 7"
cleanup() {
  set +e
  for i in $ALL; do node_kill "$i"; done
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; exit 1; }
ops_build
boot=localhost:$(client_port 1)
cluster() { "$VAYU" cluster -b "$boot" "$@"; }
voters() { cluster status | awk '$2 == "voter" { print $1 }' | sort -n | tr '\n' ' '; }
kafka_topics() { docker run --rm --network host --entrypoint /opt/kafka/bin/kafka-topics.sh "$KAFKA_IMAGE" --bootstrap-server "$boot" "$@"; }
read_all() { # topic count
  "$VAYU" consume "$1" --from-beginning --timeout-ms 15000 --max-messages "$2" -b "$boot" | sort -n
}
recover() { # ids: retried until the lost brokers are fenced (a session after they stopped)
  local out
  for _ in $(seq 60); do
    out=$("$VAYU" cluster recover --dead "$1" --yes -b "$boot" 2>&1) && { echo "$out"; return 0; }
    sleep 1
  done
  echo "$out"
  return 1
}

for i in 1 2 3; do node_start "$i"; done
for i in 1 2 3; do ops_wait ops_ready "$boot" "$i"; done
NODES="1 2 3 4 5"
for i in 4 5; do
  node_start "$i"
  wait_port "localhost:$(client_port "$i")" 100
  cluster add-node "$i" "127.0.0.1:$(internal_port "$i")"
done
ops_wait ops_finalized
[ "$(voters)" = "1 2 3 4 5 " ] || fail "voters: $(voters)"
kafka_topics --create --topic kept --replica-assignment 1:2:3,2:3:4,3:4:5 >/dev/null
kafka_topics --create --topic gone --replica-assignment 2:3 >/dev/null
seq 1 3000 > "$WORK/kept"
"$VAYU" produce kept --acks all -b "$boot" < "$WORK/kept"
seq 1 500 | "$VAYU" produce gone --acks all -b "$boot"
echo "5 voters, 3000 records acked on kept (RF 3), 500 on gone (only on nodes 2 and 3)"

# ---- A ----
node_kill 2 || true
node_kill 3 || true
cp -a "$DATA/n2" "$WORK/n2-old"
rm -rf "${DATA:?}/n2" "${DATA:?}/n3"
if "$VAYU" cluster recover --dead 2,3 --dry-run -b "$boot" 2>/dev/null; then fail "recover accepted live nodes"; fi
dry() { "$VAYU" cluster recover --dead 2,3 --dry-run -b "$boot" > "$WORK/plan"; }
ops_wait dry || fail "nodes 2 and 3 were never fenced"
cat "$WORK/plan"
grep -q 'gone-0: no replica survived' "$WORK/plan" || fail "dry run did not report gone-0 as lost"
grep -qE '^  [0-9]+ partition\(s\) keep an in-sync replica' "$WORK/plan" || fail "dry run: kept's partitions"
recover 2,3 > "$WORK/recover" || fail "recover --dead 2,3: $(cat "$WORK/recover")"
[ "$(voters)" = "1 4 5 " ] || fail "voters after recover: $(voters)"
cmp "$WORK/kept" <(read_all kept 3000) || fail "kept lost records"
seq 501 600 | "$VAYU" produce gone --acks all -b "$boot"
got=$("$VAYU" consume gone --from-beginning --timeout-ms 10000 -b "$boot" | tr '\n' ' ')
[ "$got" = "$(seq 501 600 | tr '\n' ' ')" ] || fail "gone after recovery: $got"
echo "PASS: A: nodes 2 and 3 recovered: voters 1 4 5, kept 3000/3000, gone empty and writable"

rm -rf "${DATA:?}/n2"
cp -a "$WORK/n2-old" "$DATA/n2"
node_start 2
sleep 10
[ "$(voters)" = "1 4 5 " ] || fail "old node 2 changed the voters: $(voters)"
if "$VAYU" topic describe kept -b "$boot" | grep -qE 'Replicas: ([0-9,]*,)?2(,|$)'; then fail "node 2 got a replica back"; fi
"$VAYU" produce kept --acks all -b "$boot" <<< 3001
cmp <(seq 1 3001) <(read_all kept 3001) || fail "kept after old node 2 restarted"
node_kill 2 || true
echo "PASS: A: old node 2 with its data takes no part"

# ---- B ----
full() { [ "$("$VAYU" topic describe kept -b "$boot" | grep -cE 'Isr: [0-9]+,[0-9]+,[0-9]+$')" = 3 ]; }
ops_wait full || fail "kept never fully in sync on 1 4 5"
node_kill 4 || true
node_kill 5 || true
rm -rf "${DATA:?}/n4" "${DATA:?}/n5"
if timeout 10 "$VAYU" topic create stuck -b "$boot" >/dev/null 2>&1; then fail "a metadata change succeeded without a quorum"; fi
node_kill 1 || true
"$VAYU" cluster force-quorum --data-dir "$DATA/n1" --node-id 1 --voters 1 --yes | tee "$WORK/force"
grep -q -- '-> \[{1}\]' "$WORK/force" || fail "force-quorum plan"
NODES="1"
node_start 1
wait_port "$boot" 100
recover 4,5 > "$WORK/recover2" || fail "recover --dead 4,5: $(cat "$WORK/recover2")"
[ "$(voters)" = "1 " ] || fail "voters after force-quorum: $(voters)"
cmp <(seq 1 3001) <(read_all kept 3001) || fail "kept lost records after force-quorum"
grep -q 'fewer replicas than before' "$WORK/recover2" || fail "recover did not report the lost replication"
NODES="1 6 7"
for i in 6 7; do
  node_start "$i"
  wait_port "localhost:$(client_port "$i")" 100
  cluster add-node "$i" "127.0.0.1:$(internal_port "$i")"
done
[ "$(voters)" = "1 6 7 " ] || fail "voters after adding 6 and 7: $(voters)"
echo '{"version":1,"partitions":[{"topic":"kept","partition":0,"replicas":[1,6,7]},{"topic":"kept","partition":1,"replicas":[6,7,1]},{"topic":"kept","partition":2,"replicas":[7,1,6]}]}' > "$WORK/plan.json"
docker run --rm --network host -v "$WORK:/work" --entrypoint /opt/kafka/bin/kafka-reassign-partitions.sh "$KAFKA_IMAGE" \
  --bootstrap-server "$boot" --execute --reassignment-json-file /work/plan.json >/dev/null
ops_wait full || fail "kept never back to 3 replicas in sync"
"$VAYU" produce kept --acks all -b "$boot" <<< 3002
cmp <(seq 1 3002) <(read_all kept 3002) || fail "kept after adding nodes"
echo "PASS: B: force-quorum on node 1, recover 4,5, kept 3002/3002, nodes 6 and 7 joined and hold replicas again"
