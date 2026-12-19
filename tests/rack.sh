#!/bin/bash
# Rack-aware placement: nodes 1 and 2 in az1, node 3 in az2 (--broker-rack). A topic with
# replication factor 2 must put every partition in both zones (so node 3 holds a replica of each),
# leaders must still spread over all three nodes, and clients (librdkafka DescribeCluster) see
# each broker's rack.
set -u
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-rack.XXXXXX") || exit 1
DATA=$WORK/data
TOPIC=rack-$$
trap 'nodes_kill_all; rm -rf "$WORK"' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; for i in $NODES; do echo "--- n$i"; tail -n 8 "$WORK/n$i.log"; done; exit 1; }
rack() { [ "$1" = 3 ] && echo az2 || echo az1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
for i in $NODES; do START_ARGS="--broker-rack $(rack "$i")" node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
# Racks count once the cluster runs at metadata level 5 and every node has recorded its rack.
for _ in $(seq 150); do
  grep -q "metadata level 5" "$WORK"/n*.log && [ "$(grep -l "broker rack az" "$WORK"/n*.log | wc -l)" = 3 ] && break
  sleep 0.2
done
[ "$(grep -l "broker rack az" "$WORK"/n*.log | wc -l)" = 3 ] || fail "not every node recorded its rack"

for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 12 --replication-factor 2 -b "localhost:$(client_port 1)" > /dev/null 2>&1 && break
  sleep 0.3
done
"$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port 1)" > "$WORK/describe" || fail "describe $TOPIC"
[ "$(grep -c 'Replicas:' "$WORK/describe")" = 12 ] || fail "expected 12 partitions: $(cat "$WORK/describe")"
grep 'Replicas:' "$WORK/describe" | grep -v -E 'Replicas: (3,[12]|[12],3)	' && fail "a partition has no replica in az2"
leaders=$(grep -o 'Leader: [0-9]*' "$WORK/describe" | sort | uniq -c | awk '{ print $1 }' | tr '\n' ' ')
[ "$leaders" = "4 4 4 " ] || fail "leaders not spread evenly: $leaders"
echo "12 partitions, replicas in both zones, leaders $leaders"

# Clients see the racks.
cat > "$WORK/racks.py" <<'PY'
import sys
from confluent_kafka.admin import AdminClient
a = AdminClient({"bootstrap.servers": sys.argv[1], "log_level": 3})
for n in sorted(a.describe_cluster().result(30).nodes, key=lambda n: n.id):
    print(n.id, n.rack)
PY
got=$(py "$PY_IMAGE" python /work/racks.py "$BOOTSTRAP" 2> "$WORK/racks.err")
want="1 az1
2 az1
3 az2"
[ "$got" = "$want" ] || fail "DescribeCluster racks: $got $(tail -n 3 "$WORK/racks.err")"
echo "DescribeCluster: $(echo "$got" | tr '\n' ' ')"

echo "PASS: replicas in both racks for every partition, racks visible to clients"
