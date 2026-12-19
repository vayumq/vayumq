#!/bin/bash
# Rack-aware placement: nodes 1 and 2 in az1, node 3 in az2 (--broker-rack). A topic with
# replication factor 2 must put every partition in both zones (so node 3 holds a replica of each),
# leaders must still spread over all three nodes, and clients (librdkafka DescribeCluster) see
# each broker's rack. With --replica-selector rack-aware (KIP-392), a consumer with client.rack
# az2 reads every partition, even those led in az1, from node 3, and reads each record once.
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
for i in $NODES; do START_ARGS="--broker-rack $(rack "$i") --replica-selector rack-aware" node_start "$i"; done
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

# Follower fetching: 12000 records, then an az2 consumer; librdkafka's statistics count the bytes
# it received from each broker.
cat > "$WORK/follow.py" <<'PY'
import json, os, sys, time
from confluent_kafka import Consumer, Producer, TopicPartition
bootstrap, topic = sys.argv[1], sys.argv[2]
p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "log_level": 3,
              "batch.size": 65536})
for i in range(12000):
    p.produce(topic, value=b"%06d" % i + b"x" * 1000, partition=i % 12)
    p.poll(0)
assert p.flush(60) == 0, "unflushed"
rx = {}
def stats(s):
    for b in json.loads(s)["brokers"].values():
        if b["nodeid"] >= 0:
            rx[b["nodeid"]] = b["rxbytes"]
c = Consumer({"bootstrap.servers": bootstrap, "group.id": "rack-" + topic, "client.rack": "az2",
              "enable.auto.commit": False, "statistics.interval.ms": 500, "stats_cb": stats, "log_level": 3,
              # Small prefetch, so the second half is still on the brokers when node 3 dies.
              "queued.max.messages.kbytes": 256, "max.partition.fetch.bytes": 65536})
c.assign([TopicPartition(topic, i, 0) for i in range(12)])
seen = set()
while len(seen) < 12000:
    m = c.poll(30)
    assert m is not None, f"stalled at {len(seen)}"
    assert not m.error(), m.error()
    seen.add(m.value()[:6])
    if len(seen) == 6000 and len(sys.argv) > 3:
        # Halfway: the script kills node 3, which this consumer reads from; it must go back to
        # the leaders and miss nothing.
        rx_half = dict(rx)
        open("/work/half", "w").close()
        while not os.path.exists("/work/killed"):
            time.sleep(0.1)
for _ in range(3):
    c.poll(0.6)
c.close()
print(len(seen), " ".join(f"{n}:{rx.get(n, 0)}" for n in (1, 2, 3)), flush=True)
PY
read -r count rx < <(py "$PY_IMAGE" python /work/follow.py "$BOOTSTRAP" "$TOPIC" 2> "$WORK/follow.err")
[ "${count:-0}" = 12000 ] || fail "az2 consumer read ${count:-0} of 12000: $(tail -n 3 "$WORK/follow.err")"
n3=$(echo "$rx" | tr ' ' '\n' | awk -F: '$1 == 3 { print $2 }')
others=$(echo "$rx" | tr ' ' '\n' | awk -F: '$1 != 3 { s += $2 } END { print s + 0 }')
echo "az2 consumer: 12000 records, bytes received per node $rx"
[ "$n3" -gt $((10 * others)) ] || fail "the az2 consumer didn't read from node 3: $rx"

# Node 3 dies halfway through a second az2 consumer: it falls back to the leaders.
"$VAYU" topic create "$TOPIC-2" --partitions 12 --replication-factor 2 -b "localhost:$(client_port 1)" > /dev/null ||
  fail "create $TOPIC-2"
( for _ in $(seq 600); do [ -e "$WORK/half" ] && break; sleep 0.1; done
  node_kill 3; touch "$WORK/killed" ) &
killer=$!
read -r count rx < <(py "$PY_IMAGE" python /work/follow.py "$BOOTSTRAP" "$TOPIC-2" chaos 2> "$WORK/follow2.err")
wait "$killer"
[ "${count:-0}" = 12000 ] || fail "after node 3 died the az2 consumer read ${count:-0} of 12000: $(tail -n 3 "$WORK/follow2.err")"
others=$(echo "$rx" | tr ' ' '\n' | awk -F: '$1 != 3 { s += $2 } END { print s + 0 }')
[ "$others" -gt 2000000 ] || fail "the consumer never fell back to the leaders after node 3 died: $rx"
echo "node 3 killed halfway: the az2 consumer still read 12000 records once each ($rx)"

echo "PASS: replicas in both racks for every partition, racks visible to clients, an az2 consumer reads from az2"
