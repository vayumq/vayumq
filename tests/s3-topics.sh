#!/bin/bash
# S3 topics (vayu.storage=s3) on 3 local nodes with MinIO (in Docker) as the object store:
#   1. configs that must be refused: a compacted S3 topic, changing vayu.storage later;
#   2. an idempotent acks=all producer (tests/crash.py) writes to a 3-partition S3 topic while this
#      script kill -9s node 2, then node 3 (any broker serves any partition: nothing to elect),
#      adds node 4 and removes it again;
#   3. every acked record is read back exactly once, in order, at the offset its ack gave
#      (tests/crash.py verify), and a checksum of the whole topic;
#   4. merging: small objects are merged and the old ones deleted; the checksum is the same;
#   5. latency of single-record acks=all produces, S3 topic vs a replicated local topic, and the
#      object store requests the brokers made (vayu_s3_requests_total);
#   6. retention: retention.ms=1000 moves the log start to the end and the objects go.
#   PORT_BASE=21092 DATA=/var/tmp/vayu-s3 tests/s3-topics.sh
# Env: DATA (wiped), PORT_BASE, MINIO_PORT (default 21900), RATE msgs/s (default 3000), VAYU_BIN.
set -u
export DATA=${DATA:-/var/tmp/vayu-s3} PORT_BASE=${PORT_BASE:-21092}
source "$(dirname "$0")/lib-cluster.sh"
KAFKA_IMAGE=apache/kafka:4.3.1
MINIO_IMAGE=bitnamilegacy/minio:2025.4.22
MINIO=vayu-s3-minio MINIO_PORT=${MINIO_PORT:-21900} BUCKET=vayu-s3
export RATE=${RATE:-3000}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-s3.XXXXXX")
chmod 777 "$WORK"
TOPIC=s3-$(date +%s)
PRODUCER=vayumq-s3-producer-$$
trap 'for i in 1 2 3 4; do node_kill $i; done; docker rm -f $PRODUCER $MINIO >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
kafka() { # tool args...
  local tool=$1
  shift
  docker run --rm --network host "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}
offsets() { # time: "partition offset" lines
  kafka kafka-get-offsets.sh --bootstrap-server "localhost:$(client_port 1)" --topic "$TOPIC" --time "$1" 2>/dev/null |
    awk -F: '{ print $2, $3 }' | sort
}
alter() { kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 1)" --alter --entity-type topics --entity-name "$TOPIC" --add-config "$1"; }
objects() { find "$DATA/minio/$BUCKET/test/_s3" -name xl.meta 2>/dev/null | wc -l; }
admin_port() { echo $((PB + 100 * $1 + 50)); }
start() { # node
  START_ARGS="$BASE_ARGS --admin 127.0.0.1:$(admin_port "$1")" node_start "$1"
}
# Sum of a vayu_s3 counter over the running nodes, e.g. metric vayu_s3_requests_total put
metric() {
  local i sum=0 v
  for i in 1 2 3 4; do
    [ -n "${PID[$i]:-}" ] || continue
    v=$(curl -s "http://127.0.0.1:$(admin_port "$i")/metrics" | awk -v m="$1{op=\"$2\"}" '$1 == m { print $2 }')
    sum=$((sum + ${v:-0}))
  done
  echo $sum
}
CHECKSUM='
import hashlib, sys
from confluent_kafka import Consumer, TopicPartition
bootstrap, topic = sys.argv[1:3]
c = Consumer({"bootstrap.servers": bootstrap, "group.id": "s3-sum", "enable.auto.commit": False,
              "auto.offset.reset": "error", "log_level": 2, "fetch.max.bytes": 10 << 20})
h, n = hashlib.sha256(), 0
for p in range(3):
    lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=30)
    assert lo == 0, f"partition {p}: earliest offset {lo}, not 0"
    c.assign([TopicPartition(topic, p, 0)])
    want = 0
    while want < hi:
        m = c.poll(30)
        assert m is not None, f"partition {p}: nothing at offset {want} of {hi}"
        assert not m.error(), m.error()
        assert m.offset() == want, f"partition {p}: offset {m.offset()} where {want} was due"
        h.update(f"{p} {m.offset()} {m.value().decode()}\n".encode())
        want, n = want + 1, n + 1
print(h.hexdigest(), n)
'
checksum() { py "$PY_IMAGE" python -c "$CHECKSUM" "$BOOTSTRAP" "$TOPIC" 2>&1 | tail -1; }
# p50/p99/max in ms of N single-record acks=all produces to a topic, one at a time.
LATENCY='
import sys, time
from confluent_kafka import Producer
bootstrap, topic, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 0, "log_level": 2})
times = []
for i in range(n + 5):
    t0, done = time.monotonic(), []
    p.produce(topic, value=b"x" * 100, partition=i % 3, on_delivery=lambda e, m: done.append(e))
    p.flush(30)
    assert done and done[0] is None, done
    if i >= 5:
        times.append((time.monotonic() - t0) * 1000)
times.sort()
print(f"p50={times[len(times) // 2]:.0f}ms p99={times[int(len(times) * 0.99)]:.0f}ms max={times[-1]:.0f}ms")
'

ops_build || exit 1
rm -rf "$DATA"
mkdir -p "$DATA/minio"
docker rm -f $MINIO >/dev/null 2>&1
docker run -d --name $MINIO -p "127.0.0.1:$MINIO_PORT:9000" -u "$(id -u):$(id -g)" -v "$DATA/minio:/data" \
  -e MINIO_ROOT_USER=vayutest -e MINIO_ROOT_PASSWORD=vayutest-secret --entrypoint /opt/bitnami/minio/bin/minio \
  "$MINIO_IMAGE" server /data >/dev/null || fail "MinIO did not start"
mc() { docker exec -e HOME=/tmp $MINIO /opt/bitnami/minio-client/bin/mc "$@"; }
for _ in $(seq 100); do mc alias set local http://127.0.0.1:9000 vayutest vayutest-secret >/dev/null 2>&1 && break; sleep 0.3; done
mc mb "local/$BUCKET" >/dev/null || fail "could not create the bucket"
export AWS_ACCESS_KEY_ID=vayutest AWS_SECRET_ACCESS_KEY=vayutest-secret
BASE_ARGS="--remote-storage-bucket $BUCKET --remote-storage-prefix test --remote-storage-endpoint http://127.0.0.1:$MINIO_PORT --remote-storage-region us-east-1"
for i in $NODES; do start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "S3 topics test: topic $TOPIC, MinIO, work dir $WORK"
# 4 partitions: one per broker once node 4 joins (crash.py writes partitions 0-2; 3 stays empty).
for _ in $(seq 150); do
  "$VAYU" topic create "$TOPIC" --partitions 4 --config vayu.storage=s3 -b "localhost:$(client_port 1)" >/dev/null 2>&1 && break
  sleep 0.2
done
"$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port 1)" >/dev/null 2>&1 || fail "could not create the S3 topic"

# 1. Refused: compaction, and changing vayu.storage after creation.
"$VAYU" topic create "$TOPIC-compact" --partitions 1 --config vayu.storage=s3 --config cleanup.policy=compact \
  -b "localhost:$(client_port 1)" >/dev/null 2>&1 && fail "a compacted S3 topic was created"
alter vayu.storage=local >/dev/null 2>&1 && fail "vayu.storage was changed after creation"
echo "refused: a compacted S3 topic, changing vayu.storage"

# 2. Load, kill -9 nodes 2 and 3 in turn, add node 4 and remove it.
py_setup || exit 1
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
for _ in $(seq 300); do [ "$(cut -d' ' -f2 "$WORK/progress" 2>/dev/null || echo 0)" -gt 0 ] && break; sleep 0.2; done
[ "$(cut -d' ' -f2 "$WORK/progress" 2>/dev/null || echo 0)" -gt 0 ] || fail "no record acked 60 s into the run: $(tail -3 "$WORK/producer.log")"
for victim in 2 3; do
  sleep 6
  echo "kill -9 node $victim during writes ($(objects) objects in MinIO)"
  node_kill "$victim"
  sleep 5
  start "$victim"
  wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
done
sleep 4
start 4
wait_port "127.0.0.1:$(internal_port 4)" 300 || fail "node 4 did not start"
"$VAYU" cluster add-node 4 "127.0.0.1:$(internal_port 4)" -b "localhost:$(client_port 1)" >/dev/null || fail "add-node 4"
t0=$SECONDS
until "$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port 1)" 2>/dev/null | grep -q $'\tLeader: 4\t'; do
  [ $((SECONDS - t0)) -gt 60 ] && fail "node 4 leads no S3 partition 60 s after joining"
  sleep 0.5
done
echo "node 4 added: it serves S3 partitions $((SECONDS - t0)) s after add-node"
sleep 6
t0=$SECONDS
"$VAYU" cluster remove-node 4 -b "localhost:$(client_port 1)" >/dev/null || fail "remove-node 4"
node_kill 4
echo "node 4 removed in $((SECONDS - t0)) s (nothing to move)"
sleep 6
touch "$WORK/stop"
wait $PRODUCER_JOB
cat "$WORK/producer.log"
[ -s "$WORK/acked" ] || fail "producer wrote no ack log"

# 3. Every acked record, once, in order, at its offset.
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
read -r SUM N < <(checksum)
[ ${#SUM} = 64 ] || fail "checksum read failed: $SUM $N"
echo "checksum: $SUM ($N records)"

# 4. Merging: entries 30 s old are merged; the old objects are deleted 2 min after. Wait for 1/4 left.
before=$(objects)
t0=$SECONDS
until [ "$(objects)" -le $((before / 4)) ]; do
  [ $((SECONDS - t0)) -gt 400 ] && fail "merging: still $(objects) of $before objects 400 s after the load"
  sleep 2
done
echo "merging: $before objects -> $(objects) after $((SECONDS - t0)) s"
read -r SUM2 N2 < <(checksum)
[ "$SUM2 $N2" = "$SUM $N" ] || fail "after merging: $SUM2 ($N2 records), expected $SUM ($N)"
echo "checksum after merging: same"

# 5. Latency and requests.
"$VAYU" topic create "$TOPIC-local" --partitions 3 --replication-factor 3 -b "localhost:$(client_port 1)" >/dev/null
echo "acks=all latency, S3 topic:   $(py "$PY_IMAGE" python -c "$LATENCY" "$BOOTSTRAP" "$TOPIC" 200 2>&1 | tail -1)"
echo "acks=all latency, local RF=3: $(py "$PY_IMAGE" python -c "$LATENCY" "$BOOTSTRAP" "$TOPIC-local" 200 2>&1 | tail -1)"
echo "object store requests since the last restart of each node: PUT $(metric vayu_s3_requests_total put)" \
  "GET $(metric vayu_s3_requests_total get) DELETE $(metric vayu_s3_requests_total delete);" \
  "bytes PUT $(metric vayu_s3_bytes_total put) GET $(metric vayu_s3_bytes_total get)"

# 6. Retention: every entry is past 1 s; the log start moves to the end, the objects go.
deleted() { cat "$WORK"/n*.log | grep -c 'S3 topics: deleted [0-9]* objects no longer used'; }
d0=$(deleted) before=$(objects)
alter retention.ms=1000 >/dev/null || fail "could not set retention.ms"
t0=$SECONDS
until [ "$(join <(offsets earliest) <(offsets latest) | awk '$2 == $3 && $2 > 0' | wc -l)" = 3 ] && [ "$(deleted)" -gt "$d0" ]; do
  [ $((SECONDS - t0)) -gt 300 ] && fail "retention: earliest $(offsets earliest | tr '\n' ' ')latest $(offsets latest | tr '\n' ' ')"
  sleep 2
done
echo "retention: earliest = latest = $(offsets latest | tr '\n' ' ')after $((SECONDS - t0)) s; objects $before -> $(objects)"
echo "warnings logged: $(cat "$WORK"/n*.log | grep -c 'WARN.*S3 topics')"
cat "$WORK"/n*.log | grep 'WARN.*S3 topics' | sed 's/.*S3 topics: //; s/[0-9a-f-]\{36\}/<id>/g; s/[0-9]\{13\}/<ms>/g' | sort | uniq -c | head -5
echo "PASS: S3 topics: $N acked records read back once, in order, across kill -9 of 2 nodes and adding and removing a node; merging and retention"
rm -rf "$WORK" "$DATA"
