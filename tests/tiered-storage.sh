#!/bin/bash
# Tiered storage on 3 local nodes with MinIO (in Docker) as the object store:
#   1. an idempotent acks=all producer writes to an RF=3 tiered topic (3 partitions, segments
#      rolled every 2 s) while this script kill -9s the leader of partition 0 twice, during uploads;
#   2. a checksum of every record (partition, offset, value) read from offset 0, while all is local;
#   3. local.retention.ms is lowered to 1 s: every node must delete its old local segments (the
#      local log start moves up) while ListOffsets earliest stays 0; the same checksum read back,
#      now mostly from MinIO, and every acked record exactly once (tests/crash.py verify);
#   4. one node is killed and restarted: the checksum and the verify again;
#   5. remote retention: retention.ms lowered, the remote objects go and the log start moves up.
#   PORT_BASE=17092 DATA=/var/tmp/vayu-tiered tests/tiered-storage.sh
# Env: DATA (wiped), PORT_BASE, MINIO_PORT (default 17900), RATE msgs/s (default 3000), VAYU_BIN.
# Real S3 instead of MinIO: S3_BUCKET=name S3_REGION=region (credentials from the AWS chain,
# e.g. an EC2 instance role); objects are listed with the amazon/aws-cli image.
set -u
export DATA=${DATA:-/var/tmp/vayu-tiered} PORT_BASE=${PORT_BASE:-17092}
source "$(dirname "$0")/lib-cluster.sh"
KAFKA_IMAGE=apache/kafka:4.3.1
# MinIO's own images are no longer on Docker Hub; Bitnami's archived build of the same release.
MINIO_IMAGE=bitnamilegacy/minio:2025.4.22
MINIO=vayu-tiered-minio MINIO_PORT=${MINIO_PORT:-17900} BUCKET=vayu-tiered
export RATE=${RATE:-3000}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-tiered.XXXXXX")
chmod 777 "$WORK"
TOPIC=tiered-$(date +%s)
PRODUCER=vayumq-tiered-producer-$$
trap 'nodes_kill_all; docker rm -f $PRODUCER $MINIO >/dev/null 2>&1' EXIT
STORE=MinIO; PREFIX=test
if [ -n "${S3_BUCKET:-}" ]; then STORE="S3 bucket $S3_BUCKET"; BUCKET=$S3_BUCKET; PREFIX=vayu-test/$TOPIC; fi
aws() { docker run --rm --network host amazon/aws-cli "$@"; }
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
kafka() { # tool args...: an Apache Kafka CLI tool on the host network
  local tool=$1
  shift
  docker run --rm --network host "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}
offsets() { # time [node]: "partition offset" lines for --time (earliest, earliest-local, latest-tiered, ...)
  kafka kafka-get-offsets.sh --bootstrap-server "localhost:$(client_port "${2:-1}")" --topic "$TOPIC" --time "$1" 2>/dev/null |
    awk -F: '{ print $2, $3 }' | sort
}
alter() { kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 1)" --alter --entity-type topics --entity-name "$TOPIC" --add-config "$1" >/dev/null; }
# Every partition of the topic has a 3-member ISR (seen from node $2's metadata).
full_isr() {
  "$VAYU" topic describe "$1" -b "localhost:$(client_port "$2")" 2>/dev/null |
    awk -F'\t' '$3 ~ /^Partition: / { n++; if ($6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/) ok++ } END { exit !(n > 0 && n == ok) }'
}
wait_isr() { local t0=$SECONDS; until full_isr "$TOPIC" "$1"; do [ $((SECONDS - t0)) -gt 90 ] && fail "ISR not full after 90 s"; sleep 0.5; done; }
# The lowest local segment base of partition p on node i (its local log start, near enough).
local_start() { find "$DATA/n$1/$TOPIC-$2" -name '*.log' -printf '%f\n' 2>/dev/null | sort | head -1 | sed 's/^0*\([0-9]\)/\1/; s/\.log$//'; }
objects() {
  if [ -n "${S3_BUCKET:-}" ]; then
    aws s3 ls "s3://$BUCKET/$PREFIX/" --recursive --region "$S3_REGION" 2>/dev/null | grep -c '\.log$'
  else
    find "$DATA/minio/$BUCKET" -name xl.meta 2>/dev/null | grep -c '\.log/xl.meta$'
  fi
}
# sha256 of every record from offset 0 to the end, as "partition offset value" lines; fails when a
# partition does not start at offset 0 or a record is missing.
CHECKSUM='
import hashlib, sys
from confluent_kafka import Consumer, TopicPartition
bootstrap, topic = sys.argv[1:3]
c = Consumer({"bootstrap.servers": bootstrap, "group.id": "tiered-sum", "enable.auto.commit": False,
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
need_memory() { # wait for 3 GB free
  local t0=$SECONDS
  while [ "$(free -g | awk '/^Mem:/ { print $7 }')" -lt 3 ]; do
    [ $((SECONDS - t0)) -gt 600 ] && fail "less than 3 GB of memory free for 10 minutes"
    sleep 10
  done
}

ops_build || exit 1
rm -rf "$DATA"
mkdir -p "$DATA/minio"
need_memory
if [ -n "${S3_BUCKET:-}" ]; then
  export START_ARGS="--remote-storage-bucket $BUCKET --remote-storage-prefix $PREFIX --remote-storage-region $S3_REGION"
  trap 'nodes_kill_all; docker rm -f $PRODUCER >/dev/null 2>&1; aws s3 rm "s3://$BUCKET/$PREFIX/" --recursive --region "$S3_REGION" >/dev/null 2>&1' EXIT
else
docker rm -f $MINIO >/dev/null 2>&1
docker run -d --name $MINIO -p "127.0.0.1:$MINIO_PORT:9000" -u "$(id -u):$(id -g)" -v "$DATA/minio:/data" \
  -e MINIO_ROOT_USER=vayutest -e MINIO_ROOT_PASSWORD=vayutest-secret --entrypoint /opt/bitnami/minio/bin/minio \
  "$MINIO_IMAGE" server /data >/dev/null || fail "MinIO did not start"
mc() { docker exec -e HOME=/tmp $MINIO /opt/bitnami/minio-client/bin/mc "$@"; }
for _ in $(seq 100); do mc alias set local http://127.0.0.1:9000 vayutest vayutest-secret >/dev/null 2>&1 && break; sleep 0.3; done
mc mb "local/$BUCKET" >/dev/null || fail "could not create the bucket"
export AWS_ACCESS_KEY_ID=vayutest AWS_SECRET_ACCESS_KEY=vayutest-secret
export START_ARGS="--remote-storage-bucket $BUCKET --remote-storage-prefix test --remote-storage-endpoint http://127.0.0.1:$MINIO_PORT --remote-storage-region us-east-1"
fi
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Tiered storage test: topic $TOPIC, $STORE, work dir $WORK"
for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 --config remote.storage.enable=true \
    --config segment.ms=2000 --config min.insync.replicas=2 -b "localhost:$(client_port 1)" >/dev/null 2>&1 && break
  sleep 0.2
done
wait_isr 1
# A compacted topic can't be tiered (LogConfig.validateRemoteStorageOnlyIfSystemEnabled and friends).
"$VAYU" topic create "$TOPIC-compact" --partitions 1 --replication-factor 3 --config remote.storage.enable=true \
  --config cleanup.policy=compact -b "localhost:$(client_port 1)" >/dev/null 2>&1 && fail "a compacted topic was made tiered"

py_setup || exit 1
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
for _ in $(seq 300); do [ "$(cut -d' ' -f2 "$WORK/progress" 2>/dev/null || echo 0)" -gt 0 ] && break; sleep 0.2; done
# Uploads start once a segment closes (every 2 s); kill the leader while they run.
for r in 1 2; do
  sleep 8
  for _ in $(seq 100); do [ "$(objects)" -gt 0 ] && break; sleep 0.3; done
  [ "$(objects)" -gt 0 ] || fail "no segment uploaded 30 s into the run"
  leader=$(leader_of "$TOPIC" 0) || fail "partition 0 has no leader"
  echo "round $r: kill -9 node $leader (leader of partition 0), $(objects) segments in $STORE"
  node_kill "$leader"
  t0=$SECONDS
  until l=$(leader_of "$TOPIC" 0 "$leader") && [ "$l" != "$leader" ]; do
    [ $((SECONDS - t0)) -gt 60 ] && fail "no new leader 60 s after killing node $leader"
    sleep 0.2
  done
  sleep 3
  node_start "$leader"
  wait_port "localhost:$(client_port "$leader")" 300 || fail "node $leader did not come back"
  wait_isr "$l"
done
sleep 6
touch "$WORK/stop"
wait $PRODUCER_JOB
cat "$WORK/producer.log"
[ -s "$WORK/acked" ] || fail "producer wrote no ack log"

read -r SUM N < <(checksum)
[ ${#SUM} = 64 ] || fail "checksum read failed: $SUM $N"
echo "checksum with every segment local: $SUM ($N records)"

# Local retention: the closed segments may go once they are in MinIO.
alter local.retention.ms=1000 || fail "could not set local.retention.ms"
t0=$SECONDS
until (for i in $NODES; do for p in 0 1 2; do s=$(local_start "$i" "$p"); [ "${s:-0}" -gt 0 ] || exit 1; done; done); do
  [ $((SECONDS - t0)) -gt 120 ] && { for i in $NODES; do ls "$DATA/n$i/$TOPIC-0"; done; fail "local segments not deleted 120 s after local.retention.ms=1000"; }
  sleep 1
done
echo "local segments deleted after $((SECONDS - t0)) s; local log starts of partition 0: $(for i in $NODES; do local_start "$i" 0; done | tr '\n' ' ')"
echo "ListOffsets earliest: $(offsets earliest | tr '\n' ' ')/ earliest-local: $(offsets earliest-local | tr '\n' ' ')/ latest-tiered: $(offsets latest-tiered | tr '\n' ' ')"
[ "$(offsets earliest | awk '$2 != 0' | wc -l)" = 0 ] || fail "earliest offset is not 0 with remote segments"
[ "$(offsets earliest-local | awk '$2 > 0' | wc -l)" = 3 ] || fail "earliest-local did not move up"
[ "$(join <(offsets latest-tiered) <(offsets earliest-local) | awk '$2 >= $3 - 1 && $2 >= 0' | wc -l)" = 3 ] || fail "latest-tiered is not at or above earliest-local - 1"
read -r SUM2 N2 < <(checksum)
[ "$SUM2 $N2" = "$SUM $N" ] || fail "read back from remote: $SUM2 ($N2 records), expected $SUM ($N)"
echo "checksum read back from $STORE: same"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"

# A restart: remote metadata and reads survive it.
victim=$(leader_of "$TOPIC" 1) || fail "partition 1 has no leader"
node_kill "$victim"
t0=$SECONDS
until l=$(leader_of "$TOPIC" 1 "$victim") && [ "$l" != "$victim" ]; do
  [ $((SECONDS - t0)) -gt 60 ] && fail "no new leader 60 s after killing node $victim"
  sleep 0.2
done
node_start "$victim"
wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
wait_isr "$l"
read -r SUM3 N3 < <(checksum)
[ "$SUM3 $N3" = "$SUM $N" ] || fail "after restarting node $victim: $SUM3 ($N3 records), expected $SUM ($N)"
read -r _ off < <(offsets earliest "$victim" | head -1)
[ "$off" = 0 ] || fail "restarted node $victim reports earliest $off"
echo "restarted node $victim: same checksum, earliest still 0"
verify_topic "$TOPIC" || fail "acked data lost or duplicated after the restart"

# Remote retention: every record is older than 1 s.
before=$(objects)
alter retention.ms=1000 || fail "could not set retention.ms"
t0=$SECONDS
until [ "$(objects)" = 0 ] && [ "$(offsets earliest | awk '$2 > 0' | wc -l)" = 3 ]; do
  [ $((SECONDS - t0)) -gt 120 ] && fail "remote retention: $(objects) of $before segments left, earliest $(offsets earliest | tr '\n' ' ')"
  sleep 1
done
echo "remote retention: $before segments deleted from $STORE after $((SECONDS - t0)) s"
echo "segments copied: $(cat "$WORK"/n*.log | grep -c 'to remote storage'), tiering errors logged: $(cat "$WORK"/n*.log | grep -c 'WARN.*: tiered storage: ')"
cat "$WORK"/n*.log | grep 'WARN.*: tiered storage: ' | sed 's/.*tiered storage: //; s/[0-9a-f-]\{36\}/<id>/g' | sort | uniq -c | head -5
echo "PASS: tiered storage: $N records read back from $STORE unchanged across 2 leader kills and a restart; local and remote retention"
rm -rf "$WORK" "$DATA"
