#!/bin/bash
# Kafka Connect and MirrorMaker 2 end to end, with the apache/kafka distribution unchanged.
# 1. Connect (connect-distributed.sh) on a 3-node cluster: FileStreamSource -> topic ->
#    FileStreamSink, with a broker killed and the worker restarted mid-run. Every input line must
#    arrive (at least once, Connect's guarantee for these connectors).
# 2. MirrorMaker 2 (connect-mirror-maker.sh) from that cluster (alias A) to a single node (alias B):
#    every record of A's topic arrives in B's A.<topic> with the same key and value, and a group's
#    committed offsets on A are translated onto B (checkpoints + sync.group.offsets).
#   PORT_BASE=39092 DATA=/var/tmp/vayu-connect tests/connect-mm2.sh      Env: N lines (default 20000).
set -u
PORT_BASE=${PORT_BASE:-39092} DATA=${DATA:-/var/tmp/vayu-connect}
source "$(dirname "$0")/lib-cluster.sh"
N=${N:-20000}
KAFKA_IMAGE=apache/kafka:4.3.1 # same pin as compat/
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-connect.XXXXXX")
chmod 777 "$WORK"
TAG=vayu-connect-$$ B_PORT=$((PB + 500)) REST=$((PB + 600))
B=localhost:$B_PORT B_PID=
trap 'nodes_kill_all; [ -n "$B_PID" ] && kill -9 "$B_PID" 2>/dev/null; docker rm -f $TAG-worker $TAG-mm2 >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
kafka_cli() { # tool args...
  docker run --rm --network host -v "$WORK:/work" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" "${@:2}" 2>&1
}
create() { # topic: RF 3 once all three brokers registered
  for _ in $(seq 150); do "$VAYU" topic create "$1" --partitions 3 --replication-factor 3 -b "localhost:$(client_port 1)" >/dev/null 2>&1 && return 0; sleep 0.2; done
  fail "create $1"
}
kafka_bg() { # name tool args...: a long-running Kafka tool in the background
  docker run --rm --network host --name "$TAG-$1" -u 0 -v "$WORK:/work" --entrypoint "/opt/kafka/bin/$2" \
    "$KAFKA_IMAGE" "${@:3}" >> "$WORK/$1.log" 2>&1 &
}
rest() { curl -sS -m 10 "$@"; }
count() { # bootstrap topic: records in the topic (sum of end offsets; nothing is deleted here)
  kafka_cli kafka-get-offsets.sh --bootstrap-server "$1" --topic "$2" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'
}
wait_for() { # seconds description command...
  local t=$1 what=$2; shift 2
  for _ in $(seq "$t"); do "$@" && return 0; sleep 1; done
  fail "$what not reached in $t s"
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
mkdir -p "$DATA/b"
"$VAYU" start --listen "0.0.0.0:$B_PORT" --advertised-host localhost --data-dir "$DATA/b" >> "$WORK/b.log" 2>&1 &
B_PID=$!
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
wait_port "$B" 100 || fail "cluster B did not start"
echo "Connect and MirrorMaker 2: $N lines, work dir $WORK, ports from $PB"

# ---- 1. Kafka Connect, distributed mode, internal topics RF 3 on the cluster ----
cat > "$WORK/worker.properties" <<EOF
bootstrap.servers=$BOOTSTRAP
group.id=$TAG
listeners=http://127.0.0.1:$REST
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
config.storage.topic=$TAG-configs
offset.storage.topic=$TAG-offsets
status.storage.topic=$TAG-status
config.storage.replication.factor=3
offset.storage.replication.factor=3
status.storage.replication.factor=3
offset.flush.interval.ms=1000
plugin.path=/opt/kafka/libs/connect-file-4.3.1.jar
EOF
create connect-lines
seq 1 $((N / 2)) | sed 's/^/line-/' > "$WORK/in.txt"
touch "$WORK/out.txt" && chmod 666 "$WORK/in.txt" "$WORK/out.txt"
kafka_bg worker connect-distributed.sh /work/worker.properties
# The REST API answers 404 until the worker joined its group: retry until the config is accepted.
put() { rest -f -o /dev/null -X PUT -H 'Content-Type: application/json' "http://127.0.0.1:$REST/connectors/$1/config" -d "$2" 2>/dev/null; }
wait_for 120 "source connector created" put src \
  '{"connector.class":"org.apache.kafka.connect.file.FileStreamSourceConnector","tasks.max":"1","file":"/work/in.txt","topic":"connect-lines"}'
wait_for 60 "sink connector created" put sink \
  '{"connector.class":"org.apache.kafka.connect.file.FileStreamSinkConnector","tasks.max":"2","file":"/work/out.txt","topics":"connect-lines"}'
running() { rest "http://127.0.0.1:$REST/connectors/$1/status" | grep -q '"tasks":\[{[^]]*"state":"RUNNING"'; }
wait_for 60 "source running" running src
wait_for 60 "sink running" running sink
got() { sort -u "$WORK/out.txt" | grep -c '^line-'; }
delivered() { [ "$(got)" -ge "$1" ]; }
wait_for 120 "first half delivered" delivered $((N / 2))
echo "connect: first $((N / 2)) lines through source -> topic -> sink"

# A broker dies (the leader of the offsets topic's partition 0) while the second half is written.
victim=$(leader_of "$TAG-offsets" 0) || fail "no leader of $TAG-offsets"
echo "connect: kill -9 node $victim (leader of $TAG-offsets-0), append the second half"
node_kill "$victim"
seq $((N / 2 + 1)) "$N" | sed 's/^/line-/' >> "$WORK/in.txt"
sleep 5
echo "connect: restart the worker"
docker kill -s KILL "$TAG-worker" >/dev/null 2>&1
sleep 2
kafka_bg worker connect-distributed.sh /work/worker.properties
node_start "$victim"
wait_for 180 "all lines delivered" delivered "$N"
lines=$(grep -c '^line-' "$WORK/out.txt")
missing=$(comm -23 <(sort -u "$WORK/in.txt") <(sort -u "$WORK/out.txt") | wc -l)
[ "$missing" = 0 ] || fail "connect: $missing input lines never reached the sink"
echo "PASS: connect: $N/$N lines delivered ($((lines - N)) redelivered from the crash window, at least once)"
rest -X DELETE "http://127.0.0.1:$REST/connectors/src" >/dev/null
rest -X DELETE "http://127.0.0.1:$REST/connectors/sink" >/dev/null
docker rm -f "$TAG-worker" >/dev/null 2>&1

# ---- 2. MirrorMaker 2: A (the cluster) -> B (single node) ----
create mm-orders
seq 1 "$N" | awk '{ print "k" $1 ":v" $1 }' > "$WORK/mm.txt"
docker run --rm -i --network host --entrypoint /opt/kafka/bin/kafka-console-producer.sh "$KAFKA_IMAGE" --bootstrap-server "$BOOTSTRAP" --topic mm-orders \
  --property parse.key=true --property key.separator=: < "$WORK/mm.txt" >/dev/null
[ "$(count "$BOOTSTRAP" mm-orders)" = "$N" ] || fail "mm: produced $(count "$BOOTSTRAP" mm-orders) of $N on A"
# A group on A commits half the topic; MM2 must translate those offsets onto B.
kafka_cli kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic mm-orders --group mm-group \
  --from-beginning --max-messages $((N / 2)) --timeout-ms 60000 > /dev/null
cat > "$WORK/mm2.properties" <<EOF
clusters=A,B
A.bootstrap.servers=$BOOTSTRAP
B.bootstrap.servers=$B
A->B.enabled=true
A->B.topics=mm-.*
A->B.groups=mm-.*
B->A.enabled=false
replication.factor=1
offset-syncs.topic.location=target
offset-syncs.topic.replication.factor=1
checkpoints.topic.replication.factor=1
heartbeats.topic.replication.factor=1
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
sync.group.offsets.enabled=true
sync.group.offsets.interval.seconds=1
emit.checkpoints.interval.seconds=1
refresh.topics.interval.seconds=5
refresh.groups.interval.seconds=5
EOF
kafka_bg mm2 connect-mirror-maker.sh /work/mm2.properties
mirrored() { [ "$(count "$B" A.mm-orders)" -ge "$N" ]; }
wait_for 180 "all records mirrored to B" mirrored
kafka_cli kafka-console-consumer.sh --bootstrap-server "$B" --topic A.mm-orders --from-beginning \
  --property print.key=true --property key.separator=: --max-messages "$N" --timeout-ms 60000 2>/dev/null |
  grep '^k' | sort > "$WORK/mirrored.txt"
cmp -s <(sort "$WORK/mm.txt") "$WORK/mirrored.txt" ||
  fail "mm: B's A.mm-orders differs from A's mm-orders ($(wc -l < "$WORK/mirrored.txt") lines)"
echo "PASS: mm2: $N/$N records mirrored to B as A.mm-orders, keys and values identical"
synced() {
  kafka_cli kafka-consumer-groups.sh --bootstrap-server "$B" --describe --group mm-group 2>/dev/null |
    awk '$2 == "A.mm-orders" && $4 ~ /^[0-9]+$/ { s += $4 } END { exit !(s > 0) }'
}
wait_for 120 "mm-group offsets translated onto B" synced
committed=$(kafka_cli kafka-consumer-groups.sh --bootstrap-server "$B" --describe --group mm-group 2>/dev/null |
  awk '$2 == "A.mm-orders" && $4 ~ /^[0-9]+$/ { s += $4 } END { print s + 0 }')
[ "$committed" -le $((N / 2)) ] || fail "mm: translated offsets $committed exceed what A's group consumed"
echo "PASS: mm2: mm-group's committed offsets translated onto B ($committed of $((N / 2)); MM2 translates conservatively)"
echo "PASS: Kafka Connect and MirrorMaker 2"
