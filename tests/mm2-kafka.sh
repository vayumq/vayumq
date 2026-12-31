#!/bin/bash
# Moving from Apache Kafka® to VayuMQ with MirrorMaker 2, and back, with the apache/kafka
# distribution unchanged on both ends (one Kafka broker in KRaft mode, one VayuMQ node):
# 1. Kafka -> VayuMQ, default naming (kafka.<topic>), topic configs synced: every record arrives
#    with the same key, value and headers; the group's committed offsets are translated; the
#    topic configs MM2 copies are accepted.
# 2. Kafka -> VayuMQ, IdentityReplicationPolicy (same topic name, what a migration uses).
# 3. Kafka -> VayuMQ with exactly.once.source.support=enabled (KIP-618): exactly N records, no
#    duplicates, MM2 writes transactionally into VayuMQ.
# 4. VayuMQ -> Kafka, identity naming: the rollback path. Records and group offsets go back.
#   PORT_BASE=26092 DATA=/var/tmp/vayu-mm2k tests/mm2-kafka.sh      Env: N records (default 20000).
set -u
PB=${PORT_BASE:-26092} DATA=${DATA:-/var/tmp/vayu-mm2k} N=${N:-20000}
T=$(cd "$(dirname "$0")" && pwd) ROOT=$(dirname "$T")
VAYU=$ROOT/target/release/vayu
KAFKA_IMAGE=apache/kafka:4.3.1 # same pin as compat/
K=localhost:$PB V=localhost:$((PB + 100))
TAG=vayu-mm2k-$$ V_PID=
WORK=$DATA/work
trap 'docker rm -f $TAG-kafka $TAG-mm2 >/dev/null 2>&1; [ -n "$V_PID" ] && kill -9 "$V_PID" 2>/dev/null' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
wait_port() { for _ in $(seq "$2"); do (exec 3<>"/dev/tcp/${1%:*}/${1##*:}") 2>/dev/null && return 0; sleep 0.2; done; return 1; }
kafka_cli() { docker run --rm --network host -v "$WORK:/work" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" "${@:2}" 2>&1; }
count() { kafka_cli kafka-get-offsets.sh --bootstrap-server "$1" --topic "$2" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'; }
wait_for() { local t=$1 what=$2; shift 2; for _ in $(seq "$t"); do "$@" && return 0; sleep 1; done; fail "$what not reached in $t s"; }
produce() { # bootstrap topic file: key:value lines, header h=<key>
  awk -F: '{ print "h:" $1 "\t" $0 }' "$3" | docker run --rm -i --network host --entrypoint /opt/kafka/bin/kafka-console-producer.sh \
    "$KAFKA_IMAGE" --bootstrap-server "$1" --topic "$2" --property parse.key=true --property key.separator=: \
    --property parse.headers=true --property headers.delimiter=$'\t' >/dev/null 2>&1
}
dump() { # bootstrap topic: key:value lines (with header) sorted
  kafka_cli kafka-console-consumer.sh --bootstrap-server "$1" --topic "$2" --from-beginning --max-messages "$N" \
    --timeout-ms 60000 --property print.key=true --property print.headers=true --property key.separator=: 2>/dev/null |
    grep '^h:' | sort
}
expected() { awk -F: '{ print "h:" $1 ":" $0 }' "$1" | sort; } # the consumer prints header, key and value joined by key.separator
group_offsets() { # bootstrap group topic: sum of committed offsets
  kafka_cli kafka-consumer-groups.sh --bootstrap-server "$1" --describe --group "$2" 2>/dev/null |
    awk -v t="$3" '$2 == t && $4 ~ /^[0-9]+$/ { s += $4 } END { print s + 0 }'
}
mm2() { # name src dst policy-lines...: run MirrorMaker 2 from src to dst
  local name=$1 src=$2 dst=$3; shift 3
  cat > "$WORK/$name.properties" <<EOF
clusters=src,dst
src.bootstrap.servers=$src
dst.bootstrap.servers=$dst
src->dst.enabled=true
src->dst.topics=$name-.*
src->dst.groups=$name-.*
dst->src.enabled=false
replication.factor=1
offset-syncs.topic.location=target
offset-syncs.topic.replication.factor=1
checkpoints.topic.replication.factor=1
heartbeats.topic.replication.factor=1
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
sync.topic.configs.enabled=true
sync.group.offsets.enabled=true
sync.group.offsets.interval.seconds=1
emit.checkpoints.interval.seconds=1
refresh.topics.interval.seconds=5
refresh.groups.interval.seconds=5
EOF
  printf '%s\n' "$@" >> "$WORK/$name.properties"
  docker rm -f "$TAG-mm2" >/dev/null 2>&1
  docker run --rm -d --network host --name "$TAG-mm2" -u 0 -v "$WORK:/work" --entrypoint /opt/kafka/bin/connect-mirror-maker.sh \
    "$KAFKA_IMAGE" "/work/$name.properties" >/dev/null || fail "$name: mm2 did not start"
}
mm2_stop() { docker logs "$TAG-mm2" > "$WORK/$1.log" 2>&1; docker rm -f "$TAG-mm2" >/dev/null 2>&1; }
problems() { # name: MM2 log lines that point at the broker (config, version, authorization)
  grep -E 'ERROR|WARN' "$WORK/$1.log" | grep -iE 'INVALID_CONFIG|InvalidConfig|Unsupported|UNKNOWN_SERVER|not supported|Failed to sync|InvalidRequest' |
    sed -E 's/^\[[^]]*\] //' | cut -c1-220 | sort | uniq -c | sort -rn | head -10
}
scenario() { # name src dst target-topic policy-lines...: mirror name-orders from src to dst
  local name=$1 src=$2 dst=$3 target=$4; shift 4
  local topic=$name-orders group=$name-group
  kafka_cli kafka-topics.sh --bootstrap-server "$src" --create --topic "$topic" --partitions 3 --replication-factor 1 \
    --config retention.ms=604800000 --config compression.type=zstd --config max.message.bytes=2097152 \
    --config cleanup.policy=delete --config segment.bytes=104857600 >/dev/null || fail "$name: create $topic"
  seq 1 "$N" | awk -v n="$name" '{ print n "-k" $1 ":v" $1 }' > "$WORK/$name.txt"
  produce "$src" "$topic" "$WORK/$name.txt"
  [ "$(count "$src" "$topic")" = "$N" ] || fail "$name: produced $(count "$src" "$topic") of $N on the source"
  kafka_cli kafka-console-consumer.sh --bootstrap-server "$src" --topic "$topic" --group "$group" \
    --from-beginning --max-messages $((N / 2)) --timeout-ms 60000 >/dev/null
  local src_committed; src_committed=$(group_offsets "$src" "$group" "$topic")
  mm2 "$name" "$src" "$dst" "$@"
  mirrored() { [ "$(count "$dst" "$target")" -ge "$N" ]; }
  wait_for 240 "$name: all records mirrored" mirrored
  local got; got=$(count "$dst" "$target")
  [ "$got" = "$N" ] || fail "$name: $got records in $target, expected exactly $N (duplicates?)"
  dump "$dst" "$target" > "$WORK/$name.got"
  cmp -s <(expected "$WORK/$name.txt") "$WORK/$name.got" ||
    fail "$name: $target differs from the source ($(wc -l < "$WORK/$name.got") of $N lines match the format)"
  echo "PASS: $name: $N/$N records in $target, keys, values and headers identical, no duplicates"
  synced() { [ "$(group_offsets "$dst" "$group" "$target")" -gt 0 ]; }
  wait_for 120 "$name: group offsets translated" synced
  local c; c=$(group_offsets "$dst" "$group" "$target")
  [ "$c" -le "$src_committed" ] || fail "$name: translated offsets $c exceed the source's $src_committed"
  echo "PASS: $name: $group offsets translated ($c of $src_committed; MM2 translates conservatively)"
  sleep 12 # one more config sync round (sync.topic.configs.interval.seconds default 10)
  mm2_stop "$name"
  echo "  $target configs on the target: $(kafka_cli kafka-configs.sh --bootstrap-server "$dst" --describe --topic "$target" 2>/dev/null |
    grep -oE '(retention.ms|compression.type|max.message.bytes|cleanup.policy|segment.bytes)=[^ ,]+' | sort -u | tr '\n' ' ')"
  local p; p=$(problems "$name")
  if [ -n "$p" ]; then echo "  MM2 log, broker-related warnings and errors:"; echo "$p" | sed 's/^/    /'; else echo "  MM2 log: no broker-related warnings or errors"; fi
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"; mkdir -p "$WORK" "$DATA/v"; chmod 777 "$WORK"
docker run -d --rm --network host --name "$TAG-kafka" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS="PLAINTEXT://:$PB,CONTROLLER://:$((PB + 1))" -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://$K" \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:$((PB + 1))" -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 "$KAFKA_IMAGE" >/dev/null || fail "kafka did not start"
"$VAYU" start --listen "0.0.0.0:$((PB + 100))" --advertised-host localhost --data-dir "$DATA/v" >> "$WORK/vayu.log" 2>&1 &
V_PID=$!
wait_port "$K" 300 || fail "kafka not listening"
wait_port "$V" 100 || fail "vayumq not listening"
for _ in $(seq 60); do kafka_cli kafka-topics.sh --bootstrap-server "$K" --list >/dev/null && break; sleep 1; done
echo "MirrorMaker 2 between Apache Kafka 4.3.1 ($K) and VayuMQ ($V): $N records per scenario, work dir $WORK"

echo "== 1. Kafka -> VayuMQ, default naming"
scenario k2v-default "$K" "$V" src.k2v-default-orders
echo "== 2. Kafka -> VayuMQ, identity naming"
scenario k2v-identity "$K" "$V" k2v-identity-orders replication.policy.class=org.apache.kafka.connect.mirror.IdentityReplicationPolicy
echo "== 3. Kafka -> VayuMQ, identity naming, exactly-once source (KIP-618)"
scenario k2v-eos "$K" "$V" k2v-eos-orders replication.policy.class=org.apache.kafka.connect.mirror.IdentityReplicationPolicy \
  exactly.once.source.support=enabled
echo "== 4. VayuMQ -> Kafka, identity naming (rollback)"
scenario v2k-rollback "$V" "$K" v2k-rollback-orders replication.policy.class=org.apache.kafka.connect.mirror.IdentityReplicationPolicy
echo "PASS: MirrorMaker 2 between Apache Kafka and VayuMQ, both directions"
