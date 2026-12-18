#!/bin/bash
# Consumer group protocol (KIP-848, group.protocol=consumer) end to end, on a 3-node cluster (or one
# node with MODE=single): a producer writes numbered records to a 6-partition RF=3 topic while
# kafka-clients consumers with group.protocol=consumer join and leave (scale up, graceful stop,
# kill -9) and the group coordinator and partition leaders are killed with kill -9 and restarted.
# Checks: every acked record is consumed; no partition is owned by two consumers at once (from the
# consumers' rebalance callbacks); the group's committed offsets reach the log end and a new
# consumer resumes from them; kafka-consumer-groups.sh lists, describes, resets and deletes the
# group; a librdkafka (confluent-kafka) consumer with group.protocol=consumer reads a topic.
#   tests/consumer-protocol.sh               builds target/release/vayu first
# Env: MODE=cluster|single, DATA (wiped), PORT_BASE, SECS of producing (default 60), RATE msgs/s (1000).
set -u
source "$(dirname "$0")/lib-cluster.sh"
MODE=${MODE:-cluster}
SECS=${SECS:-60}
export RATE=${RATE:-1000}
KAFKA_IMAGE=apache/kafka:4.3.1
JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk
LIBS=vayu-groups-kafkalibs-${KAFKA_IMAGE##*:}
NAME=vayu-groups-cp-$$
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayu-groups-cp.XXXXXX")
chmod 777 "$WORK"
TOPIC=cp-$(date +%s)
GROUP=$TOPIC-group
# Short sessions so a consumer killed with kill -9 is fenced quickly (Kafka's minimum is 45 s).
START_ARGS="--group-consumer-session-timeout-ms 10000 --group-consumer-heartbeat-interval-ms 1000"
if [ "$MODE" = single ]; then
  NODES=1
  BOOTSTRAP=localhost:$(client_port 1)
  node_start() { # one node, no cluster
    mkdir -p "$DATA/n$1"
    # shellcheck disable=SC2086
    RUST_LOG=${RUST_LOG:-info} "$VAYU" start --listen "0.0.0.0:$(client_port "$1")" --advertised-host localhost \
      --data-dir "$DATA/n$1" $START_ARGS >> "$WORK/n$1.log" 2>&1 &
    PID[$1]=$!
  }
fi
cleanup() {
  nodes_kill_all
  docker ps -aq --filter "name=$NAME-" | xargs -r docker rm -f > /dev/null 2>&1
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
now_us() { date +%s%6N; }
step() { echo "[$(date +%T)] $*"; }

# A kafka-clients consumer in a container named $NAME-<name>.
consumer() { # name
  docker run -d --name "$NAME-$1" --network host -v "$LIBS:/libs:ro" -v "$T:/t:ro" -v "$WORK:/work" \
    "$JDK_IMAGE" java -cp '/libs/*' /t/GroupConsumer.java "$BOOTSTRAP" "$TOPIC" "$GROUP" "$1" /work > /dev/null ||
    fail "start consumer $1"
  step "consumer $1 started"
}
consumer_stop() { docker stop -t 30 "$NAME-$1" > /dev/null; docker logs "$NAME-$1" 2>&1 | tail -1; }
consumer_kill() { now_us > "$WORK/$1.killed"; docker kill "$NAME-$1" > /dev/null; step "consumer $1 killed (kill -9)"; }
kcli() { docker run --rm --name "$NAME-cli-$RANDOM" --network host "$KAFKA_IMAGE" "$@"; }
pyc() { docker run --rm --name "$NAME-py-$RANDOM" --network host -v "$T:/t:ro" -v "$WORK:/work" \
  -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps -e RATE -e RF="${RF:-3}" "$PY_IMAGE" "$@"; }

restart_node() { # node, what
  step "kill -9 node $1 ($2)"
  node_kill "$1"
  sleep 6
  node_start "$1"
  wait_port "localhost:$(client_port "$1")" 100 || fail "node $1 did not restart"
  step "node $1 restarted"
}
coordinator() { if [ "$MODE" = single ]; then echo 1; else leader_of __consumer_offsets "$(coord_part __consumer_offsets "$GROUP")"; fi; }
leader() { if [ "$MODE" = single ]; then echo 1; else leader_of "$TOPIC" "$1"; fi; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
RF=3; [ "$MODE" = single ] && RF=1
for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 6 --replication-factor $RF -b "localhost:$(client_port 1)" > /dev/null 2>&1 && break
  sleep 0.2
done
"$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port 1)" > /dev/null || fail "create $TOPIC"
echo "$MODE mode up (pids ${PID[*]}), topic $TOPIC (6 partitions, RF=$RF), work dir $WORK"

docker run --rm --name "$NAME-libs" -u 0 -v "$LIBS:/libs" --entrypoint sh "$KAFKA_IMAGE" \
  -c '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || fail "kafka libs"
pyc sh -c "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA" ||
  fail "confluent-kafka install"

# --- the chaos run -------------------------------------------------------------------------------
docker run -d --name "$NAME-producer" --network host -v "$T:/t:ro" -v "$WORK:/work" \
  -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps -e RATE -e RF=$RF "$PY_IMAGE" \
  python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > /dev/null || fail "producer"
consumer c1
consumer c2
sleep 8
consumer c3                                     # scale up
sleep 7
restart_node "$(coordinator)" "group coordinator"
sleep 5
consumer_stop c1                                # scale down (leaves the group)
consumer c4
sleep 6
restart_node "$(leader 0)" "leader of $TOPIC-0"
sleep 5
consumer_kill c2                                # crash: fenced when its session expires
sleep 4
restart_node "$(coordinator)" "group coordinator"
consumer c5
ELAPSED=$((8 + 7 + 5 + 6 + 5 + 4 + 40))
[ "$SECS" -gt "$ELAPSED" ] && sleep $((SECS - ELAPSED))
touch "$WORK/stop"
docker wait "$NAME-producer" > /dev/null
docker logs "$NAME-producer" 2>&1 | tail -2
step "producer stopped; waiting for the group to catch up"

# The group drains the topic: kafka-consumer-groups.sh --describe shows lag 0 on every partition.
for _ in $(seq 60); do
  kcli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" > "$WORK/describe" 2>&1
  lag=$(awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {s+=$6; n++} END {print (n==6) ? s : "x"}' "$WORK/describe")
  [ "$lag" = 0 ] && break
  sleep 3
done
cat "$WORK/describe"
[ "$lag" = 0 ] || fail "group did not catch up (lag $lag)"
grep -q "CONSUMER-ID" "$WORK/describe" || fail "describe shows no members"
kcli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" --state > "$WORK/state" 2>&1
cat "$WORK/state"
grep -q "Stable" "$WORK/state" || fail "group is not Stable"
kcli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" --members --verbose 2>&1 | tee "$WORK/members"
touch "$WORK/stop-all"
for c in c3 c4 c5; do consumer_stop "$c"; done
for c in c1 c2 c3 c4 c5; do
  echo "== $c: $(grep -c . "$WORK/$c.records" 2>/dev/null) records; assignments:"
  awk '{ printf "   %s %s\n", $1, $3 }' "$WORK/$c.events"
done
pyc python /t/consumer_protocol.py check /work "$TOPIC" 2>&1 | tee "$WORK/check"
grep -q '^PASS' "$WORK/check" || fail "consumption check"

# --- committed offsets resume ------------------------------------------------------------------
pyc python /t/consumer_protocol.py produce "$BOOTSTRAP" "$TOPIC" 100 || fail "produce 100 more"
mkdir -p "$WORK/resume" && chmod 777 "$WORK/resume"
docker run -d --name "$NAME-resume" --network host -v "$LIBS:/libs:ro" -v "$T:/t:ro" -v "$WORK/resume:/work" \
  "$JDK_IMAGE" java -cp '/libs/*' /t/GroupConsumer.java "$BOOTSTRAP" "$TOPIC" "$GROUP" r1 /work > /dev/null
for _ in $(seq 60); do [ "$(cat "$WORK/resume/r1.records" 2>/dev/null | grep -c .)" -ge 100 ] && break; sleep 1; done
sleep 3
touch "$WORK/resume/stop-all"; consumer_stop resume
got=$(grep -c . "$WORK/resume/r1.records")
echo "resumed consumer read $got records (want 100, the ones produced after the committed offsets)"
[ "$got" = 100 ] || fail "resume read $got records, not 100"

# --- admin: list, reset, delete -----------------------------------------------------------------
kcli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list --type consumer 2>&1 | tee "$WORK/list"
awk -v g="$GROUP" '$1 == g && $2 == "Consumer" {f=1} END {exit !f}' "$WORK/list" || fail "--list --type consumer misses the group"
kcli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --reset-offsets --group "$GROUP" \
  --topic "$TOPIC" --to-earliest --execute 2>&1 | tee "$WORK/reset"
[ "$(awk -v t="$TOPIC" '$2==t && $4==0' "$WORK/reset" | wc -l)" = 6 ] || fail "reset-offsets"
kcli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --delete --group "$GROUP" 2>&1 | tee "$WORK/delete"
grep -q "successful" "$WORK/delete" || fail "delete group"

# --- librdkafka with group.protocol=consumer ------------------------------------------------------
pyc python /t/consumer_protocol.py consume "$BOOTSTRAP" "$TOPIC" "$TOPIC-rdkafka" 100 120 2>&1 | tee "$WORK/rdkafka"
grep -q "consumed 100/100" "$WORK/rdkafka" || fail "librdkafka consumer"

echo "PASS: consumer group protocol ($MODE): chaos run, resume, admin tools, librdkafka"
rm -rf "$WORK" "$DATA"
