#!/bin/bash
# Share-group retry backoff with Apache Kafka's KafkaShareConsumer and kafka-configs.sh: a group
# gets vayu.share.retry.backoff.ms=1000 and vayu.share.retry.backoff.max.ms=3000, then a worker
# (tests/ShareWorker.java) accepts every job but one "poison" job, which it releases each time.
# The poison job must come back after about 1 s, 2 s, 3 s, 3 s (doubling, capped) and be archived
# after its 5th delivery (share.delivery.count.limit); the other jobs are delivered once.
#   PORT_BASE=40092 tests/share-backoff.sh
set -u
T=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$T")
VAYU=$ROOT/target/release/vayu
PORT=${PORT_BASE:-40092}
KAFKA_IMAGE=apache/kafka:4.3.1 JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk # same pins as compat/
LIBS=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-backoff.XXXXXX")
chmod 777 "$WORK"
C=vayu-backoff-$$ TOPIC=jobs GROUP=workers BOOT=localhost:$PORT
trap '[ -n "${BPID:-}" ] && kill -9 $BPID 2>/dev/null; docker rm -f $C-worker >/dev/null 2>&1' EXIT
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
java() { # name args...
  local name=$1; shift
  docker run --rm --network host --name "$C-$name" -v "$LIBS:/libs:ro" -v "$T:/t:ro" -v "$WORK:/work" \
    "$JDK_IMAGE" java -cp '/libs/*' /t/ShareWorker.java "$@"
}
kafka_tool() { docker run --rm --network host --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" "${@:2}"; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
docker run --rm -u 0 -v "$LIBS:/libs" --entrypoint sh "$KAFKA_IMAGE" -c '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || exit 1
"$VAYU" start --listen "0.0.0.0:$PORT" --advertised-host localhost --data-dir "$WORK/data" >> "$WORK/broker.log" 2>&1 &
BPID=$!
for _ in $(seq 100); do (exec 3<>"/dev/tcp/localhost/$PORT") 2>/dev/null && break; sleep 0.2; done

java setup setup "$BOOT" "$TOPIC" "$GROUP" 1 1 || fail "setup"
kafka_tool kafka-configs.sh --bootstrap-server "$BOOT" --entity-type groups --entity-name "$GROUP" --alter \
  --add-config vayu.share.retry.backoff.ms=1000,vayu.share.retry.backoff.max.ms=3000 || fail "kafka-configs.sh --alter"
kafka_tool kafka-configs.sh --bootstrap-server "$BOOT" --entity-type groups --entity-name "$GROUP" --describe | tee "$WORK/configs"
grep -q "vayu.share.retry.backoff.ms=1000" "$WORK/configs" || fail "backoff config not set"
java produce produce "$BOOT" "$TOPIC" 10 || fail "produce" # value(7) is the poison job

java worker consume "$BOOT" "$TOPIC" "$GROUP" /work/out -1 0 > "$WORK/worker.log" 2>&1 &
WORKER=$!
for _ in $(seq 60); do [ "$(cat "$WORK/out" 2>/dev/null | grep -c 'GOT k7 ')" -ge 5 ] && break; sleep 1; done
sleep 5 # a 6th delivery would come within 3 s
touch "$WORK/stop"
wait $WORKER
grep "GOT k7 " "$WORK/out" | tee "$WORK/poison"
[ "$(wc -l < "$WORK/poison")" = 5 ] || fail "poison job delivered $(wc -l < "$WORK/poison") times, want 5"
awk 'NR > 1 { gap = $1 - prev; want = (NR == 2 ? 1000 : NR == 3 ? 2000 : 3000)
       printf "delivery %d after %d ms (backoff %d ms)\n", $4, gap, want
       if (gap < want || gap > want + 1500) bad = 1 }
     { prev = $1 } END { exit bad }' "$WORK/poison" || fail "redelivery gaps do not follow the backoff"
for k in 0 1 2 3 4 5 6 8 9; do
  [ "$(grep -c "GOT k$k " "$WORK/out")" = 1 ] || fail "job k$k delivered $(grep -c "GOT k$k " "$WORK/out") times"
done
echo "PASS: released job retried after 1 s, 2 s, 3 s, 3 s (backoff doubling, capped) and archived after 5 deliveries; other jobs delivered once"
rm -rf "$WORK"
