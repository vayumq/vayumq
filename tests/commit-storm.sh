#!/bin/bash
# Offset commit storm on a 3-node cluster, the OpenMessaging Benchmark Kafka driver's pattern
# (tests/CommitStorm.java): 4 consumers of one group commitAsync after every poll of a 100-partition
# topic while a producer sends a few MB/s. After QUIET seconds the group coordinator's node is
# killed with -9 and restarted; the run goes on for AFTER seconds more. Passes only if:
#   - no commit failed or timed out outside the kill window (from the kill until SETTLE s after the
#     restart), and none timed out at all;
#   - the committed offsets never went backwards;
#   - at the end the committed offsets equal the consumers' positions, on all 100 partitions.
#   PORT_BASE=24592 DATA=/var/tmp/vayu-commit-storm tests/commit-storm.sh
# Env: QUIET (default 120), AFTER (default 60), SETTLE (default 30), RATE bytes/s (default 4000000),
# VAYU_BIN (a prebuilt broker instead of building this tree).
set -u
export PORT_BASE=${PORT_BASE:-24592} DATA=${DATA:-/var/tmp/vayu-commit-storm}
source "$(dirname "$0")/lib-cluster.sh"
QUIET=${QUIET:-120} AFTER=${AFTER:-60} SETTLE=${SETTLE:-30} RATE=${RATE:-4000000}
KAFKA_IMAGE=apache/kafka:4.3.1 JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk # same pins as compat/
LIBS=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-commit-storm.XXXXXX")
chmod 777 "$WORK"
TAG=vayu-storm-$$ TOPIC=storm-$$ GROUP=storm-group-$$
trap 'nodes_kill_all; docker rm -f $TAG >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

if [ -n "${VAYU_BIN:-}" ]; then VAYU=$VAYU_BIN; else (cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1; fi
docker run --rm -u 0 -v "$LIBS:/libs" --entrypoint sh "$KAFKA_IMAGE" -c \
  '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Commit storm: $QUIET s quiet, kill -9 of the coordinator, $AFTER s after; $RATE B/s; work dir $WORK, ports from $PB"
for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 100 --replication-factor 3 -b "localhost:$(client_port 1)" >/dev/null 2>&1 && break
  sleep 0.2
done

docker run --rm --network host --name "$TAG" -v "$LIBS:/libs:ro" -v "$T:/t:ro" -v "$WORK:/work" "$JDK_IMAGE" \
  java -cp '/libs/*' /t/CommitStorm.java "$BOOTSTRAP" "$TOPIC" "$GROUP" 4 "$RATE" /work > "$WORK/storm.log" 2>&1 &
STORM=$!
for _ in $(seq 120); do grep -q '^t=' "$WORK/storm.log" && break; sleep 1; done
grep -q '^t=' "$WORK/storm.log" || fail "no commits in 2 minutes (see $WORK/storm.log)"
sleep "$QUIET"

p=$(coord_part __consumer_offsets "$GROUP") || fail "no __consumer_offsets"
victim=$(leader_of __consumer_offsets "$p") || fail "no leader for __consumer_offsets-$p"
echo "killing node $victim (coordinator of $GROUP, __consumer_offsets-$p)"
touch "$WORK/fault"
node_kill "$victim"
sleep 10
node_start "$victim"
# Recovery of 100 partitions after kill -9 can take a while on a busy disk.
wait_port "localhost:$(client_port "$victim")" 600 || fail "node $victim did not restart in 2 minutes"
sleep "$SETTLE"
rm "$WORK/fault"
sleep "$AFTER"
touch "$WORK/stop"
wait "$STORM"
grep -E '^(t=|BACKWARDS|MISMATCH|ERROR KINDS|commit failed)' "$WORK/storm.log" | tail -40
result=$(grep '^RESULT ' "$WORK/storm.log") || fail "no result (see $WORK/storm.log)"
echo "$result"
val() { echo "$result" | grep -o " $1=[0-9-]*" | cut -d= -f2; }
[ "$(val errors)" = 0 ] || fail "$(val errors) commits failed outside the kill window"
[ "$(val timeouts)" = 0 ] || fail "$(val timeouts) commits timed out"
[ "$(val backwards)" = 0 ] || fail "committed offsets went backwards $(val backwards) times"
[ "$(val partitions)" = 100 ] || fail "positions of $(val partitions) partitions recorded, not 100"
[ "$(val mismatched)" = 0 ] || fail "$(val mismatched) committed offsets differ from the positions"
[ "$(val commits)" -gt 0 ] || fail "no commits"
echo "PASS: commit storm"
rm -rf "$WORK"
