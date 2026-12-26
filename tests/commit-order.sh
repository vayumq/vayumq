#!/bin/bash
# Offset commits on one connection are applied in the order they were sent (tests/CommitOrder.java):
# one consumer sends commitAsync with increasing offsets for one partition without waiting, while
# the committed offset is read back on another connection and on the same one. Runs both group
# protocols (classic, consumer) on:
#   1. a single node, SECS seconds;
#   2. 3 nodes, SECS seconds;
#   3. 3 nodes with the coordinator of the classic group killed with -9 mid-stream and restarted:
#      the committed offset may then be older than the last commit sent, never than an acknowledged one.
#   PORT_BASE=25592 DATA=/var/tmp/vayu-commit-order tests/commit-order.sh
# Env: SECS (default 20), VAYU_BIN (a prebuilt broker instead of building this tree).
set -u
export PORT_BASE=${PORT_BASE:-25592} DATA=${DATA:-/var/tmp/vayu-commit-order}
source "$(dirname "$0")/lib-cluster.sh"
SECS=${SECS:-20}
KAFKA_IMAGE=apache/kafka:4.3.1 JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk # same pins as compat/
LIBS=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-commit-order.XXXXXX")
TAG=vayu-order-$$ SOLO= FAILED=0 JOBS=()
trap 'nodes_kill_all; [ -n "$SOLO" ] && kill -9 $SOLO 2>/dev/null; docker rm -f $TAG-{1,3,k}-{classic,consumer} >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

ops_build || exit 1
docker run --rm -u 0 -v "$LIBS:/libs" --entrypoint sh "$KAFKA_IMAGE" -c \
  '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || exit 1
rm -rf "$DATA"
echo "Commit order: $SECS s per run, work dir $WORK, ports from $PB"

# run <name> <bootstrap> <rf> <mode>: one CommitOrder per protocol in the background, on its own topic and group
run() {
  local p
  rm -f "$WORK/stop"
  for p in classic consumer; do
    for _ in $(seq 100); do
      "$VAYU" topic create "order-$1-$p" --partitions 1 --replication-factor "$3" -b "${2%%,*}" >/dev/null 2>&1 && break
      sleep 0.2
    done
    docker run --rm --network host --name "$TAG-$1-$p" -v "$LIBS:/libs:ro" -v "$T:/t:ro" -v "$WORK:/work" "$JDK_IMAGE" \
      java -cp '/libs/*' /t/CommitOrder.java "$2" "order-$1-$p" "order-group-$1-$p" "$p" "$4" /work > "$WORK/$1-$p.log" 2>&1 &
    JOBS+=($!)
  done
}

# finish <name>: stop both runs, wait for them, print their results
finish() {
  local p r
  touch "$WORK/stop"
  wait "${JOBS[@]}"
  JOBS=()
  for p in classic consumer; do
    grep -E '^(t=|BACKWARDS|STALE|SAMECONN|callback|final|unanswered|commit|first)' "$WORK/$1-$p.log" | tail -5
    r=$(grep '^RESULT ' "$WORK/$1-$p.log") || r="RESULT FAIL no result (see $WORK/$1-$p.log)"
    echo "$1 $p: $r"
    case $r in "RESULT PASS"*) ;; *) FAILED=1 ;; esac
  done
}

# 1. Single node.
mkdir -p "$DATA/solo"
"$VAYU" start --listen "0.0.0.0:$PB" --data-dir "$DATA/solo" > "$WORK/solo.log" 2>&1 &
SOLO=$!
wait_port "localhost:$PB" 150 || fail "single node did not start"
run 1 "localhost:$PB" 1 steady
sleep "$SECS"
finish 1
kill "$SOLO"; wait "$SOLO" 2>/dev/null; SOLO=

# 2. Three nodes.
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 150 || fail "node $i did not start"; done
run 3 "$BOOTSTRAP" 3 steady
sleep "$SECS"
finish 3

# 3. Three nodes, coordinator kill -9 mid-stream.
run k "$BOOTSTRAP" 3 kill
sleep 10
p=$(coord_part __consumer_offsets order-group-k-classic) || fail "no __consumer_offsets"
victim=$(leader_of __consumer_offsets "$p") || fail "no leader for __consumer_offsets-$p"
echo "killing node $victim (coordinator of order-group-k-classic)"
node_kill "$victim"
sleep 5
node_start "$victim"
wait_port "localhost:$(client_port "$victim")" 600 || fail "node $victim did not restart in 2 minutes"
sleep "$SECS"
finish k

[ $FAILED = 0 ] || fail "commit order"
echo "PASS: commit order"
rm -rf "$WORK" "$DATA"
