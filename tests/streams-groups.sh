#!/bin/bash
# Kafka Streams with the streams rebalance protocol (KIP-1071, group.protocol=streams) and
# exactly_once_v2 (tests/Streams.java: re-key through a repartition topic into a counting state
# store). The broker creates the internal topics and assigns the tasks. Two phases:
#  1. one node: instances scale 1 -> 2 -> 1 (kill -9, session expiry) -> 2 -> 1 (clean shutdown),
#     with a kill -9 of the broker in the middle; the tasks must move each time (StreamsGroupDescribe
#     via kafka-streams-groups.sh) and the group must survive the restart.
#  2. three nodes: ROUNDS kill -9 rounds in turn of an app instance, the group's coordinator, the
#     transaction coordinator and an output leader, then a scale up to 3 instances and down to 2.
# Each phase ends with a read_committed check: every count 1, 2, 3, ... exactly once, exact totals.
#   PORT_BASE=34092 DATA=/var/tmp/vayu-streams-groups tests/streams-groups.sh
# Env: ROUNDS (default 4), N inputs per phase (default 10000), RATE inputs/s (default 100, so
# input keeps arriving through the kills), SEED,
# VAYU_BIN (a prebuilt broker).
set -u
source "$(dirname "$0")/lib-cluster.sh"
ROUNDS=${ROUNDS:-4} N=${N:-10000} RATE=${RATE:-100} SEED=${SEED:-$RANDOM}
RANDOM=$SEED
KAFKA_IMAGE=apache/kafka:4.3.1 JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk # same pins as compat/
LIBS=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-streams-groups.XXXXXX")
chmod 777 "$WORK"
TAG=vayu-sgroups-$$
# Expired sessions are noticed within 10 s instead of Kafka's 45 s default.
START_ARGS="--group-streams-session-timeout-ms 10000"
SINGLE=
trap 'nodes_kill_all; [ -n "$SINGLE" ] && kill -9 "$SINGLE" 2>/dev/null; docker rm -f $(docker ps -aq --filter "name=^$TAG-") >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

java() { # name args...: tests/Streams.java in a JDK container, host network
  local name=$1; shift
  docker run --rm --network host --name "$TAG-$name" -v "$T:/t:ro" -v "$LIBS:/libs:ro" -v "$WORK:/work:ro" \
    "$JDK_IMAGE" java -Dlog4j2.configurationFile=/work/log4j2.yaml -cp '/libs/*' /t/Streams.java "$@"
}
kafka_cli() { # tool args...
  docker run --rm --network host --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" "${@:2}" 2>&1
}
app_start() { # instance rf
  java "app$1" run "$BOOT" "$IN" "$OUT" "$APP" "$2" streams >> "$WORK/$APP-app$1.log" 2>&1 &
}
app_kill() { docker kill -s KILL "$TAG-app$1" >/dev/null 2>&1; }
app_stop() { docker stop -t 30 "$TAG-app$1" >/dev/null 2>&1; } # SIGTERM: KafkaStreams.close leaves the group
out_records() {
  kafka_cli kafka-get-offsets.sh --bootstrap-server "$BOOT" --topic "$OUT" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'
}
# "<processes> <active tasks> <distinct active tasks> <state>": the processes holding active
# tasks, from kafka-streams-groups.sh (StreamsGroupDescribe).
spread() {
  local state
  state=$(kafka_cli kafka-streams-groups.sh --bootstrap-server "$BOOT" --describe --group "$APP" --state |
    awk -v g="$APP" '$1 == g { print $(NF-1) }')
  kafka_cli kafka-streams-groups.sh --bootstrap-server "$BOOT" --describe --group "$APP" --members |
    awk -v g="$APP" -v st="${state:-?}" '$1 == g {
      line = $0; sub(/.*ACTIVE: /, "", line); if (line == $0) next; sub(/(STANDBY|WARMUP):.*/, "", line)
      n = split(line, parts, "; ")
      for (i = 1; i <= n; i++) {
        if (parts[i] !~ /:\[/) continue
        sub_id = parts[i]; sub(/:\[.*/, "", sub_id); ps = parts[i]; sub(/.*\[/, "", ps); sub(/\].*/, "", ps)
        m = split(ps, p, ",")
        for (j = 1; j <= m; j++) { total++; seen[sub_id ":" p[j]] = 1; procs[$3] = 1 }
      }
    } END { np = 0; for (x in procs) np++; ndist = 0; for (x in seen) ndist++; print np, total + 0, ndist, st }'
}
# Waits until the active tasks (2 subtopologies x 3 partitions) are spread over $1 processes, each
# task once, and the group is Stable.
wait_spread() { # processes what
  local s t0=$SECONDS
  while :; do
    s=$(spread)
    [ "$s" = "$1 6 6 Stable" ] && { echo "  $2: 6 tasks on $1 process(es), group Stable after $((SECONDS - t0)) s"; return 0; }
    [ $((SECONDS - t0)) -gt 180 ] && fail "$2: tasks never spread over $1 process(es) (processes, tasks, distinct, state: $s)"
    sleep 2
  done
}
verify() { # phase
  local v t0=$SECONDS
  wait "$SEED_JOB" || fail "$1: seeding failed: $(tail -3 "$WORK/$APP-seed.log")"
  v=$(java verify verify "$BOOT" "$OUT" "$N" 300 2>&1 | grep -E '^(PASS|FAIL)')
  echo "  $v (caught up in $((SECONDS - t0)) s)"
  case $v in PASS*) ;; *) fail "$1 verify: $v" ;; esac
}
phase_topics() { # phase rf
  APP=sg-$1-$$ IN=sg-in-$1-$$ OUT=sg-out-$1-$$
  for t in "$IN" "$OUT"; do
    for _ in $(seq 100); do "$VAYU" topic create "$t" --partitions 3 --replication-factor "$2" -b "${BOOT%%,*}" >/dev/null 2>&1 && break; sleep 0.2; done
  done
  java "seed-$1" seed "$BOOT" "$IN" "$N" "$RATE" > "$WORK/$APP-seed.log" 2>&1 &
  SEED_JOB=$!
}
wait_output() {
  for _ in $(seq 300); do [ "$(out_records)" -gt 0 ] && return 0; sleep 1; done
  fail "no output in 5 minutes (see $WORK/$APP-app1.log)"
}

ops_build || exit 1
docker run --rm -u 0 -v "$LIBS:/libs" --entrypoint sh "$KAFKA_IMAGE" -c \
  '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || exit 1
docker run --rm --entrypoint cat "$KAFKA_IMAGE" /opt/kafka/config/tools-log4j2.yaml > "$WORK/log4j2.yaml"
echo "Streams groups test: seed $SEED, $N inputs per phase, work dir $WORK, ports from $PB"

# --- 1. one node -------------------------------------------------------------------------------
rm -rf "$DATA"
mkdir -p "$DATA/single"
BOOT=localhost:$((PB + 50))
single_start() {
  # shellcheck disable=SC2086
  RUST_LOG=${RUST_LOG:-info} "$VAYU" start --listen "0.0.0.0:$((PB + 50))" --advertised-host localhost \
    --data-dir "$DATA/single" $START_ARGS >> "$WORK/single.log" 2>&1 &
  SINGLE=$!
  wait_port "$BOOT" 100 || fail "single node did not start"
}
single_start
echo "phase 1: one node"
phase_topics single 1
app_start 1 1
wait_output
wait_spread 1 "one instance"
app_start 2 1
wait_spread 2 "scaled up to two instances"
app_kill 1
echo "  kill -9 instance 1"
wait_spread 1 "instance 1's session expired"
kill -9 "$SINGLE"
wait "$SINGLE" 2>/dev/null
echo "  kill -9 the broker, restart"
single_start
grep -q "unreadable" "$WORK/single.log" && fail "group record unreadable after the restart"
app_start 1 1
wait_spread 2 "after the restart, instance 1 back"
app_stop 2
echo "  instance 2 shut down cleanly"
wait_spread 1 "scaled down to one instance"
verify "phase 1"
kafka_cli kafka-topics.sh --bootstrap-server "$BOOT" --list | grep -q "^$APP-.*-changelog$" || fail "no changelog topic created"
app_stop 1
kill -9 "$SINGLE"
wait "$SINGLE" 2>/dev/null
SINGLE=
echo "PASS: phase 1: one node, tasks moved on every scale step, group survived a broker kill -9"

# --- 2. three nodes ----------------------------------------------------------------------------
BOOT=$BOOTSTRAP
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
for _ in $(seq 120); do ops_finalized && break; sleep 0.5; done
ops_finalized || fail "metadata level not finalized"
echo "phase 2: three nodes, $ROUNDS kill rounds"
phase_topics cluster 3
app_start 1 3
app_start 2 3
wait_output
wait_spread 2 "two instances"
for r in $(seq "$ROUNDS"); do
  sleep "$((3 + RANDOM % 4))"
  case $((r % 4)) in
    1) a=$((1 + RANDOM % 2))
       printf '  round %d/%d: kill -9 app instance %s, output so far %s\n' "$r" "$ROUNDS" "$a" "$(out_records)"
       app_kill "$a"
       sleep 2
       app_start "$a" 3
       continue ;;
    2) vt=__consumer_offsets vp=$(coord_part "$vt" "$APP") kind="group coordinator" ;;
    3) vt=__transaction_state kind="transaction coordinator"
       id=$(kafka_cli kafka-transactions.sh --bootstrap-server "$BOOT" list | awk -v app="$APP" 'index($1, app "-") == 1 { print $1; exit }')
       [ -n "$id" ] || fail "round $r: no transactional id of $APP listed"
       vp=$(coord_part "$vt" "$id") || fail "round $r: no $vt" ;;
    0) vt=$OUT vp=$((RANDOM % 3)) kind="leader of $OUT-$vp" ;;
  esac
  victim=$(leader_of "$vt" "$vp") || fail "round $r: no leader of $vt-$vp"
  printf '  round %d/%d: kill -9 node %s (%s), output so far %s\n' "$r" "$ROUNDS" "$victim" "$kind" "$(out_records)"
  node_kill "$victim"
  t0=$SECONDS
  until l=$(leader_of "$vt" "$vp") && [ "$l" != "$victim" ]; do
    [ $((SECONDS - t0)) -gt 60 ] && fail "round $r: no new leader of $vt-$vp 60 s after killing node $victim"
    sleep 0.2
  done
  echo "    $vt-$vp failed over to node $l after $((SECONDS - t0)) s"
  sleep 2
  node_start "$victim"
  wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
done
wait_spread 2 "after the kill rounds"
app_start 3 3
wait_spread 3 "scaled up to three instances"
app_stop 3
wait_spread 2 "scaled down to two instances"
verify "phase 2"
# A broker answer the client treats as fatal (INVALID_REQUEST etc.) is a bug, not a kill effect.
if grep -h "StreamsGroupHeartbeatRequest failed due to INVALID\|transitioned to fatal state" "$WORK"/*app*.log | head -3 | grep .; then
  fail "a Kafka Streams member got a fatal heartbeat answer"
fi
grep -h "thread died" "$WORK"/*app*.log | sed 's/^/  (expected under kills) /' | sort | uniq -c | head -5
echo "PASS: Kafka Streams groups (group.protocol=streams) with exactly_once_v2: one node and three nodes, kills, scaling"
