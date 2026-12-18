#!/bin/bash
# Kafka Streams exactly_once_v2 on a 3-node cluster (tests/Streams.java, kafka-streams from
# apache/kafka): two app instances re-key a seeded RF=3 topic through a repartition topic into a
# count/sum state store with a changelog. Meanwhile this script kill -9s, ROUNDS times in turn, an
# app instance (restarted with an empty state dir, so it restores from the changelog), the
# transaction coordinator and the leader of an output partition. Then a read_committed consumer
# must see, for every key, the counts 1, 2, 3, ... exactly once and the exact final count and sum.
# It also checks that Streams purged its repartition topic (DeleteRecords).
#   PORT_BASE=38092 DATA=/var/tmp/vayu-streams tests/streams-eos.sh
# Env: ROUNDS (default 6), N inputs (default 20000), RATE inputs/s (default 500), SEED.
set -u
source "$(dirname "$0")/lib-cluster.sh"
ROUNDS=${ROUNDS:-6} N=${N:-20000} RATE=${RATE:-500} SEED=${SEED:-$RANDOM}
RANDOM=$SEED
KAFKA_IMAGE=apache/kafka:4.3.1 JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk # same pins as compat/
LIBS=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-streams.XXXXXX")
chmod 777 "$WORK"
TAG=vayu-streams-$$ APP=eos-app-$$ IN=streams-in-$$ OUT=streams-out-$$
trap 'nodes_kill_all; docker rm -f $TAG-seed $TAG-app1 $TAG-app2 >/dev/null 2>&1' EXIT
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
app_start() { java "app$1" run "$BOOTSTRAP" "$IN" "$OUT" "$APP" 3 >> "$WORK/app$1.log" 2>&1 & }
out_records() { # committed output records so far (sum of end offsets is close enough for progress)
  kafka_cli kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic "$OUT" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
docker run --rm -u 0 -v "$LIBS:/libs" --entrypoint sh "$KAFKA_IMAGE" -c \
  '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || exit 1
# Client WARN logs (Kafka's tools config) into the app logs, for diagnosing stalls.
docker run --rm --entrypoint cat "$KAFKA_IMAGE" /opt/kafka/config/tools-log4j2.yaml > "$WORK/log4j2.yaml"
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Streams EOS test: $ROUNDS kill rounds, $N inputs, seed $SEED, work dir $WORK, ports from $PB"
for t in "$IN" "$OUT"; do
  for _ in $(seq 100); do "$VAYU" topic create "$t" --partitions 3 --replication-factor 3 -b "localhost:$(client_port 1)" >/dev/null 2>&1 && break; sleep 0.2; done
done

java seed seed "$BOOTSTRAP" "$IN" "$N" "$RATE" > "$WORK/seed.log" 2>&1 &
SEED_JOB=$!
app_start 1
app_start 2
for _ in $(seq 300); do [ "$(out_records)" -gt 0 ] && break; sleep 1; done
[ "$(out_records)" -gt 0 ] || fail "no output in 5 minutes (see $WORK/app1.log)"

victim=
for r in $(seq "$ROUNDS"); do
  sleep "$((3 + RANDOM % 4))"
  case $((r % 3)) in
    1) a=$((1 + RANDOM % 2))
       printf 'round %d/%d: kill -9 app instance %s, output so far %s\n' "$r" "$ROUNDS" "$a" "$(out_records)"
       docker kill -s KILL "$TAG-app$a" >/dev/null 2>&1
       sleep 2
       app_start "$a"
       continue ;;
    # The coordinator of one of the app's transactional ids (<app>-<process>-<n>: listed, not known).
    2) vt=__transaction_state kind="transaction coordinator"
       id=$(kafka_cli kafka-transactions.sh --bootstrap-server "$BOOTSTRAP" list | awk -v app="$APP" 'index($1, app "-") == 1 { print $1; exit }')
       [ -n "$id" ] || fail "round $r: no transactional id of $APP listed"
       vp=$(coord_part "$vt" "$id") || fail "round $r: no $vt" ;;
    0) vt=$OUT vp=$((RANDOM % 3)) kind="leader of $OUT-$vp" ;;
  esac
  victim=$(leader_of "$vt" "$vp") || fail "round $r: no leader of $vt-$vp"
  printf 'round %d/%d: kill -9 node %s (%s), output so far %s\n' "$r" "$ROUNDS" "$victim" "$kind" "$(out_records)"
  node_kill "$victim"
  t0=$SECONDS
  until l=$(leader_of "$vt" "$vp") && [ "$l" != "$victim" ]; do
    [ $((SECONDS - t0)) -gt 60 ] && fail "round $r: no new leader of $vt-$vp 60 s after killing node $victim"
    sleep 0.2
  done
  echo "            $vt-$vp failed over to node $l after $((SECONDS - t0)) s"
  sleep 2
  node_start "$victim"
  wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
done

wait $SEED_JOB || fail "seeding failed: $(tail -3 "$WORK/seed.log")"
echo "seeded $N, output so far $(out_records); waiting for the app to catch up"
t0=$SECONDS
v=$(java verify verify "$BOOTSTRAP" "$OUT" "$N" 300 2>&1 | grep -E '^(PASS|FAIL)')
echo "$v (caught up in $((SECONDS - t0)) s)"
case $v in PASS*) ;; *) fail "verify: $v" ;; esac

# Streams purges consumed repartition records with DeleteRecords (every 30 s by default).
rep=$(kafka_cli kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list | grep "^$APP-.*-repartition$" | head -1)
[ -n "$rep" ] || fail "no repartition topic"
purged=$(kafka_cli kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic "$rep" --time earliest | awk -F: '{ s += $3 } END { print s + 0 }')
[ "$purged" -gt 0 ] || fail "repartition topic $rep was never purged"
echo "PASS: Streams purged $purged records from $rep with DeleteRecords"
grep -h "thread died" "$WORK"/app*.log | sed 's/^/  (expected under kills) /' | sort | uniq -c | head -5
echo "PASS: Kafka Streams exactly_once_v2 on 3 nodes, $ROUNDS kill rounds (app instances, coordinator, output leaders)"
