#!/bin/bash
# Cluster operations under load, with Apache Kafka's own tools: while an idempotent acks=all
# producer and a consumer group run the whole time, this script
#   1. adds a 4th node (`vayu start --join`, then `vayu cluster add-node`: learner -> voter),
#   2. moves replicas onto it with kafka-reassign-partitions.sh --throttle, kill -9-ing a node in
#      the middle of the move and restarting it, then --verify until done (throttles cleared),
#   3. runs kafka-leader-election.sh --election-type PREFERRED and checks every partition is led by
#      its first replica,
#   4. decommissions node 1 (`vayu cluster remove-node`: drain its replicas, then leave the quorum),
# and then checks: every acked record is there exactly once and in order, the consumer read every
# acked record, and each partition's current replicas hold byte-identical logs (removed replicas
# hold none). kafka-metadata-quorum.sh and kafka-topics.sh --describe (DescribeTopicPartitions)
# are run along the way.
#   PORT_BASE=36092 DATA=/var/tmp/vayu-ops-1 tests/cluster-ops.sh
# Env: DATA (wiped), PORT_BASE, RATE msgs/s (default 2000), THROTTLE bytes/s for the moves (default 100000).
set -u
source "$(dirname "$0")/lib-cluster.sh"
RATE=${RATE:-2000} THROTTLE=${THROTTLE:-100000}
export RATE
KAFKA_IMAGE=apache/kafka:4.3.1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-ops.XXXXXX")
chmod 777 "$WORK"
TOPIC=ops-$(date +%s)
PRODUCER=vayu-ops-producer-$$ CONSUMER=vayu-ops-consumer-$$
trap 'nodes_kill_all; docker rm -f $PRODUCER $CONSUMER >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
kafka() { # tool args...: an Apache Kafka CLI tool on the host network
  local tool=$1
  shift
  docker run --rm --network host --name "vayu-ops-tool-$$-$RANDOM" -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}
first_live() { for i in $NODES; do [ -n "${PID[$i]:-}" ] && { echo "$i"; return; }; done; }
describe() { "$VAYU" topic describe "$1" -b "localhost:$(client_port "$(first_live)")" 2>/dev/null; }
# Every partition of the topic has a full ISR (= its replicas) and no reassignment in flight.
settled() {
  describe "$1" | awk -F'\t' '$3 ~ /^Partition: / { n++; r=$5; i=$6; sub("Replicas: ", "", r); sub("Isr: ", "", i);
    split(r, a, ","); split(i, b, ","); if (length(a) == 3 && length(b) == 3) ok++ } END { exit !(n > 0 && n == ok) }'
}
wait_settled() { # topic seconds
  local t0=$SECONDS
  until settled "$1"; do [ $((SECONDS - t0)) -gt "$2" ] && { describe "$1"; return 1; }; sleep 0.5; done
}
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
consumed() { cut -d' ' -f2 "$WORK/consumed" 2>/dev/null || echo 0; }
# The consumer keeps making progress (it resumed after the last disruption).
consumer_moving() {
  local before t0=$SECONDS
  before=$(consumed)
  until [ "$(consumed)" -gt "$before" ]; do [ $((SECONDS - t0)) -gt 60 ] && fail "consumer stuck at $before after $1"; sleep 0.5; done
  echo "            consumer moving after $1 ($(consumed) distinct records read)"
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Cluster ops test: topic $TOPIC, work dir $WORK, ports from $PB"

py_setup || exit 1
for _ in $(seq 100); do RF=3 py "$PY_IMAGE" python /t/crash.py create "$BOOTSTRAP" "$TOPIC" /work >/dev/null 2>&1 && break; sleep 0.5; done
wait_settled "$TOPIC" 60 || fail "topic not fully replicated at start"
RF=3 py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
py --name "$CONSUMER" "$PY_IMAGE" python /t/crash.py consume "$BOOTSTRAP" "$TOPIC" /work > "$WORK/consumer.log" 2>&1 &
CONSUMER_JOB=$!
for _ in $(seq 300); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done
sleep 15 # some data to move
echo "load running: sent/acked $(progress)"

# 1. Add node 4.
node_start 4
wait_port "localhost:$(client_port 4)" 100 || fail "node 4 did not start"
"$VAYU" cluster add-node 4 "127.0.0.1:$(internal_port 4)" -b "localhost:$(client_port 1)" || fail "add-node 4"
NODES="1 2 3 4" BOOTSTRAP="$BOOTSTRAP,localhost:$(client_port 4)"
"$VAYU" cluster status -b "localhost:$(client_port 2)" | tee "$WORK/status1"
[ "$(grep -c ' voter ' "$WORK/status1")" = 4 ] || fail "node 4 is not a voter"
for _ in $(seq 60); do "$VAYU" cluster status -b "localhost:$(client_port 2)" | grep -q '^4 .*localhost:' && break; sleep 0.5; done
kafka kafka-metadata-quorum.sh --bootstrap-server "localhost:$(client_port 3)" describe --status | tee "$WORK/quorum" || fail "kafka-metadata-quorum.sh"
grep -q "CurrentVoters:.*4" "$WORK/quorum" || fail "kafka-metadata-quorum.sh does not list node 4"

# 2. Move replicas onto node 4 (throttled), kill -9 a node mid-move.
cat > "$WORK/plan.json" <<EOF
{"version":1,"partitions":[
 {"topic":"$TOPIC","partition":0,"replicas":[4,1,2]},
 {"topic":"$TOPIC","partition":1,"replicas":[2,4,3]},
 {"topic":"$TOPIC","partition":2,"replicas":[3,1,4]}]}
EOF
t0=$SECONDS
until kafka kafka-reassign-partitions.sh --bootstrap-server "localhost:$(client_port 2)" --reassignment-json-file /work/plan.json \
  --execute --throttle "$THROTTLE" > "$WORK/reassign" 2>&1; do
  [ $((SECONDS - t0)) -gt 60 ] && { cat "$WORK/reassign"; fail "kafka-reassign-partitions.sh --execute"; }
  sleep 2
done
grep -E "throttle|Successfully started" "$WORK/reassign"
"$VAYU" cluster status -b "localhost:$(client_port 3)" | grep reassigning | tee "$WORK/moving"
[ -s "$WORK/moving" ] || echo "            (every move completed before the kill)"
victim=$(leader_of "$TOPIC" 0) || fail "no leader of partition 0"
[ "$victim" = 4 ] && victim=2
node_kill "$victim"
echo "mid-reassignment: kill -9 node $victim"
sleep 8
node_start "$victim"
wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
t0=$SECONDS
until kafka kafka-reassign-partitions.sh --bootstrap-server "localhost:$(client_port 3)" --reassignment-json-file /work/plan.json \
  --verify > "$WORK/verify" 2>&1 && ! grep -q "still in progress" "$WORK/verify"; do
  [ $((SECONDS - t0)) -gt 300 ] && { cat "$WORK/verify"; fail "reassignment did not complete in 300 s"; }
  sleep 2
done
cat "$WORK/verify"
echo "            reassignment completed $((SECONDS - t0)) s after node $victim came back"
grep -q "Clearing broker-level throttles" "$WORK/verify" || fail "throttles not cleared"
wait_settled "$TOPIC" 120 || fail "ISR not full after the reassignment"
consumer_moving "the reassignment"

# 3. Preferred leader election.
kafka kafka-leader-election.sh --bootstrap-server "localhost:$(client_port 4)" --election-type PREFERRED --all-topic-partitions | tee "$WORK/elect"
describe "$TOPIC" | tee "$WORK/after-elect"
awk -F'\t' '$3 ~ /^Partition: / { l=$4; r=$5; sub("Leader: ", "", l); sub("Replicas: ", "", r); split(r, a, ",");
  if (l != a[1]) bad++ } END { exit bad > 0 }' "$WORK/after-elect" || fail "a partition is not led by its preferred replica"
kafka kafka-topics.sh --bootstrap-server "localhost:$(client_port 1)" --describe --topic "$TOPIC" | tee "$WORK/kafka-topics" || fail "kafka-topics.sh --describe"
grep -q "Replicas: 4,1,2" "$WORK/kafka-topics" || fail "kafka-topics.sh shows the old assignment"

# 4. Decommission node 1 (drain, then leave the quorum).
"$VAYU" cluster remove-node 1 --throttle 1000000 -b "localhost:$(client_port 2)" | tee "$WORK/remove" || fail "remove-node 1"
node_kill 1
NODES="2 3 4" BOOTSTRAP="localhost:$(client_port 2),localhost:$(client_port 3),localhost:$(client_port 4)"
"$VAYU" cluster status -b "localhost:$(client_port 3)" | tee "$WORK/status2"
[ "$(grep -c ' voter ' "$WORK/status2")" = 3 ] && ! grep -q '^1 ' "$WORK/status2" || fail "node 1 still in the quorum"
describe "$TOPIC" | grep -E "Replicas: .*1" && fail "node 1 still holds replicas"
describe __consumer_offsets | grep -E "Replicas: .*1" && fail "node 1 still holds __consumer_offsets"
wait_settled "$TOPIC" 120 || fail "ISR not full after the decommission"
consumer_moving "the decommission"

sleep 3
touch "$WORK/stop"
wait $PRODUCER_JOB
cat "$WORK/producer.log"
[ -s "$WORK/acked" ] || fail "producer wrote no ack log"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
t0=$SECONDS
until [ "$(consumed)" -ge "$(wc -l < "$WORK/acked")" ]; do [ $((SECONDS - t0)) -gt 90 ] && break; sleep 1; done
touch "$WORK/stop_consume"
wait $CONSUMER_JOB || { cat "$WORK/consumer.log"; fail "the consumer missed acked records"; }
cat "$WORK/consumer.log"

# Each partition's replicas are byte-identical; nodes that are not replicas hold no data.
echo "Replica logs:"
ok=1
for _ in $(seq 60); do
  ok=1 n=0
  : > "$WORK/identical"
  while IFS=$'\t' read -r _ part _ reps _; do  # (the leading tab is skipped)
    p=${part#Partition: } reps=${reps#Replicas: }
    sums=$(for i in ${reps//,/ }; do cat "$DATA/n$i/$TOPIC-$p"/*.log 2>/dev/null | sha256sum | cut -c1-16; done | sort -u)
    sizes=$(for i in ${reps//,/ }; do cat "$DATA/n$i/$TOPIC-$p"/*.log 2>/dev/null | wc -c; done | tr '\n' ' ')
    others=$(for i in $NODES; do case ",$reps," in *",$i,"*) ;; *) cat "$DATA/n$i/$TOPIC-$p"/*.log 2>/dev/null | wc -c ;; esac; done | awk '{ s += $1 } END { print s + 0 }')
    case " $sizes" in *" 0 "*) sums="empty log" ;; esac # every replica must hold data
    if [ "$(echo "$sums" | wc -l)" = 1 ] && [ "$sums" != "empty log" ] && [ "${others:-0}" = 0 ]; then
      echo "  $TOPIC-$p: identical on replicas $reps ($sizes bytes); none elsewhere" >> "$WORK/identical"
    else
      echo "  $TOPIC-$p: DIFFERENT on $reps ($sizes bytes; $others bytes on non-replicas)" >> "$WORK/identical"
      ok=0
    fi
    n=$((n + 1))
  done < <(describe "$TOPIC" | grep "Partition: ")
  [ "$n" = 3 ] || ok=0
  [ $ok = 1 ] && break
  sleep 0.5
done
cat "$WORK/identical"
[ $ok = 1 ] || fail "replicas differ"
echo "divergent-log truncations: $(cat "$WORK"/n*.log | grep -c "truncating diverged log"), replicas dropped after moves: $(cat "$WORK"/n*.log | grep -c "no longer a replica here")"
echo "PASS: node added, replicas moved under kill -9 (throttled), preferred leaders elected, node decommissioned; 0 acked records lost or duplicated, consumer read every ack, replicas byte-identical"
rm -rf "$WORK" "$DATA"
