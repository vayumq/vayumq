#!/bin/bash
# Several data dirs per broker (--data-dirs, Kafka's log.dirs with JBOD) on 3 local nodes, 2 dirs each:
#   1. partitions spread over both dirs of every node (kafka-log-dirs.sh --describe);
#   2. kafka-reassign-partitions.sh with "log_dirs" moves a replica to the node's other dir while
#      a producer writes to it, and --verify sees it done;
#   3. under an idempotent acks=all producer, one dir of the leader of a partition fails (made
#      read-only: its next checkpoint or segment fails): that dir goes offline, its partitions are
#      led elsewhere, the node keeps serving from its other dir, and every acked record is there;
#   4. the dir repaired and the node restarted, its replicas rejoin every ISR.
#   PORT_BASE=36092 DATA=/var/tmp/vayu-jbod-cluster tests/jbod.sh
set -u
source "$(dirname "$0")/lib-cluster.sh"
KAFKA_IMAGE=apache/kafka:4.3.1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-jbod.XXXXXX")
chmod 777 "$WORK"
TOPIC=jbod-$(date +%s)
PRODUCER=vayu-jbod-producer-$$
BAD=
trap '[ -n "$BAD" ] && chmod -R u+w "$BAD"; nodes_kill_all; docker rm -f $PRODUCER >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
kafka() { # tool args...: an Apache Kafka CLI tool on the host network
  local tool=$1
  shift
  docker run --rm --network host --name "vayu-jbod-tool-$$-$RANDOM" -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}
node_start() { # node: lib-cluster.sh's, with two data dirs
  local i=$1
  mkdir -p "$DATA/n$i"
  RUST_LOG=${RUST_LOG:-info} "$VAYU" start --listen "0.0.0.0:$(client_port "$i")" --advertised-host localhost \
    --data-dirs "$DATA/n$i/d1,$DATA/n$i/d2" --node-id "$i" --peers "$PEERS" >> "$WORK/n$i.log" 2>&1 &
  PID[$i]=$!
}
describe() { "$VAYU" topic describe "$1" -b "localhost:$(client_port "$2")" 2>/dev/null; }
full_isr() { # topic node
  describe "$1" "$2" | awk -F'\t' '$3 ~ /^Partition: / { n++; if ($6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/) ok++ } END { exit !(n > 0 && n == ok) }'
}
wait_for() { # seconds what command...
  local t0=$SECONDS s=$1 what=$2
  shift 2
  until "$@"; do [ $((SECONDS - t0)) -gt "$s" ] && fail "$what"; sleep 0.5; done
}
# Partitions of $2 in data dir $3 of node $1, from kafka-log-dirs.sh (JSON on its last line).
log_dirs() { kafka kafka-log-dirs.sh --bootstrap-server "localhost:$(client_port "$1")" --describe --broker-list "$1" 2>/dev/null | tail -1; }
count_in() { # node topic dir
  log_dirs "$1" | python3 -c '
import json, sys
node, topic, d = sys.argv[1:]
for b in json.load(sys.stdin)["brokers"]:
    for l in b["logDirs"]:
        if l["logDir"] == d:
            print(sum(1 for p in l["partitions"] if p["partition"].rsplit("-", 1)[0] == topic and not p["isFuture"]))
' "$@"
}

ops_build || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 150 || fail "node $i did not start"; done
D1=$(realpath -m "$DATA/n1/d1")
D2=$(realpath -m "$DATA/n1/d2")

echo "== 1. partitions spread over the dirs"
wait_for 60 "topic create" "$VAYU" topic create "$TOPIC" --partitions 6 --replication-factor 3 -b "localhost:$(client_port 1)"
wait_for 60 "$TOPIC never fully in sync" full_isr "$TOPIC" 1
for i in $NODES; do
  a=$(count_in "$i" "$TOPIC" "$(realpath -m "$DATA/n$i/d1")") b=$(count_in "$i" "$TOPIC" "$(realpath -m "$DATA/n$i/d2")")
  echo "node $i: $a partitions in d1, $b in d2"
  [ "$a" -ge 2 ] && [ "$b" -ge 2 ] || fail "node $i: not spread over both dirs ($a, $b)"
done

echo "== 2. move a replica to the other dir (kafka-reassign-partitions.sh with log_dirs)"
from=$D1 to=$D2
[ -d "$DATA/n1/d1/$TOPIC-0" ] || { from=$D2 to=$D1; }
replicas=$(describe "$TOPIC" 1 | awk -F'\t' '$3 == "Partition: 0" { sub("Replicas: ", "", $5); print $5 }')
dirs=$(echo "$replicas" | tr ',' '\n' | while read -r r; do [ "$r" = 1 ] && printf '"%s",' "$to" || printf '"any",'; done)
printf '{"version":1,"partitions":[{"topic":"%s","partition":0,"replicas":[%s],"log_dirs":[%s]}]}\n' \
  "$TOPIC" "$replicas" "${dirs%,}" > "$WORK/move.json"
cat "$WORK/move.json"
before=$(count_in 1 "$TOPIC" "$to")
for i in $(seq 4000); do echo "m$i"; done | "$VAYU" produce "$TOPIC" --partition 0 -b "localhost:$(client_port 1)" > /dev/null 2>&1 &
MOVER=$!
kafka kafka-reassign-partitions.sh --bootstrap-server "localhost:$(client_port 1)" --reassignment-json-file /work/move.json \
  --execute | tee "$WORK/move.out" || fail "kafka-reassign-partitions.sh --execute"
verified() {
  kafka kafka-reassign-partitions.sh --bootstrap-server "localhost:$(client_port 1)" --reassignment-json-file /work/move.json \
    --verify > "$WORK/verify.out" 2>&1
  grep -q "completed" "$WORK/verify.out" && ! grep -qi "in progress" "$WORK/verify.out"
}
wait_for 60 "move not done: $(cat "$WORK/verify.out" 2>/dev/null)" verified
grep -i "log dir\|replica" "$WORK/verify.out" | head -3
wait "$MOVER" || fail "produce during the move"
[ -d "$DATA/n1/${to##*/}/$TOPIC-0" ] && [ ! -e "$DATA/n1/${from##*/}/$TOPIC-0" ] || fail "$TOPIC-0 not moved on disk"
[ "$(count_in 1 "$TOPIC" "$to")" = $((before + 1)) ] || fail "kafka-log-dirs.sh does not show the move"
echo "moved $TOPIC-0 on node 1 from $from to $to"

echo "== 3. a dir fails under acks=all load"
# The leader of partition 0 keeps it in d2: the first dir also holds the metadata, and a failure
# there stops the broker (as Kafka halts when its metadata dir fails).
"$VAYU" topic create "load-$TOPIC" --partitions 3 --replication-factor 3 --config min.insync.replicas=2 \
  -b "localhost:$(client_port 1)" > /dev/null || fail "create load-$TOPIC"
wait_for 60 "load topic never fully in sync" full_isr "load-$TOPIC" 1
victim=$(leader_of "load-$TOPIC" 0) || fail "no leader of load-$TOPIC-0"
BAD=$(realpath -m "$DATA/n$victim/d2")
if [ ! -d "$BAD/load-$TOPIC-0" ]; then
  replicas=$(describe "load-$TOPIC" 1 | awk -F'\t' '$3 == "Partition: 0" { sub("Replicas: ", "", $5); print $5 }')
  dirs=$(echo "$replicas" | tr ',' '\n' | while read -r r; do [ "$r" = "$victim" ] && printf '"%s",' "$BAD" || printf '"any",'; done)
  printf '{"version":1,"partitions":[{"topic":"%s","partition":0,"replicas":[%s],"log_dirs":[%s]}]}\n' \
    "load-$TOPIC" "$replicas" "${dirs%,}" > "$WORK/move.json"
  kafka kafka-reassign-partitions.sh --bootstrap-server "localhost:$(client_port 1)" --reassignment-json-file /work/move.json \
    --execute > /dev/null || fail "moving load-$TOPIC-0 to $BAD"
  wait_for 60 "load-$TOPIC-0 not moved to $BAD" verified
fi
py_setup || fail "python client setup"
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "load-$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
for _ in $(seq 300); do [ "$(progress | cut -d' ' -f2)" -gt 100 ] && break; sleep 0.2; done
sleep 3
[ "$(leader_of "load-$TOPIC" 0)" = "$victim" ] || fail "leadership of load-$TOPIC-0 moved before the failure"
echo "node $victim leads load-$TOPIC-0 from $BAD: making that dir read-only (acked so far: $(progress | cut -d' ' -f2))"
chmod a-w "$BAD" "$BAD"/*/
wait_for 40 "node $victim never took $BAD offline" grep -q "failed in data dir" "$WORK/n$victim.log"
grep -o "[a-z ]* failed in data dir.*" "$WORK/n$victim.log" | head -1
moved() { l=$(leader_of "load-$TOPIC" 0) && [ "$l" != "$victim" ]; }
wait_for 30 "load-$TOPIC-0 still led by node $victim" moved
echo "load-$TOPIC-0 now led by node $(leader_of "load-$TOPIC" 0)"
kill -0 "${PID[$victim]}" || fail "node $victim exited"
out_of_isr() { describe "load-$TOPIC" "$(echo $NODES | tr ' ' '\n' | grep -v "$victim" | head -1)" |
  awk -F'\t' -v v="$victim" '$3 == "Partition: 0" { sub("Isr: ", "", $6); n = split($6, a, ","); for (i = 1; i <= n; i++) if (a[i] == v) exit 1 }'; }
wait_for 30 "node $victim still in the ISR of load-$TOPIC-0" out_of_isr
echo "node $victim out of the ISR of load-$TOPIC-0"
log_dirs "$victim" | grep -q "KafkaStorageException\|Storage" && echo "kafka-log-dirs.sh: $BAD reported with a storage error"
# The node still serves its other dir: a new partition led by it lands there.
kafka kafka-topics.sh --bootstrap-server "localhost:$(client_port "$victim")" --create --topic "after-$TOPIC" \
  --replica-assignment "$victim:$(echo $NODES | tr ' ' '\n' | grep -v "$victim" | paste -sd:)" > /dev/null || fail "create after the failure"
led_by_victim() { [ "$(leader_of "after-$TOPIC" 0)" = "$victim" ]; }
wait_for 30 "after-$TOPIC not led by node $victim" led_by_victim
for i in $(seq 100); do echo "a$i"; done | "$VAYU" produce "after-$TOPIC" -b "localhost:$(client_port "$victim")" || fail "produce through node $victim"
got=$("$VAYU" consume "after-$TOPIC" --from-beginning --max-messages 100 --timeout-ms 20000 -b "localhost:$(client_port "$victim")" 2>/dev/null | wc -l)
[ "$got" = 100 ] || fail "read back $got of 100 through node $victim"
ls -d "$DATA/n$victim"/d*/"after-$TOPIC-0" | grep -qv "$BAD" || fail "after-$TOPIC-0 placed in the failed dir"
echo "node $victim serves after-$TOPIC-0 from its healthy dir: 100 records written and read"
sleep 3
touch "$WORK/stop"
wait $PRODUCER_JOB
tail -2 "$WORK/producer.log"
verify_topic "load-$TOPIC" || fail "acked records lost"

echo "== 4. dir repaired, node restarted: back in every ISR"
node_kill "$victim"
chmod u+w "$BAD" "$BAD"/*/
BAD=
node_start "$victim"
wait_port "localhost:$(client_port "$victim")" 150 || fail "node $victim did not come back"
wait_for 90 "load-$TOPIC ISR not full again" full_isr "load-$TOPIC" "$victim"
wait_for 30 "$TOPIC ISR not full again" full_isr "$TOPIC" "$victim"
echo "node $victim back in every ISR"
nodes_kill_all
rm -rf "$DATA" "$WORK"
echo "PASS"
