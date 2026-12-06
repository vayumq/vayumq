#!/bin/bash
# DeleteRecords and OffsetDelete with Apache Kafka's own tools on a 3-node cluster (RF=3):
#   1. kafka-delete-records.sh moves the log start of a partition into the middle of a segment;
#      kafka-get-offsets.sh --time earliest shows it on the leader,
#   2. the leader is killed (kill -9): the new leader reports the same log start (followers took
#      it over replication), and so does the old leader after it restarts,
#   3. a consumer group commits offsets, then kafka-consumer-groups.sh --delete-offsets removes
#      them while the group is empty, and refuses while a member is subscribed.
#   PORT_BASE=37092 DATA=/var/tmp/vayu-del tests/delete-records.sh
set -u
source "$(dirname "$0")/lib-cluster.sh"
KAFKA_IMAGE=apache/kafka:4.3.1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-del.XXXXXX")
chmod 777 "$WORK"
TOPIC=del-$(date +%s) GROUP=del-group-$$
trap 'nodes_kill_all; docker rm -f vayu-del-consumer-$$ >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
kafka() { # tool args...: an Apache Kafka CLI tool on the host network
  local tool=$1
  shift
  docker run --rm --network host -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}
earliest() { # node: the log start of partition 0 as that node reports it
  kafka kafka-get-offsets.sh --bootstrap-server "localhost:$(client_port "$1")" --topic "$TOPIC" --time earliest 2>/dev/null |
    awk -F: '$2 == 0 { print $3 }'
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "DeleteRecords test: topic $TOPIC, work dir $WORK, ports from $PB"

for _ in $(seq 60); do
  kafka kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --topic "$TOPIC" --partitions 1 --replication-factor 3 >/dev/null 2>&1 && break
  sleep 1
done
kafka kafka-producer-perf-test.sh --topic "$TOPIC" --num-records 1000 --record-size 100 --throughput -1 \
  --producer-props bootstrap.servers="$BOOTSTRAP" acks=all > "$WORK/perf" 2>&1 || fail "produce"
grep -q "1000 records sent" "$WORK/perf" || fail "produce: $(tail -1 "$WORK/perf")"

# 1. Delete records below offset 600.
leader=$(leader_of "$TOPIC" 0) || fail "no leader"
echo "{\"partitions\":[{\"topic\":\"$TOPIC\",\"partition\":0,\"offset\":600}],\"version\":1}" > "$WORK/del.json"
kafka kafka-delete-records.sh --bootstrap-server "$BOOTSTRAP" --offset-json-file /work/del.json | tee "$WORK/delete" || fail "kafka-delete-records.sh"
grep -q "low_watermark: 600" "$WORK/delete" || fail "low watermark is not 600"
[ "$(earliest "$leader")" = 600 ] || fail "earliest on leader $leader is $(earliest "$leader")"
echo "PASS: log start moved to 600 on the leader (node $leader), all replicas confirmed (low watermark 600)"

# 2. The new leader knows the log start; so does the old one after a restart.
node_kill "$leader"
for _ in $(seq 60); do new=$(leader_of "$TOPIC" 0 "$leader") && [ "$new" != "$leader" ] && break; sleep 0.5; done
[ -n "${new:-}" ] && [ "$new" != "$leader" ] || fail "no new leader"
got=$(earliest "$new")
[ "$got" = 600 ] || fail "earliest on new leader $new is $got"
node_start "$leader"
wait_port "localhost:$(client_port "$leader")" 100 || fail "node $leader did not restart"
kafka kafka-leader-election.sh --bootstrap-server "$BOOTSTRAP" --election-type PREFERRED --all-topic-partitions >/dev/null 2>&1
for _ in $(seq 60); do [ "$(leader_of "$TOPIC" 0)" = "$leader" ] && break; sleep 0.5; done
got=$(earliest "$leader")
[ "$got" = 600 ] || fail "earliest on restarted node $leader is $got"
echo "PASS: after kill -9 of node $leader the new leader (node $new) and the restarted node report log start 600"

# 3. OffsetDelete.
kafka kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --group "$GROUP" --from-beginning \
  --max-messages 10 > /dev/null 2>&1 || fail "consume"
kafka kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" 2>/dev/null > "$WORK/before"
grep -q "$TOPIC" "$WORK/before" || fail "no committed offset: $(cat "$WORK/before")"
docker run -d --rm --network host --name "vayu-del-consumer-$$" "$KAFKA_IMAGE" /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --group "$GROUP" > /dev/null
for _ in $(seq 60); do
  kafka kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" --members 2>/dev/null | grep -q console && break
  sleep 1
done
kafka kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --delete-offsets --group "$GROUP" --topic "$TOPIC" > "$WORK/busy" 2>&1
grep -q "GroupSubscribedToTopicException" "$WORK/busy" || fail "delete-offsets with a subscribed member: $(cat "$WORK/busy")"
docker rm -f "vayu-del-consumer-$$" > /dev/null
for _ in $(seq 60); do
  kafka kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" --state 2>/dev/null | grep -q Empty && break
  sleep 1
done
kafka kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --delete-offsets --group "$GROUP" --topic "$TOPIC" | tee "$WORK/deleted" ||
  fail "kafka-consumer-groups.sh --delete-offsets"
grep -q "Successful" "$WORK/deleted" || fail "delete-offsets did not succeed"
kafka kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" 2>/dev/null > "$WORK/after"
grep -q "$TOPIC" "$WORK/after" && fail "offsets still there: $(cat "$WORK/after")"
echo "PASS: delete-offsets refused while a member is subscribed, removed the offsets once the group was empty"
