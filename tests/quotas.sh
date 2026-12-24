#!/bin/bash
# Client quotas on a 3-node cluster with Apache Kafka's own tools:
#   1. kafka-configs.sh sets producer_byte_rate and consumer_byte_rate for a client id (through
#      one node) and a default client quota; every node describes them (replicated through Raft),
#   2. kafka-producer-perf-test.sh with that client id, unlimited throughput, is held near the
#      quota on its partition's leader; another client id is not throttled,
#   3. kafka-consumer-perf-test.sh with that client id reads at about consumer_byte_rate,
#   4. request_percentage (KIP-124) for another client id: its producer reports a throttle time,
#      the fast one does not,
#   5. controller_mutation_rate=1 (KIP-599) for a client id: once its 11-partition burst is spent,
#      its next CreateTopics gets THROTTLING_QUOTA_EXCEEDED until the bucket is back at zero;
#      another client id creates at once,
#   6. deleting the quotas removes them everywhere.
#   PORT_BASE=39092 DATA=/var/tmp/vayu-quota tests/quotas.sh
set -u
source "$(dirname "$0")/lib-cluster.sh"
KAFKA_IMAGE=apache/kafka:4.3.1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-quota.XXXXXX")
chmod 777 "$WORK"
TOPIC=quota-$(date +%s) CLIENT=slow-$$ RATE_B=262144 # 256 KiB/s
trap 'nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
kafka() { # tool args...
  local tool=$1
  shift
  docker run --rm --network host -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}
describe_c() { # node client: the client id's quotas as that node reports them
  kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port "$1")" --describe --entity-type clients --entity-name "$2" 2>&1
}
describe() { describe_c "$1" "$CLIENT"; }
mb_per_s() { awk -F'[(,]' '/records\/sec/ { for (i = 1; i <= NF; i++) if ($i ~ /MB\/sec/) { sub(/ *MB\/sec.*/, "", $i); print $i + 0; exit } }' "$1"; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Quota test: client id $CLIENT, quota $RATE_B bytes/s, work dir $WORK"
for _ in $(seq 60); do
  kafka kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --topic "$TOPIC" --partitions 1 --replication-factor 3 >/dev/null 2>&1 && break
  sleep 1
done

# 1. Set through node 1, visible on every node.
kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 1)" --alter --entity-type clients --entity-name "$CLIENT" \
  --add-config "producer_byte_rate=$RATE_B,consumer_byte_rate=$RATE_B" || fail "kafka-configs.sh --alter"
# A default client quota (Kafka's lowest precedence): the client id's own quota wins for $CLIENT.
kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 2)" --alter --entity-type clients --entity-default \
  --add-config producer_byte_rate=1073741824 || fail "default client quota"
for i in $NODES; do
  for _ in $(seq 20); do describe "$i" | grep -q "producer_byte_rate=$RATE_B" && break; sleep 0.5; done
  describe "$i" | grep -q "consumer_byte_rate=$RATE_B" || fail "node $i: $(describe "$i")"
done
kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 3)" --describe --entity-type clients --entity-default | grep -q "producer_byte_rate=1.073741824E9" ||
  fail "default client quota not listed"
echo "PASS: quotas set through node 1 and 2, described by all 3 nodes"

# 2. Producer held at the quota; another client id runs free. 4 MiB in 1 KiB records: at 256 KiB/s
# that is ~15 s (one second of burst); unthrottled it is well under a second of broker time.
kafka kafka-producer-perf-test.sh --topic "$TOPIC" --num-records 4096 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers="$BOOTSTRAP" acks=all client.id="$CLIENT" > "$WORK/slow" 2>&1 || fail "slow producer: $(tail -2 "$WORK/slow")"
kafka kafka-producer-perf-test.sh --topic "$TOPIC" --num-records 4096 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers="$BOOTSTRAP" acks=all client.id=fast-$$ > "$WORK/fast" 2>&1 || fail "fast producer"
slow=$(mb_per_s "$WORK/slow") fast=$(mb_per_s "$WORK/fast")
echo "producer: $CLIENT $slow MB/s, fast-$$ $fast MB/s (quota $(awk -v r=$RATE_B 'BEGIN { print r / 1048576 }') MB/s)"
awk -v s="$slow" 'BEGIN { exit !(s > 0.15 && s < 0.35) }' || fail "throttled producer at $slow MB/s"
awk -v s="$slow" -v f="$fast" 'BEGIN { exit !(f > 3 * s) }' || fail "unthrottled producer only $fast MB/s"
echo "PASS: producer throttled to the quota, other client ids not"

# 3. Consumer held at the quota (8 MiB in the topic now; read 4 MiB of it).
kafka kafka-consumer-perf-test.sh --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --num-records 4096 --timeout 120000 \
  --command-property client.id="$CLIENT" --command-property group.id=g-$$ > "$WORK/consume" 2>&1 || fail "consumer: $(tail -2 "$WORK/consume")"
# start.time, end.time, data.consumed.in.MB, MB.sec, ...
c=$(awk -F', *' 'NR > 1 && $4 ~ /^[0-9.]+$/ { print $4; exit }' "$WORK/consume")
echo "consumer: $CLIENT $c MB/s"
awk -v c="$c" 'BEGIN { exit !(c > 0.12 && c < 0.35) }' || fail "throttled consumer at $c MB/s: $(cat "$WORK/consume")"
echo "PASS: consumer throttled to the quota"

# 4. request_percentage: 0.01% is 0.1 ms of request handling per second, so a producer sending
# acks=all batches is throttled at once (the producer's produce-throttle-time-max metric).
kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 2)" --alter --entity-type clients --entity-name "busy-$$" \
  --add-config request_percentage=0.01 || fail "request_percentage"
for i in $NODES; do
  for _ in $(seq 20); do describe_c "$i" "busy-$$" | grep -q "request_percentage=0.01" && break; sleep 0.5; done
  describe_c "$i" "busy-$$" | grep -q "request_percentage=0.01" || fail "node $i: $(describe_c "$i" "busy-$$")"
done
throttle_max() { # client id: the producer's produce-throttle-time-max after 2000 small records
  kafka kafka-producer-perf-test.sh --topic "$TOPIC" --num-records 2000 --record-size 100 --throughput 1000 --print-metrics \
    --producer-props bootstrap.servers="$BOOTSTRAP" acks=all linger.ms=0 client.id="$1" 2>&1 |
    awk '/produce-throttle-time-max/ { v = $NF } END { print v + 0 }'
}
busy=$(throttle_max "busy-$$") free=$(throttle_max "free-$$")
echo "request_percentage=0.01: busy-$$ throttle max $busy ms, free-$$ $free ms"
awk -v b="$busy" -v f="$free" 'BEGIN { exit !(b > 0 && b <= 1000 && f == 0) }' || fail "request quota throttle $busy / $free"
kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 3)" --alter --entity-type clients --entity-name "busy-$$" \
  --delete-config request_percentage || fail "delete request_percentage"
echo "PASS: request_percentage throttles its client id only, at most one second"

# 5. controller_mutation_rate: 20 partitions take the bucket from 11 to -9, so the next create is
# refused (strict, CreateTopics v6+; kafka-topics.sh does not retry it) until ~9 s have passed.
kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 1)" --alter --entity-type clients --entity-name "mut-$$" \
  --add-config controller_mutation_rate=1 || fail "controller_mutation_rate"
for c in "mut-$$" "free-$$"; do echo "client.id=$c" > "$WORK/$c.properties"; done
for _ in $(seq 20); do describe_c 2 "mut-$$" | grep -q "controller_mutation_rate=1" && break; sleep 0.5; done
create() { # client topic: create a 20-partition topic through node 2
  kafka kafka-topics.sh --bootstrap-server "localhost:$(client_port 2)" --command-config "/work/$1.properties" \
    --create --topic "$2" --partitions 20 --replication-factor 1 2>&1
}
create "mut-$$" "mut-a-$$" | grep -q "Created topic" || fail "first create"
t0=$SECONDS
out=$(create "mut-$$" "mut-b-$$")
echo "$out" | grep -q "throttling quota has been exceeded" || fail "second create not refused: $out"
create "free-$$" "free-a-$$" | grep -q "Created topic" || fail "another client id was throttled"
sleep $((10 - (SECONDS - t0) > 0 ? 10 - (SECONDS - t0) : 0))
create "mut-$$" "mut-b-$$" | grep -q "Created topic" || fail "still refused after the throttle time"
echo "PASS: controller_mutation_rate refuses its client id with THROTTLING_QUOTA_EXCEEDED until the bucket refills"

# 6. Delete: gone from every node.
kafka kafka-configs.sh --bootstrap-server "localhost:$(client_port 3)" --alter --entity-type clients --entity-name "$CLIENT" \
  --delete-config producer_byte_rate,consumer_byte_rate || fail "delete"
for i in $NODES; do
  for _ in $(seq 20); do describe "$i" | grep -q byte_rate || break; sleep 0.5; done
  describe "$i" | grep -q byte_rate && fail "node $i still has: $(describe "$i")"
done
echo "PASS: client quotas on 3 nodes (set, replicated, enforced for produce and fetch, deleted)"
