#!/bin/bash
# Official Apache Kafka CLI tools compat client (runs inside apache/kafka).
# Usage: cli.sh <bootstrap> <topic>. Prints "RESULT <scenario> PASS|FAIL <detail>" lines.
B=$1 T=$2 N=1000
K=/opt/kafka/bin
W=$(mktemp -d)
seq 0 $((N - 1)) | sed 's/.*/k-&=v-&/' | sort > "$W/expected"

result() { # name, exit-status, detail-on-pass, log-file
  if [ "$2" = 0 ]; then echo "RESULT $1 PASS $3"
  else m=$(grep -v -e 'terminating consumer process' -e 'TimeoutException' "$4" 2>/dev/null | grep -m1 -E 'ERROR|Exception|Error' | cut -c1-300); echo "RESULT $1 FAIL ${m:-exit $2}"; fi
}

timeout 60 $K/kafka-topics.sh --bootstrap-server "$B" --list > "$W/a" 2>&1
result a-connect $? "topics listed" "$W/a"

timeout 60 $K/kafka-topics.sh --bootstrap-server "$B" --create --topic "$T" --partitions 3 --replication-factor 1 > "$W/b" 2>&1 &&
  timeout 60 $K/kafka-topics.sh --bootstrap-server "$B" --describe --topic "$T" >> "$W/b" 2>&1 &&
  grep -q 'PartitionCount: 3' "$W/b"
result b-create $? "3 partitions" "$W/b"

# Console producer defaults (idempotent) plus acks=all; any send error is logged as ERROR.
sed 's/=/:/' "$W/expected" | timeout 90 $K/kafka-console-producer.sh --bootstrap-server "$B" --topic "$T" \
  --reader-property parse.key=true --reader-property key.separator=: --command-property acks=all > "$W/c" 2>&1 &&
  ! grep -qE 'ERROR|Exception' "$W/c"
result c-produce $? "$N sent" "$W/c"

# Assign each partition explicitly (no --group) from earliest.
for p in 0 1 2; do
  timeout 60 $K/kafka-console-consumer.sh --bootstrap-server "$B" --topic "$T" --partition $p --offset earliest \
    --timeout-ms 10000 --formatter-property print.key=true --formatter-property key.separator== 2>>"$W/d.log"
done | sort > "$W/d"
cmp -s "$W/d" "$W/expected" || { echo "Error: got $(wc -l < "$W/d")/$N records or content mismatch" >> "$W/d.log"; false; }
result d-consume $? "$N records match" "$W/d.log"

# Group subscribe; console consumer commits on close. Then check committed offsets via kafka-consumer-groups.
G=$T-group
timeout 90 $K/kafka-console-consumer.sh --bootstrap-server "$B" --topic "$T" --group "$G" --from-beginning \
  --max-messages $N --timeout-ms 20000 > "$W/e.out" 2>"$W/e" &&
  timeout 60 $K/kafka-consumer-groups.sh --bootstrap-server "$B" --describe --group "$G" >> "$W/e" 2>&1 &&
  [ "$(awk -v t="$T" '$2==t {s+=$4} END {print s+0}' "$W/e")" = $N ]
result e-group $? "committed" "$W/e"

# Throughput tool smoke test (separate topic, auto-created via CreateTopics first).
timeout 60 $K/kafka-topics.sh --bootstrap-server "$B" --create --topic "$T-perf" --partitions 3 --replication-factor 1 > "$W/f" 2>&1 &&
  timeout 120 $K/kafka-producer-perf-test.sh --topic "$T-perf" --num-records 10000 --record-size 100 --throughput -1 \
    --command-property bootstrap.servers="$B" acks=all >> "$W/f" 2>&1 &&
  grep -q '^10000 records sent' "$W/f"
result f-perf $? "10000 records" "$W/f"
