#!/bin/bash
# Kafka Connect proof: runs Apache Kafka's own Connect worker (distributed mode, which keeps its
# state in compacted topics) against a VayuMQ broker, moves lines file -> topic -> file with the
# FileStream connectors, restarts the worker and checks it resumes from its stored offsets.
#   BOOTSTRAP=localhost:9092 docs/proof/connect.sh
set -eu
B=${BOOTSTRAP:-localhost:9092}
IMAGE=apache/kafka:4.3.1
REST=${REST_PORT:-9583}
W=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-connect.XXXXXX"); chmod 777 "$W"
NAME=vayumq-connect-$$
trap 'docker rm -f $NAME >/dev/null 2>&1; rm -rf "$W"' EXIT
RUN=$(date +%s)

cat > "$W/worker.properties" <<EOF
bootstrap.servers=$B
group.id=vayumq-connect-$RUN
listeners=http://localhost:$REST
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
config.storage.topic=connect-configs-$RUN
offset.storage.topic=connect-offsets-$RUN
status.storage.topic=connect-status-$RUN
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
offset.flush.interval.ms=1000
plugin.path=/opt/kafka/libs/connect-file-4.3.1.jar
EOF

worker() {
  docker run -d --rm --name $NAME --network host -u 0 -v "$W:/work" $IMAGE \
    /opt/kafka/bin/connect-distributed.sh /work/worker.properties >/dev/null
  for _ in $(seq 120); do curl -sf "localhost:$REST/connectors" >/dev/null && return; sleep 1; done
  echo "worker did not start"; docker logs $NAME | tail -20; exit 1
}
put() { # retried: the worker answers 409 while it is still joining its group
  for _ in $(seq 60); do
    curl -sf -X PUT -H 'Content-Type: application/json' "localhost:$REST/connectors/$1/config" -d "$2" >/dev/null && return
    sleep 1
  done
  echo "could not create connector $1"; docker logs $NAME | tail -20; exit 1
}
wait_lines() { for _ in $(seq 60); do [ "$(cat "$W/out.txt" 2>/dev/null | wc -l)" -ge "$1" ] && return; sleep 1; done; }

seq 1 500 | sed 's/^/line-/' > "$W/in.txt"
echo "1. start Connect worker ($IMAGE, distributed mode) against $B"
worker
put file-source "{\"connector.class\":\"FileStreamSource\",\"file\":\"/work/in.txt\",\"topic\":\"connect-demo-$RUN\"}"
put file-sink "{\"connector.class\":\"FileStreamSink\",\"file\":\"/work/out.txt\",\"topics\":\"connect-demo-$RUN\"}"
wait_lines 500
echo "2. file -> topic -> file: $(wc -l < "$W/out.txt") of 500 lines copied"

echo "3. Connect's internal topics (created by the worker) on VayuMQ:"
for t in configs offsets status; do
  cfg=$(docker run --rm --network host $IMAGE /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$B" \
    --describe --entity-type topics --entity-name "connect-$t-$RUN" 2>/dev/null | grep -o 'cleanup.policy=[a-z,]*' | head -1)
  echo "   connect-$t-$RUN  $cfg"
done

sleep 2 # let the offsets flush
echo "4. restart the worker; it must resume from offsets stored in the compacted topic"
docker rm -f $NAME >/dev/null; sleep 1
seq 501 600 | sed 's/^/line-/' >> "$W/in.txt"
worker
wait_lines 600
sleep 3
state=$(curl -s "localhost:$REST/connectors/file-source/status" | grep -o '"state":"[A-Z]*"' | head -1)
echo "   connectors restored after restart: $(curl -s localhost:$REST/connectors) source $state"
if seq 1 600 | sed 's/^/line-/' | diff -q - "$W/out.txt" >/dev/null; then
  echo "PASS: 600 lines out, identical to the 600 lines in, none duplicated after the restart"
else
  echo "FAIL: output differs ($(wc -l < "$W/out.txt") lines, $(sort "$W/out.txt" | uniq -d | wc -l) duplicates)"; exit 1
fi
