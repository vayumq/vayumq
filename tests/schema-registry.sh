#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
# Like schedule-cluster.sh, use a prebuilt binary and kill only brokers we started.
set -euo pipefail
export TMPDIR=${TMPDIR:-/home/bhaskar/broker/work/briefs}
WORK=$(mktemp -d "$TMPDIR/vayu-registry.XXXXXX")
DATA=$WORK/cluster
PORT_BASE=${PORT_BASE:-$((32000 + RANDOM % 27000))}
((PORT_BASE >= 30000 && PORT_BASE < 65230))
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
cleanup() {
  set +e
  nodes_kill_all
  if [ -f "$WORK/pass" ]; then
    rm -rf "$WORK"
  else
    echo "Logs in $WORK" >&2
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
[ -x "$VAYU" ] || { echo "Build the release broker first or set VAYU_BIN" >&2; exit 1; }
for i in $NODES; do
  for port in "$(client_port "$i")" "$(internal_port "$i")" "$((PB + i*100 + 2))"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then echo "Port $port busy" >&2; exit 1; fi
  done
done
py "$PY_IMAGE" sh -ec "python -c 'from confluent_kafka.schema_registry.avro import AvroSerializer; from confluent_kafka.schema_registry.protobuf import ProtobufSerializer; from confluent_kafka.schema_registry.json_schema import JSONSerializer, JSONDeserializer' 2>/dev/null ||
  pip install -q --root-user-action=ignore --target /deps 'confluent-kafka[avro,json,protobuf,schemaregistry]==$CONFLUENT_KAFKA'"
py "$PY_IMAGE" python -c '
import importlib.metadata as metadata, sys
package = metadata.metadata("confluent-kafka")
assert package["Version"] == sys.argv[1] and "json" in package.get_all("Provides-Extra", [])
' "$CONFLUENT_KAFKA"
registry() { echo "http://127.0.0.1:$((PB + 100*$1 + 2))"; }
ready() {
  for _ in {1..100}; do
    if curl -fs --max-time 2 "$(registry "$1")/" >/dev/null; then return; fi
    sleep .2
  done
  echo "Registry $1 unavailable" >&2
  return 1
}
single() {
  "$VAYU" start --listen "127.0.0.1:$(client_port 1)" --advertised-host localhost --data-dir "$WORK/$1" \
    --schema-registry "127.0.0.1:$((PB + 102))" >> "$WORK/n1.log" 2>&1 &
  PID[1]=$!
  ready 1
}
url=$(registry 1)
broker=localhost:$(client_port 1)
run_py() { py "$PY_IMAGE" python /t/schema-registry.py "$@"; }
single single
p=$url/subjects/x/versions
register() { curl -fsS -H 'Content-Type: application/vnd.schemaregistry.v1+json' -d "$1" "$p"; }
[ "$(register '{"schema":"\"int\""}')" = '{"id":1}' ]
[ "$(register '{"schema":"\"long\""}')" = '{"id":2}' ]
[ "$(curl -sS -o "$WORK/error" -w '%{http_code}' -d '{"schema":"\"string\""}' "$p")" = 409 ]
grep -q '"error_code":409' "$WORK/error"
curl -fsS -X PUT -d '{"compatibility":"FULL"}' "$url/config/x" >/dev/null
curl -fsS -X PUT -d '{"mode":"READONLY"}' "$url/mode/locked" >/dev/null
curl -fsS -X DELETE "$p/1" >/dev/null
echo 'PASS register, evolve, reject and soft delete'
"$VAYU" topic create events --partitions 1 --replication-factor 1 -b "$broker"
run_py roundtrip "$url" "$broker"
"$VAYU" topic create orders --partitions 1 --replication-factor 1 -b "$broker"
run_py protobuf "$url" "$broker"
"$VAYU" topic create shipments --partitions 1 --replication-factor 1 -b "$broker"
run_py json "$url" "$broker"
node_kill 1 || true
single single
[ "$(curl -fsS "$p")" = '[2]' ]
[ "$(curl -fsS "$p?deleted=true")" = '[1,2]' ]
[ "$(curl -fsS "$url/config/x")" = '{"compatibilityLevel":"FULL"}' ]
[ "$(curl -fsS "$url/mode/locked")" = '{"mode":"READONLY"}' ]
[ "$(curl -fsS "$url/schemas/ids/2/schema")" = '"long"' ]
curl -fsS "$url/subjects/events-value/versions/latest" | grep -q '"id":3'
curl -fsS "$url/subjects/orders-value/versions/1?format=serialized" | grep -q '"schemaType":"PROTOBUF"'
[ "$(curl -fsS "$url/subjects/shipments-value/versions")" = '[1,2]' ]
echo 'PASS restart retained subjects, IDs, versions, deletion, config and mode'
node_kill 1 || true
single migrated
run_py copy "$url" "$broker"
node_kill 1 || true

start_registry() {
  START_ARGS="--default-replication-factor 3 --auto-leader-rebalance-enable false --schema-registry 127.0.0.1:$((PB + 100*$1 + 2))"
  node_start "$1"
}
for i in $NODES; do start_registry "$i"; done
for i in $NODES; do ready "$i"; done
victim=$(leader_of _schemas 0)
writers=()
for i in $NODES; do
  if [ "$i" != "$victim" ]; then writers+=("$(registry "$i")"); fi
done
run_py write "${writers[@]}" &
writer=$!
for _ in {1..600}; do
  [ ! -f "$WORK/mid" ] || break
  sleep .1
done
[ -f "$WORK/mid" ]
echo "Killing _schemas leader $victim during writes"
node_kill "$victim" || true
wait "$writer"
start_registry "$victim"
ready "$victim"
run_py verify "$(registry 1)" "$(registry 2)" "$(registry 3)"
touch "$WORK/pass"
