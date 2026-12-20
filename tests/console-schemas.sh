#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
# The console's Schemas API (/api/registry/..., the built-in registry in process) and the message
# browser decoding Schema Registry records: register with a compatibility check, change the
# level, soft and permanent deletes, Avro and Protobuf records shown as JSON with their schema,
# masking rules applied to decoded values, and a read-only console refusing changes.
set -euo pipefail
export TMPDIR=${TMPDIR:-/tmp}
WORK=$(mktemp -d "$TMPDIR/vayu-console-schemas.XXXXXX")
DATA=$WORK
PORT_BASE=${PORT_BASE:-$((20000 + RANDOM % 9000))}
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
cleanup() {
  set +e
  nodes_kill_all
  if [ -f "$WORK/pass" ]; then rm -rf "$WORK"; else echo "Logs in $WORK" >&2; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*" >&2; exit 1; }
broker=localhost:$(client_port 1)
C=http://127.0.0.1:$((PB + 104))
P=http://127.0.0.1:$((PB + 103))
start() { # data dir, extra flags
  local d=$1
  shift
  "$VAYU" start --listen "127.0.0.1:$(client_port 1)" --advertised-host localhost --data-dir "$WORK/$d" \
    --schema-registry "127.0.0.1:$((PB + 102))" --http-proxy "127.0.0.1:$((PB + 103))" --console "127.0.0.1:$((PB + 104))" \
    --console-config "$WORK/console.toml" "$@" >> "$WORK/n1.log" 2>&1 &
  PID[1]=$!
  for _ in {1..150}; do curl -fs --max-time 2 "$C/api/session" >/dev/null && return; sleep .2; done
  fail "console did not start"
}
jqe() { local in; in=$(cat); jq -e "$1" <<<"$in" >/dev/null || fail "jq '$1' on: $in"; }
# expect CODE METHOD PATH [BODY]
expect() {
  local want=$1 code out=$WORK/out.$BASHPID
  shift
  code=$(curl -sS -o "$out" -w '%{http_code}' -X "$1" -H 'Content-Type: application/json' ${3:+--data-binary "$3"} "$C$2")
  [ "$code" = "$want" ] || fail "$1 $2: HTTP $code, wanted $want: $(cat "$out")"
  cat "$out"
}
schema() { jq -nc --arg s "$1" --arg t "${2:-AVRO}" '{schema:$s,schemaType:$t}'; }

start rw --console-allow-writes
v1='{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}'
v2='{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":"string","default":""}]}'
bad='{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}'
id1=$(expect 200 POST /api/registry/subjects/orders-value/versions "$(schema "$v1")" | jq .id)
expect 200 POST '/api/registry/compatibility/subjects/orders-value/versions?verbose=true' "$(schema "$bad")" |
  jqe '.is_compatible == false and (.messages | length) > 0'
expect 409 POST /api/registry/subjects/orders-value/versions "$(schema "$bad")" >/dev/null
expect 200 POST '/api/registry/compatibility/subjects/orders-value/versions?verbose=true' "$(schema "$v2")" | jqe '.is_compatible'
id2=$(expect 200 POST /api/registry/subjects/orders-value/versions "$(schema "$v2")" | jq .id)
expect 200 GET /api/registry/subjects | jqe '. == ["orders-value"]'
expect 200 GET /api/registry/subjects/orders-value/versions | jqe '. == [1,2]'
expect 200 PUT /api/registry/config/orders-value '{"compatibility":"FULL"}' >/dev/null
expect 200 GET '/api/registry/config/orders-value?defaultToGlobal=true' | jqe '.compatibilityLevel == "FULL"'
curl -fsS "http://127.0.0.1:$((PB + 102))/config/orders-value" | jqe '.compatibilityLevel == "FULL"'
expect 200 POST /api/registry/subjects/scratch/versions "$(schema '"string"')" >/dev/null
expect 404 DELETE '/api/registry/subjects/scratch?permanent=true' >/dev/null
expect 200 DELETE /api/registry/subjects/scratch >/dev/null
expect 200 GET '/api/registry/subjects?deleted=true' | jqe 'index("scratch") != null'
expect 200 DELETE '/api/registry/subjects/scratch?permanent=true' >/dev/null
expect 200 GET '/api/registry/subjects?deleted=true' | jqe 'index("scratch") == null'
echo "PASS console registers after a compatibility check ($id1, $id2), sets FULL, soft then permanently deletes"

# Records written in the wire format are shown decoded, with the schema that decoded them.
"$VAYU" topic create orders --partitions 1 --replication-factor 1 -b "$broker" >/dev/null
curl -fsS -H 'Content-Type: application/vnd.kafka.avro.v2+json' \
  -d "{\"value_schema_id\":$id2,\"records\":[{\"value\":{\"id\":7,\"note\":\"card 4111-1111\"}}]}" "$P/topics/orders" >/dev/null
proto='syntax = "proto3"; message Outer { message Inner { string city = 1; } Inner at = 1; int64 n = 2; }'
"$VAYU" topic create ships --partitions 1 --replication-factor 1 -b "$broker" >/dev/null
curl -fsS -H 'Content-Type: application/vnd.kafka.protobuf.v2+json' \
  -d "$(jq -nc --arg s "$proto" '{value_schema:$s,records:[{value:{at:{city:"Pune"},n:3}}]}')" "$P/topics/ships" >/dev/null
# Schema id 999 does not exist.
curl -fsS -H 'Content-Type: application/vnd.kafka.binary.v2+json' -d '{"records":[{"value":"AAAAA+dnYXJiYWdl"}]}' "$P/topics/orders" >/dev/null
r=$(expect 200 GET '/api/topics/orders/messages?from=earliest')
echo "$r" | jqe '.records[0].value.decoded.schema.subject == "orders-value" and .records[0].value.decoded.schema.version == 2'
echo "$r" | jqe '(.records[0].value.decoded.text | fromjson) == {"id":7,"note":"card 4111-1111"}'
echo "$r" | jqe '.records[0].value.wire == null and (.records[1].value.decode_error | length) > 0'
expect 200 GET '/api/topics/ships/messages?from=earliest' | jqe '(.records[0].value.decoded.text | fromjson) == {"at":{"city":"Pune"},"n":"3"}'
echo "PASS message browser decodes Avro and Protobuf records and explains what it can't decode"

# Masking rules apply to the decoded JSON as they do to plain values.
expect 200 POST /api/settings/masks '{"masks":[{"topic":"orders","pattern":"[0-9]{4}-[0-9]{4}"}]}' >/dev/null
expect 200 GET '/api/topics/orders/messages?from=earliest' | jqe '.records[0] | tostring | test("4111") | not'
expect 200 POST /api/settings/masks '{"masks":[{"topic":"orders","field":"note"}]}' >/dev/null
expect 200 GET '/api/topics/orders/messages?from=earliest' |
  jqe '(.records[0].value.decoded.text | fromjson | .id == 7 and .note != "card 4111-1111") and (.records[0] | tostring | test("4111") | not)'
echo "PASS masking rules hide data in schema-encoded records too"
node_kill 1 || true

# A read-only console shows schemas, runs compatibility checks, and refuses changes.
start rw
expect 200 GET /api/registry/subjects | jqe '. == ["orders-value","ships-value"]'
expect 200 POST '/api/registry/compatibility/subjects/orders-value/versions?verbose=true' "$(schema "$bad")" | jqe '.is_compatible == false'
expect 403 POST /api/registry/subjects/orders-value/versions "$(schema "$v2")" >/dev/null
expect 403 DELETE /api/registry/subjects/orders-value >/dev/null
echo "PASS read-only console: reads and compatibility checks only"
touch "$WORK/pass"
