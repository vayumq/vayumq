#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
# The HTTP Proxy (vayu start --http-proxy): metadata, produce in every embedded format, consumer
# instances in real groups, Kafka clients reading what HTTP wrote (and the other way round), ACLs
# for HTTP users, and a 3-node cluster where partitions lead on other nodes.
set -euo pipefail
export TMPDIR=${TMPDIR:-/tmp}
WORK=$(mktemp -d "$TMPDIR/vayu-proxy.XXXXXX")
DATA=$WORK/cluster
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
[ -x "$VAYU" ] || { echo "Build the release broker first or set VAYU_BIN" >&2; exit 1; }
fail() { echo "FAIL: $*" >&2; exit 1; }
REG=$((PB + 102)) PROXY=$((PB + 103))
P=http://127.0.0.1:$PROXY
broker=localhost:$(client_port 1)
V2=application/vnd.kafka.v2+json
up() { # any HTTP answer (401 once users exist)
  for _ in {1..150}; do [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$P/")" != 000 ] && return; sleep .2; done
  fail "proxy did not start"
}
single() { # data dir, extra flags...
  local d=$1
  shift
  "$VAYU" start --listen "${LISTEN_PROTO:+$LISTEN_PROTO://}127.0.0.1:$(client_port 1)" --advertised-host localhost --data-dir "$WORK/$d" \
    --schema-registry "127.0.0.1:$REG" --http-proxy "127.0.0.1:$PROXY" "$@" >> "$WORK/n1.log" 2>&1 &
  PID[1]=$!
  up
}
# expect CODE METHOD PATH [BODY [CONTENT-TYPE]]: prints the response body
jqe() { local in; in=$(cat); jq -e "$1" <<<"$in" >/dev/null || fail "jq '$1' on: $in"; }
expect() {
  local want=$1 code out=$WORK/out.$BASHPID
  shift
  code=$(curl -sS -o "$out" -w '%{http_code}' -X "$1" ${AUTH:+-u "$AUTH"} -H "Content-Type: ${4:-$V2}" \
    -H "Accept: ${ACCEPT:-$V2}" ${3:+--data-binary "$3"} "$P$2")
  [ "$code" = "$want" ] || fail "$1 $2: HTTP $code, wanted $want: $(cat "$out")"
  cat "$out"
}

consume_all() { # group instance format want
  local got=0 n
  for _ in {1..40}; do
    n=$(ACCEPT=application/vnd.kafka.$3.v2+json expect 200 GET "/consumers/$1/instances/$2/records?timeout=500" | tee -a "$WORK/records-$1" | jq length)
    got=$((got + n))
    [ "$got" -ge "$4" ] && break
  done
  [ "$got" = "$4" ] || fail "$1/$2 read $got records, wanted $4"
}

[ -n "${CLUSTER_ONLY:-}" ] || {
single single
"$VAYU" topic create events --partitions 3 --replication-factor 1 -b "$broker" >/dev/null
[ "$(expect 200 GET /topics | jq -c 'map(select(. == "events"))')" = '["events"]' ]
expect 200 GET /topics/events | jqe '.name == "events" and (.partitions | length) == 3 and (.configs | type) == "object"'
expect 200 GET /topics/events/partitions/2 | jqe '.partition == 2 and .leader == 0 and .replicas[0].in_sync'
expect 404 GET /topics/nope | jqe '.error_code == 40401'
expect 404 GET /topics/events/partitions/7 | jqe '.error_code == 40402'
expect 200 GET /brokers | jqe '.brokers == [0]'

# Binary: keyed records land on Kafka's partition for the key; offsets are per partition.
CT=application/vnd.kafka.binary.v2+json
k=$(printf user-1 | base64)
r=$(expect 200 POST /topics/events "{\"records\":[{\"key\":\"$k\",\"value\":\"$(printf a | base64)\"},{\"key\":\"$k\",\"value\":\"$(printf b | base64)\",\"headers\":[{\"name\":\"h\",\"value\":\"$(printf x | base64)\"}]},{\"value\":\"$(printf c | base64)\",\"partition\":2}]}" $CT)
echo "$r" | jqe '.offsets[0].partition == .offsets[1].partition and .offsets[1].offset == .offsets[0].offset + 1 and .offsets[2].partition == 2' || fail "binary offsets: $r"
kp=$(echo "$r" | jq '.offsets[0].partition')
expect 200 GET /topics/events/partitions/2/offsets | jqe '.beginning_offset == 0 and .end_offset >= 1'
expect 422 POST /topics/events '{"records":[]}' $CT >/dev/null
expect 400 POST /topics/events '{"records":[{"value":"not base64!"}]}' $CT >/dev/null
expect 415 POST /topics/events '{"records":[{"value":"YQ=="}]}' text/plain >/dev/null
expect 404 POST /topics/events '{"records":[{"value":"YQ==","partition":9}]}' $CT >/dev/null
echo "PASS metadata and binary produce (key partition $kp)"

# JSON, then Avro, JSON Schema and Protobuf with schemas registered on the fly or by id.
"$VAYU" topic create typed --partitions 1 --replication-factor 1 -b "$broker" >/dev/null
expect 200 POST /topics/typed '{"records":[{"key":{"id":1},"value":{"n":[1,2],"s":"x"}}]}' application/vnd.kafka.json.v2+json >/dev/null
avro='{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":["null","string"],"default":null}]}'
"$VAYU" topic create orders --partitions 1 --replication-factor 1 -b "$broker" >/dev/null
CT=application/vnd.kafka.avro.v2+json
r=$(expect 200 POST /topics/orders "$(jq -nc --arg s "$avro" '{value_schema:$s,records:[{value:{id:1,note:{string:"tagged"}}},{value:{id:2,note:"plain"}},{value:{id:3}}]}')" $CT)
id=$(echo "$r" | jq '.value_schema_id')
[ "$id" -ge 1 ] || fail "no schema id: $r"
curl -fsS "http://127.0.0.1:$REG/subjects/orders-value/versions/latest" | jq -e ".id == $id" >/dev/null
expect 200 POST /topics/orders "{\"value_schema_id\":$id,\"records\":[{\"value\":{\"id\":4,\"note\":null}}]}" $CT >/dev/null
expect 422 POST /topics/orders "{\"value_schema_id\":$id,\"records\":[{\"value\":{\"id\":\"five\"}}]}" $CT | jqe '.error_code == 42205'
expect 422 POST /topics/orders '{"records":[{"value":{"id":6}}]}' $CT | jqe '.error_code == 42202'
js='{"type":"object","properties":{"sku":{"type":"string"}},"required":["sku"]}'
"$VAYU" topic create items --partitions 1 --replication-factor 1 -b "$broker" >/dev/null
expect 200 POST /topics/items "$(jq -nc --arg s "$js" '{value_schema:$s,records:[{value:{sku:"a-1"}}]}')" application/vnd.kafka.jsonschema.v2+json >/dev/null
expect 422 POST /topics/items "$(jq -nc --arg s "$js" '{value_schema:$s,records:[{value:{qty:1}}]}')" application/vnd.kafka.jsonschema.v2+json >/dev/null
proto='syntax = "proto3"; message Ship { string to = 1; int32 qty = 2; }'
"$VAYU" topic create ships --partitions 1 --replication-factor 1 -b "$broker" >/dev/null
expect 200 POST /topics/ships "$(jq -nc --arg s "$proto" '{value_schema:$s,records:[{value:{to:"Pune",qty:3}}]}')" application/vnd.kafka.protobuf.v2+json >/dev/null
echo "PASS json, avro (tagged and plain unions, defaults), jsonschema and protobuf produce; bad records rejected"

# Consumer instances: binary in a group, commit, a new instance resumes after the commit.
expect 200 POST /consumers/g1 '{"name":"c1","format":"binary","auto.offset.reset":"earliest","auto.commit.enable":"false"}' | jqe '.instance_id == "c1" and (.base_uri | endswith("/consumers/g1/instances/c1"))'
expect 409 POST /consumers/g1 '{"name":"c1","format":"binary"}' | jqe '.error_code == 40902'
expect 204 POST /consumers/g1/instances/c1/subscription '{"topics":["events"]}' >/dev/null
expect 200 GET /consumers/g1/instances/c1/subscription | jqe '.topics == ["events"]'
total=$(for p in 0 1 2; do expect 200 GET "/topics/events/partitions/$p/offsets" | jq .end_offset; done | paste -sd+ | bc)
consume_all g1 c1 binary "$total"
jq -se 'add | map(select(.headers)) | .[0].headers == [{"name":"h","value":"eA=="}]' "$WORK/records-g1" >/dev/null || fail "headers"
expect 200 GET /consumers/g1/instances/c1/assignments | jqe '.partitions | length == 3'
expect 204 POST /consumers/g1/instances/c1/offsets '' >/dev/null
expect 200 GET /consumers/g1/instances/c1/offsets '{"partitions":[{"topic":"events","partition":2}]}' | jqe '.offsets[0].offset >= 1'
expect 204 DELETE /consumers/g1/instances/c1 >/dev/null
expect 404 GET /consumers/g1/instances/c1/records >/dev/null
expect 200 POST /consumers/g1 '{"name":"c2","format":"binary"}' >/dev/null
expect 204 POST /consumers/g1/instances/c2/subscription '{"topics":["events"]}' >/dev/null
[ "$(ACCEPT=application/vnd.kafka.binary.v2+json expect 200 GET '/consumers/g1/instances/c2/records?timeout=1500' | jq length)" = 0 ] ||
  fail "c2 re-read committed records"
expect 204 DELETE /consumers/g1/instances/c2 >/dev/null
echo "PASS group consumer: $total records with headers, explicit commit, a new instance resumes after it"

# Two instances share a group: the coordinator splits the partitions between them.
for c in a b; do
  expect 200 POST /consumers/g2 "{\"name\":\"$c\",\"format\":\"binary\"}" >/dev/null
  expect 204 POST /consumers/g2/instances/$c/subscription '{"topics":["events"]}' >/dev/null
done
for _ in {1..100}; do
  na=$(expect 200 GET /consumers/g2/instances/a/assignments | jq '.partitions | length')
  nb=$(expect 200 GET /consumers/g2/instances/b/assignments | jq '.partitions | length')
  [ $((na + nb)) = 3 ] && [ "$na" -ge 1 ] && [ "$nb" -ge 1 ] && break
  sleep .2
done
[ $((na + nb)) = 3 ] && [ "$na" -ge 1 ] && [ "$nb" -ge 1 ] || fail "g2 split $na/$nb"
echo "PASS two instances split the partitions $na/$nb"

# Typed consumers: Avro (plain unions out), JSON Schema, Protobuf, manual assignment and seeks.
expect 200 POST /consumers/g3 '{"name":"av","format":"avro"}' >/dev/null
expect 204 POST /consumers/g3/instances/av/assignments '{"partitions":[{"topic":"orders","partition":0}]}' >/dev/null
expect 409 POST /consumers/g3/instances/av/subscription '{"topics":["orders"]}' >/dev/null
consume_all g3 av avro 4
jq -se 'add | map(.value) == [{"id":1,"note":"tagged"},{"id":2,"note":"plain"},{"id":3,"note":null},{"id":4,"note":null}]' "$WORK/records-g3" >/dev/null ||
  fail "avro values: $(cat "$WORK/records-g3")"
ACCEPT=application/vnd.kafka.json.v2+json expect 406 GET /consumers/g3/instances/av/records >/dev/null
expect 204 POST /consumers/g3/instances/av/positions '{"offsets":[{"topic":"orders","partition":0,"offset":3}]}' >/dev/null
[ "$(ACCEPT=application/vnd.kafka.avro.v2+json expect 200 GET '/consumers/g3/instances/av/records?timeout=2000' | jq -c 'map(.value.id)')" = '[4]' ]
expect 204 POST /consumers/g3/instances/av/positions/beginning '{"partitions":[{"topic":"orders","partition":0}]}' >/dev/null
[ "$(ACCEPT=application/vnd.kafka.avro.v2+json expect 200 GET '/consumers/g3/instances/av/records?timeout=2000' | jq -c 'map(.value.id)')" = '[1,2,3,4]' ]
expect 204 POST /consumers/g3/instances/av/positions/end '{"partitions":[{"topic":"orders","partition":0}]}' >/dev/null
[ "$(ACCEPT=application/vnd.kafka.avro.v2+json expect 200 GET '/consumers/g3/instances/av/records?timeout=500' | jq length)" = 0 ]
expect 409 POST /consumers/g3/instances/av/positions '{"offsets":[{"topic":"events","partition":0,"offset":0}]}' >/dev/null
for t in items:jsonschema:'.sku == "a-1"' ships:protobuf:'.to == "Pune" and .qty == 3' typed:json:'.n == [1,2]'; do
  IFS=: read -r topic fmt check <<<"$t"
  expect 200 POST /consumers/g4 "{\"name\":\"$topic\",\"format\":\"$fmt\"}" >/dev/null
  expect 204 POST /consumers/g4/instances/$topic/assignments "{\"partitions\":[{\"topic\":\"$topic\",\"partition\":0}]}" >/dev/null
  ACCEPT=application/vnd.kafka.$fmt.v2+json expect 200 GET "/consumers/g4/instances/$topic/records?timeout=3000" |
    jq -e ".[0].value | $check" >/dev/null || fail "$fmt consumer"
done
echo "PASS avro, jsonschema, protobuf and json consumers; manual assignment; seek to offset, beginning and end"

# Kafka clients read what HTTP wrote, and HTTP reads what Kafka clients wrote (Confluent serdes).
py "$PY_IMAGE" sh -ec "python -c 'from confluent_kafka.schema_registry.avro import AvroSerializer' 2>/dev/null ||
  pip install -q --root-user-action=ignore --target /deps 'confluent-kafka[avro,json,protobuf,schemaregistry]==$CONFLUENT_KAFKA'"
py "$PY_IMAGE" python /t/http-proxy.py "http://127.0.0.1:$REG" "$broker" "$avro" 2> >(grep -v "Connect to ipv6" >&2)
expect 204 POST /consumers/g3/instances/av/positions '{"offsets":[{"topic":"orders","partition":0,"offset":4}]}' >/dev/null
[ "$(ACCEPT=application/vnd.kafka.avro.v2+json expect 200 GET '/consumers/g3/instances/av/records?timeout=3000' | jq -c 'map(.value)')" = '[{"id":100,"note":"from confluent-kafka"}]' ] ||
  fail "HTTP read of a confluent-kafka Avro record"
echo "PASS confluent-kafka AvroDeserializer reads HTTP records; the HTTP consumer reads AvroSerializer records"
node_kill 1 || true

# Logins and ACLs: the HTTP user is the Kafka principal.
for u in admin alice; do VAYU_USER_PASSWORD=$u-pw "$VAYU" user add "$u" --data-dir "$WORK/auth" >/dev/null; done
LISTEN_PROTO=SASL_PLAINTEXT single auth --authorizer --super-users User:admin
admin() { VAYU_PASSWORD=admin-pw "$VAYU" "$@" -b "$broker" --sasl-mechanism SCRAM-SHA-512 --username admin >/dev/null; }
admin topic create secret --partitions 1 --replication-factor 1
admin topic create shared --partitions 1 --replication-factor 1
admin acl add --allow-principal User:alice --operation Write --operation Describe --topic shared
expect 401 GET /topics >/dev/null
AUTH=alice:wrong expect 401 GET /topics >/dev/null
AUTH=admin:admin-pw expect 200 POST /topics/secret '{"records":[{"value":"YQ=="}]}' application/vnd.kafka.binary.v2+json >/dev/null
[ "$(AUTH=alice:alice-pw expect 200 GET /topics | jq -c .)" = '["shared"]' ] || fail "alice's topics"
AUTH=alice:alice-pw expect 404 POST /topics/secret '{"records":[{"value":"YQ=="}]}' application/vnd.kafka.binary.v2+json >/dev/null
AUTH=alice:alice-pw expect 200 POST /topics/shared '{"records":[{"value":"YQ=="}]}' application/vnd.kafka.binary.v2+json >/dev/null
AUTH=alice:alice-pw expect 200 POST /consumers/ga '{"name":"c","format":"binary"}' >/dev/null
AUTH=admin:admin-pw expect 404 GET /consumers/ga/instances/c/assignments >/dev/null
AUTH=alice:alice-pw expect 204 POST /consumers/ga/instances/c/assignments '{"partitions":[{"topic":"shared","partition":0}]}' >/dev/null
AUTH=alice:alice-pw expect 403 GET '/consumers/ga/instances/c/records?timeout=500' >/dev/null
echo "PASS HTTP Basic login; users see, write and read only what their ACLs allow; instances belong to their user"
node_kill 1 || true
}

# A 3-node cluster: the proxy on node 1 produces to and fetches from leaders on nodes 2 and 3.
START_ARGS="--http-proxy 127.0.0.1:$PROXY" node_start 1
for i in 2 3; do node_start "$i"; done
up
for _ in {1..100}; do "$VAYU" topic create spread --partitions 6 --replication-factor 3 -b "$broker" > "$WORK/create" 2>&1 && break; sleep .3; done
grep -q Created "$WORK/create" || fail "create spread: $(cat "$WORK/create")"
leaders=$(for p in 0 1 2 3 4 5; do leader_of spread $p; done | sort -u | paste -sd,)
recs=$(for i in $(seq 1 300); do printf '{"key":"%s","value":"%s"},' "$(printf k$i | base64)" "$(printf v$i | base64)"; done)
for _ in 1 2; do
  r=$(expect 200 POST /topics/spread "{\"records\":[${recs%,}]}" application/vnd.kafka.binary.v2+json)
  echo "$r" | jqe '[.offsets[] | select(.error)] | length == 0' || fail "cluster produce: $r"
done
expect 200 POST /consumers/gc '{"name":"c","format":"binary"}' >/dev/null
expect 204 POST /consumers/gc/instances/c/subscription '{"topics":["spread"]}' >/dev/null
consume_all gc c binary 600
[ "$(jq -s 'add | map(.value) | unique | length' "$WORK/records-gc")" = 300 ] || fail "cluster values"
[ "$(jq -s 'add | map("\(.partition):\(.offset)") | unique | length' "$WORK/records-gc")" = 600 ] || fail "cluster duplicates"
echo "PASS cluster: 600 records through node 1 to leaders $leaders, each read once"
touch "$WORK/pass"
