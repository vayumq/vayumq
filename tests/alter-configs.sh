#!/bin/bash
# AlterConfigs (API 33, the old non-incremental form that librdkafka, Redpanda Console and older
# tools still send) on a 3-node cluster, through confluent-kafka (librdkafka):
#   topic: the listed config is set and every unlisted override goes back to its default, on every
#   node; validate_only and an invalid value change nothing; broker: the replication throttle is set
#   and reset; group: share-group configs are replaced.
#   PORT_BASE=38092 DATA=/var/tmp/vayu-alter tests/alter-configs.sh
set -u
source "$(dirname "$0")/lib-cluster.sh"
PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-alter.XXXXXX")
trap 'nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
nodes=$(for i in $NODES; do printf 'localhost:%s,' "$(client_port "$i")"; done)
timeout 300 docker run --rm --network host -v "$ROOT/tests/alter-configs:/t:ro" \
  -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps "$PY_IMAGE" sh -c \
  "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA; \
   exec python /t/check.py $BOOTSTRAP ${nodes%,} alter-$(date +%s) alter-group-$$" || fail "check.py"
echo "PASS: AlterConfigs on 3 nodes (topic, broker, group)"
