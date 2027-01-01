#!/bin/bash
# A/B latency check of two broker builds on the same machine: for each binary, a fresh 3-node
# cluster (RF 3, acks=all), one topic of PARTITIONS partitions, a fixed RATE
# (records/s, 1 KiB) for DURATION seconds after WARMUP, from an idempotent librdkafka producer
# (tests/ab_latency.py). Prints delivery latency per binary; run it twice with the order swapped.
#   tests/ab-latency.sh OLD_VAYU NEW_VAYU     env: PARTITIONS 100, RATE 20000, DURATION 60, WARMUP 10
set -u
PORT_BASE=${PORT_BASE:-16092}
source "$(dirname "$0")/lib-cluster.sh"
PARTITIONS=${PARTITIONS:-100} RATE=${RATE:-20000} DURATION=${DURATION:-60} WARMUP=${WARMUP:-10}
trap nodes_kill_all EXIT
WORK=$(mktemp -d "${TMPDIR:-/var/tmp}/vayu-ab.XXXXXX") py_setup || exit 1
for bin in "$@"; do
  VAYU=$bin
  WORK=$(mktemp -d "${TMPDIR:-/var/tmp}/vayu-ab.XXXXXX") DATA=$WORK/data
  mkdir -p "$DATA"
  for i in $NODES; do node_start "$i"; done
  for i in $NODES; do wait_port "localhost:$(client_port "$i")" 150 || { echo "node $i did not start"; exit 1; }; done
  sleep 5
  "$VAYU" topic create ab -b "$BOOTSTRAP" -p "$PARTITIONS" --replication-factor 3 > /dev/null || exit 1
  echo "== $("$VAYU" --version) ($bin): $PARTITIONS partitions"
  WORK=$WORK py "$PY_IMAGE" python /t/ab_latency.py "$BOOTSTRAP" ab "$RATE" "$DURATION" "$WARMUP" 2>&1 | grep -v "^%" | tail -2
  nodes_kill_all
  rm -rf "$WORK"
done
