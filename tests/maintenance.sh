#!/bin/bash
# Continuous acks=all traffic on an RF 3 topic across a maintenance restart.
set -eu -o pipefail
source "$(dirname "$0")/lib-cluster.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayu-maintenance.XXXXXX")
DATA=$WORK/data
echo "Maintenance logs in $WORK"
cleanup() {
  set +e
  touch "$WORK/stop"
  for job in "${producer:-}" "${consumer:-}"; do [ -z "$job" ] || kill "$job" 2>/dev/null || true; done
  nodes_kill_all
}
trap cleanup EXIT
trap 'exit 130' INT TERM
ops_build
boot=localhost:$(client_port 1)
START_ARGS="--leader-imbalance-check-interval-seconds 1 --leader-imbalance-per-broker-percentage 0 --auto-repair-after-secs 1"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do ops_wait ops_ready "$boot" "$i"; done
ops_wait ops_finalized
cluster() { "$VAYU" cluster -b "$boot" "$@"; }
topic() { "$VAYU" topic -b "$boot" "$@"; }
topic create patch --partitions 6 --replication-factor 3
preferred() {
  topic describe patch | awk -F'\t' '/Partition: / {
    split(substr($5,11),r,","); if (substr($4,9)!=r[1]) bad++; n++
  } END {exit !(n==6 && !bad)}'
}
drained() {
  cluster status | grep '^2 .*maintenance=on' &&
  topic describe patch | awk -F'\t' '/Partition: / {
    if ($4=="Leader: 2" || $4=="Leader: -1" || split($6,a,",")!=3 || split($5,b,",")!=3) bad++; n++
  } END {exit !(n==6 && !bad)}'
}
ops_wait preferred
# Successful exit acknowledges every line, including batches retried during transfer.
(
  n=0
  while [ ! -e "$WORK/stop" ]; do
    seq "$((n+1))" "$((n+100))"
    n=$((n+100))
    sleep 0.05
  done
) | tee "$WORK/sent" | "$VAYU" produce patch --acks all -b "$boot" >"$WORK/producer.log" 2>&1 &
producer=$!
"$VAYU" consume patch --from-beginning --timeout-ms 20000 -b "$boot" >"$WORK/read" 2>"$WORK/consumer.log" &
consumer=$!
ops_wait test -s "$WORK/read"
cluster maintenance on 2 --timeout 60 | tee "$WORK/on"
grep -q 'safe to stop' "$WORK/on"
ops_wait drained
if cluster maintenance on 3; then echo "Concurrent maintenance accepted"; exit 1; fi
topic create during --partitions 6 --replication-factor 2
topic describe during | awk -F'\t' '/Partition: / {n++; if ($5 ~ /2/ || split($5,a,",")!=2) bad++} END {exit !(n==6 && !bad)}'
node_kill 2 || true
fenced() { cluster status | grep '^2 .*not serving.*maintenance=on'; }
ops_wait fenced
node_start 2
ops_wait drained
"$VAYU" cluster status -b "localhost:$(client_port 2)" | grep '^2 .*maintenance=on'
sleep 2 # allow the rebalancer to run with node 2 back in the ISR
drained
cluster maintenance off 2
ops_wait preferred
ops_wait ops_ready "$boot" 2
kill -0 "$consumer" "$producer"
touch "$WORK/stop"
wait "$producer"
producer=
wait "$consumer"
consumer=
sort -n "$WORK/read" > "$WORK/actual"
cmp "$WORK/sent" "$WORK/actual"
echo "PASS: maintenance survived fencing, no new placements, preferred leaders restored, every ack consumed"
