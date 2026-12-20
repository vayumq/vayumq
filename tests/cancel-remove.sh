#!/bin/bash
# Cancel a running drain, then interrupt one and clean up from a different broker.
set -eu -o pipefail
source "$(dirname "$0")/lib-cluster.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayu-cancel.XXXXXX")
DATA=$WORK/data
echo "Cancel-remove logs in $WORK"
cleanup() {
  set +e
  [ -z "${job:-}" ] || kill "$job" 2>/dev/null || true
  nodes_kill_all
}
trap cleanup EXIT
trap 'exit 130' INT TERM
ops_build
boot=localhost:$(client_port 1)
other=localhost:$(client_port 3)
for i in $NODES; do node_start "$i"; done
for i in $NODES; do ops_wait ops_ready "$boot" "$i"; done
ops_wait ops_finalized
"$VAYU" topic create slow --partitions 3 --replication-factor 3 -b "$boot"
# Many more than one 64 KiB fetch on every partition.
seq -w 1 300000 > "$WORK/acked"
for p in 0 1 2; do
  "$VAYU" produce slow -p "$p" --acks all -b "$boot" < "$WORK/acked"
done
NODES="1 2 3 4"
node_start 4
wait_port "localhost:$(client_port 4)" 100
"$VAYU" cluster add-node 4 "127.0.0.1:$(internal_port 4)" -b "$boot"
ops_wait ops_ready "$boot" 4
ops_wait ops_ready "$other" 4
status() { "$VAYU" cluster status -b "$other" > "$WORK/status"; }
moving() {
  status && grep -q '^2 .*drain=1024 B/s' "$WORK/status" &&
    grep -q '^reassigning slow-.*removing 2' "$WORK/status"
}
cancelled() {
  status && grep -q '^2 .*voter .*localhost:.*drain=-' "$WORK/status" &&
    ! grep -q '^reassigning ' "$WORK/status"
}
for mode in live interrupt; do
  "$VAYU" cluster remove-node 2 --throttle 1024 --timeout-secs 60 -b "$boot" > "$WORK/$mode" 2>&1 &
  job=$!
  ops_wait moving
  if [ "$mode" = interrupt ]; then
    kill -INT "$job"
    if wait "$job"; then exit 1; fi
    job=
    grep -q 'cancel-remove 2' "$WORK/$mode"
  fi
  "$VAYU" cluster cancel-remove 2 -b "$other" | tee "$WORK/cancel"
  grep -q 'already moved stay moved' "$WORK/cancel"
  if [ -n "$job" ]; then
    if wait "$job"; then echo 'remove-node completed after cancellation'; exit 1; fi
    job=
    grep -q 'cancelled or superseded' "$WORK/$mode"
  fi
  ops_wait cancelled
done
for p in 0 1 2; do
  "$VAYU" consume slow -p "$p" --from-beginning --timeout-ms 10000 --max-messages 300000 -b "$boot" > "$WORK/read"
  cmp "$WORK/acked" "$WORK/read"
done
echo "PASS: drain cancelled, throttle removed, node remains a voter and broker, every ack read back"
