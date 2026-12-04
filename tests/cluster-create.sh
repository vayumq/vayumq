#!/bin/bash
# New topics reach a full ISR on a loaded cluster: start 3 nodes with CPU hogs running beside them,
# create TOPICS topics of 6 partitions (RF=3) at once while records are produced to every one of
# them, and require every partition's ISR to hold all 3 replicas within 30 s and to stay that way
# once idle. Regression test for (1) followers shrunk out of the ISR before their first fetch and
# (2) a follower outside the ISR never getting back in while its partition takes writes.
#   PORT_BASE=36092 DATA=/var/tmp/vayu-ops-create tests/cluster-create.sh
# Env: TOPICS (default 20), HOGS busy processes (default: number of CPUs).
set -u
source "$(dirname "$0")/lib-cluster.sh"
TOPICS=${TOPICS:-20}
HOGS=${HOGS:-$(nproc)}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-create.XXXXXX")
HOG_PIDS=() LOAD_PIDS=()
trap 'for h in "${HOG_PIDS[@]}" "${LOAD_PIDS[@]}"; do kill "$h" 2>/dev/null; done; nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
B=localhost:$(client_port 1)
not_full() { # partitions (of all test topics) whose ISR is not all 3 replicas
  for t in $(seq "$TOPICS"); do "$VAYU" topic describe "spread$t" -b "$B" 2>/dev/null; done |
    grep "Partition: " | grep -vcE "Isr: [0-9],[0-9],[0-9]"
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for _ in $(seq "$HOGS"); do (while :; do :; done) & HOG_PIDS+=($!); done
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 300 || fail "node $i did not start"; done
for _ in $(seq 300); do "$VAYU" topic create spread1 --partitions 6 --replication-factor 3 -b "$B" >/dev/null 2>&1 && break; sleep 0.2; done
CREATES=()
for t in $(seq 2 "$TOPICS"); do "$VAYU" topic create "spread$t" --partitions 6 --replication-factor 3 -b "$B" >/dev/null & CREATES+=($!); done
wait "${CREATES[@]}" || fail "topic create"
# Continuous writes to every partition (about 200 records/s per topic).
for t in $(seq "$TOPICS"); do
  "$VAYU" produce "spread$t" -b "$B" < <(while echo x; do sleep 0.005; done) >/dev/null 2>&1 & LOAD_PIDS+=($!)
done
echo "$TOPICS topics x 6 partitions created with $HOGS CPU hogs running, producing to all"
t0=$SECONDS
until [ "$(not_full)" = 0 ]; do
  [ $((SECONDS - t0)) -gt 30 ] && { for t in $(seq "$TOPICS"); do "$VAYU" topic describe "spread$t" -b "$B"; done | grep -vE "Isr: [0-9],[0-9],[0-9]"; fail "partitions without a full ISR after 30 s"; }
  sleep 0.5
done
echo "full ISR on all $((TOPICS * 6)) partitions after $((SECONDS - t0)) s"
for h in "${LOAD_PIDS[@]}"; do kill "$h" 2>/dev/null; done
sleep 12 # longer than the follower lag limit (10 s): idle followers must stay in
[ "$(not_full)" = 0 ] || fail "ISR shrank on idle partitions"
shrinks=$(grep -h "ISR change" "$WORK"/n*.log | grep -c "spread")
echo "PASS: every new partition reached and kept a full ISR under load ($shrinks ISR changes logged for the new topics)"
rm -rf "$WORK" "$DATA"
