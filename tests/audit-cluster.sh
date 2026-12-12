#!/bin/bash
# Like failover.sh, kill the leader of partition 0, observe election, then rejoin.
# Use a different broker for the admin request so the audit event crosses the internal port.
set -u
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-audit.XXXXXX") || exit 1
DATA=$WORK/data
START_ARGS="--audit-topic --default-replication-factor 3"
TOPIC=__vayu_audit
trap 'nodes_kill_all; rm -rf "$WORK"' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; tail -n 30 "$WORK"/n*.log; exit 1; }

full_isr() {
  "$VAYU" topic describe "$TOPIC" -b "127.0.0.1:$(client_port "$1")" 2>/dev/null |
    grep -Eq 'Isr: [0-9]+,[0-9]+,[0-9]+$'
}

# The first change triggers lazy topic creation. Wait for all replicas before the kill.
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
for i in $(seq 100); do
  "$VAYU" topic create "warmup-$i" --replication-factor 3 -b "localhost:$(client_port 1)" >/dev/null 2>&1 &&
    full_isr 1 && break
  sleep 0.3
done
full_isr 1 || fail "$TOPIC-0 has fewer than three replicas in sync"
leader=$(leader_of "$TOPIC" 0) || fail "$TOPIC-0 has no leader"
for i in $NODES; do [ "$i" != "$leader" ] && writer=$i; done

change() {
  local addr="127.0.0.1:$(client_port "$1")" name=$2
  "$VAYU" topic create "$name" --replication-factor 2 -b "$addr" || fail "create $name on node $1"
  for _ in $(seq 30); do
    "$VAYU" consume "$TOPIC" --from-beginning --timeout-ms 500 -b "$addr" 2>/dev/null |
      grep -q "\"action\":\"create_topic\",\"resource\":\"$name\"" && return 0
    sleep 0.2
  done
  fail "$TOPIC-0 missing change for $name via node $1"
}

change "$writer" before-kill
node_kill "$leader"
for _ in $(seq 200); do
  next=$(leader_of "$TOPIC" 0) && [ "$next" != "$leader" ] && break
  sleep 0.2
done
[ -n "$next" ] && [ "$next" != "$leader" ] || fail "$TOPIC-0 did not fail over"
for i in $NODES; do [ "$i" != "$leader" ] && [ "$i" != "$next" ] && writer=$i; done
change "$writer" after-kill
node_start "$leader"
for _ in $(seq 200); do full_isr "$writer" && break; sleep 0.2; done
full_isr "$writer" || fail "$TOPIC-0 did not recover on node $leader"
change "$leader" after-restart
replicas_identical "$TOPIC" || fail "$TOPIC replicas differ"
echo "PASS: $TOPIC-0 moved from $leader to $next and all replicas match after restart"
