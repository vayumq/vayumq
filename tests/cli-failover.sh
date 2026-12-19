#!/bin/bash
# `vayu produce` and `vayu consume` across leader kills: both retry the leader change, the
# producer is idempotent (no record twice), and the consumer reads every record exactly once.
set -u
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-cli.XXXXXX") || exit 1
DATA=$WORK/data
N=${N:-6000} ROUNDS=${ROUNDS:-3}
TOPIC=cli-$$
trap 'nodes_kill_all; [ -n "${PRODUCER:-}" ] && kill "$PRODUCER" 2>/dev/null; [ -n "${CONSUMER:-}" ] && kill "$CONSUMER" 2>/dev/null; rm -rf "$WORK"' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "--- produce"; tail -n 5 "$WORK/produce.err"; echo "--- consume"; tail -n 5 "$WORK/consume.err"; exit 1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
BOOT=localhost:$(client_port 1)
for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 -b "$BOOT" > /dev/null 2>&1 && break
  sleep 0.3
done
for p in 0 1 2; do leader_of "$TOPIC" "$p" > /dev/null || fail "$TOPIC-$p has no leader"; done

# A consumer that started before any kill must end with every record once.
"$VAYU" consume "$TOPIC" --from-beginning --max-messages "$N" -b "$BOOT" > "$WORK/consumed" 2> "$WORK/consume.err" &
CONSUMER=$!
# Lines arrive in bursts, so the producer is mid-stream at every kill.
for i in $(seq "$N"); do echo "$i"; [ $((i % 50)) = 0 ] && sleep 0.1; done |
  "$VAYU" produce "$TOPIC" -b "$BOOT" 2> "$WORK/produce.err" &
PRODUCER=$!

for r in $(seq "$ROUNDS"); do
  sleep 2
  p=$((r % 3))
  victim=$(leader_of "$TOPIC" "$p") || fail "round $r: no leader of $TOPIC-$p"
  echo "round $r/$ROUNDS: kill -9 node $victim (leader of $TOPIC-$p)"
  node_kill "$victim"
  t0=$SECONDS
  until l=$(leader_of "$TOPIC" "$p") && [ "$l" != "$victim" ]; do
    [ $((SECONDS - t0)) -gt 60 ] && fail "round $r: no new leader of $TOPIC-$p"
    sleep 0.2
  done
  echo "            $TOPIC-$p moved to node $l after $((SECONDS - t0)) s"
  sleep 1
  node_start "$victim"
  wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
done

wait "$PRODUCER" || fail "vayu produce failed"
PRODUCER=
t0=$SECONDS
while kill -0 "$CONSUMER" 2>/dev/null; do
  [ $((SECONDS - t0)) -gt 60 ] && fail "vayu consume read $(wc -l < "$WORK/consumed")/$N records in 60 s"
  sleep 0.5
done
wait "$CONSUMER" || fail "vayu consume failed"
CONSUMER=

check() { # file what
  local total distinct
  total=$(wc -l < "$1") distinct=$(sort -u "$1" | wc -l)
  [ "$distinct" = "$N" ] || fail "$2: $distinct distinct of $N"
  [ "$total" = "$N" ] || fail "$2: $total records for $N distinct (duplicates)"
}
check "$WORK/consumed" "consumer during the kills"
"$VAYU" consume "$TOPIC" --from-beginning --timeout-ms 3000 -b "$BOOT" > "$WORK/all" 2> /dev/null
check "$WORK/all" "the topic afterwards"
echo "PASS: vayu produce and consume rode out $ROUNDS leader kills; $N records, each exactly once"
