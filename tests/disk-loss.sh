#!/bin/bash
# A node loses its disk: kill -9 it, wipe its data dir and start it again with the same command
# line, under a producer with acks=all. Until `vayu cluster add-node` re-admits it, the node must
# take no part (not in any ISR, so its empty logs are never elected). add-node then puts it back
# in place: it refetches its replicas, rejoins every ISR, ends byte-identical to the others and
# can lead with all the data. Every acked record is read exactly once.
set -u
# KEEP=1 keeps the work dir (node logs and data) for a look afterwards.
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-disk-loss.XXXXXX") || exit 1
DATA=$WORK/data
N=${N:-6000}
TOPIC=disk-loss-$$
trap 'nodes_kill_all; [ -n "${PRODUCER:-}" ] && kill "$PRODUCER" 2>/dev/null; [ -n "${KEEP:-}" ] || rm -rf "$WORK"' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; for i in $NODES; do echo "--- n$i"; tail -n 15 "$WORK/n$i.log"; done; exit 1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 -b "localhost:$(client_port 1)" > /dev/null 2>&1 && break
  sleep 0.3
done
isr_of() { # node-to-ask: the ISR column of every partition of TOPIC
  "$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port "$1")" 2>/dev/null | grep -o 'Isr: [0-9,]*'
}
full_isr() { [ "$(isr_of "$1" | grep -cE 'Isr: [0-9]+,[0-9]+,[0-9]+$')" = 3 ]; }
for _ in $(seq 100); do full_isr 1 && break; sleep 0.3; done
full_isr 1 || fail "$TOPIC never had three replicas in sync"

victim=$(leader_of "$TOPIC" 0) || fail "no leader of $TOPIC-0"
for i in $NODES; do [ "$i" != "$victim" ] && other=$i; done
BOOT=localhost:$(client_port "$other")
for i in $(seq "$N"); do echo "$i"; [ $((i % 50)) = 0 ] && sleep 0.1; done |
  "$VAYU" produce "$TOPIC" -b "$BOOT" 2> "$WORK/produce.err" &
PRODUCER=$!

sleep 3
echo "kill -9 node $victim (leader of $TOPIC-0), wipe its data dir, start it again"
node_kill "$victim"
rm -rf "${DATA:?}/n$victim"
node_start "$victim"

# Not re-added yet: the node must stay out of every ISR, however long we wait.
t0=$SECONDS
until grep -q "knows this node from before" "$WORK/n$victim.log"; do
  [ $((SECONDS - t0)) -gt 30 ] && fail "node $victim did not notice it lost its data"
  sleep 0.2
done
echo "node $victim: $(grep -o 'knows this node from before.*' "$WORK/n$victim.log" | head -1 | cut -c1-90)"
# Like any crashed broker it stays in the ISRs until its session times out and it is fenced.
in_isr() { isr_of "$other" | grep -qE "[ ,]$victim(,|$)"; }
t0=$SECONDS
while in_isr; do
  [ $((SECONDS - t0)) -gt 30 ] && fail "node $victim was never fenced: $(isr_of "$other" | tr '\n' ' ')"
  sleep 0.5
done
echo "node $victim fenced and out of every ISR after $((SECONDS - t0)) s"
for _ in $(seq 40); do
  in_isr && fail "node $victim is in an ISR with an empty disk: $(isr_of "$other" | tr '\n' ' ')"
  sleep 0.5
done
echo "20 s later node $victim is still in no ISR"

"$VAYU" cluster add-node "$victim" "127.0.0.1:$(internal_port "$victim")" -b "$BOOT" || fail "add-node $victim"
wait "$PRODUCER" || fail "vayu produce failed: $(tail -n 3 "$WORK/produce.err")"
PRODUCER=
t0=$SECONDS
until full_isr "$other"; do
  [ $((SECONDS - t0)) -gt 120 ] && fail "node $victim did not rejoin every ISR: $(isr_of "$other" | tr '\n' ' ')"
  sleep 0.5
done
echo "node $victim rejoined every ISR of $TOPIC after $((SECONDS - t0)) s"
"$VAYU" cluster status -b "$BOOT" | grep -E "^$victim +voter" > /dev/null || fail "node $victim is not a voter: $("$VAYU" cluster status -b "$BOOT")"

check() { # file what
  local total distinct
  total=$(wc -l < "$1") distinct=$(sort -u "$1" | wc -l)
  [ "$distinct" = "$N" ] || fail "$2: $distinct distinct of $N"
  [ "$total" = "$N" ] || fail "$2: $total records for $N distinct (duplicates)"
}
"$VAYU" consume "$TOPIC" --from-beginning --timeout-ms 3000 -b "$BOOT" > "$WORK/all" 2> /dev/null
check "$WORK/all" "after the replacement"
replicas_identical "$TOPIC" || fail "$TOPIC replicas differ"

# The replaced node can lead with all the data: stop the two others, one at a time.
for i in $NODES; do
  [ "$i" = "$victim" ] && continue
  node_kill "$i"
  t0=$SECONDS
  until l=$(leader_of "$TOPIC" 0 "$i") && [ "$l" != "$i" ]; do
    [ $((SECONDS - t0)) -gt 60 ] && fail "no new leader of $TOPIC-0 after killing node $i"
    sleep 0.2
  done
  "$VAYU" consume "$TOPIC" --from-beginning --timeout-ms 3000 -b "localhost:$(client_port "$victim")" > "$WORK/led" 2> /dev/null
  check "$WORK/led" "with node $i down"
  node_start "$i"
  wait_port "localhost:$(client_port "$i")" 300 || fail "node $i did not come back"
  t0=$SECONDS
  until full_isr "$victim"; do
    [ $((SECONDS - t0)) -gt 120 ] && fail "node $i did not rejoin every ISR"
    sleep 0.5
  done
done
echo "PASS: node $victim lost its disk, stayed out until add-node, then rejoined in place; $N records, each exactly once"
