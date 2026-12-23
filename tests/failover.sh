#!/bin/bash
# Failover test on 3 local nodes: an idempotent acks=all producer writes numbered messages to an
# RF=3 topic (3 partitions, min.insync.replicas=2) while this script kill -9s the current leader
# of partition 0 (every third round a follower instead), waits until the controller has moved
# leadership away (or dropped the follower from the ISR), restarts it, and waits for the ISR to be
# full again; ROUNDS times. Then every acked message must be there exactly once, in order
# (tests/crash.py verify: acked = found, 0 lost, 0 duplicated).
# Then consumer groups across a coordinator kill, and the 2-of-3 case: with two nodes down, acks=all writes must all fail and none be acked.
#   tests/failover.sh
# Env: ROUNDS (default 10), SEED, DATA (default /var/tmp/vayu-repl, wiped), RATE msgs/s (default 5000),
# UP_MIN/UP_MAX extra seconds a victim stays down after the failover (default 1-4),
# TOPIC_CONFIGS space-separated KEY=VALUE overrides, e.g. "flush.messages=10000 flush.ms=100".
set -u
source "$(dirname "$0")/lib-cluster.sh"
ROUNDS=${ROUNDS:-10} SEED=${SEED:-$RANDOM} UP_MIN=${UP_MIN:-1} UP_MAX=${UP_MAX:-4}
RANDOM=$SEED
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-failover.XXXXXX")
chmod 777 "$WORK"
TOPIC=failover-$(date +%s)
PRODUCER=vayumq-failover-producer-$$
trap 'nodes_kill_all; docker rm -f $PRODUCER >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

# Every partition of the topic has a 3-member ISR (seen from node $2's metadata).
full_isr() {
  "$VAYU" topic describe "$1" -b "localhost:$(client_port "$2")" 2>/dev/null |
    awk -F'\t' '$3 ~ /^Partition: / { n++; if ($6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/) ok++ } END { exit !(n > 0 && n == ok) }'
}
any_live() { for i in $NODES; do [ -n "${PID[$i]:-}" ] && [ "$i" != "${1:-}" ] && { echo "$i"; return; }; done; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Failover test: $ROUNDS rounds, seed $SEED, topic $TOPIC, work dir $WORK"
for _ in $(seq 100); do "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 ${TOPIC_CONFIGS:+$(printf -- "--config %s " $TOPIC_CONFIGS)}-b localhost:$(client_port 1) >/dev/null 2>&1 && break; sleep 0.2; done
for kv in ${TOPIC_CONFIGS:-}; do
  "$VAYU" topic describe "$TOPIC" -b localhost:$(client_port 1) | grep -q -- "${kv%%=*}=${kv#*=}" || { echo "FAIL: topic config $kv not applied"; exit 1; }
done
for _ in $(seq 100); do full_isr "$TOPIC" 1 && break; sleep 0.2; done
full_isr "$TOPIC" 1 || { "$VAYU" topic describe "$TOPIC" -b localhost:$(client_port 1); fail "topic $TOPIC not fully replicated at start"; }

py_setup || exit 1
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
for _ in $(seq 300); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done

for r in $(seq "$ROUNDS"); do
  sleep "$((1 + RANDOM % 3)).$((RANDOM % 10))"
  leader=$(leader_of "$TOPIC" 0 "${victim:-}") || fail "round $r: partition 0 has no leader"
  victim=$leader kind=leader
  if [ $((r % 3)) = 0 ]; then
    for i in $NODES; do [ "$i" != "$leader" ] && { victim=$i kind=follower; break; }; done
  fi
  read -r sent acked < <(progress)
  node_kill "$victim"
  printf 'round %2d/%d: kill -9 node %s (%s of partition 0)  sent=%-8s acked=%s\n' "$r" "$ROUNDS" "$victim" "$kind" "$sent" "$acked"
  # Stay down until the controller has noticed: a new leader elected, or the follower out of the ISR.
  t0=$SECONDS live=$(any_live)
  if [ $kind = leader ]; then
    until l=$(leader_of "$TOPIC" 0) && [ "$l" != "$victim" ]; do
      [ $((SECONDS - t0)) -gt 60 ] && fail "round $r: no new leader 60 s after killing node $victim"
      sleep 0.2
    done
    echo "            partition 0 failed over to node $l after $((SECONDS - t0)) s"
  else
    while full_isr "$TOPIC" "$live"; do
      [ $((SECONDS - t0)) -gt 60 ] && fail "round $r: node $victim still in the ISR 60 s after kill"
      sleep 0.2
    done
    echo "            node $victim dropped from the ISR after $((SECONDS - t0)) s"
  fi
  sleep "$((UP_MIN + RANDOM % (UP_MAX - UP_MIN + 1))).$((RANDOM % 10))"
  node_start "$victim"
  wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
  t0=$SECONDS other=$(any_live "$victim")
  until full_isr "$TOPIC" "$other"; do
    [ $((SECONDS - t0)) -gt 90 ] && fail "round $r: ISR not full again 90 s after restarting node $victim"
    sleep 0.5
  done
  echo "            node $victim back in every ISR after $((SECONDS - t0)) s, leader of partition 0: $(leader_of "$TOPIC" 0 "$victim")"
done
sleep 3 # a few acks from the final configuration
touch "$WORK/stop"
wait $PRODUCER_JOB
cat "$WORK/producer.log"
[ -s "$WORK/acked" ] || fail "producer wrote no ack log"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"

# Consumer groups: commit offsets, kill the group coordinator (leader of the group's partition of
# __consumer_offsets), and a new member of the group must resume exactly at the committed offsets.
G=$TOPIC-group
py "$PY_IMAGE" python /t/crash.py create "$BOOTSTRAP" "$G" /work || fail "create $G"
py "$PY_IMAGE" python /t/crash.py produce_n "$BOOTSTRAP" "$G" /work || fail "produce to $G"
py "$PY_IMAGE" python /t/crash.py group_half "$BOOTSTRAP" "$G" /work || fail "group: first member"
gp=$(coord_part __consumer_offsets "$G") || fail "no __consumer_offsets"
coord=$(leader_of __consumer_offsets "$gp") || fail "no group coordinator"
node_kill "$coord"
t0=$SECONDS
until l=$(leader_of __consumer_offsets "$gp") && [ "$l" != "$coord" ]; do
  [ $((SECONDS - t0)) -gt 60 ] && fail "group coordinator did not move off node $coord"
  sleep 0.2
done
echo "group coordinator: killed node $coord, moved to node $l after $((SECONDS - t0)) s"
py "$PY_IMAGE" python /t/crash.py group_rest "$BOOTSTRAP" "$G" /work || fail "group did not resume at its committed offsets"
node_start "$coord"
t0=$SECONDS
until full_isr "$TOPIC" "$l" && full_isr __consumer_offsets "$l"; do
  [ $((SECONDS - t0)) -gt 90 ] && fail "node $coord did not rejoin"
  sleep 0.5
done

# Two of three nodes down: min.insync.replicas=2 can't be met, so nothing may be acked.
TWO=$TOPIC-2down
py "$PY_IMAGE" python /t/crash.py create "$BOOTSTRAP" "$TWO" /work || fail "create $TWO"
for _ in $(seq 100); do full_isr "$TWO" 1 && break; sleep 0.2; done
down=$(for i in $NODES; do echo "$i"; done | shuf --random-source=<(yes "$SEED") | head -2 | tr '\n' ' ')
for i in $down; do node_kill "$i"; done
echo "2 of 3 down: killed nodes $down; producing 100 acks=all records (20 s timeout each)"
py "$PY_IMAGE" python /t/crash.py tryproduce "$BOOTSTRAP" "$TWO" /work || fail "a write was acked with 2 of 3 nodes down"
for i in $down; do node_start "$i"; done
live=$(any_live)
t0=$SECONDS
until full_isr "$TOPIC" "$live" && full_isr "$TWO" "$live"; do
  [ $((SECONDS - t0)) -gt 90 ] && fail "cluster did not recover after restarting $down"
  sleep 0.5
done
echo "restarted $down: cluster recovered in $((SECONDS - t0)) s; re-checking the main topic"
verify_topic "$TOPIC" || fail "acked data lost after the 2-down case"
echo "divergent-log truncations on rejoin: $(cat "$WORK"/n*.log | grep -c "truncating diverged log"), controller changes: $(cat "$WORK"/n*.log | grep -c "metadata caught up")"
echo "PASS: $ROUNDS failovers with 0 acked records lost or duplicated; no ack with 2 of 3 nodes down"
rm -rf "$WORK" "$DATA"
