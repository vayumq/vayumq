#!/bin/bash
# Whole-cluster crash test on 3 local nodes: an idempotent acks=all producer writes numbered messages to
# an RF=3 topic (3 partitions, min.insync.replicas=2) while this script kill -9s every node, either at
# once or one first and the rest a moment later, then restarts them in a random order with random
# gaps (so one node may come back alone first). After ROUNDS rounds every acked message must be read
# back exactly once (tests/crash.py verify).
#   tests/kill-all.sh
# Env: ROUNDS (default 10), SEED, DATA (default /var/tmp/vayu-repl, wiped), UP_MIN/UP_MAX seconds of
# load between rounds (default 2-6), GAP_MAX seconds between restarts (default 5).
set -u
source "$(dirname "$0")/lib-cluster.sh"
ROUNDS=${ROUNDS:-10} SEED=${SEED:-$RANDOM} UP_MIN=${UP_MIN:-2} UP_MAX=${UP_MAX:-6} GAP_MAX=${GAP_MAX:-5}
RANDOM=$SEED
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-killall.XXXXXX")
chmod 777 "$WORK"
TOPIC=killall-$(date +%s)
PRODUCER=vayumq-killall-producer-$$
trap 'nodes_kill_all; docker rm -f $PRODUCER >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK and $DATA"; exit 1; }
led() { for p in 0 1 2; do leader_of "$TOPIC" "$p" >/dev/null || return 1; done; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Kill-all test: $ROUNDS rounds, seed $SEED, topic $TOPIC, work dir $WORK"
for _ in $(seq 100); do "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 --config min.insync.replicas=2 -b localhost:$(client_port 1) >/dev/null 2>&1 && break; sleep 0.2; done
for _ in $(seq 100); do led && break; sleep 0.2; done

py_setup || exit 1
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
for _ in $(seq 300); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done

for r in $(seq "$ROUNDS"); do
  sleep $((UP_MIN + RANDOM % (UP_MAX - UP_MIN + 1)))
  read -r sent acked < <(progress)
  if [ $((RANDOM % 2)) = 0 ]; then
    how="all at once"
    for i in $NODES; do [ -n "${PID[$i]:-}" ] && kill -9 "${PID[$i]}" 2>/dev/null; done
  else
    first=$(( RANDOM % 3 + 1 )) how="node $first, then the rest"
    node_kill "$first"; sleep "0.$((RANDOM % 9 + 1))"
    for i in $NODES; do [ -n "${PID[$i]:-}" ] && kill -9 "${PID[$i]}" 2>/dev/null; done
  fi
  nodes_kill_all
  order=$(printf '%s\n' $NODES | awk -v s=$RANDOM 'BEGIN { srand(s) } { print rand(), $0 }' | sort | cut -d' ' -f2 | tr '\n' ' ')
  printf 'round %2d/%d: kill -9 %s; restart %s sent=%-8s acked=%s\n' "$r" "$ROUNDS" "$how" "$order" "$sent" "$acked"
  for i in $order; do node_start "$i"; sleep $((RANDOM % (GAP_MAX + 1))); done
  for i in $NODES; do wait_port "localhost:$(client_port "$i")" 300 || fail "node $i did not come back"; done
  t0=$SECONDS
  until led; do [ $((SECONDS - t0)) -gt 90 ] && fail "round $r: partitions without a leader 90 s after restart"; sleep 0.5; done
done
sleep 5 # a few acks from the final configuration
touch "$WORK/stop"
wait $PRODUCER_JOB
cat "$WORK/producer.log"
[ -s "$WORK/acked" ] || fail "producer wrote no ack log"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
echo "PASS: $ROUNDS whole-cluster kills with 0 acked records lost or duplicated"
