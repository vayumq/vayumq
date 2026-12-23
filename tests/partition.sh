#!/bin/bash
# Network partition test (Jepsen-style) on 3 local nodes. All node-to-node traffic goes through
# tests/nemesis.py, a TCP proxy that can stall any direction of any link; clients still reach every
# node, so a producer can keep talking to a leader that is cut off from the others. An idempotent
# acks=all producer writes numbered messages to an RF=3 topic while each round applies one fault
# for a few seconds, heals it, and waits for every ISR to be full again:
#   isolate  a node (the leader of partition 0, or the controller) from both others
#   oneway   the leader can receive but not send (asymmetric)
#   bridge   two followers cannot reach each other; the third node sees both
#   flap     the leader is cut and healed every half second
#   slow     every link waits 300 ms per chunk
#   pause    the leader's process is stopped (SIGSTOP, like a long GC pause or a frozen VM) and
#            resumed: it wakes up still believing it leads, with clients connected to it
# Then every acked message must be there exactly once, in order and at its acked offset
# (tests/crash.py verify), and the replicas must be byte-identical.
#   tests/partition.sh        Env: ROUNDS (default 12), SEED, FAULT_MIN/FAULT_MAX seconds (4-10),
#                             TOPIC_CONFIGS (space-separated KEY=VALUE topic overrides),
#                             KINDS (space-separated subset of the faults above, default all),
#                             PORT_BASE, DATA (default /var/tmp/vayu-part, wiped), RATE msgs/s
set -u
DATA=${DATA:-/var/tmp/vayu-part}
source "$(dirname "$0")/lib-cluster.sh"
ROUNDS=${ROUNDS:-12} SEED=${SEED:-$RANDOM} FAULT_MIN=${FAULT_MIN:-4} FAULT_MAX=${FAULT_MAX:-10}
RANDOM=$SEED
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-part.XXXXXX")
chmod 777 "$WORK"
TOPIC=part-$(date +%s)
PRODUCER=vayumq-part-producer-$$
CONTROL=$WORK/nemesis
proxy_port() { echo $((PB + 100 * $1 + 2)); }
PEERS=1@127.0.0.1:$(proxy_port 1),2@127.0.0.1:$(proxy_port 2),3@127.0.0.1:$(proxy_port 3)
CLUSTER_LISTEN=1
trap 'for i in $NODES; do [ -n "${PID[$i]:-}" ] && kill -CONT "${PID[$i]}" 2>/dev/null; done; nodes_kill_all; [ -n "${NEMESIS:-}" ] && kill "$NEMESIS" 2>/dev/null; docker rm -f $PRODUCER >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "seed $SEED, logs kept in $WORK"; exit 1; }

# The fault in force: "cut A B" lines (A's bytes to B stall) and an optional "delay MS".
FAULT=
apply() { # control lines (without pids)
  FAULT=$1
  { for i in $NODES; do [ -n "${PID[$i]:-}" ] && echo "pid $i ${PID[$i]}"; done; printf '%s\n' "$FAULT"; } > "$CONTROL.tmp"
  mv "$CONTROL.tmp" "$CONTROL"
}
heal() { apply ""; }
isolate() { local n=$1 o; for o in $NODES; do [ "$o" != "$n" ] && printf 'cut %s %s\ncut %s %s\n' "$n" "$o" "$o" "$n"; done; }
oneway() { local n=$1 o; for o in $NODES; do [ "$o" != "$n" ] && printf 'cut %s %s\n' "$n" "$o"; done; }
full_isr() { # topic node
  "$VAYU" topic describe "$1" -b "localhost:$(client_port "$2")" 2>/dev/null |
    awk -F'\t' '$3 ~ /^Partition: / { n++; if ($6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/) ok++ } END { exit !(n > 0 && n == ok) }'
}
controller() { "$VAYU" cluster status -b "localhost:$(client_port "${1:-1}")" 2>/dev/null | awk '/^controller:/ { print $2; exit }'; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
python3 "$T/nemesis.py" "$CONTROL" $(for i in $NODES; do printf '%s:%s:%s ' "$i" "$(proxy_port "$i")" "$(internal_port "$i")"; done) > "$WORK/nemesis.log" 2>&1 &
NEMESIS=$!
for i in $NODES; do node_start "$i"; done
heal
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Partition test: topic $TOPIC, seed $SEED, $ROUNDS rounds, work dir $WORK"

for _ in $(seq 150); do "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 ${TOPIC_CONFIGS:+$(printf -- "--config %s " $TOPIC_CONFIGS)}-b "localhost:$(client_port 1)" >/dev/null 2>&1 && break; sleep 0.2; done
for _ in $(seq 150); do full_isr "$TOPIC" 1 && break; sleep 0.2; done
full_isr "$TOPIC" 1 || fail "topic $TOPIC not fully replicated at start"

py_setup || exit 1
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
for _ in $(seq 300); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done

read -r -a KINDS <<< "${KINDS:-isolate-leader isolate-controller oneway bridge flap slow pause}"
for r in $(seq "$ROUNDS"); do
  sleep "$((1 + RANDOM % 3)).$((RANDOM % 10))"
  kind=${KINDS[$((RANDOM % ${#KINDS[@]}))]}
  leader=$(leader_of "$TOPIC" 0) || fail "round $r: partition 0 has no leader"
  hold=$((FAULT_MIN + RANDOM % (FAULT_MAX - FAULT_MIN + 1)))
  read -r sent acked < <(progress)
  case $kind in
    isolate-leader) what="node $leader (leader of partition 0) cut off"; apply "$(isolate "$leader")" ;;
    isolate-controller)
      c=$(controller) || c=
      [ -n "$c" ] || c=$((1 + RANDOM % 3))
      what="node $c (controller) cut off"; apply "$(isolate "$c")" ;;
    oneway) what="node $leader (leader) can receive but not send"; apply "$(oneway "$leader")" ;;
    bridge)
      f=($(for i in $NODES; do [ "$i" != "$leader" ] && echo "$i"; done))
      what="nodes ${f[0]} and ${f[1]} cannot reach each other, node $leader sees both"
      apply "$(printf 'cut %s %s\ncut %s %s\n' "${f[0]}" "${f[1]}" "${f[1]}" "${f[0]}")" ;;
    flap) what="node $leader cut and healed every 0.5 s" ;;
    slow) what="300 ms on every link"; apply "delay 300" ;;
    pause) what="node $leader (leader) paused (SIGSTOP)"; kill -STOP "${PID[$leader]}" ;;
  esac
  printf 'round %2d/%d: %-18s %s for %s s  sent=%s acked=%s\n' "$r" "$ROUNDS" "$kind" "$what" "$hold" "$sent" "$acked"
  if [ "$kind" = flap ]; then
    end=$((SECONDS + hold))
    while [ $SECONDS -lt $end ]; do apply "$(isolate "$leader")"; sleep 0.5; heal; sleep 0.5; done
  else
    sleep "$hold"
  fi
  [ "$kind" = pause ] && kill -CONT "${PID[$leader]}"
  heal
  t0=$SECONDS
  until full_isr "$TOPIC" 1 && full_isr "$TOPIC" 2 && full_isr "$TOPIC" 3; do
    [ $((SECONDS - t0)) -gt 120 ] && { "$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port 1)"; fail "round $r: ISR not full 120 s after healing"; }
    sleep 0.5
  done
  read -r sent2 acked2 < <(progress)
  echo "            healed: every ISR full after $((SECONDS - t0)) s, leader of partition 0: $(leader_of "$TOPIC" 0), acked +$((acked2 - acked))"
done
sleep 3
touch "$WORK/stop"
wait $PRODUCER_JOB
tail -3 "$WORK/producer.log"
[ -s "$WORK/acked" ] || fail "producer wrote no ack log"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
sleep 2
replicas_identical "$TOPIC" || fail "replicas differ"
grep -q "unknown source" "$WORK/nemesis.log" && echo "note: $(grep -c 'unknown source' "$WORK/nemesis.log") connections with unknown source (not cut)"
echo "PASS: $ROUNDS partition rounds (seed $SEED): no acked message lost or duplicated, replicas identical"
