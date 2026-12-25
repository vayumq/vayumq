#!/bin/bash
# Broker-only nodes (Kafka's process.roles=broker): 3 voters plus nodes 4 and 5 added with
# `vayu cluster add-node --broker-only`. A topic is placed mostly on the broker-only nodes (they
# lead two of its three partitions). Under an idempotent acks=all producer this script
#   1. kill -9s node 4 and node 5 (one at a time), then the controller (a voter), restarting each,
#   2. promotes node 4 to voter, demotes the controller to broker-only, promotes it back and
#      demotes node 4 again,
#   3. restarts every node,
#   4. removes node 5 with `vayu cluster remove-node` (drain, then leave the quorum),
# and checks: the controller is never a broker-only node (sampled the whole time), every acked
# record is there exactly once and in order, and the replicas are byte-identical.
#   DATA=/var/tmp/vayu-obs-1 PORT_BASE=35092 tests/broker-only.sh
# Env: DATA (wiped), PORT_BASE, RATE msgs/s (default 2000), VAYU_BIN (a prebuilt broker).
set -u
source "$(dirname "$0")/lib-cluster.sh"
RATE=${RATE:-2000}
export RATE
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-broker-only.XXXXXX")
chmod 777 "$WORK"
TOPIC=obs-$(date +%s)
PRODUCER=vayu-obs-producer-$$
trap 'nodes_kill_all; [ -n "${SAMPLER:-}" ] && kill "$SAMPLER" 2>/dev/null; docker rm -f $PRODUCER >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
first_live() { for i in $NODES; do [ -n "${PID[$i]:-}" ] && [ "$i" != "${1:-}" ] && { echo "$i"; return; }; done; }
status() { "$VAYU" cluster status -b "localhost:$(client_port "$(first_live "${1:-}")")" 2>/dev/null; }
role_of() { status | awk -v n="$1" '$1 == n { print $2; exit }'; }
controller() { status "${1:-}" | awk '/^controller:/ { print $2; exit }'; }
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
acked_moving() { # what: acks keep coming after a disruption
  local before t0=$SECONDS
  before=$(progress | cut -d' ' -f2)
  until [ "$(progress | cut -d' ' -f2)" -gt "$before" ]; do
    [ $((SECONDS - t0)) -gt 60 ] && fail "no acks for 60 s after $1"
    sleep 0.5
  done
}
# Every partition of the topic has a full ISR (= its replicas), seen from node $2's metadata.
settled() {
  "$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port "${1:-$(first_live)}")" 2>/dev/null |
    awk -F'\t' '$3 ~ /^Partition: / { n++; r=$5; i=$6; sub("Replicas: ", "", r); sub("Isr: ", "", i);
      split(r, a, ","); split(i, b, ","); if (length(a) == 3 && length(b) == 3) ok++ } END { exit !(n > 0 && n == ok) }'
}
wait_settled() { # seconds
  local t0=$SECONDS
  until settled; do [ $((SECONDS - t0)) -gt "$1" ] && return 1; sleep 0.5; done
}
restart() { # node
  node_kill "$1"
  node_start "$1"
  wait_port "localhost:$(client_port "$1")" 300 || fail "node $1 did not come back"
}
add() { # node [--broker-only]
  "$VAYU" cluster add-node "$1" "127.0.0.1:$(internal_port "$1")" ${2:-} -b "localhost:$(client_port "$(first_live)")" ||
    fail "add-node $1 ${2:-}"
}
expect_role() { # node role
  local t0=$SECONDS
  until [ "$(role_of "$1")" = "$2" ]; do
    [ $((SECONDS - t0)) -gt 30 ] && fail "node $1 is $(role_of "$1"), not $2: $(status)"
    sleep 0.5
  done
}

# Each partition's current replicas hold byte-identical, non-empty logs; non-replicas hold no
# records (they may keep an empty dir). Retried briefly while followers fetch the last batch.
replicas_match() {
  local ok n p part reps sums sizes others
  for _ in $(seq 60); do
    ok=1 n=0
    : > "$WORK/identical"
    while IFS=$'\t' read -r _ part _ reps _; do
      p=${part#Partition: } reps=${reps#Replicas: }
      sums=$(for i in ${reps//,/ }; do cat "$DATA/n$i/$TOPIC-$p"/*.log 2>/dev/null | sha256sum | cut -c1-16; done | sort -u)
      sizes=$(for i in ${reps//,/ }; do cat "$DATA/n$i/$TOPIC-$p"/*.log 2>/dev/null | wc -c; done | tr '\n' ' ')
      others=$(for i in $NODES; do case ",$reps," in *",$i,"*) ;; *) cat "$DATA/n$i/$TOPIC-$p"/*.log 2>/dev/null | wc -c ;; esac; done | awk '{ s += $1 } END { print s + 0 }')
      case " $sizes" in *" 0 "*) sums="empty log" ;; esac
      if [ "$(echo "$sums" | wc -l)" = 1 ] && [ "$sums" != "empty log" ] && [ "$others" = 0 ]; then
        echo "  $TOPIC-$p: identical on replicas $reps ($sizes bytes); none elsewhere" >> "$WORK/identical"
      else
        echo "  $TOPIC-$p: DIFFERENT on $reps ($sizes bytes; $others bytes on non-replicas)" >> "$WORK/identical"
        ok=0
      fi
      n=$((n + 1))
    done < <("$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port "$(first_live)")" 2>/dev/null | grep "Partition: ")
    [ "$n" = 3 ] || ok=0
    [ $ok = 1 ] && break
    sleep 0.5
  done
  cat "$WORK/identical"
  [ $ok = 1 ]
}
ops_build || exit 1
rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Broker-only test: topic $TOPIC, work dir $WORK, ports from $PB"

for i in 4 5; do
  node_start "$i"
  wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"
  add "$i" --broker-only
done
NODES="1 2 3 4 5" BOOTSTRAP="$BOOTSTRAP,localhost:$(client_port 4),localhost:$(client_port 5)"
for i in 1 2 3; do expect_role "$i" voter; done
for i in 4 5; do expect_role "$i" broker-only; done
for _ in $(seq 60); do status | grep -qE '^5 .*localhost:' && break; sleep 0.5; done
status | tee "$WORK/status0"

# The controller, sampled every 0.3 s until the end: never node 4 or 5 while they are broker-only.
( while :; do printf '%s %s\n' "$(cat "$WORK/phase" 2>/dev/null)" "$(controller)"; sleep 0.3; done ) > "$WORK/controllers" 2>/dev/null &
SAMPLER=$!
phase() { echo "$1" > "$WORK/phase"; echo "== $1"; }
phase observers

py_setup || exit 1
# Preferred leaders 4, 5, 1: two of the three partitions are led by broker-only nodes.
py "$PY_IMAGE" python -c "
from confluent_kafka.admin import AdminClient, NewTopic
a = AdminClient({'bootstrap.servers': '$BOOTSTRAP'})
for f in a.create_topics([NewTopic('$TOPIC', 3, replica_assignment=[[4, 1, 5], [5, 1, 4], [1, 4, 5]])]).values():
    f.result(30)
" || fail "create $TOPIC"
wait_settled 60 || fail "$TOPIC not fully replicated at start"
"$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port 1)"
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
for _ in $(seq 300); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done
sleep 5
echo "load running: sent/acked $(progress)"

# 1. kill -9 under load: each broker-only node, then the controller.
for victim in 4 5 controller; do
  [ "$victim" = controller ] && { victim=$(controller); [ -n "$victim" ] || fail "no controller"; }
  echo "kill -9 node $victim ($(role_of "$victim")), sent/acked $(progress)"
  node_kill "$victim"
  sleep 3
  acked_moving "killing node $victim"
  node_start "$victim"
  wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
  wait_settled 120 || fail "ISR not full after node $victim came back"
  echo "  node $victim back, every ISR full, controller $(controller)"
done

# 2. Promote and demote, the controller included.
phase promote
add 4
expect_role 4 voter
ctl=$(controller)
echo "promoted 4: voters $(status | awk '$2 == "voter" { printf "%s ", $1 }'); demoting the controller (node $ctl)"
add "$ctl" --broker-only
expect_role "$ctl" broker-only
echo "$ctl" > "$WORK/demoted"
t0=$SECONDS
until c=$(controller) && [ -n "$c" ] && [ "$c" != "$ctl" ]; do [ $((SECONDS - t0)) -gt 30 ] && fail "controller stayed on demoted node $ctl"; sleep 0.3; done
echo "  node $ctl is broker-only, controller moved to $(controller)"
acked_moving "demoting the controller"
add "$ctl"
expect_role "$ctl" voter
rm -f "$WORK/demoted"
add 4 --broker-only
expect_role 4 broker-only
for i in 1 2 3; do expect_role "$i" voter; done
phase observers
echo "  promoted $ctl back, demoted 4 again: $(status | awk '$2 ~ /voter|broker-only/ { printf "%s=%s ", $1, $2 }')"

# 3. Every node restarts (one at a time): broker-only survives a restart.
for i in $NODES; do restart "$i"; wait_settled 120 || fail "ISR not full after restarting node $i"; done
for i in 4 5; do expect_role "$i" broker-only; done
echo "every node restarted; 4 and 5 still broker-only"
acked_moving "restarts"

touch "$WORK/stop"
wait "$PRODUCER_JOB" || fail "producer failed: $(tail -3 "$WORK/producer.log")"
echo "producer: $(tail -1 "$WORK/producer.log")"
wait_settled 120 || fail "ISR not full at the end"
verify_topic "$TOPIC" || fail "acked records lost or duplicated"
replicas_match || fail "replicas differ"

# 4. Decommission broker-only node 5: drain its replicas, then leave the quorum.
phase remove
"$VAYU" cluster remove-node 5 -b "localhost:$(client_port 1)" || fail "remove-node 5"
node_kill 5
NODES="1 2 3 4" BOOTSTRAP=${BOOTSTRAP%,localhost:*}
status | tee "$WORK/status1"
status | grep -qE '^5 ' && fail "node 5 still a member"
"$VAYU" topic describe "$TOPIC" -b "localhost:$(client_port 1)" | grep -E 'Replicas: ([0-9,]*,)?5(,|\s|$)' && fail "a replica is still on node 5"
wait_settled 120 || fail "ISR not full after removing node 5"
verify_topic "$TOPIC" || fail "acked records lost after removing node 5"
replicas_match || fail "replicas differ after removing node 5"

kill "$SAMPLER" 2>/dev/null
SAMPLER=
# While nodes 4/5 were broker-only (phase observers/remove), neither was ever the controller.
bad=$(awk '($1 == "observers" || $1 == "remove") && ($2 == 4 || $2 == 5)' "$WORK/controllers" | head -3)
[ -z "$bad" ] || fail "a broker-only node was the controller: $bad"
echo "controller sampled $(wc -l < "$WORK/controllers") times: $(awk '{ print $2 }' "$WORK/controllers" | sort | uniq -c | tr -s ' \n' ' ')"
echo "PASS: 3 voters + 2 broker-only nodes: kill -9 of each broker-only node and the controller under acks=all, promote/demote (controller included), restarts, remove-node of a broker-only node; no acked record lost, replicas identical, controller never broker-only"
