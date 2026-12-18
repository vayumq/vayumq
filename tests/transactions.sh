#!/bin/bash
# Transactions test: a Java exactly-once consume-transform-produce loop (tests/Eos.java,
# kafka-clients from apache/kafka) copies a seeded RF=3 input topic to an output topic in
# transactions that also commit the input offsets, aborting every 5th one on purpose. Meanwhile
# this script kill -9s the transaction coordinator (leader of the transactional id's partition of
# __transaction_state) and the leader
# of an output partition, ROUNDS times, each time waiting for the failover before restarting it.
# Then a read_committed consumer must see every input exactly once and no aborted record, and a
# read_uncommitted one the aborted ones; kafka-transactions.sh list/describe/describe-producers
# must show the transactional id. The same flow runs again on a single node (no kills).
#   tests/transactions.sh
# Env: ROUNDS (default 4), N inputs (default 6000), RATE seeded inputs/s (default 400), SEED,
# DATA (default /var/tmp/vayu-repl, wiped), PORT_BASE (see lib-cluster.sh).
set -u
source "$(dirname "$0")/lib-cluster.sh"
ROUNDS=${ROUNDS:-4} N=${N:-6000} RATE=${RATE:-400} SEED=${SEED:-$RANDOM}
RANDOM=$SEED
KAFKA_IMAGE=apache/kafka:4.3.1 JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk # same pins as compat/
LIBS=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-txn.XXXXXX")
chmod 777 "$WORK"
TAG=vayu-txn-$$
trap 'nodes_kill_all; [ -n "${SINGLE:-}" ] && { kill -9 $SINGLE; wait $SINGLE; } 2>/dev/null; docker rm -f $TAG-seed $TAG-transform >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

java() { # name args...: tests/Eos.java in a JDK container, host network
  local name=$1; shift
  docker run --rm --network host --name "$TAG-$name" -v "$T:/t:ro" -v "$WORK:/work" -v "$LIBS:/libs:ro" \
    "$JDK_IMAGE" java -cp '/libs/*' /t/Eos.java "$@"
}
kafka_cli() { # tool args...
  docker run --rm --network host --name "$TAG-cli-$RANDOM" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" "${@:2}" 2>&1
}
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0 0 0"; }

# One full run against bootstrap $1: seed, transform (with kill rounds when $2 = kill), verify.
run_flow() {
  local boot=$1 mode=$2 r victim= kind t0 vt vp l
  local in=txn-in-$mode out=txn-out-$mode txnid=eos-$mode-$$
  rm -f "$WORK/stop" "$WORK/progress"
  for t in "$in" "$out"; do
    for _ in $(seq 100); do "$VAYU" topic create "$t" --partitions 3 --replication-factor "$RF" -b "${boot%%,*}" >/dev/null 2>&1 && break; sleep 0.2; done
  done
  java seed seed "$boot" "$in" "$N" "$RATE" > "$WORK/seed-$mode.log" 2>&1 &
  local seed_job=$!
  java transform transform "$boot" "$in" "$out" "eos-group-$mode" "$txnid" "$N" /work > "$WORK/transform-$mode.log" 2>&1 &
  local tf_job=$!
  for _ in $(seq 600); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done
  [ "$(progress | cut -d' ' -f2)" -gt 0 ] || fail "$mode: no transaction committed in 2 minutes (see $WORK/transform-$mode.log)"
  if [ "$mode" = cluster ]; then
    for r in $(seq "$ROUNDS"); do
      sleep "$((1 + RANDOM % 3)).$((RANDOM % 10))"
      if [ $((r % 2)) = 1 ]; then
        vt=__transaction_state kind="transaction coordinator"
        vp=$(coord_part "$vt" "$txnid") || fail "round $r: no $vt"
      else
        vt=$out vp=$((RANDOM % 3)) kind="leader of $out-$vp"
      fi
      victim=$(leader_of "$vt" "$vp" "${victim:-}") || fail "round $r: no leader of $vt-$vp"
      printf 'round %d/%d: kill -9 node %s (%s), progress: %s\n' "$r" "$ROUNDS" "$victim" "$kind" "$(progress)"
      node_kill "$victim"
      # Stay down until the controller has moved leadership away (a new coordinator epoch).
      t0=$SECONDS
      until l=$(leader_of "$vt" "$vp") && [ "$l" != "$victim" ]; do
        [ $((SECONDS - t0)) -gt 60 ] && fail "round $r: no new leader of $vt-$vp 60 s after killing node $victim"
        sleep 0.2
      done
      echo "            $vt-$vp failed over to node $l after $((SECONDS - t0)) s"
      sleep "$((1 + RANDOM % 3))"
      node_start "$victim"
      wait_port "localhost:$(client_port "$victim")" 300 || fail "node $victim did not come back"
      # Wait for commits to flow again before the next kill.
      local before
      before=$(progress | cut -d' ' -f2) t0=$SECONDS
      until [ "$(progress | cut -d' ' -f2)" -gt "$before" ]; do
        [ $((SECONDS - t0)) -gt 120 ] && fail "round $r: no commit within 120 s after restarting node $victim"
        sleep 0.5
      done
      echo "            commits resumed after $((SECONDS - t0)) s"
    done
  fi
  wait $seed_job || fail "$mode: seeding failed: $(tail -3 "$WORK/seed-$mode.log")"
  touch "$WORK/stop"
  t0=$SECONDS
  while kill -0 $tf_job 2>/dev/null; do
    [ $((SECONDS - t0)) -gt 300 ] && fail "$mode: transform did not finish in 300 s, progress $(progress)"
    sleep 1
  done
  wait $tf_job || fail "$mode: transform failed: $(tail -3 "$WORK/transform-$mode.log")"
  tail -1 "$WORK/transform-$mode.log"
  for iso in read_committed read_uncommitted; do
    local v
    v=$(java "verify-$iso" verify "$boot" "$out" "$N" "$iso" 2>&1 | grep -E '^(PASS|FAIL)')
    echo "$v"
    case $v in PASS*) ;; *) fail "$mode: $iso verify: $v" ;; esac
  done
  # The admin tool sees the transactional id, its state, and the producers of an output partition.
  local list desc prod
  list=$(kafka_cli kafka-transactions.sh --bootstrap-server "$boot" list)
  echo "$list" | grep -E "^(TransactionalId|$txnid)"
  echo "$list" | grep -qE "^$txnid[[:space:]].*(CompleteCommit|Empty)" || fail "$mode: list: $list"
  desc=$(kafka_cli kafka-transactions.sh --bootstrap-server "$boot" describe --transactional-id "$txnid")
  echo "$desc"
  echo "$desc" | grep -q "$txnid" || fail "$mode: describe: $desc"
  prod=$(kafka_cli kafka-transactions.sh --bootstrap-server "$boot" describe-producers --topic "$out" --partition 0)
  echo "$prod" | head -3
  echo "$prod" | grep -q "^ProducerId" || fail "$mode: describe-producers: $prod"
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
docker run --rm -u 0 -v "$LIBS:/libs" --name "$TAG-libs" --entrypoint sh "$KAFKA_IMAGE" -c \
  '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || exit 1
echo "Transactions test: $ROUNDS kill rounds, $N inputs, seed $SEED, work dir $WORK"

rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "== 3 nodes (pids ${PID[1]} ${PID[2]} ${PID[3]})"
RF=3 run_flow "$BOOTSTRAP" cluster
nodes_kill_all

echo "== single node"
SP=$((PB + 400))
mkdir -p "$DATA/single"
RUST_LOG=${RUST_LOG:-info} "$VAYU" start --listen "0.0.0.0:$SP" --advertised-host localhost --data-dir "$DATA/single" >> "$WORK/single.log" 2>&1 &
SINGLE=$!
wait_port "localhost:$SP" 100 || fail "single node did not start"
RF=1 run_flow "localhost:$SP" single
echo "PASS: transactions on 3 nodes ($ROUNDS kill rounds) and on a single node: exactly once under read_committed"
rm -rf "$WORK" "$DATA"
