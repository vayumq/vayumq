#!/bin/bash
# Soak test: a 3-node cluster under steady load for DURATION seconds (default 3 days), a random
# fault every CHAOS_EVERY seconds on a random node: kill -9 (half), SIGTERM restart, SIGSTOP for
# 20-40 s, or (NETEM=1, needs sudo tc) 60 s of netem delay, loss, duplication and corruption on lo.
#
# Load (tests/soak.py, librdkafka): an idempotent acks=all producer at RATE records/s and a
# consumer-group member committing every second, so __consumer_offsets is compacted all along.
# It fails on any acked record never read or any duplicate in the log.
#
# Every minute: each node's RSS, open files, threads and data dir size go to WORK/resources.csv.
# Leak check: after WARMUP seconds the first sample is the baseline; a node whose open files reach
# 2x the baseline (+200) or whose RSS reaches 3x (+256 MiB) fails the run. A restart resets that
# node's baseline. At the end the producer stops and the consumer drains: every ack must be read.
#
# Runs from a copy of the binary (VAYU_BIN, default target/release/vayu at start), so later
# builds don't change the running cluster. WORK (default ~/broker/work/soak-<date>) is kept.
# Own ports (PORT_BASE 18092) so other cluster tests can run meanwhile.
set -u
PORT_BASE=${PORT_BASE:-18092}
source "$(dirname "$0")/lib-cluster.sh"
DURATION=${DURATION:-259200} CHAOS_EVERY=${CHAOS_EVERY:-600} RATE=${RATE:-200} WARMUP=${WARMUP:-1800}
NETEM=${NETEM:-0}
WORK=${WORK:-$HOME/broker/work/soak-$(date +%Y%m%d-%H%M)}
DATA=$WORK/data
mkdir -p "$WORK" "$DATA"
cp "${VAYU_BIN:-$VAYU}" "$WORK/vayu" || exit 1
VAYU=$WORK/vayu
TOPIC=soak
CLIENT=vayu-soak-client-$$
LOG=$WORK/soak.log
log() { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }
stop_all() {
  docker rm -f "$CLIENT" > /dev/null 2>&1
  [ "$NETEM" = 1 ] && sudo -n tc qdisc del dev lo root 2>/dev/null
  nodes_kill_all
}
trap stop_all EXIT
trap 'exit 130' INT TERM
fail() { log "FAIL: $*"; exit 1; }

log "soak: ${DURATION}s, chaos every ${CHAOS_EVERY}s, ${RATE} records/s, work dir $WORK, binary $("$VAYU" --version 2>/dev/null)"
py_setup || fail "installing the Python client"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "$$" > "$WORK/pid"

py --name "$CLIENT" "$PY_IMAGE" python /t/soak.py "$BOOTSTRAP" "$TOPIC" /work "$RATE" >> "$WORK/client.log" 2>&1 &
CLIENT_JOB=$!

# Resources: one line per node per minute.
echo "time,node,pid,rss_kb,fds,threads,data_bytes" > "$WORK/resources.csv"
declare -A BASE_RSS BASE_FDS STARTED
for i in $NODES; do STARTED[$i]=$SECONDS; done
sample() {
  local i pid rss fds threads bytes now
  now=$(date +%s)
  for i in $NODES; do
    pid=${PID[$i]:-}
    [ -n "$pid" ] && [ -d "/proc/$pid" ] || continue
    rss=$(awk '/^VmRSS/ { print $2 }' "/proc/$pid/status")
    fds=$(ls "/proc/$pid/fd" | wc -l)
    threads=$(awk '/^Threads/ { print $2 }' "/proc/$pid/status")
    bytes=$(du -sb "$DATA/n$i" | cut -f1)
    echo "$now,$i,$pid,$rss,$fds,$threads,$bytes" >> "$WORK/resources.csv"
    if [ $((SECONDS - STARTED[$i])) -ge "$WARMUP" ]; then
      if [ -z "${BASE_RSS[$i]:-}" ]; then
        BASE_RSS[$i]=$rss BASE_FDS[$i]=$fds
        log "node $i baseline: rss ${rss} KiB, $fds open files, $threads threads"
      elif [ "$fds" -gt $((BASE_FDS[$i] * 2 + 200)) ]; then
        fail "node $i: $fds open files, baseline ${BASE_FDS[$i]} (a descriptor leak?)"
      elif [ "$rss" -gt $((BASE_RSS[$i] * 3 + 262144)) ]; then
        fail "node $i: rss $rss KiB, baseline ${BASE_RSS[$i]} KiB (a memory leak?)"
      fi
    fi
  done
}

end=$((SECONDS + DURATION)) next_chaos=$((SECONDS + CHAOS_EVERY)) events=0 last_sample=0
while [ "$SECONDS" -lt "$end" ]; do
  kill -0 "$CLIENT_JOB" 2>/dev/null || fail "the soak client stopped: $(tail -n 5 "$WORK/client.log")"
  [ -s "$WORK/violations" ] && fail "violations: $(head -n 5 "$WORK/violations")"
  if [ $((SECONDS - last_sample)) -ge 60 ]; then
    sample
    last_sample=$SECONDS
    tail -n 1 "$WORK/client.log" | grep -q sent= && log "client: $(tail -n 1 "$WORK/client.log" | cut -d' ' -f3-)"
  fi
  if [ "$SECONDS" -ge "$next_chaos" ]; then
    events=$((events + 1))
    i=$(( (RANDOM % 3) + 1 ))
    # Fault mix copied from Redpanda's FailureInjector (tests/rptest/services/failure_injector.py):
    # kill, terminate, suspend, and netem delay/loss/duplicate/corrupt when sudo tc is available.
    kinds="kill kill terminate suspend"
    [ "$NETEM" = 1 ] && kinds="$kinds netem"
    set -- $kinds; shift $((RANDOM % $#)); kind=$1
    case $kind in
      suspend)
        s=$((20 + RANDOM % 21))
        log "event $events: suspend node $i (SIGSTOP) for ${s}s"
        kill -STOP "${PID[$i]}"; sleep "$s"; kill -CONT "${PID[$i]}"
        ;;
      netem)
        log "event $events: netem on lo for 60s: delay 50ms 20ms, loss 2%, duplicate 1%, corrupt 0.1%"
        sudo -n tc qdisc add dev lo root netem delay 50ms 20ms loss 2% duplicate 1% corrupt 0.1%
        sleep 60
        sudo -n tc qdisc del dev lo root
        ;;
      *)
        if [ "$kind" = terminate ]; then
          log "event $events: clean restart of node $i"
          kill -TERM "${PID[$i]}" 2>/dev/null
          for _ in $(seq 300); do kill -0 "${PID[$i]}" 2>/dev/null || break; sleep 0.1; done
        else
          log "event $events: kill -9 node $i"
        fi
        node_kill "$i"
        sleep $((10 + RANDOM % 50))
        node_start "$i"
        wait_port "localhost:$(client_port "$i")" 600 || fail "node $i did not come back after event $events"
        STARTED[$i]=$SECONDS
        unset "BASE_RSS[$i]" "BASE_FDS[$i]"
        ;;
    esac
    next_chaos=$((SECONDS + CHAOS_EVERY))
  fi
  sleep 5
done

log "duration reached after $events chaos events: draining"
touch "$WORK/stop"
wait "$CLIENT_JOB"
rc=$?
log "client: $(tail -n 1 "$WORK/client.log")"
[ "$rc" = 0 ] || fail "the soak client found violations: $(head -n 5 "$WORK/violations" 2>/dev/null)"

log "PASS: soak ran ${DURATION}s with $events chaos events; no acked record lost, no duplicate, no leak"
