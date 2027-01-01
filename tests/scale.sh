#!/bin/bash
# Partition scale test: a 3-node cluster (RF 3) grown step by step to STEPS total partitions
# (default "1000 5000 10000"), in topics of PER_TOPIC partitions (default 100).
#
# At each step: create the topics, wait until every partition has a leader, write one acked record
# to every partition and read every one back, then record per node RSS, open files and threads.
# After the last step: restart every node cleanly (SIGTERM) and kill -9 one node, and time how long
# until every partition has a leader again and every record still reads back.
#
# Results: WORK/scale.csv (step, partitions, seconds to leaders, seconds to write+read, RSS MiB,
# open files, threads per node) and WORK/scale.log. Fails on any partition without a leader or any
# record that can't be read. Own ports (PORT_BASE 17092).
set -u
PORT_BASE=${PORT_BASE:-17092}
source "$(dirname "$0")/lib-cluster.sh"
STEPS=${STEPS:-"1000 5000 10000"} PER_TOPIC=${PER_TOPIC:-100}
WORK=${WORK:-$HOME/broker/work/scale-$(date +%Y%m%d-%H%M)}
DATA=$WORK/data
mkdir -p "$WORK" "$DATA"
LOG=$WORK/scale.log CSV=$WORK/scale.csv
log() { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }
trap nodes_kill_all EXIT
trap 'exit 130' INT TERM
fail() { log "FAIL: $*"; exit 1; }
sc() { py "$PY_IMAGE" python /t/scale.py "$1" "$BOOTSTRAP" s "${@:2}"; }

# Seconds until every partition of the test topics has a leader (gives up after LIMIT seconds).
until_leaders() {
  local want=$1 start=$SECONDS out
  while [ $((SECONDS - start)) -lt "${LIMIT:-900}" ]; do
    out=$(sc leaders 2>/dev/null | tail -1)
    [ "$out" = "$want $want" ] && { echo $((SECONDS - start)); return 0; }
    sleep 2
  done
  log "leaders after $((SECONDS - start))s: $out (want $want)"
  return 1
}

usage() { # per node: RSS MiB, open files, threads
  local i out=
  for i in $NODES; do
    local p=${PID[$i]:-}
    [ -n "$p" ] || { out="$out,-,-,-"; continue; }
    out="$out,$(($(awk '/VmRSS/{print $2}' /proc/"$p"/status) / 1024)),$(ls /proc/"$p"/fd | wc -l),$(ls /proc/"$p"/task | wc -l)"
  done
  echo "${out#,}"
}

log "scale: steps $STEPS, $PER_TOPIC partitions per topic, binary $("$VAYU" --version), $(nproc) cores, $(free -g | awk '/Mem/{print $2}') GiB RAM"
echo "step,partitions,leaders_s,write_read_s,n1_rss_mib,n1_fds,n1_threads,n2_rss_mib,n2_fds,n2_threads,n3_rss_mib,n3_fds,n3_threads" > "$CSV"
py_setup
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 150 || fail "node $i did not start"; done

made=0
for total in $STEPS; do
  topics=$((total / PER_TOPIC))
  log "step $total: creating topics $made..$((topics - 1))"
  sc create "$topics" "$PER_TOPIC" || fail "creating topics for $total partitions"
  made=$topics
  t=$(until_leaders "$total") || fail "not every partition got a leader at $total"
  start=$SECONDS
  sc write > /dev/null || fail "write at $total"
  read=$(sc read | tail -1)
  [ "$read" = "$total $total" ] || fail "read back $read at $total"
  wr=$((SECONDS - start))
  echo "$total,$total,$t,$wr,$(usage)" >> "$CSV"
  log "step $total: leaders in ${t}s, write+read in ${wr}s, usage $(usage)"
done

log "restart: SIGTERM every node, start again"
for i in $NODES; do kill "${PID[$i]}"; done
for i in $NODES; do wait "${PID[$i]}" 2>/dev/null; PID[$i]=; done
start=$SECONDS
for i in $NODES; do node_start "$i"; done
t=$(LIMIT=1800 until_leaders "$total") || fail "leaders after a clean restart"
log "clean restart: every partition led again after $((SECONDS - start))s"
echo "restart,$total,$((SECONDS - start)),-,$(usage)" >> "$CSV"

log "kill -9 node 2"
node_kill 2
start=$SECONDS
t=$(until_leaders "$total") || fail "leaders after kill -9 of node 2"
log "kill -9: every partition led again after ${t}s"
node_start 2
wait_port "localhost:$(client_port 2)" 300 || fail "node 2 did not come back"
read=$(sc read | tail -1)
[ "$read" = "$total $total" ] || fail "read back $read after restarts"
echo "kill9,$total,$t,-,$(usage)" >> "$CSV"
log "PASS: $total partitions, every record read back after a clean restart and a kill -9"
