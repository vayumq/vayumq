#!/bin/bash
# Three brokers + PostgreSQL. Kill the CDC state leader during committed writes,
# restart it, then pause and resume the next leader to exercise live fencing.
# CDC_TEST_BIN points at an existing build (default target/release/vayu).
# PG_IMAGE defaults to postgres:17.
set -euo pipefail
source "$(dirname "$0")/lib-cluster.sh"

WORK=$(mktemp -d /tmp/vayu-cdc-cluster.XXXXXX)
DATA=$WORK/data
PG=vayu-cdc-test-${WORK##*.}
LOAD_PID=
cleanup() {
  local rc=$?
  trap - EXIT
  if (( rc != 0 )); then
    for log in "$WORK"/*.log; do
      if [ -f "$log" ]; then tail -60 "$log" >&2; fi
    done
  fi
  if [ -n "$LOAD_PID" ]; then
    kill "$LOAD_PID" 2>/dev/null || true
    wait "$LOAD_PID" 2>/dev/null || true
  fi
  nodes_kill_all || true
  if [ -s "$WORK/postgres.cid" ]; then
    if ! docker rm -f -v "$(cat "$WORK/postgres.cid")" >/dev/null; then rc=1; fi
  fi
  rm -rf -- "$WORK"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*" >&2; exit 1; }

# Check all seven ports together. Use 15432 for Postgres inside the container.
PB=$(python3 - <<'PYTHON'
import random
import socket
from contextlib import ExitStack

for base in random.sample(range(18000, 28000), 100):
    try:
        with ExitStack() as sockets:
            sockets.enter_context(socket.socket()).bind(("127.0.0.1", base + 1))
            for node in (1, 2, 3):
                for delta in (0, 1):
                    sock = sockets.enter_context(socket.socket())
                    sock.bind(("0.0.0.0", base + node * 100 + delta))
            print(base)
            break
    except OSError:
        continue
else:
    raise SystemExit("no free broker ports")
PYTHON
)
PEERS=1@127.0.0.1:$(internal_port 1),2@127.0.0.1:$(internal_port 2),3@127.0.0.1:$(internal_port 3)
VAYU=${CDC_TEST_BIN:-$VAYU}
[ -x "$VAYU" ] || fail "build vayu first or set CDC_TEST_BIN to an existing binary"
PG_PORT=$((PB + 1))
export PGPASSWORD=cdc-test-password VAYUMQ_AUTO_LEADER_REBALANCE_ENABLE=false
START_ARGS= LISTEN_PROTO= CLUSTER_LISTEN=
docker run --rm -d --cidfile "$WORK/postgres.cid" --name "$PG" \
  -e POSTGRES_USER=cdc -e POSTGRES_DB=app -e POSTGRES_PASSWORD="$PGPASSWORD" -e PGPORT=15432 \
  -p "127.0.0.1:$PG_PORT:15432" "${PG_IMAGE:-postgres:17}" -p 15432 -c wal_level=logical >/dev/null

psql() { docker exec -i "$PG" psql -X -q -v ON_ERROR_STOP=1 -p 15432 -U cdc -d app "$@"; }
value() { psql -Atc "$1"; }
retry() {
  local end=$((SECONDS + 60))
  until "$@"; do
    (( SECONDS < end )) || return 1
    sleep 0.2
  done
}
retry docker exec "$PG" pg_isready -q -h 127.0.0.1 -p 15432 -U cdc -d app || fail "Postgres did not start"
psql <<'SQL'
CREATE TABLE orders(id integer PRIMARY KEY, value integer NOT NULL);
CREATE TABLE audit(LIKE orders INCLUDING ALL);
CREATE TABLE progress(id integer PRIMARY KEY);
INSERT INTO orders VALUES (-1, 100);
SQL

for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
STATE=__vayu_cdc_state
rf3() {
  "$VAYU" topic describe "$1" -b "localhost:$(client_port "$2")" 2>/dev/null |
    awk -F'\t' '$3 == "Partition: 0" && $5 ~ /^Replicas: [0-9]+,[0-9]+,[0-9]+$/ && $6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/ { ok=1 } END { exit !ok }'
}
retry rf3 __vayu_cdc_connectors 1 || fail "connector topic did not reach RF=3 with a full ISR"
retry rf3 "$STATE" 1 || fail "state topic did not reach RF=3 with a full ISR"
empty=$("$VAYU" cdc list -b "localhost:$(client_port 3)")
[[ "$empty" == 'no connectors'* ]] || fail "unexpected initial config"

URL=postgres://cdc@127.0.0.1:$PG_PORT/app
if "$VAYU" cdc add shop "$URL" --tables ', ' -b "localhost:$(client_port 3)" >"$WORK/bad-input.log" 2>&1; then
  fail "accepted an empty table list"
fi
"$VAYU" cdc add shop "$URL" --tables public.orders,public.audit --topic-prefix inventory -b "localhost:$(client_port 3)"
leader=$(leader_of "$STATE" 0) || fail "no CDC leader"
streaming() { grep -q 'cdc shop: streaming from' "$WORK/n$1.log"; }
retry streaming "$leader" || fail "node $leader did not finish the initial snapshot"
audit_leader=$(leader_of inventory.public.audit 0) || fail "no leader for inventory.public.audit-0"
[ "$audit_leader" != "$leader" ] || fail "the audit output must exercise delivery to a remote partition leader"
for i in $NODES; do
  if [ "$i" != "$leader" ] && streaming "$i"; then fail "follower $i started streaming"; fi
done
slot_pid() { value "SELECT active_pid FROM pg_replication_slots WHERE slot_name = 'vayu_shop' AND active"; }
first_pid=$(slot_pid)
[ -n "$first_pid" ] || fail "expected one active PostgreSQL walsender"

# Each key has three committed transactions, with both destination topics in each.
load() {
  local key
  for ((key=$1; key<=$2; key++)); do
    printf 'BEGIN; INSERT INTO orders VALUES (%d,10); INSERT INTO audit VALUES (%d,10); COMMIT;\n' "$key" "$key"
    printf 'BEGIN; UPDATE orders SET value=20 WHERE id=%d; UPDATE audit SET value=20 WHERE id=%d; COMMIT;\n' "$key" "$key"
    printf 'BEGIN; DELETE FROM orders WHERE id=%d; DELETE FROM audit WHERE id=%d; INSERT INTO progress VALUES (%d); COMMIT;\n' "$key" "$key" "$key"
    echo 'SELECT pg_sleep(0.03);'
  done
}
confirmed() {
  [ "$(value "SELECT confirmed_flush_lsn >= '$1'::pg_lsn FROM pg_replication_slots WHERE slot_name = 'vayu_shop'")" = t ]
}
load 1 4 | psql >/dev/null
before_kill_lsn=$(value 'SELECT pg_current_wal_lsn()')
retry confirmed "$before_kill_lsn" || fail "initial owner did not confirm WAL through $before_kill_lsn"
load 5 100 >"$WORK/load.sql"
docker exec -i "$PG" psql -X -q -v ON_ERROR_STOP=1 -p 15432 -U cdc -d app <"$WORK/load.sql" >"$WORK/load.log" 2>&1 &
LOAD_PID=$!
loaded() { [ "$(value 'SELECT COALESCE(max(id), 0) FROM progress WHERE id <= 100')" -ge "$1" ]; }
retry loaded 10 || fail "workload did not begin"
[ "$(value 'SELECT max(id) FROM progress')" -lt 100 ] || fail "workload finished before kill"
victim=$leader
node_kill "$victim" || true
echo "Killed CDC leader node $victim with SIGKILL during writes"
load 101 110 | psql >/dev/null
takeover() {
  local n
  n=$(leader_of "$STATE" 0 "$1") && [[ "$n" != "$1" ]] && streaming "$n"
}
retry takeover "$victim" || fail "CDC did not resume after SIGKILL"
leader=$(leader_of "$STATE" 0 "$victim")
new_pid=$(slot_pid)
[[ -n "$new_pid" && "$new_pid" != "$first_pid" ]] || fail "Postgres slot did not move to a new walsender"
wait "$LOAD_PID"
LOAD_PID=
node_start "$victim"
wait_port "localhost:$(client_port "$victim")" 100 || fail "node $victim did not restart"
for topic in "$STATE" __vayu_cdc_connectors inventory.public.orders inventory.public.audit; do
  retry rf3 "$topic" "$leader" || fail "$topic did not return to a full ISR"
done
load 111 115 | psql >/dev/null

# Keep the old process alive while the controller changes the epoch, then resume it.
paused=$leader
paused_pid=$(slot_pid)
[ -n "$paused_pid" ] || fail "expected an active slot before pausing node $paused"
before_pause=$(wc -l <"$WORK/n$paused.log")
kill -STOP "${PID[$paused]}"
moved() { local n; n=$(leader_of "$STATE" 0 "$paused") && [ "$n" != "$paused" ]; }
retry moved || fail "state leadership did not move away from paused node $paused"
leader=$(leader_of "$STATE" 0 "$paused")
kill -CONT "${PID[$paused]}"
fenced() {
  local pid
  pid=$(slot_pid)
  [[ -n "$pid" && "$pid" != "$paused_pid" ]] &&
    tail -n "+$((before_pause + 1))" "$WORK/n$paused.log" | grep 'stopped __vayu_cdc_state-0 worker supervisor' >/dev/null
}
retry fenced || fail "the deposed worker on node $paused did not release the slot"
echo "State leadership moved from paused node $paused to node $leader and fenced the resumed worker"
load 116 120 | psql >/dev/null
end_lsn=$(value 'SELECT pg_current_wal_lsn()')
retry confirmed "$end_lsn" || fail "the new owner did not confirm WAL through $end_lsn"

# Poll until all changes are visible, then consume through the end without a
# message cap so any duplicate (including a second tombstone) fails.
for table in orders audit; do
  topic=inventory.public.$table
  capture() {
    local n
    n=$(leader_of "$topic" 0) || return
    "$VAYU" consume "$topic" --from-beginning --print-key --timeout-ms 1000 \
      -b "localhost:$(client_port "$n")" >"$WORK/$table.records" 2>"$WORK/$table.log" &&
      [ "$(wc -l <"$WORK/$table.records")" -ge "$expected" ]
  }
  # orders has one seeded snapshot row, audit's snapshot is empty.
  expected=480
  if [ "$table" = orders ]; then expected=481; fi
  retry capture || fail "$topic did not reach $expected records"
done

python3 - "$WORK" <<'PYTHON'
import collections
import json
import pathlib
import sys

for table in ("orders", "audit"):
    events = collections.defaultdict(list)
    for line in (pathlib.Path(sys.argv[1]) / f"{table}.records").read_text().splitlines():
        key, value = map(json.loads, line.split("\t", 1))
        if value is None:
            event = ("tombstone", None)
        else:
            assert value["source"]["table"] == table, value
            row = value["after"] or value["before"]
            assert row["id"] == key["id"], (key, value)
            event = (value["op"], row["value"])
        events[key["id"]].append(event)
    expected = {key: [("c", 10), ("u", 20), ("d", None), ("tombstone", None)] for key in range(1, 121)}
    if table == "orders":
        expected[-1] = [("r", 100)]
    for key in sorted(events.keys() | expected.keys()):
        assert events.get(key) == expected.get(key), (table, key, events.get(key), expected.get(key))
    print(f"PASS: {table}: {sum(map(len, events.values()))} records, every key in order with no gaps or duplicates")
PYTHON

"$VAYU" cdc remove shop -b "localhost:$(client_port "$paused")"
removed() {
  [ "$(value "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'vayu_shop'")" = 0 ] &&
    [ "$(value "SELECT count(*) FROM pg_publication WHERE pubname = 'vayu_shop'")" = 0 ]
}
retry removed || fail "remove did not drop the slot and publication on the current owner"
