#!/bin/bash
# Debezium proof: real Debezium connectors (PostgreSQL pgoutput and MySQL binlog) on a Kafka Connect
# worker (distributed mode) with VayuMQ as the only Kafka broker. Checks the initial snapshot,
# insert/update/delete (+ tombstone), a MySQL schema change through the schema history topic, and
# that after a Connect restart plus a kill -9 of the broker every change arrives exactly once.
# Starts its own broker (fresh data dir) and containers named vayu-dbz-*; removes them on exit.
#   PORT=9392 docs/proof/debezium.sh
# Exactly-once source support (exactly.once.source.support) stays at its default, disabled:
# it needs transactions, which VayuMQ does not have yet. Delivery is Connect's at-least-once.
set -eu
cd "$(dirname "$0")/../.."
PORT=${PORT:-9392}; B=localhost:$PORT
VAYU=${VAYU:-target/release/vayu}
CONNECT=quay.io/debezium/connect:3.7.1.Final
PG=postgres:17.12-alpine
MY=mysql:8.4.13
KAFKA=apache/kafka:4.3.1
REST=${REST_PORT:-9583}; PGPORT=55432; MYPORT=53306
W=$(mktemp -d "${TMPDIR:-/tmp}/vayu-dbz.XXXXXX")
# The broker runs from a private copy whose path has no "vayu" in it, so a `pkill vayu` aimed at
# other brokers on a shared machine can't stop it mid-proof (only this script's kill -9 may).
BIN=$(mktemp -d "${TMPDIR:-/tmp}/dbz-bin.XXXXXX"); cp "$VAYU" "$BIN/broker"
BPID=
cleanup() {
  rc=$?
  docker rm -f vayu-dbz-connect vayu-dbz-pg vayu-dbz-mysql >/dev/null 2>&1 || true
  [ -n "$BPID" ] && kill "$BPID" 2>/dev/null && { wait "$BPID" 2>/dev/null || true; }
  [ -n "${KEEP:-}" ] || rm -rf "$W"; rm -rf "$BIN"
  exit $rc
}
trap cleanup EXIT
FAIL=0
check() { if [ "$2" = "$3" ]; then echo "   ok   $1"; else echo "   FAIL $1"; echo "        want: $3"; echo "        got:  $2"; FAIL=1; fi; }

broker() {
  VAYUMQ_LISTEN=127.0.0.1:$PORT VAYUMQ_DATA_DIR=$W/data "$BIN/broker" start >>"$W/broker.log" 2>&1 &
  BPID=$!
  for _ in $(seq 50); do "$VAYU" -b $B topic list >/dev/null 2>&1 && return; sleep 0.2; done
  echo "broker did not start"; tail "$W/broker.log"; exit 1
}
worker() {
  docker run -d --rm --name vayu-dbz-connect --network host \
    -e BOOTSTRAP_SERVERS=$B -e GROUP_ID=vayu-dbz -e CONNECT_LISTENERS=http://localhost:$REST \
    -e CONFIG_STORAGE_TOPIC=dbz-configs -e OFFSET_STORAGE_TOPIC=dbz-offsets -e STATUS_STORAGE_TOPIC=dbz-status \
    -e CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=1 -e CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR=1 \
    -e CONNECT_STATUS_STORAGE_REPLICATION_FACTOR=1 -e OFFSET_FLUSH_INTERVAL_MS=1000 $CONNECT >/dev/null
  for _ in $(seq 120); do curl -sf "localhost:$REST/connectors" >/dev/null && return; sleep 1; done
  echo "worker did not start"; docker logs vayu-dbz-connect 2>&1 | tail -30; exit 1
}
put() { # retried: the worker answers 409 while it is still joining its group
  for _ in $(seq 60); do
    curl -sf -X PUT -H 'Content-Type: application/json' "localhost:$REST/connectors/$1/config" -d "$2" >/dev/null && return
    sleep 1
  done
  echo "could not create connector $1"; docker logs vayu-dbz-connect 2>&1 | tail -30; exit 1
}
running() { # connector and its task RUNNING
  for _ in $(seq 90); do
    [ "$(curl -s "localhost:$REST/connectors/$1/status" | grep -o '"state":"RUNNING"' | wc -l)" -ge 2 ] && return; sleep 1
  done
  echo "connector $1 not running:"; curl -s "localhost:$REST/connectors/$1/status"; echo; exit 1
}
dump() { "$VAYU" -b $B consume "$1" --from-beginning --print-key --timeout-ms 3000 2>/dev/null; }
wait_events() { for _ in $(seq 60); do [ "$(dump "$1" | wc -l)" -ge "$2" ] && return; sleep 1; done; }
# One token per record: op+id[:qty[:note]] for c/u/r, d+id for a delete, t+id for a tombstone.
tokens() { dump "$1" | python3 -I -c '
import json, sys
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t", 1)
    key = json.loads(k)["payload"]["id"]
    if v == "null": print(f"t{key}"); continue
    p = json.loads(v)["payload"]
    row = p["after"] or p["before"]
    t = p["op"] + str(row["id"])
    if p["op"] != "d":
        t += ":" + str(row["qty"])
        if row.get("note") is not None: t += ":" + row["note"]
    print(t)' | tr '\n' ' ' | sed 's/ $//'; }
# Source positions of the streamed (non-snapshot) events (postgres LSN, mysql GTID sequence number):
# total, distinct, increasing.
positions() { dump "$1" | python3 -I -c '
import json, sys
pos = []
for line in sys.stdin:
    v = line.rstrip("\n").split("\t", 1)[1]
    if v == "null": continue
    p = json.loads(v)["payload"]
    if p["op"] == "r": continue
    s = p["source"]
    pos.append(s["lsn"] if "lsn" in s else int(s["gtid"].rsplit(":", 1)[1]))
print(len(pos), len(set(pos)), "increasing" if pos == sorted(pos) else "unordered")'; }
pg() { docker exec vayu-dbz-pg psql -qAt -U postgres -c "$1"; }
my() { docker exec -e MYSQL_PWD=debezium vayu-dbz-mysql mysql -h127.0.0.1 -uroot inventory -e "$1"; }
both() { pg "$1"; my "$1"; }
offset() { curl -s "localhost:$REST/connectors/$1/offsets" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["offsets"][0]["offset"])'; }

echo "1. VayuMQ $("$VAYU" version 2>/dev/null | head -1) on $B (fresh data dir); $PG, $MY, $CONNECT"
broker
docker run -d --rm --name vayu-dbz-pg -p 127.0.0.1:$PGPORT:5432 -e POSTGRES_PASSWORD=postgres $PG -c wal_level=logical >/dev/null
docker run -d --rm --name vayu-dbz-mysql -p 127.0.0.1:$MYPORT:3306 -e MYSQL_ROOT_PASSWORD=debezium -e MYSQL_DATABASE=inventory $MY \
  --server-id=1 --log-bin=mysql-bin --binlog-format=ROW --gtid-mode=ON --enforce-gtid-consistency=ON >/dev/null
for _ in $(seq 120); do pg "select 1" >/dev/null 2>&1 && my "select 1" >/dev/null 2>&1 && break; sleep 1; done
both "CREATE TABLE orders (id INT PRIMARY KEY, item VARCHAR(20), qty INT)"
both "INSERT INTO orders (id,item,qty) VALUES (1,'apple',10),(2,'pear',20),(3,'fig',30),(4,'kiwi',40),(5,'plum',50)"
worker
echo "   worker: $(docker logs vayu-dbz-connect 2>&1 | grep -o 'exactly.once.source.support = [a-z]*' | head -1), Kafka $(docker logs vayu-dbz-connect 2>&1 | grep -o 'Kafka version: [0-9.]*' | head -1 | cut -d' ' -f3) clients"
TC='"topic.creation.default.replication.factor":"1","topic.creation.default.partitions":"1"'
put pg "{\"connector.class\":\"io.debezium.connector.postgresql.PostgresConnector\",\"plugin.name\":\"pgoutput\",
  \"database.hostname\":\"127.0.0.1\",\"database.port\":\"$PGPORT\",\"database.user\":\"postgres\",\"database.password\":\"postgres\",
  \"database.dbname\":\"postgres\",\"topic.prefix\":\"dbzpg\",\"table.include.list\":\"public.orders\",\"slot.name\":\"vayu_dbz\",$TC}"
put my "{\"connector.class\":\"io.debezium.connector.mysql.MySqlConnector\",\"database.hostname\":\"127.0.0.1\",
  \"database.port\":\"$MYPORT\",\"database.user\":\"root\",\"database.password\":\"debezium\",\"database.server.id\":\"5400\",
  \"topic.prefix\":\"dbzmy\",\"database.include.list\":\"inventory\",\"table.include.list\":\"inventory.orders\",
  \"schema.history.internal.kafka.bootstrap.servers\":\"$B\",\"schema.history.internal.kafka.topic\":\"dbzmy.schema-history\",$TC}"
running pg; running my
PT=dbzpg.public.orders; MT=dbzmy.inventory.orders
wait_events $PT 5; wait_events $MT 5
SNAP="r1:10 r2:20 r3:30 r4:40 r5:50"
echo "2. initial snapshot"
check "postgres $PT: 5 snapshot rows" "$(tokens $PT)" "$SNAP"
check "mysql    $MT: 5 snapshot rows" "$(tokens $MT)" "$SNAP"

echo "3. insert x3, update, delete (+ tombstone); mysql also ALTER TABLE ADD COLUMN, then an insert using it"
both "INSERT INTO orders (id,item,qty) VALUES (6,'lime',60)"; both "INSERT INTO orders (id,item,qty) VALUES (7,'date',70)"; both "INSERT INTO orders (id,item,qty) VALUES (8,'yuzu',80)"
both "UPDATE orders SET qty=11 WHERE id=1"; both "DELETE FROM orders WHERE id=2"
my "ALTER TABLE orders ADD COLUMN note VARCHAR(20)"; my "INSERT INTO orders VALUES (11,'nut',110,'hi')"
LIVE="c6:60 c7:70 c8:80 u1:11 d2 t2"
wait_events $PT 11; wait_events $MT 12
check "postgres: 6 change events" "$(tokens $PT)" "$SNAP $LIVE"
check "mysql:    7 change events" "$(tokens $MT)" "$SNAP $LIVE c11:110:hi"
echo "   sample postgres update event (Debezium JSON envelope):"
dump $PT | sed -n 9p | python3 -I -c 'import json,sys; k,v=sys.stdin.read().split("\t",1); p=json.loads(v)["payload"]; print("     key", json.loads(k)["payload"], "| op", p["op"], "| before", p["before"], "| after", p["after"], "| source.lsn", p["source"]["lsn"])'
SH=$("$VAYU" -b $B consume dbzmy.schema-history --from-beginning --timeout-ms 3000 2>/dev/null)
echo "   mysql schema history topic: $(echo "$SH" | wc -l) records, ALTER recorded: $(echo "$SH" | grep -c 'ADD COLUMN note')"
"$VAYU" -b $B consume $PT --from-beginning --print-key --timeout-ms 3000 2>/dev/null > "$W/vayu.txt"
docker run --rm --network host $KAFKA /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $B --topic $PT \
  --from-beginning --timeout-ms 10000 --formatter-property print.key=true --formatter-property key.separator=$'\t' 2>/dev/null > "$W/kcc.txt"
check "kafka-console-consumer reads the same $(wc -l < "$W/kcc.txt") records as vayu consume" "$(md5sum < "$W/kcc.txt")" "$(md5sum < "$W/vayu.txt")"
echo "   topics: $("$VAYU" -b $B topic list 2>/dev/null | sort | tr '\n' ' ')"

sleep 3 # let the offsets flush
echo "4. stored offsets: pg $(offset pg) | mysql $(offset my)"
echo "   stop the Connect worker, kill -9 the broker, change both databases while everything is down"
docker stop -t 30 vayu-dbz-connect >/dev/null
kill -9 $BPID; wait $BPID 2>/dev/null || true
both "INSERT INTO orders (id,item,qty) VALUES (9,'pea',90)"; both "UPDATE orders SET qty=33 WHERE id=3"
broker; worker; running pg; running my
echo "   broker and worker restarted, connectors restored: $(curl -s localhost:$REST/connectors)"
both "INSERT INTO orders (id,item,qty) VALUES (10,'oat',100)"; both "DELETE FROM orders WHERE id=4"
my "UPDATE orders SET note='bye' WHERE id=11"
AFTER="c9:90 u3:33 c10:100 d4 t4"
wait_events $PT 16; wait_events $MT 18
sleep 3 # anything duplicated would show up by now
check "postgres: 16 records, none missed or duplicated, no re-snapshot" "$(tokens $PT)" "$SNAP $LIVE $AFTER"
check "mysql:    18 records, none missed or duplicated, no re-snapshot" "$(tokens $MT)" "$SNAP $LIVE c11:110:hi $AFTER u11:110:bye"

echo "5. kill -9 the broker again with the worker running; change both databases while it is down"
kill -9 $BPID; wait $BPID 2>/dev/null || true
both "INSERT INTO orders (id,item,qty) VALUES (12,'bean',120)"; both "UPDATE orders SET qty=55 WHERE id=5"
sleep 5; broker
both "INSERT INTO orders (id,item,qty) VALUES (13,'corn',130)"
CRASH="c12:120 u5:55 c13:130"
wait_events $PT 19; wait_events $MT 21
sleep 5 # producer retries after the broker is back; anything duplicated would show up by now
echo "6. end state"
check "postgres: all 19 records exactly once, in commit order" "$(tokens $PT)" "$SNAP $LIVE $AFTER $CRASH"
check "mysql:    all 21 records exactly once, in commit order" "$(tokens $MT)" "$SNAP $LIVE c11:110:hi $AFTER u11:110:bye $CRASH"
check "postgres source.lsn of the 12 streamed events: distinct, increasing" "$(positions $PT)" "12 12 increasing"
check "mysql GTID of the 14 streamed events: distinct, increasing" "$(positions $MT)" "14 14 increasing"
check "worker kept its group member id across the broker kill -9 (UNKNOWN_MEMBER_ID replies)" \
  "$(docker logs vayu-dbz-connect 2>&1 | grep -c 'UNKNOWN_MEMBER_ID' || true)" "0"
echo "   stored offsets now: pg $(offset pg) | mysql $(offset my)"
if [ $FAIL = 0 ]; then
  echo "PASS: postgres 19/19 and mysql 21/21 records exactly once (snapshot, c/u/d, tombstones, schema change) across a worker restart and 2 broker kill -9s"
else
  echo "FAIL"
  for c in pg my; do curl -s "localhost:$REST/connectors/$c/status" | cut -c1-600; echo; done
  docker logs vayu-dbz-connect 2>&1 | grep -E 'ERROR|Exception' | tail -20 | cut -c1-400
  exit 1
fi
