#!/bin/bash
# Built-in Postgres CDC proof: exactly once under crashes.
#   docs/proof/cdc.sh                 (builds target/release/vayu if missing)
# 1. Postgres 17 (wal_level=logical) with 200k + 10k rows; a load generator runs multi-row
#    transactions (inserts, updates, deletes, primary-key changes, 5% rollbacks) the whole time.
# 2. `vayu cdc add` snapshots both tables while the load runs; the broker is kill -9'ed in the
#    middle of the snapshot (resumes from a new snapshot, see src/cdc/postgres.rs).
# 3. Streaming: the broker is kill -9'ed KILLS times and Postgres is killed and restarted once.
# 4. A confluent-kafka consumer reads the topics like a Debezium consumer and checks every key:
#    no change missed, none duplicated, per-key order, final state == Postgres, event counts ==
#    committed operations, envelope fields == a real Debezium 3.7.1 event.
# Env: PORT (9592), PGPORT (55442), KILLS (6), SNAPSHOT_KILL (1; 0 = let the snapshot finish, which
# also makes the per-table event counts == committed operations check exact), KEEP=1 keeps the work dir, CHUNKS (50), OPS (1000 per chunk), SEED.
set -u
T=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$T/../.." && pwd)
PORT=${PORT:-9592} PGPORT=${PGPORT:-55442} KILLS=${KILLS:-6} CHUNKS=${CHUNKS:-50} OPS=${OPS:-1000} SEED=${SEED:-$RANDOM}
PG_IMAGE=postgres:17.12-alpine PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2
PG=vayu-cdc-proof-pg-$$
B=127.0.0.1:$PORT
VAYU=${VAYU:-$ROOT/target/release/vayu}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-cdc.XXXXXX"); chmod 777 "$WORK"
BPID=
cleanup() {
  [ -n "$BPID" ] && kill -9 "$BPID" 2>/dev/null
  [ -n "${LOAD:-}" ] && kill "$LOAD" 2>/dev/null
  docker rm -f "$PG" >/dev/null 2>&1
  [ -z "${KEEP:-}" ] && rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
RANDOM=$SEED
[ -x "$VAYU" ] || (cd "$ROOT" && cargo build --release) || exit 1

psql() { docker exec -i "$PG" psql -X -q -v ON_ERROR_STOP=1 -U cdc -d app "$@"; }
wait_pg() { for _ in $(seq 120); do docker exec "$PG" pg_isready -q -U cdc -d app 2>/dev/null && psql -c 'select 1' >/dev/null 2>&1 && return 0; sleep 0.5; done; echo "postgres did not start"; exit 1; }
start_broker() {
  PGPASSWORD=cdcpw VAYU_NO_ANIMATION=1 "$VAYU" start --listen "$B" --data-dir "$WORK/data" >> "$WORK/broker.log" 2>&1 &
  BPID=$!
  for _ in $(seq 100); do (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && return 0; sleep 0.1; done
  echo "broker did not start"; tail "$WORK/broker.log"; exit 1
}
kill_broker() { kill -9 "$BPID"; wait "$BPID" 2>/dev/null; BPID=; }

echo "CDC proof: seed $SEED, $KILLS broker kills, 1 Postgres kill, $((CHUNKS * OPS)) load statements (those hitting no row and 5% rolled back change nothing), work dir $WORK"
docker run -d --name "$PG" -e POSTGRES_PASSWORD=pw -e POSTGRES_USER=cdc -e POSTGRES_DB=app -p "127.0.0.1:$PGPORT:5432" \
  "$PG_IMAGE" -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10 >/dev/null || exit 1
wait_pg
docker exec "$PG" psql -q -U cdc -d app -c "ALTER ROLE cdc PASSWORD 'cdcpw'" # cdc is the superuser here; a REPLICATION role that owns the tables is enough
psql <<'EOF'
CREATE SEQUENCE ids START 210001;
CREATE TABLE items(id bigint PRIMARY KEY, v int NOT NULL, balance bigint NOT NULL, note text, created timestamptz DEFAULT now());
CREATE TABLE accounts(id bigint PRIMARY KEY, v int NOT NULL, balance bigint NOT NULL, note text, doc jsonb, tags text[], big text);
CREATE TABLE oplog(id bigserial PRIMARY KEY, t text, kind text);
INSERT INTO items(id, v, balance, note) SELECT i, 1, i, 'snap' FROM generate_series(10001, 210000) i;
INSERT INTO accounts(id, v, balance, note, doc, tags, big) SELECT i, 1, i * 10, 'snap', '{"tier": "gold"}', ARRAY['a', 'b'],
  CASE WHEN i % 500 = 0 THEN (SELECT string_agg(md5(i::text || g::text), '') FROM generate_series(1, 100) g) END
  FROM generate_series(1, 10000) i;
EOF
python3 -I "$T/cdc_check.py" gen "$WORK" "$CHUNKS" "$OPS" "$SEED"

load() { # each chunk retried until it runs to the end (Postgres is killed once); oplog counts what committed
  for c in $(seq 0 $((CHUNKS - 1))); do
    until docker exec -i "$PG" psql -X -q -U cdc -d app < "$WORK/load-$c.sql" > /dev/null 2>> "$WORK/load.err"; do sleep 1; done
    echo "$c" > "$WORK/load.progress"
  done
}
load & LOAD=$!

start_broker
"$VAYU" -b "$B" cdc add proof "postgres://cdc@127.0.0.1:$PGPORT/app" --tables public.items,public.accounts,public.oplog || exit 1
if [ "${SNAPSHOT_KILL:-1}" = 1 ]; then
  for _ in $(seq 300); do grep -q "snapshot of [0-9]* tables" "$WORK/broker.log" && break; sleep 0.05; done
  sleep 0.5
  kill_broker
  echo "1. killed the broker 0.5 s into the snapshot of 210000 rows ($(grep -c 'snapshot of public' "$WORK/broker.log") of 3 tables done)"
  start_broker
fi

pg_killed=0
for k in $(seq "$KILLS"); do
  sleep "$((2 + RANDOM % 4)).$((RANDOM % 10))"
  kill_broker
  echo "2. kill -9 #$k (load chunk $(cat "$WORK/load.progress" 2>/dev/null || echo 0)/$CHUNKS)"
  start_broker
  if [ "$k" -eq $(((KILLS + 1) / 2)) ]; then # while the broker streams: it must reconnect by itself
    sleep 2
    docker kill -s KILL "$PG" >/dev/null; sleep 1; docker start "$PG" >/dev/null; wait_pg; pg_killed=1
    echo "3. killed Postgres (SIGKILL) under the streaming broker and started it again"
  fi
done
wait "$LOAD"; LOAD=
psql -c "BEGIN; INSERT INTO accounts(id, v, balance) VALUES (-1, 1, 0); INSERT INTO oplog(t, kind) VALUES ('accounts', 'c'); COMMIT;"
psql -At -F $'\t' -c "SELECT t, kind, count(*) FROM oplog GROUP BY 1, 2" > "$WORK/oplog.tsv"
for t in items accounts; do psql -At -F $'\t' -c "SELECT id, v, balance FROM $t" > "$WORK/$t.tsv"; done

resumed=$(grep -c "resuming snapshot" "$WORK/broker.log")
echo "4. snapshot resumed $resumed time(s) after a crash; verifying with confluent-kafka $CONFLUENT_KAFKA"
docker run --rm --network host -v "$T:/t:ro" -v "$WORK:/work" -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps "$PY_IMAGE" \
  sh -c "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA; python /t/cdc_check.py verify $B proof /work $resumed"
rc=$?
"$VAYU" -b "$B" cdc list
grep -E "ERROR|WARN" "$WORK/broker.log" | grep -v "retrying" | tail -5
[ "$rc" -eq 0 ] && [ "$pg_killed" -eq 1 ] && echo "PASS: CDC exactly once through $([ "${SNAPSHOT_KILL:-1}" = 1 ] && echo "1 kill during the snapshot, ")$KILLS broker kills while streaming and 1 Postgres kill" || { echo "FAIL"; exit 1; }
