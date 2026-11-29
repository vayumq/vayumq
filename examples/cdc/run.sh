#!/bin/bash
# Built-in Postgres CDC in one script: start Postgres (Docker) and a VayuMQ broker, add a CDC
# source, change some rows, and read the Debezium-format change events from the topic.
#   examples/cdc/run.sh            needs Docker and `vayu` on PATH (or VAYU=path/to/vayu)
# Env: PORT (broker, default 9093 so it does not clash with a broker on 9092), PGPORT (default 55432).
set -eu
PORT=${PORT:-9093} PGPORT=${PGPORT:-55432}
VAYU=${VAYU:-vayu}
PG=vayu-cdc-example-$$
DATA=$(mktemp -d)
cleanup() { [ -n "${BROKER:-}" ] && kill "$BROKER" 2>/dev/null; docker rm -f "$PG" >/dev/null 2>&1; rm -rf "$DATA"; }
trap cleanup EXIT

echo "1. Postgres with wal_level=logical on 127.0.0.1:$PGPORT"
docker run -d --name "$PG" -e POSTGRES_USER=cdc -e POSTGRES_PASSWORD=secret -e POSTGRES_DB=shop \
  -p "127.0.0.1:$PGPORT:5432" postgres:17.12-alpine -c wal_level=logical >/dev/null
until docker exec "$PG" pg_isready -q -U cdc -d shop 2>/dev/null; do sleep 0.5; done
sleep 1
psql() { docker exec -i "$PG" psql -X -q -v ON_ERROR_STOP=1 -U cdc -d shop "$@"; }
psql -c "CREATE TABLE orders(id int PRIMARY KEY, customer text, amount numeric(10,2))"
psql -c "INSERT INTO orders VALUES (1, 'asha', 199.00)"

echo "2. VayuMQ on 127.0.0.1:$PORT (the broker reads the Postgres password from PGPASSWORD)"
PGPASSWORD=secret VAYU_NO_ANIMATION=1 "$VAYU" start --listen "127.0.0.1:$PORT" --data-dir "$DATA" > "$DATA.log" 2>&1 &
BROKER=$!
until (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; do sleep 0.2; done
export VAYU_BOOTSTRAP=127.0.0.1:$PORT

echo "3. vayu cdc add: snapshot the table, then stream every change"
"$VAYU" cdc add shop "postgres://cdc@127.0.0.1:$PGPORT/shop" --tables public.orders
for _ in $(seq 60); do "$VAYU" cdc list | grep -q 'state=streaming' && break; sleep 0.5; done
"$VAYU" cdc list | grep -q 'state=streaming' || { "$VAYU" cdc list; echo "connector did not start streaming"; exit 1; }
psql -c "INSERT INTO orders VALUES (2, 'ravi', 42.50)"
psql -c "UPDATE orders SET amount = 249.00 WHERE id = 1"
psql -c "DELETE FROM orders WHERE id = 2"
sleep 1
"$VAYU" cdc list

echo "4. Change events in topic shop.public.orders (key, then Debezium-style JSON value):"
"$VAYU" consume shop.public.orders --from-beginning --print-key --max-messages 5 --timeout-ms 20000
