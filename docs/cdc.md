# Built-in CDC: Postgres changes into topics

VayuMQ streams database changes into topics by itself: no Kafka Connect cluster, no Debezium
deployment, no extra process. One command adds a source; the broker snapshots the tables,
then streams every committed change, as Debezium-compatible JSON.

The admin API's `/metrics` (`vayu start --admin`) exports [Postgres WAL lag](../deploy/grafana/README.md#metric-reference)
for streaming connectors once the source and confirmed positions are available.

```sh
export PGPASSWORD=...            # in the broker's environment (or --password-file)
vayu start
vayu cdc add shop postgres://cdc@db.internal:5432/app --tables public.orders,public.payments
vayu cdc list
vayu consume shop.public.orders --from-beginning --print-key
```

## 1. Prepare Postgres (once)

| Setting | Why | How |
|---|---|---|
| `wal_level = logical` | logical replication | `ALTER SYSTEM SET wal_level = logical;` then restart Postgres (managed: RDS/Aurora `rds.logical_replication=1`, Cloud SQL `cloudsql.logical_decoding=on`, Azure `wal_level=logical`) |
| `max_replication_slots`, `max_wal_senders` >= 1 free each | one slot + one walsender per connector | defaults (10) are fine |
| a role with `REPLICATION` that owns the tables | slot creation needs REPLICATION; `CREATE PUBLICATION ... FOR TABLE` needs ownership | `CREATE ROLE cdc LOGIN REPLICATION PASSWORD '...'; ALTER TABLE orders OWNER TO cdc;` or have a DBA create the publication (below) and just `GRANT SELECT` |
| `pg_hba.conf` allows the role, auth `scram-sha-256` (default since Postgres 14) | MD5 is not supported | `host app cdc 10.0.0.0/8 scram-sha-256` |
| tables without a primary key: `REPLICA IDENTITY FULL` | Postgres itself rejects UPDATE/DELETE on a published table without a replica identity | `ALTER TABLE t REPLICA IDENTITY FULL;` |

If the role must not own the tables, a DBA creates the publication; VayuMQ uses an existing
`vayu_<name>` publication as is (and checks it contains the tables):

```sql
CREATE PUBLICATION vayu_shop FOR TABLE public.orders, public.payments;
```

Every problem is reported with the fix, in the broker log and in `vayu cdc list` (`state=error`),
and the connector retries with backoff (1 s .. 30 s) until it is fixed, e.g.:

```
error: Postgres wal_level is 'replica'; CDC needs wal_level=logical (ALTER SYSTEM SET wal_level = logical; then restart Postgres)
error: create replication slot (the user needs the REPLICATION attribute): Postgres: ERROR 42501: permission denied to create replication slot ...
error: create publication (the user must own the tables): Postgres: ERROR 42501: must be owner of table orders
```

## 2. Commands

```
vayu cdc add NAME URL --tables schema.t1,schema.t2 [--topic-prefix P] [--snapshot initial|never]
                      [--password-env VAR | --password-file PATH]
vayu cdc list
vayu cdc remove NAME
```

- `NAME`: lowercase letters, digits, `_`. The slot and the publication are `vayu_<NAME>`.
- `URL`: `postgres://user@host:port/db`, **without a password**: the config is stored in a
  topic, so a password in the URL is refused. The broker reads the password when it connects,
  from `--password-env VAR` (an environment variable of the broker), `--password-file PATH`
  (a file on the broker host) or, by default, the broker's `PGPASSWORD`. It is never logged.
- `--tables`: `orders` means `public.orders`.
- `--snapshot initial` (default): copy the existing rows first (op `r`), then stream. `never`:
  only changes made after `add`.
- Topics: `<prefix>.<schema>.<table>` (prefix defaults to NAME), one partition each, created by
  the connector.
- `remove` stops the connector and drops its replication slot and the publication if VayuMQ
  created it. Topics are kept. A removed slot no longer holds WAL in Postgres.

Connectors are stored in the compacted topic `__vayu_cdc_connectors` and run inside the broker;
they come back after a broker restart with nothing to configure. Progress lives in
`__vayu_cdc_state` and in Postgres' replication slot.

### Using a cluster

Run `vayu cdc add`, `list` and `remove` with `-b HOST:PORT` pointing to any live broker. Give
every broker access to the same Postgres server and credentials. If you use `--password-file`,
place it at the same path on each broker. The leader of `__vayu_cdc_state-0` starts one worker
per connector. When leadership moves, the old worker closes its Postgres connections and the
new leader takes over. Each source's PostgreSQL walsender holds a session advisory lock, which
it releases when its connection closes. Configure `wal_sender_timeout` to bound how long a
streaming PostgreSQL session can hold a slot after losing its network connection.
[PostgreSQL replication protocol](https://www.postgresql.org/docs/17/protocol-replication.html)

The two internal topics and the output topics CDC creates use the configured cluster replication
factor. A three-node cluster with replication factor 3 and `min.insync.replicas=2` can continue
after one broker dies. If there are too few in-sync replicas, CDC waits to make progress and
Postgres retains the WAL. Allow enough live brokers to create new topics at the configured
replication factor, and reserve `__vayu_cdc_connectors` and `__vayu_cdc_state` for CDC.

## 3. Event format

Same as Debezium's PostgreSQL connector with `JsonConverter` and `schemas.enable=false`, so
Debezium consumers work unchanged. Key = the primary key columns as JSON (`{"id":42}`);
null for a table without a primary key.

```json
{"before":null,
 "after":{"id":42,"customer":"asha","amount":"199.00","created":"2026-11-28T19:09:18.003727Z"},
 "source":{"version":"vayumq-0.0.1","connector":"postgresql","name":"shop","ts_ms":1795892958009,
           "snapshot":"false","db":"app","sequence":"[\"27551032\",\"27551080\"]","ts_us":1795892958009679,
           "ts_ns":1795892958009679000,"schema":"public","table":"orders","txId":798,"lsn":27551080,
           "xmin":null,"origin":null,"origin_lsn":null},
 "transaction":null,"op":"c","ts_ms":1795892958011,"ts_us":1795892958011000,"ts_ns":1795892958011000000}
```

| Change | Records |
|---|---|
| snapshot row | `op:"r"`, `source.snapshot:"true"` (`"last"` on the final row) |
| INSERT | `op:"c"` |
| UPDATE | `op:"u"`; `before` is the old row with `REPLICA IDENTITY FULL`, else null (as Debezium) |
| UPDATE of the primary key | `op:"d"` for the old key, tombstone, `op:"c"` for the new key |
| DELETE | `op:"d"` (`before` has the key columns, others null unless FULL), then a tombstone (key, null value) for compaction; no tombstone when the table has no key |
| TRUNCATE | not emitted (Debezium default `skipped.operations=t`), logged |

Values (checked against a real Debezium 3.7.1 event in the same database):

| Postgres | JSON |
|---|---|
| smallint, integer, bigint, oid | number |
| real, double | number; `"NaN"`, `"Infinity"` as strings |
| numeric, money | string, exact (Debezium `decimal.handling.mode=string`; numeric NaN is `"NAN"`) |
| boolean | true/false |
| text, varchar, char, uuid, json, jsonb, xml, enum, inet, ... | string (json/jsonb as its text, like Debezium's `io.debezium.data.Json`) |
| bytea | base64 string |
| date | days since 1970-01-01 |
| timestamp | epoch µs (epoch ms if precision <= 3) |
| timestamptz | ISO-8601 UTC string, fraction padded to the column precision: `"2026-02-01T00:00:00.000000Z"` |
| time | µs of the day (ms if precision <= 3) |
| timetz | ISO string in UTC: `"19:30:00.5Z"` |
| interval | µs, months as 365.25/12 days (Debezium MicroDuration) |
| arrays of the above | JSON arrays (nested for multi-dimensional; NULL elements as null) |
| unchanged TOASTed column in an UPDATE | `"__debezium_unavailable_value"` (Debezium's placeholder); the old value when REPLICA IDENTITY FULL sends it |
| infinity dates/timestamps, BC dates | the Postgres text (`"infinity"`) |

Schema changes: `ALTER TABLE ... ADD COLUMN` (and DROP/RENAME) shows up in the next events;
Postgres resends the table description and VayuMQ follows it. Debezium's `schemas.enable=true`
mode (schema inside each message) is not offered.

Differences from Debezium you may notice: `source.version` is `vayumq-<version>`;
`source.txId` is null on snapshot rows; `sequence[0]` is the previous transaction's commit LSN;
snapshot rows are not marked `"first"` / `"last_in_data_collection"`. Every record carries a
header `vayu-cdc-pos` (and snapshot rows `vayu-cdc-snap`) that VayuMQ uses for exactly-once.

## 4. Guarantees

- **Exactly once into VayuMQ.** Every committed change appears once, no change is lost and none
  is duplicated, across broker crashes (kill -9), Postgres crashes and restarts, and network
  drops, including a crash in the middle of the initial snapshot.
- **Order:** transactions in commit order; per table (topic) the total order of changes, so per
  key the order Postgres applied them. Rolled back transactions never appear.
- **Postgres keeps WAL only as long as needed.** The slot's `confirmed_flush_lsn` advances
  after VayuMQ has made the records durable, including replication in cluster mode. When
  idle it follows the server so WAL of other tables can be recycled.

How: each record's header holds its position in Postgres' commit order (commit LSN, index in
the transaction). After a restart, Postgres replays from the slot's confirmed position and
VayuMQ drops what the output topic already has. In a cluster, the leader first compare-and-appends
against the committed end of the state partition to fence stale writers. Before sending a batch
it records the batch, destination offset and Kafka producer identity in the state topic. A
successor replays any pending batch with the original producer and sequence before it resumes
from the slot. A batch already present at that offset is reused, including after the producer
cache has expired.

A crash during the snapshot resumes from a new snapshot after the last written primary key.
VayuMQ skips changes that the new snapshot already saw for the rows it covered, using
Postgres' snapshot visibility rule. Details in `src/cdc/mod.rs` and `src/cdc/postgres.rs`.

Proof, rerunnable: `docs/proof/cdc.sh` (210 000 snapshot rows, ~50 000 operations in multi-row
transactions with rollbacks and primary key changes, broker killed during the snapshot and
4 times while streaming, Postgres killed once; a confluent-kafka consumer checks every key).
For cluster failover, run `tests/cdc-cluster.sh` with an existing `target/release/vayu` or set
`CDC_TEST_BIN` to a debug build. It kills the state leader while Postgres
commits changes, restarts the broker, then pauses and resumes a live leader to test fencing.
It checks every change and tombstone in two output topics for gaps, duplicates and per-key order.

## 5. Limits (v0)

- Postgres only (MySQL next; Oracle, SQL Server, Db2 in enterprise). Postgres 10+ (tested 17).
- No TLS to Postgres yet (`sslmode=require`); run it on a private network or a tunnel.
- No MD5 password auth (SCRAM-SHA-256, cleartext over a trusted link, or trust).
- One partition per CDC topic (per-table total order). A topic must be written only by its
  connector.
- Cluster connectors share one state partition. Each batch is written twice, once as an intent
  in the state topic and once in the output topic. Atomic commits of output records and CDC
  source offsets would remove the intent write. The encoded batch limit is 16 MiB. Preserve both
  internal topics and the latest output records so CDC can resume from its durable positions.
- A table without a primary key: key null, no tombstones; a crash during *its* snapshot copies
  its rows again (at-least-once for that table's snapshot only).
- Adding tables to a running connector: remove and add it again (a new snapshot).
- A row larger than 16 MiB cannot be written (the CDC topic's max.message.bytes).
- If someone drops the slot in Postgres, or Postgres invalidates it (`max_slot_wal_keep_size`),
  the connector stops with an error rather than silently skipping changes: remove and add it.
- A connector that is stopped for long (broker down) keeps WAL in Postgres; watch disk, or set
  `max_slot_wal_keep_size`.
