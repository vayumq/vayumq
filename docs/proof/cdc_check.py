"""Helper for docs/proof/cdc.sh.

  python3 cdc_check.py gen WORK CHUNKS OPS_PER_CHUNK SEED   write WORK/load-N.sql (stdlib only)
  python3 cdc_check.py verify BOOTSTRAP PREFIX WORK         (needs confluent-kafka) check topics

Every committed operation also inserts a row into `oplog` in the same transaction, so oplog is
the exact list of applied changes even when Postgres is killed mid-load and a chunk is retried.
Each row has a version `v`: 1 on insert, +1 on every update, so a consumer can tell a missed
change (v jumps) from a duplicate (v repeats).
"""

import json
import random
import sys

TABLES = ["items", "accounts"]

# Field sets of a real Debezium 3.7.1 PostgreSQL event (JsonConverter, schemas.enable=false),
# captured from quay.io/debezium/connect:3.7.1.Final writing to VayuMQ.
DEBEZIUM_ENVELOPE = ["before", "after", "source", "transaction", "op", "ts_ms", "ts_us", "ts_ns"]
DEBEZIUM_SOURCE = ["version", "connector", "name", "ts_ms", "snapshot", "db", "sequence", "ts_us", "ts_ns",
                   "schema", "table", "txId", "lsn", "xmin", "origin", "origin_lsn"]


def gen(work, chunks, ops, seed):
    rnd = random.Random(seed)
    pick = "(SELECT floor(random() * (SELECT last_value FROM ids))::bigint + 1)"
    for c in range(chunks):
        out = []
        n = 0
        while n < ops:
            k = rnd.randint(1, 5)  # multi-row transactions
            stmts = []
            for _ in range(k):
                t = "accounts" if rnd.random() < 0.7 else "items"
                r = rnd.random()
                amount = rnd.randint(-1000, 1000)
                if r < 0.30:
                    stmts.append(f"WITH x AS (INSERT INTO {t}(id, v, balance, note) VALUES (nextval('ids'), 1, {amount}, 'n{c}') RETURNING 1) INSERT INTO oplog(t, kind) SELECT '{t}', 'c' FROM x;")
                elif r < 0.85:
                    stmts.append(f"WITH x AS (UPDATE {t} SET v = v + 1, balance = balance + {amount} WHERE id = {pick} RETURNING 1) INSERT INTO oplog(t, kind) SELECT '{t}', 'u' FROM x;")
                elif r < 0.97:
                    stmts.append(f"WITH x AS (DELETE FROM {t} WHERE id = {pick} RETURNING 1) INSERT INTO oplog(t, kind) SELECT '{t}', 'd' FROM x;")
                else:  # primary key change: delete + tombstone + create in the stream
                    stmts.append(f"WITH x AS (UPDATE {t} SET id = nextval('ids'), v = 1 WHERE id = {pick} RETURNING 1) INSERT INTO oplog(t, kind) SELECT '{t}', 'k' FROM x;")
            end = "ROLLBACK;" if rnd.random() < 0.05 else "COMMIT;"  # rolled back: must not appear
            out.append("BEGIN;\n" + "\n".join(stmts) + "\n" + end)
            n += k
        with open(f"{work}/load-{c}.sql", "w") as f:
            f.write("\n".join(out) + "\n")


def read_topic(bootstrap, topic):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "cdc-proof-check", "enable.auto.commit": False})
    tp = TopicPartition(topic, 0, 0)
    lo, hi = c.get_watermark_offsets(tp, timeout=10)
    c.assign([TopicPartition(topic, 0, lo)])
    out = []
    while len(out) < hi - lo:
        for m in c.consume(10000, timeout=5):
            if m.error():
                raise SystemExit(f"consume {topic}: {m.error()}")
            out.append((m.key(), m.value()))
    c.close()
    return out


def wait_sentinel(bootstrap, topic, timeout_s=180):
    """Until the sentinel row (id -1), written after all load, is in the topic."""
    import time
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "cdc-proof-wait", "enable.auto.commit": False})
    c.assign([TopicPartition(topic, 0, 0)])
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        for m in c.consume(10000, timeout=1):
            if not m.error() and m.key() == b'{"id":-1}':
                c.close()
                return True
    c.close()
    return False


def verify(bootstrap, prefix, work, resumed):
    errors = []
    ops = {}
    for line in open(f"{work}/oplog.tsv"):
        t, kind, n = line.split()
        ops[(t, kind)] = int(n)
    if not wait_sentinel(bootstrap, f"{prefix}.public.accounts"):
        print("FAIL: the final sentinel change never arrived")
        sys.exit(1)
    # oplog is captured too: its snapshot rows are the operations before the snapshot, its
    # streamed inserts the operations after it, so per (table, kind) the streamed oplog rows must
    # equal the streamed table events (each pair was written in one transaction).
    log = read_topic(bootstrap, f"{prefix}.public.oplog")
    log_keys = [json.loads(k)["id"] for k, v in log if v is not None]
    if len(log_keys) != len(set(log_keys)):
        errors.append(f"oplog topic: {len(log_keys) - len(set(log_keys))} duplicated rows")
    if len(log_keys) != sum(ops.values()):
        errors.append(f"oplog topic has {len(log_keys)} rows, Postgres {sum(ops.values())}")
    streamed = {}
    for k, v in log:
        e = json.loads(v)
        if e["op"] == "c":
            key = (e["after"]["t"], e["after"]["kind"])
            streamed[key] = streamed.get(key, 0) + 1
    totals = {"r": 0, "c": 0, "u": 0, "d": 0, "tombstone": 0, "events": 0}
    shape_checked = set()
    for t in TABLES:
        recs = read_topic(bootstrap, f"{prefix}.public.{t}")
        alive = {}  # id -> (v, balance)
        seen_dead = {}  # id -> waiting for tombstone
        count = {"r": 0, "c": 0, "u": 0, "d": 0, "tombstone": 0}
        for i, (k, v) in enumerate(recs):
            key = json.loads(k)["id"]
            if v is None:
                count["tombstone"] += 1
                if not seen_dead.pop(key, False):
                    errors.append(f"{t}: tombstone for {key} not right after its delete (record {i})")
                continue
            e = json.loads(v)
            op = e["op"]
            if op not in shape_checked:
                shape_checked.add(op)
                if list(e.keys()) != DEBEZIUM_ENVELOPE or list(e["source"].keys()) != DEBEZIUM_SOURCE:
                    errors.append(f"envelope of op {op} differs from Debezium's: {list(e.keys())} / {list(e['source'].keys())}")
            count[op] += 1
            row = e["after"] if op != "d" else e["before"]
            if row["id"] != key:
                errors.append(f"{t}: key {key} but row id {row['id']}")
            if op in ("r", "c"):
                if key in alive:
                    errors.append(f"{t}: {op} for {key} which already exists (duplicate) at record {i}")
                if op == "c" and row["v"] != 1:
                    errors.append(f"{t}: create of {key} with v={row['v']}")
                alive[key] = (row["v"], row["balance"])
                seen_dead.pop(key, None)
            elif op == "u":
                if key not in alive:
                    errors.append(f"{t}: update of missing {key} at record {i}")
                elif row["v"] != alive[key][0] + 1:
                    kind = "duplicate" if row["v"] <= alive[key][0] else "missed update"
                    errors.append(f"{t}: {kind}: {key} v {alive[key][0]} -> {row['v']} at record {i}")
                alive[key] = (row["v"], row["balance"])
            elif op == "d":
                if alive.pop(key, None) is None:
                    errors.append(f"{t}: delete of missing {key} at record {i}")
                seen_dead[key] = True
        # final state against the database
        db = {}
        for line in open(f"{work}/{t}.tsv"):
            i, ver, bal = line.split()
            db[int(i)] = (int(ver), int(bal))
        missing = [i for i in db if i not in alive]
        extra = [i for i in alive if i not in db]
        wrong = [i for i in db if i in alive and alive[i] != db[i]]
        if missing or extra or wrong:
            errors.append(f"{t}: state differs from Postgres: {len(missing)} rows missing, {len(extra)} extra, {len(wrong)} wrong (e.g. {(missing + extra + wrong)[:5]})")
        exp_c = streamed.get((t, "c"), 0) + streamed.get((t, "k"), 0)
        exp_u = streamed.get((t, "u"), 0)
        exp_d = streamed.get((t, "d"), 0) + streamed.get((t, "k"), 0)
        # After a resumed snapshot the oplog table and this table were split between different
        # snapshots, so the pairing only holds without a resume; the per-key version checks
        # above are what prove exactly-once in both cases.
        if not resumed and (count["c"], count["u"], count["d"]) != (exp_c, exp_u, exp_d):
            errors.append(f"{t}: events c/u/d = {count['c']}/{count['u']}/{count['d']}, operations committed after the snapshot say {exp_c}/{exp_u}/{exp_d}")
        if count["tombstone"] != count["d"]:
            errors.append(f"{t}: {count['d']} deletes but {count['tombstone']} tombstones")
        print(f"  {t}: {len(recs)} records: snapshot {count['r']}, create {count['c']}, update {count['u']}, delete {count['d']}, tombstone {count['tombstone']}; {len(db)} rows in Postgres, {len(alive)} rebuilt from the topic")
        for x in count:
            totals[x] += count[x]
        totals["events"] += len(recs)
    committed = sum(n for (t, k), n in ops.items())
    print(f"  committed operations in Postgres (oplog): {committed}, {sum(streamed.values())} of them after the snapshot; oplog topic {len(log)} records, 0 duplicated")
    if errors:
        for e in errors[:30]:
            print("  ERROR", e)
        print(f"FAIL: {len(errors)} problems ({totals['events']} records checked)")
        sys.exit(1)
    print(f"PASS: {totals['events']} records, 0 missed, 0 duplicated, per-key order intact "
          f"(snapshot {totals['r']}, c {totals['c']}, u {totals['u']}, d {totals['d']}, tombstones {totals['tombstone']}); "
          f"Debezium envelope fields match for ops {''.join(sorted(shape_checked))}")


if __name__ == "__main__":
    if sys.argv[1] == "gen":
        gen(sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]))
    else:
        verify(sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]))
