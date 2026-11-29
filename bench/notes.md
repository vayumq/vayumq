## How the tests are run

- Every broker runs in Docker on one bridge network, with its Kafka port published on `127.0.0.1`.
  All clients run with `--network host`, so every broker sits behind the same Docker port proxy. VayuMQ has
  no official image yet, so its release binary is mounted into the pinned `gcr.io/distroless/cc-debian13` base image.
- Each broker runs single-node, with its **default durability settings**. None is tuned for this test.
  Two brokers ack before fsync by default, so each also gets a second row with its fsync setting on:
  `redpanda-fsync` (`rpk cluster config set write_caching_default false`). The planned `iggy-persisted` row
  (`IGGY_KAFKA_TOPIC_DURABILITY=persisted`) is **skipped**: gateway 0.2.0 exits with "unknown Kafka gateway env var
  'IGGY_KAFKA_TOPIC_DURABILITY'". Only newer builds support it. Redpanda gets `--smp 4 --memory 2G` (the other brokers can use every
  core). It does not get the image's default `--overprovisioned` flag, because rpk expands that to
  `--unsafe-bypass-fsync=true` (visible in the broker's startup log). It does not get `--mode dev-container` either.
  For `redpanda-fsync`, the startup time includes the `rpk cluster config set` call.
- **Compatibility:** `BOOTSTRAP=localhost:PORT compat/run.sh`, with the raw per-scenario table below.
- **Throughput and latency:** `kafka-producer-perf-test` from `apache/kafka:4.3.1`, with RECORDS x 100-byte records,
  `acks=all`, a 3-partition topic and the Java client's defaults (idempotence on). A second run sets
  `batch.size=65536 linger.ms=10`. p99 is the producer's send-to-ack latency. The workload follows OpenMessaging
  Benchmark's `1m-10-topics-3-partitions-100b.yaml` (100 B, 3 partitions, max rate) scaled down to one topic and
  one producer, and its Kafka driver's `acks=all` (`reference/benchmark/driver-kafka/kafka-throughput.yaml`).
  It is not a full OMB run.
- **Safety:** `tests/crash.sh` with `CONTAINER=<broker containers>`. An idempotent `acks=all` librdkafka producer
  writes numbered messages while the broker's containers get `docker kill -s KILL` and `docker start` KILLS times.
  Then every acked message must be read back exactly once, in order, at the offset its ack reported.
  `docker kill` kills processes. It does **not** drop the OS page cache, so this test can't tell
  "fsync before ack" from "ack from page cache". Only a power-loss test (a VM, or dm-flakey/dm-log-writes)
  can. That is why the fsync column is listed separately: a PASS here proves less for a broker that doesn't fsync.
- **Simplicity:** image size is the sum of the stack's images, dependencies included (MinIO for AutoMQ,
  Postgres for Nisshi, the Iggy server under its Kafka gateway). Idle RSS is `docker stats` memory 10 s after the
  first produce, summed over the stack. Startup is wall-clock time from `docker run` of the first container to the
  first acknowledged `acks=all` produce, including waits for dependencies.

## Default fsync policy (what an `acks=all` ack means)

| Broker | Default | Source |
|---|---|---|
| VayuMQ | fsync (fdatasync) before ack, group commit | `DESIGN.md` ("Safe defaults (fsync before ack)"), `src/data.rs` `make_durable` |
| Apache Kafka | No fsync per write. `log.flush.interval.messages` and `log.flush.scheduler.interval.ms` default to `Long.MAX_VALUE`, so an ack means "in the page cache of every in-sync replica". Durability comes from replication, which a single node doesn't have. | `reference/kafka/server-common/.../ServerLogConfigs.java` |
| Redpanda | fsync before an `acks=all` ack unless write caching is on. The table shows `write_caching_default` as queried from the running broker with `rpk` (black box). With this image and these flags it came back `true`, so acks come before fsync. An earlier run used the image's default `--overprovisioned`, which adds `--unsafe-bypass-fsync=true`, and lost 1,509 acked messages to kill -9. That run is not in the table. | runtime query, broker startup log |
| AutoMQ | Ack after the write-ahead log is written to object storage. Here that is a single-drive MinIO container, as in AutoMQ's own `docker/docker-compose.yaml`. | `reference/automq/docker/docker-compose.yaml` |
| Nisshi (ex-Tansu) | Postgres engine, which the project recommends for production. Each write is a Postgres commit (fsync with the default `synchronous_commit=on`). With the SQLite engine it would be `synchronous=normal` (no fsync per commit, `nisshi-storage-sql/src/lite.rs`). | `reference/tansu/docs/storage.md` |
| Iggy Kafka gateway | Topic durability defaults to `replicated`, which waits for commit "without an additional stable-storage barrier". `persisted` (`IGGY_KAFKA_TOPIC_DURABILITY`) adds one. | `reference/iggy/core/server/config.toml`, `reference/iggy/docs/gateways/kafka.mdx` |

## Licensing: may benchmark results be published? ("DeWitt clause")

Private use is fine in every case. What we found about publishing results:

| Broker | License of the tested image | Benchmark-publication restriction? |
|---|---|---|
| Apache Kafka | Apache-2.0 | None. Apache-2.0 has no such clause. |
| Redpanda | Community Edition is BSL 1.1 (per RCL section 2(a)), and enterprise features are under the Redpanda Community License (RCL). | None found in the BSL (`github.com/redpanda-data/redpanda/blob/dev/licenses/bsl.md`) or the RCL (`.../licenses/rcl.md`). The RCL's section 15 lets the software send usage and performance data to Redpanda, but doesn't restrict publication. The BSL Additional Use Grant only forbids offering a "Streaming or Queuing Service" to third parties. The separate Redpanda Enterprise/EULA page could not be retrieved (404), so it is **unverified**. The image ships no license file. Check redpanda.com/legal before publishing. |
| AutoMQ | Apache-2.0 (`reference/automq/LICENSE`) | None. |
| Nisshi / Tansu | Apache-2.0 (`reference/tansu/LICENSE`) | None. |
| Apache Iggy | Apache-2.0 (`reference/iggy/LICENSE`) | None. The project runs a public benchmark dashboard itself. |

Not legal advice. Recheck the licenses at the pinned versions before publishing.
