# Changelog

All notable changes to VayuMQ are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html) (pre-1.0: a minor version may break things).

## [Unreleased]

## [0.9.2] - 2027-01-02

### Fixed

- After a whole-cluster crash (every node killed or a power cut), partitions came back without a
  leader, and in rare cases a replica missing the last acknowledged records was elected, so
  those records were cut from the others (found by Jepsen's queue test with skewed clocks and
  `kill` of all nodes). A crashed node took itself out of every ISR, a rule meant for brokers
  that ack before fsync; VayuMQ fsyncs before every ack by default, so it now applies only to
  topics with `flush.messages` above 1. Needs metadata level 15, finalized after a rolling
  upgrade; once finalized a node can't go back to 0.9.1.

### Added

- `tests/kill-all.sh`: kill -9 every node at once (or one, then the rest), restart them in a
  random order, many rounds, under an acks=all producer; every acked record must be read back.

## [0.9.1] - 2027-01-02

### Fixed

- Clusters with thousands of partitions recover after a node crash. Before, at 5,000 or more
  partitions the ISR updates after a crash queued up at the controller one by one, heartbeats
  waited behind them and healthy nodes were fenced, so partitions stayed without a leader.
  Now each node sends its ISR changes in one batch every 250 ms, with at most one in flight
  per partition (like Apache Kafka®'s AlterPartition), and a follower that follows 500 or
  more partitions from one leader fetches them in one request (Kafka's replica fetcher).
  Tested at 10,000 partitions. Needs metadata level 14, finalized after a rolling upgrade;
  once it is finalized a node can't go back to 0.9.0.
- `vayu bench` works against a cluster: producers and consumers connect to each partition's
  leader (at least one of each per leader), as Kafka clients do. Before, it sent everything
  to the first address and stopped with "topic has no leader".

### Added

- `tests/scale.sh`: partition-count test with a restart and a `kill -9`.
- `tests/crash.sh` with `POWERCUT=1`: power cuts with LazyFS (`tests/powercut/`).
- `tests/soak.sh`: pauses (SIGSTOP), SIGTERM and, with `NETEM=1`, a lossy network, as well as
  `kill -9`.

## [0.9.0] - 2026-12-28

### Added

- The admin port's `/v1/overview` says whether auto-repair is on (`auto_repair_after_secs`).
- `-b` of the client commands takes several addresses with commas between them, like Kafka's
  tools. The first that answers is used.
- S3 topics (`--config vayu.storage=s3`, Apache Kafka's KIP-1150 diskless topics): records are
  written to the object store, not to broker disks, and not replicated between brokers. Any
  broker takes produce and serves fetches for any partition; each broker uploads one object per
  250 ms for all partitions, and a Raft commit assigns offsets before the produce is answered.
  No transactions yet. Needs a cluster with `--remote-storage-bucket` and metadata level 12.
  [S3 topics](docs/s3-topics.md)

### Fixed

- Terraform (Mongey/kafka provider) showed `min.insync.replicas` drift on every plan for topics
  with two or more replicas, and its next apply removed the setting, leaving acks=all at 1. The
  cluster's default of 2 is now a cluster default instead of a stored topic override, so
  DescribeConfigs no longer lists it as one and a full AlterConfigs keeps it.
- The automatic `min.insync.replicas` counts only the copies already in place, so moving a
  partition or adding a copy no longer refuses acks=all produces while the new copy catches up.

### Changed

- The documentation moved to https://docs.vayumq.com. Old links redirect.
- No prebuilt binary for Intel Macs any more: use the Docker image there. Apple silicon Macs and
  Linux (x86_64, aarch64) keep their binaries.

## [0.8.1] - 2026-12-27

### Performance

- Less broker CPU per produced byte with acks=all: fsyncs run on a few threads per data dir that
  serve every partition in it, instead of one blocking-pool task per fsync, and a produce no
  longer starts a task per partition. Follower fetch replies are no longer copied on either side.
  On AWS (3 x i4i.xlarge, OpenMessaging Benchmark, acks=all, RF 3, 1 KB records) at the maximum
  of about 530 MB/s: broker CPU 75.6% instead of 92.5% for the same throughput, publish p99.9
  673 ms instead of 945 ms. At 300 MB/s about 4% less CPU; at 50 MB/s latency the same. Still
  fsync before ack. [Performance notes](docs/performance.md)

### Testing

- The compat suite also runs Java clients 2.8, 3.0, 3.6 and 3.7 and librdkafka 1.9, and a
  transaction scenario; it fails on 0.7.0 (Java 3.6 and 3.7) and passes on this release.
- `tests/commit-order.sh`: one consumer's pipelined offset commits are applied in order, also
  with the group coordinator killed.
- `tests/tiered-storage.sh` can run against a real S3 bucket (`S3_BUCKET`, `S3_REGION`).

### Fixed

- A panic in an fsync thread now stops the broker (as an fsync failure does) instead of leaving
  produce requests waiting.
- `vayu cluster add-node` and `remove-node` could fail with INVALID_REQUEST ("has to forward
  request to: None") when the controller changed during the command; they now retry on the new
  controller until the usual timeout.

## [0.8.0] - 2026-12-27

### Added

- Kafka Streams groups (KIP-1071, `group.protocol=streams` in Kafka Streams 4.x): the broker
  assigns tasks with Kafka's sticky task assignor and creates the app's internal topics;
  StreamsGroupHeartbeat, StreamsGroupDescribe and `kafka-streams-groups.sh` work. New optional
  flags `--group-streams-session-timeout-ms`, `--group-streams-heartbeat-interval-ms` and
  `--group-streams-num-standby-replicas`. A cluster offers it once every node runs this version
  (metadata level 10). [Consumer groups](docs/consumer-groups.md#streams-groups-kip-1071)
- Tiered storage (KIP-405): with `vayu start --remote-storage-bucket ...` (S3 or an
  S3-compatible store), topics with `remote.storage.enable=true` copy closed segments to the
  bucket and keep only `local.retention.ms` / `local.retention.bytes` on disk. Fetch and
  ListOffsets below the local log read from the bucket; the `earliest-local` and `latest-tiered`
  offsets work. Remote segment metadata is in the Raft metadata,
  fenced by leader epoch (metadata level 11). [Tiered storage](docs/tiered-storage.md)
- Named listeners with their own advertised addresses, as Kafka's `listeners`,
  `advertised.listeners` and `listener.security.protocol.map`: `--listen
  INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094 --advertised-listeners
  INTERNAL://pod-0.svc:9092,EXTERNAL://lb.example.com:31094 --listener-security-protocol-map
  INTERNAL:PLAINTEXT,EXTERNAL:SASL_SSL`. Clients get every broker's address for the listener they
  connected to (Metadata, DescribeCluster, FindCoordinator, share fetch hints). The old
  `--advertised-host` and `--advertised-port` work as before. No new metadata level.
  [Replication](docs/replication.md#listeners-and-advertised-addresses)

### Fixed

- Java clients older than 3.9 (for example 3.6 and 3.7) dropped the connection right after
  ApiVersions: below v4 the broker now leaves out supported features whose minimum is 0, as Apache
  Kafka does (KAFKA-17492).
- With several listeners, clients of the second and later listeners got the other brokers'
  first-listener port; each listener now gives its own port for every broker.
- Offset commits timed out under load (consumers calling `commitAsync` after every poll, as the
  OpenMessaging Benchmark does): each commit waited for a full replicated, fsynced write of its
  own, one after another, and one connection's commits were handled one at a time. Commits
  that arrive while a write is in flight now go out together in the next write (group commit,
  as Kafka's coordinator does), and a connection's commits queue as they are read. Each commit
  is still answered only once it is durable. On a 3-node test cluster on one machine: about 170
  commits/s and over 100,000 client timeouts in 4 minutes before, 650 to 750 commits/s and none
  after (`tests/commit-storm.sh`).

## [0.7.0] - 2026-12-26

### Added

- Broker-only nodes: `vayu cluster add-node ID ADDR --broker-only` adds a node that stores and
  serves partitions but never votes or becomes controller (Kafka's `process.roles=broker`), so
  large clusters keep a 3- or 5-voter quorum. `add-node` promotes it, `--broker-only` on a voter
  demotes it. Metadata level 9. [Replication](docs/replication.md#broker-only-nodes)
- Several data dirs per broker: `vayu start --data-dirs /disk1/vayu,/disk2/vayu` (Kafka's
  `log.dirs`, JBOD). Partitions spread over the dirs, `kafka-log-dirs.sh` and
  `kafka-reassign-partitions.sh` with `log_dirs` show and move replicas between them online, and
  a failing disk takes only its partitions offline: they are led elsewhere while the broker keeps
  serving the rest. One dir works and is stored as before. [Replication](docs/replication.md#several-data-dirs-jbod)
- SASL GSSAPI (Kerberos) for Kafka clients, with `--sasl-kerberos-keytab`,
  `--sasl-kerberos-principal` and `--sasl-kerberos-principal-to-local-rules` (Kafka's
  `DEFAULT` and `RULE:` forms). In the Kerberos builds: `vayu-<target>-kerberos.tar.gz` for
  Linux and the `<version>-kerberos` image (MIT krb5), or `--features gssapi`.
  [Security](docs/security.md#kerberos-gssapi)
- `request_percentage` client quota (KIP-124): request handling time per user or client id,
  throttled with `throttle_time_ms`. A cluster takes it once every node runs 0.7 (metadata
  level 9). [Security](docs/security.md#client-quotas)
- `controller_mutation_rate` client quota (KIP-599): partitions created or deleted per second,
  `THROTTLING_QUOTA_EXCEEDED` for clients that support it. Metadata level 9.
- Delegation tokens (KIP-48): create, renew, expire and describe them, and log in with one over
  SCRAM. Off until `--delegation-token-secret-key` is set; metadata level 9.
  [Security](docs/security.md#delegation-tokens)
- `vayu start --durability-log journal` (default `partition`, unchanged): batches acked with
  fsync before ack also go to one journal per node, and only that file is fsynced before the
  ack, once for all partitions in a round. While more than 8 produce requests wait for their
  ack, new batches skip the journal and are acked by their partition's own fsync, as in
  `partition` mode: under load the journal would only make the disk write every byte twice.
  Segments are fsynced in the background; the journal is replayed on start. On one laptop disk
  (8 partitions, 1 KB records, acks=all, median of 3): +38% at in-flight 1, +44% at in-flight 5,
  and the same as `partition` with 20 producers (673 vs 690 MB/s, within noise; 360 vs 604
  before the skip). [Design](docs/design/journal.md)
- Eligible leader replicas (KIP-966): replicas that leave the ISR while it is below
  min.insync.replicas stay electable, so a partition whose ISR empties gets a leader from them
  without data loss; a crashed node leaves them on restart. Metadata level 9.
  [Replication](docs/replication.md#eligible-leader-replicas-kip-966)

### Fixed

- A new cluster serves at its metadata level from the start. It used to serve at level 0 for
  about 1.5 s, refusing level-gated changes such as the replication throttle with
  `UNSUPPORTED_VERSION`. A founding node on an older binary holds the starting level down.
  [Replication](docs/replication.md#rolling-upgrades-metadata-level)
- `vayu mcp` reads of a partition (consume, search, describe, group offsets) retry for up to
  2 s when its leader answers NOT_LEADER_OR_FOLLOWER, as Kafka clients do. A node that had just
  joined could lead a partition for a moment before it may serve it, and the tool failed.
- librdkafka clients (checked with kcat) can log in with SASL: SaslHandshake v0 is listed
  and served (bare tokens after it, as Kafka). librdkafka skipped the handshake on brokers
  without v0 and failed.

## [0.6.0] - 2026-12-25

Speed and hardening release, and the broker becomes one focused program. The web console, Postgres
CDC and the Helm chart move to their own repositories, MCP runs as its own process, and the Kafka
client the CLI uses is its own crate. Plaintext fetches are zero-copy, compressed produce uses less
CPU, and idle consumers cost less. A fourth audit against Apache Kafka's code fixed how the broker
handles idle, slow and hostile connections. New topic configs (`compression.type`, `flush.messages`,
`flush.ms`) turn on at metadata level 8, once every node runs 0.6; until then a node can go back to
0.5. 0.5.0 -> 0.6.0 with rollbacks is tested under load.

### Performance

Measured on one 8-core laptop, median of 3 interleaved runs:

- Zero-copy fetch with sendfile on plaintext connections on Linux (Kafka's `transferFrom`):
  20 consumers read 1,140 MB/s instead of 909, with about 10% of the broker CPU (2.1 s instead of
  21.3 s). TLS, SASL and macOS keep the copying path.
- Fetch reads no longer zero the buffer before reading the file: 36% less broker user CPU (6.5 s to 4.2 s).
- A fetch waiting for data wakes only when its own partitions get records: with 200 idle consumers
  the broker used 2.6 s of CPU instead of 5.8 s during a 500k-record run.
- LZ4 batches from Java clients are validated with a faster block reader: 1,251 MB/s instead of
  1,122 in fast mode, with 37% less broker user CPU. Batches are still stored as sent.

### Added

- Topic config `compression.type`, as in Apache Kafka®: batches in another codec are stored recompressed
  in the topic's codec. `compression.gzip.level` and `compression.zstd.level` set the level.
- Read-only HTTP admin API with `vayu start --admin [ADDR]` (default `127.0.0.1:9644`):
  Prometheus `/metrics` and JSON `/v1/overview`, `/v1/schedule` and `/v1/live` (1 s traffic and
  produce latency samples). [Security](docs/security.md#http-admin-api)

### Changed

- Dependencies updated (apache-avro 0.23, rmcp 3.15, hyper-rustls 0.27.11, tracing, libc). Schema
  Registry and HTTP Proxy now refuse an Avro decimal given as an empty string.

- `vayu --tls` without `--ca` now trusts the public CAs (webpki-roots) instead of failing.
- The web console no longer runs inside the broker (0.6). It is being rewritten as a separate
  program (vayumq/console). `vayu start --console`, `--console-allow-writes`,
  `--console-insecure-no-auth`, `--console-config` and `VAYU_CONSOLE_CONFIG` are gone and
  `vayu start` refuses them. Prometheus `/metrics` moved to `vayu start --admin`: scrape port
  9644 instead of the console's 9080, with the same login, TLS and Describe-on-cluster rules
  (`--admin-insecure-no-auth` replaces `--console-insecure-no-auth`). The Schemas page and
  decoded schema records went with the in-broker console.
  Helm: `admin.enabled` and `admin.insecureNoAuth`
  replace `console.*`, and the ServiceMonitor scrapes the `admin` port.
- `vayu console` is gone: the console is now `vayu-console` ([vayumq/console](https://github.com/vayumq/console)).
  `vayu console` prints where it went and exits 1.
- The Helm chart moved to its own repo, vayumq/helm-charts (0.6), with its history.
- MCP no longer runs inside the broker (0.6). `vayu start --mcp`, `--mcp-allow-writes`,
  `--mcp-audit-log` and `VAYUMQ_MCP_AUDIT_LOG` are gone and `vayu start` refuses them. Run
  `vayu mcp --http 127.0.0.1:9090 --bootstrap HOST:9092` instead, with `--allow-writes` and
  `--audit-log FILE`. It connects with the global TLS and SASL flags. With SASL, each HTTP
  request's Basic user and password become that user's own cluster login, so ACLs apply per
  user as before. MCP tool calls no longer go to the broker's `--audit-log` or `__vayu_audit` topic, only to
  `vayu mcp --audit-log`. The console no longer shows an MCP address.
- Postgres CDC no longer runs inside the broker (0.6). It is now VayuMQ Connect
  (vayumq/connect, `vayu-connect`). `vayu cdc` prints where it went and exits 1, and
  `vayu_cdc_lag_bytes` is gone from `/metrics`. On upgrade, connectors stop with their
  replication slots kept; `vayu-connect` imports their position and continues without a new
  snapshot ([docs/cdc.md](docs/cdc.md)). `__vayu_cdc_connectors` and `__vayu_cdc_state` stay
  readable, and the broker refuses produce, DeleteTopics and DeleteRecords on them.

### Fixed

- `vayu mcp --http` with SASL: after 256 distinct logins every new one got 503 until a restart.
  The least recently used login is now dropped instead, and a kept login is checked with the
  cluster again after 5 minutes, so a changed password stops working.
- Rolling upgrade from 0.5: `flush.messages` and `flush.ms` are now refused with INVALID_CONFIG
  until metadata level 8, like `compression.type`. Before, 0.5 nodes could not create such a topic.
- Schema Registry: a JSON Schema with many patternProperties compiled every pattern again for each
  property it checked, without counting the work, which could hold up every registry request for
  minutes. Patterns are now compiled once and each one tried counts toward the comparison limit.
- HTTP Proxy: a subscribe that raced a DELETE of its consumer instance (or its idle expiry) could
  start a group member nobody could reach or stop, which held its partitions until a restart.
  Requests now check under the instance lock that the instance still exists.
- HTTP Proxy: a consumer whose position was on a transaction marker, or on a batch emptied by
  compaction, followed by a batch over 1 MiB never moved on and got no records again. The position
  now moves past every whole batch a fetch returns.
- HTTP Proxy: a produce request whose records for one partition added up to more than the topic's
  max.message.bytes failed for every record with MESSAGE_TOO_LARGE. Records are now sent in
  batches that fit the topic's limit, at most 512 KiB.
- Consumer groups: when a restarted static member took over its old member id in a stable classic
  group, the change was not written, so after a coordinator restart or failover the fenced old
  process could commit offsets again. The change is now written before the JoinGroup is answered.
- Scheduler: after the wall clock stepped back, a scheduled record that was read but not yet
  delivered could be deleted by log cleanup and lost on a crash. Cleanup now keeps it.
- Schema Registry: JSON Schema compatibility ignored `enum` and `const` when `type` was also set,
  so removing an enum value from a typed field passed BACKWARD. They are now compared for every type.
- HTTP Proxy: nothing limited how many consumer instances a client could create, and each
  subscribed one is a group member. A proxy now holds at most 10,000 instances, 1,000 per user,
  and answers 429 past that.
- Tests: the OAUTHBEARER failure log test sometimes missed its log lines when another test logged
  the same line first.
- Replication: a follower whose append failed partway through a fetch reply reported the batches
  it had written to the leader without fsyncing them first, so the leader could count them as
  replicated. They are now fsynced, and a follower whose partition went offline stops fetching.
- Compaction: on a compact-only topic the list of aborted transactions was never pruned, so it
  grew with every abort and was rewritten into every checkpoint. Compaction now drops entries
  whose data it removed.
- InitProducerId wrote the producer id file with two fsyncs for every new producer, holding
  the transaction coordinator's locks, so many producers starting at once stalled other
  requests. Ids are now reserved 1000 at a time, as Kafka does.
- Fetch sessions: when the 1,000 session slots were full, each new session evicted the least
  recently used one, so a client opening sessions in a loop sent every consumer back to full
  fetches. As in Kafka, a new session now only replaces one idle for over 2 minutes, or a
  smaller one older than that; otherwise it is answered without a session.
- Replication: a follower told its log diverged could truncate after it had just become the
  leader, cutting the new leader's log and its new epoch, so other followers could not catch
  up. Truncation now only runs while the node still follows in the epoch it fetched in.
- Replication: a fenced broker (or one in controlled shutdown) that kept fetching could hold a
  partition's high watermark back as a replica about to join the ISR. As in Kafka, fenced
  brokers are no longer eligible to join.
- Consumer groups: an offset commit checked just before a rebalance completed could still be
  written after it, with the old generation, and move the new owner's offset back. The check now
  runs again with the offsets log held, right before the write.
- Share groups: a member that joined without changing the target assignment (for example the
  first member, subscribed only to a topic that does not exist yet) got member epoch 0 back, so
  its next heartbeat counted as a new join. The group epoch now goes up for every new member and
  subscription change, as in Kafka.
- Consumer groups: when writing a consumer group's state failed, the group was marked for a
  retry only after the offsets log was released, so a heartbeat queued behind the write could
  find nothing to write and answer with state that was not durable. It is now marked before.
- HTTP Proxy: after about 2 billion keyless records, a produce request with more than one
  keyless record could pick a negative partition and drop the request.
- Schema Registry: `DELETE /mode/{subject}` answered 405, so a subject's mode could only be
  overwritten. It now removes the subject's mode and answers the global one, as Karapace does.
- HTTP Proxy: a consumer whose heartbeats kept failing (for example on an invalid
  `topic_pattern`) got an empty answer to every records request, with no error. The error is
  now reported (500, error code 50002).
- HTTP Proxy: consumer instance names were shared by all users, so one user could take a name
  in a group before another (who then got 409) and learn which names existed. Names are now
  per user.
- Schema Registry: Protobuf maps were checked for a label change, so moving an unchanged
  `map<string, int32>` from proto2 to proto3 was refused with FIELD_LABEL_ALTER. Map keys and
  values are now compared by type only, as Karapace does.
- Schema Registry: a JSON Schema property that became required was refused when its default
  was on the schema its `$ref` points to. That default now counts, as in Karapace.
- Schema Registry: JSON Schema compatibility refused two safe loosenings: a draft-4 boolean
  `exclusiveMaximum`/`exclusiveMinimum` going from true to false, and `multipleOf` changed to a
  divisor that floating point does not divide exactly (0.3 to 0.1).

### Security

- Client connections with no request or reply for 10 minutes are now closed, as Kafka's
  `connections.max.idle.ms` (`--connections-max-idle-ms`). Before, idle connections were kept
  for ever, and enough of them ran the broker out of file descriptors.
- One connection could hold the whole request memory pool by pipelining big requests behind a
  reply that never came (a fetch waiting for ever), and every client stalled. Like Kafka, a
  connection now reads its next request only once the previous one's memory is freed.
- Thousands of connections that each started a request and sent a byte every few seconds held
  64 KiB of request memory each, for ever, and could stall every client. A request now holds
  memory only for bytes that arrived, and must arrive whole within 30 seconds.
- Admin API, Schema Registry, HTTP Proxy and MCP HTTP had no timeouts or connection limit: a client
  that never finished its request headers held the connection for ever. Headers now must arrive
  within 30 seconds, a connection quiet for 2 minutes is closed, and each server holds at most
  1,024 connections. An accept error no longer stops the admin API, registry or proxy.

## [0.5.0] - 2026-12-24

Fix and operations release: maintenance mode, recovering partitions from lost brokers,
cancelling a decommission, SSL principal mapping, and an optional Schema Registry and HTTP
Proxy. A full audit of the broker against Apache Kafka's code fixed two data-loss bugs in
replication and storage and nine more (listed under Fixed). The new features turn on
(metadata levels 6 and 7) once every node runs 0.5; until then a node can go back to 0.4.
0.4.0 -> 0.5.0 with rollbacks is tested under load. In 0.6 the console, MCP server and
Postgres CDC move out of the broker into their own programs.

### Added

- [SSL principal mapping](docs/security.md#ssl-principal-mapping) for client certificates
  and internal mutual TLS with `--ssl-principal-mapping-rules`.
- [Maintenance mode](docs/replication.md#maintenance-mode) with `vayu cluster maintenance on|off`,
  status, console and Prometheus reporting at metadata level 6.
- [Recovering from losing nodes](docs/replication.md#recovering-from-losing-nodes):
  `vayu cluster recover --dead IDS` gives partitions on lost brokers live replicas (metadata level 7),
  and `vayu cluster force-quorum` restores a quorum after a majority of the voters is lost.
- [Cancel a decommission](docs/replication.md#cancelling-a-decommission) with
  `vayu cluster cancel-remove` at level 6, including cleanup after Ctrl-C.
- Optional [Schema Registry](docs/schema-registry.md) for Avro, Protobuf and JSON Schema with the Confluent REST API,
  schema references, compatibility checks and a compacted `_schemas` topic. Enable it with
  `vayu start --schema-registry` on one or more brokers.
- Optional [HTTP Proxy](docs/http-proxy.md) with the REST Proxy v2 API: produce in binary, JSON,
  Avro, Protobuf and JSON Schema, consumer instances in real consumer groups (KIP-848), topic
  metadata. Requests run as the HTTP Basic user, so ACLs apply. Enable it with
  `vayu start --http-proxy`.
- Schemas in the console: subjects, versions, a
  diff between versions, references, registration after a compatibility check,
  compatibility levels and deletes. The message browser decodes Avro, Protobuf and JSON
  Schema records and names the schema that decoded them. Masking rules apply to decoded
  values.

### Fixed

- Replication: while a replica was joining the ISR, the leader's high watermark did not wait
  for it, so acknowledged records could be lost if the leader then failed.
- Storage: a recovery checkpoint taken just before a follower truncated its log could still be
  written after it, so a crash then could lose records or leave a corrupt log.
- Transactions: a late abort marker from an earlier transaction could drop the consumer offsets
  that the next transaction of the same producer had committed.
- Compaction: a compressed batch with a wrong record length, which produce accepts, made the
  cleaner panic and stop compacting every partition after it. Such a partition is now logged and
  skipped, and the others are still compacted.
- A few connections that sent only the length of a large request held the shared request memory
  for ever and stalled every client. Request memory is now reserved as bytes arrive, and a request
  that stops arriving for 30 seconds closes its connection.
- Share groups: after a topic was deleted and created again, its share partitions kept the old
  topic's position, so consumers got errors and skipped the new topic's first records.
- Transactions: a transactional produce whose batches carried more than one producer id or epoch
  was checked against the last one only, which could leave a transaction open for ever and stop
  read_committed consumers. Such a request is now refused, as Kafka does.
- Scheduled delivery: a scheduled record that its target topic refused (no key on a compacted
  topic, too large) stopped its schedule partition for good. Such records are now refused when
  scheduled, and one the target refuses later is skipped, logged, audited and counted in
  `vayu_schedule_undeliverable_total`.
- Quotas: a client that changed its client id on every connection under a default client-id
  quota grew broker memory without limit. Idle quota buckets are now dropped.
- HTTP Proxy: requests forwarded to another node were checked against ACLs as host 127.0.0.1,
  so host-based ACLs did not apply. The client's address now goes with them.
- Group and transaction coordinators: a write that started before leadership of its partition
  moved away and back could be acknowledged and then lost. Coordinator writes are now refused
  outside the leader epoch the partition was loaded in.

## [0.4.0] - 2026-12-20

Operations release: rack awareness and reading from the nearest replica, controlled shutdown,
auto-repair of a broker that stays down, a bound on request memory, incremental fetch sessions,
startup checks and a crash record, coordinator topics spread over the brokers. Rolling
upgrade: the new features turn on (metadata level 5) once every node runs 0.4; until then a
node can go back to 0.3 (`docs/replication.md`). 0.2.0 -> 0.3.1 -> 0.4.0 with rollbacks is
tested under load.

### Added

- Auto-repair: `--auto-repair-after-secs N` (off by default; 900 recommended). Partitions on a
  broker that has been down for N seconds get a new replica on a live broker, rack-aware and
  least-loaded first, through an ordinary reassignment, so they return to their replication
  factor without manual steps.
- Startup checks: the open-file limit is raised to the hard limit, with a warning and the fix if
  it is below 65536; a warning when memory is under twice `--queued-max-request-bytes`. A panic
  or fatal storage error is recorded in `<data-dir>/crash.log`, and the next start reports it.
- Reading from the nearest replica (KIP-392): `--replica-selector rack-aware` sends consumers
  that set `client.rack` to an in-sync replica in their rack, which serves them up to its high
  watermark. Saves cross-zone traffic; off by default, as in Kafka.
- Incremental fetch sessions (KIP-227): Java and franz-go consumers send their partition list
  once and then only what changed, and get back only partitions with news, which saves work
  with many partitions. librdkafka-based clients don't use them and are unaffected.
- `--queued-max-request-bytes` (default 512 MiB, Kafka's queued.max.request.bytes): requests
  held in memory over all connections are bounded; beyond it the broker stops reading new ones
  until replies go out. A flood of 64 connections sending oversized batches peaked at 805 MiB
  without it, 319 MiB with a 100 MiB cap; normal throughput is unchanged. Fetch responses are
  capped at 55 MiB whatever the client asks (Kafka's broker fetch.max.bytes).
- Controlled shutdown: on SIGTERM or Ctrl-C a cluster node moves its leaderships to other
  replicas and leaves every ISR before it exits, and a stopping controller hands over Raft
  leadership, so a rolling restart pauses each partition for about a second instead of 5-9 s.
- `tests/upgrade.sh` runs a chain of releases (`OLD_VERSION="0.2.0 0.3.1"`) and, with
  `ROLLBACK=1`, a rollback mid-upgrade plus the old binary refusing finalized data. Nodes log
  each metadata level change.
- Rack awareness: `vayu start --broker-rack <rack>` (Kafka's `broker.rack`). New partitions put
  their replicas in as many racks or availability zones as there are, with leaders still spread
  evenly; Metadata and DescribeCluster report each broker's rack.
- `__consumer_offsets` and `__transaction_state` have 16 partitions in a new cluster, so group
  and transaction coordination spreads over the brokers instead of one node. A group or
  transactional id goes to partition `abs(key.hashCode()) % 16`, as in Kafka. Clusters upgraded
  from 0.3 keep their existing single partition (the count of a coordinator topic never changes,
  and CreatePartitions on them is now refused). Metadata level 5 gates it: until every node runs
  0.4, a new coordinator topic still gets one partition.
- Each broker exports consumer lag for the groups it coordinates.

### Fixed

- Console: the newest (or oldest) messages of a topic with several partitions, without a filter,
  showed only the first partition.
- Share groups: when a share coordinator was down or moving, a failed write of a share
  partition's state after a lock expired or a member left was not retried, so the stored
  state (what a new leader loads and `kafka-share-groups.sh --describe` shows) could stay
  behind. The leader now writes it again every second until it succeeds.
- A node that lost its disk and was started again with an empty data dir rejoined the Raft
  quorum and its ISRs with no state, which could lose committed metadata or records. It now
  takes no part until `vayu cluster add-node <id> <addr>` re-admits it; add-node replaces it in
  place (it refetches its partitions, no reassignment). A new cluster's first start waits until
  a second node of `--peers` answers.
- `vayu produce` and `vayu consume` stopped with an error when a partition's leader changed.
  They now re-read the metadata (from any broker they know) and retry for up to 30 seconds.
  `vayu produce` with acks=all is idempotent, as Kafka's console producer, so a retry never
  writes a record twice; with acks=1 it retries only errors that prove nothing was written.

- `__consumer_offsets` and `__transaction_state` in a cluster were never compacted: every offset
  commit stayed on disk forever. The coordinator now writes a snapshot of its live state once
  64 MiB (or more than the live state) has been written since the last one, and deletes the
  records before it. A single node now also compacts its offsets and transaction files while
  running, not only at startup.
- Deleting a topic in a cluster left the groups' committed offsets for it in
  `__consumer_offsets`, so a new topic with the same name handed consumers the old positions.
  Each group coordinator now drops them once the delete reaches its metadata, as a single node
  already did.
- A cluster node that restarted answered clients before it had caught up with the cluster
  metadata, so for a moment every topic looked unknown (a librdkafka producer could fail with
  "Unknown topic"). As in Kafka, client connections now wait until the node has caught up.

## [0.3.1] - 2026-12-13

Dependency update. No behaviour or wire-format change.

### Changed

- openraft 0.10.1 → 0.10.2 (metadata quorum): replication backs off when a stream fails to
  open, heartbeats and votes stay in flight past their timeouts, and linearizable reads no
  longer wait on an old log index after a leader change. VayuMQ's transport already times out
  every Raft RPC at openraft's `hard_ttl`, which this release requires of custom transports.
- rustls 0.23.46 → 0.23.49, hyper 1.13.0 → 1.13.1, rmcp and rmcp-macros 3.12.0 → 3.13.0
  (the pair moves together; Dependabot's split update did not compile).
- TLS configs name the ring crypto provider explicitly; rustls 0.23.49 deprecates the implicit
  builders. TLS 1.2 and 1.3 as before.

## [0.3.0] - 2026-12-13

Scheduled topics and built-in Postgres CDC now run in a cluster, client reads and writes are
guarded by leader leases, and there is a Helm chart, a Grafana dashboard, OAUTHBEARER logins,
audit events, Kafka's ACL semantics on every resource type and connection limits.

### Added

- **Leader leases.** In cluster mode a broker serves Produce, Fetch and ListOffsets for the
  partitions it leads only while it holds a heartbeat lease from the controller: 3.5 s from
  the moment the heartbeat was sent. The controller fences a broker only after its 5 s session
  has expired, so a deposed or paused leader stops answering before a new leader is elected.
  Startup asserts `lease < session - drift margin` (3500 ms < 5000 ms - 1000 ms). Planned
  leadership moves (preferred elections, reassignment, topic deletion) first get the old
  leader to resign. An expired lease returns `NOT_LEADER_OR_FOLLOWER` (error 6), which clients
  retry after a metadata refresh; `vayu_lease_expired_total` counts refusals. Found by Jepsen's
  list-append workload. [Design and limits](docs/replication.md#client-read-and-write-leases)
- Scheduled topics in cluster mode. Schedule partition leaders use replicated delivery intents
  and producer sequences to resume delivery after failover without losing or duplicating records
  within the producer-id expiration window. `tests/schedule-cluster.sh` checks broker pauses,
  stale writes, target recreation and due-to-visible delivery latency.
- Built-in Postgres CDC in cluster mode. Connectors run on the leader of
  `__vayu_cdc_state-0`. On failover, the new leader replays pending batches idempotently and
  resumes from the Postgres replication slot. `tests/cdc-cluster.sh` checks leader death and
  fencing of a resumed broker against Postgres 17.
- SASL/OAUTHBEARER on Kafka client listeners, with RS256 and ES256 JWTs, HTTPS JWKS refresh,
  configurable principals, issuer and audience checks, and KIP-368 re-authentication. Signed
  tokens require a key ID and sessions end at token expiry. Loopback HTTP and unsigned tokens
  each require a separate development flag. [Setup](docs/security.md#sasloauthbearer)
- Optional [audit events](docs/security.md#audit-events) for SASL logins, denied permissions,
  topic and configuration changes, ACLs, users, quotas and MCP calls. Choose `--audit-log FILE`
  or `--audit-topic` on startup. MCP audit files now use the same bounded queue and include
  the shared event fields. Prometheus reports `vayu_audit_events_dropped_total`.
- Connection limits as in Kafka's `ConnectionQuotas`: `--max-connections`, `--max-connections-per-ip`
  and `--max-connections-per-ip-overrides`. The `connection_creation_rate` quota can apply to one IP
  or to the default IP, through AlterClientQuotas and DescribeClientQuotas or `kafka-configs.sh
  --entity-type ips` (KIP-612). Before, IP entities returned `UNSUPPORTED_VERSION`. A connection
  over a count limit is closed. A connection over its creation rate is held for its throttle time,
  then closed. The accept loop never waits, and per-IP state is bounded.
  [Docs](docs/security.md#connection-limits)
- ACLs on `DELEGATION_TOKEN` and `USER` resources, the `CREATE_TOKENS`, `DESCRIBE_TOKENS` and
  `TWO_PHASE_COMMIT` operations, and CIDR hosts such as `10.0.0.0/8` (KIP-1276). `vayu acl` takes
  `--delegation-token` and `--user-principal`. `tests/acl-quota.sh` checks them with Kafka 4.3.1's
  `kafka-acls.sh`, `kafka-configs.sh` and verifiable producer.
- Authorized operations in Metadata, DescribeCluster, DescribeGroups and ConsumerGroupDescribe
  when the client asks for them.
- Helm chart for single-node and clustered VayuMQ on Kubernetes (`deploy/helm/vayumq/`).
- The built-in `/metrics` endpoint exposes partition health, ISR changes, broker leader counts,
  bounded consumer group lag, request rates and latency by Kafka API, filesystem free space,
  and streaming Postgres CDC lag. An [overview dashboard and metric reference](deploy/grafana/README.md)
  are available for Grafana 11 or later.
- `tests/jepsen/`: runs Jepsen's Kafka test suite (jepsen-io/redpanda) against a 5-node cluster in
  Docker. The queue workload is valid under partitions, kill, pause, transactions and crashing
  clients ([results](tests/jepsen/README.md)).
- SASL/OAUTHBEARER on Kafka client listeners, with RS256 and ES256 JWTs, HTTPS JWKS refresh,
  configurable principals, issuer and audience checks, and KIP-368 re-authentication. Signed
  tokens require a key ID and sessions end at token expiry. Loopback HTTP and unsigned tokens
  each require a separate development flag. [Setup](docs/security.md)
- Manual replica assignment: `kafka-topics.sh --create|--alter --replica-assignment` places each
  partition on the given brokers, with Kafka's validation messages (metadata level 3: a cluster
  raises it once every node runs this version).
- `compat/admin-scripts.sh` runs Apache Kafka 4.3.1's kafka-topics, kafka-configs,
  kafka-consumer-groups, kafka-acls, kafka-reassign-partitions, kafka-leader-election,
  kafka-log-dirs, kafka-get-offsets and kafka-features against a 3-node cluster and checks
  their output; `--kafka` runs the same checks against Apache Kafka (compat/README.md).

### Changed

- Per-topic traffic counters now include `topic_id` so a recreated topic starts a separate
  series. New offset commits carry the topic ID for lag reporting. Existing offsets remain
  readable and report lag after the group commits again.
- The install command is `curl -fsSL https://vayumq.com/install.sh | sh`. It serves the same
  script as before, and the GitHub URL keeps working.

### Fixed

- **Stale reads after a restart in the same leader epoch.** A leader restarted with a high
  watermark checkpoint older than its acknowledged log end could answer ListOffsets with an end
  offset that hid acknowledged writes for tens of seconds. ListOffsets now waits (with a
  retriable error) until the high watermark reaches the log end recorded when leadership became
  active, as Kafka's `Partition.leaderEpochStartOffsetOpt` does. Found by Jepsen's list-append
  workload ([analysis](tests/jepsen/stale-read.md)).
- A new leader whose high watermark has not yet reached the start of its epoch answers ListOffsets
  with OFFSET_NOT_AVAILABLE instead of an end offset older than acknowledged writes (KIP-207).
  Found by Jepsen's list-append workload.
- ACL checks now match Kafka in these cases:
  - DescribeConfigs and IncrementalAlterConfigs on `BROKER_LOGGER` and `CLIENT_METRICS`
    resources require `DESCRIBE_CONFIGS` or `ALTER_CONFIGS` on the cluster. Before, they had no check.
  - The idempotent producer's "WRITE on some topic" check now subtracts literal and prefix DENYs
    and honors `--allow-everyone-if-no-acl-found` (`authorizeByResourceType`).
  - Produce checks the transactional ID only for transactional records. It refuses transactional
    records sent without an ID.
  - FindCoordinator for a share coordinator needs `CLUSTER_ACTION`.
  - CreateTopics returns a topic's configs and counts only with `DESCRIBE_CONFIGS` on it.
  - DescribeAcls and DeleteAcls reject filters with unknown codes with `INVALID_REQUEST`.
  - CreateAcls validates the host pattern and accepts any principal with a colon.
  - An IPv4 client on an IPv6 socket matches ACLs by its IPv4 address.
- In a cluster, FindCoordinator waits for enough live brokers to create `__consumer_offsets`
  and `__transaction_state` at the configured replication factor. Early lookups during startup
  could leave too few replicas for coordinator failover and lag reporting.
- Scheduled delivery and follower replication switch to the new partition leader when metadata
  changes, even if an RPC to a paused broker is still waiting for a reply.
- Broker logs no longer contain terminal color codes when written to a file or pipe.
- `vayu consume` exits promptly on Ctrl-C even when stdout is blocked by a full pipe.
  If the reader closes the pipe first, the consumer exits quietly with status 0.
- Scheduled delivery and follower replication switch to the new partition leader when metadata
  changes, even if an RPC to a paused broker is still waiting for a reply.
- A new leader whose high watermark has not yet reached the start of its epoch answers ListOffsets
  with OFFSET_NOT_AVAILABLE instead of an end offset older than acknowledged writes (KIP-207).
  Found by Jepsen's list-append workload.
- Admin tool output now matches Kafka's: DescribeConfigs returns config synonyms
  (`kafka-configs.sh --describe`), invalid topic configs get ConfigDef's messages, Metadata flags
  `__consumer_offsets` and `__transaction_state` as internal (`kafka-topics.sh
  --exclude-internal`), CreatePartitions uses Kafka's messages for a count that is not an
  increase, and DescribeGroups reports each classic member's client id and host and Kafka's
  message for an unknown group. Classic group member ids start with the client id.
- AlterUserScramCredentials refuses a second change for the same user in one request
  (DUPLICATE_RESOURCE), as Kafka does, instead of applying both mechanisms.
- ListOffsets by timestamp and MAX_TIMESTAMP return the matching record's offset instead of its
  batch's base offset (`kafka-get-offsets.sh --time`, `kafka-consumer-groups.sh --reset-offsets
  --to-datetime`).
- AlterReplicaLogDirs to a directory the broker does not have returns LOG_DIR_NOT_FOUND, as in
  Kafka, instead of KAFKA_STORAGE_ERROR.
- serde 1.0.230 (1.0.229 was yanked).

### Upgrading from 0.2

- Replace the binary and restart, one node at a time, in any order. Data directories are
  unchanged. Clients keep producing and consuming throughout: while any node still runs 0.2,
  brokers serve as 0.2 did, without leader leases.
- Once every voter, learner and broker runs 0.3.0, the controller finalizes metadata level 4
  (level 3: manual replica assignment; level 4: leader leases) and logs
  `cluster: leader leases enabled at metadata level 4` on every node. The level never goes back
  down: after that a 0.2 broker is refused, with a log line naming it. Until the level is
  finalized, the stale-read protection from leases is not active.
- Scheduled delivery in a cluster can pause until the controller and the schedule, state and
  target partition leaders all run 0.3.0.
- New `vayu start` flags, all off or unlimited by default: `--audit-log FILE`, `--audit-topic`,
  `--max-connections`, `--max-connections-per-ip`, `--max-connections-per-ip-overrides`,
  `--oauthbearer-jwks-url`, `--oauthbearer-expected-issuer`, `--oauthbearer-expected-audience`,
  `--oauthbearer-jwks-refresh-ms`, `--oauthbearer-principal-claim`,
  `--oauthbearer-clock-skew-seconds`, `--oauthbearer-allow-http-jwks` and
  `--oauthbearer-allow-unsecured`. OAUTHBEARER is offered only when listed in
  `--sasl-enabled-mechanisms`.
- Existing ACLs keep their meaning. Some requests that had no check or a looser check now
  need the permission Kafka requires (see Fixed); check denials after upgrading with
  `--authorizer`, for example with `--audit-log`.
- Dashboards that sum per-topic counters by all labels now see a `topic_id` label.
- Existing single-node data directories still cannot be converted to a cluster.

## [0.2.0] - 2026-12-07

### Added

- AlterConfigs (the old, non-incremental API that librdkafka's `alter_configs`, Redpanda Console
  and older tools send): replaces a topic's, broker's or share group's whole set of overrides, as
  in Kafka; unlisted overrides go back to their defaults (`tests/alter-configs.sh`).
- Client quotas: AlterClientQuotas and DescribeClientQuotas for `producer_byte_rate` and
  `consumer_byte_rate` per user, client id or both, with defaults and Kafka's precedence
  (`kafka-configs.sh --entity-type users|clients`). Produce and Fetch are throttled to them: the
  response carries `throttle_time_ms` and the connection is muted meanwhile (KIP-219); a fetch
  returns at most one second of the quota and is throttled after it. Replicated through Raft in a cluster (metadata level 2: a cluster raises it
  once every node runs this version). Not yet: `request_percentage`, `controller_mutation_rate`,
  IP connection-rate quotas (`tests/quotas.sh`).
- Network partition test (`tests/partition.sh`): a TCP proxy between the nodes isolates leaders
  and the controller, cuts one direction only, splits two followers, flaps links and slows them,
  while a producer writes with acks=all; every acked message must survive, exactly once and in
  order, and the replicas must end byte-identical. Also pauses the leader with SIGSTOP. 82 rounds:
  6,536,860 acked, 0 lost, 0 duplicated.
- `--cluster-listen`: bind cluster traffic to another address than this node's `--peers` entry
  (behind NAT or a proxy).
- AlterReplicaLogDirs: a broker has one log dir, so moving a replica to it succeeds and changes
  nothing; any other path is refused as an offline log dir, as in Kafka.
- **DeleteRecords** (`kafka-delete-records.sh`, Kafka Streams repartition purging): moves a
  partition's log start inside a segment; replicas follow it and the request waits for them.
- **OffsetDelete** (`kafka-consumer-groups.sh --delete-offsets`), with Kafka's rules for subscribed
  topics and non-empty groups.
- **Retry backoff for share groups**: `vayu.share.retry.backoff.ms` and
  `vayu.share.retry.backoff.max.ms` make released or timed-out jobs wait, doubling per attempt,
  before redelivery.
- **Console**: delete records (one partition or all, below an offset or everything so far), delete
  a group's offsets for one topic, move a partition's replicas between brokers (with a list of
  moves in progress and cancel), and a diagnostics bundle (one JSON file with brokers, configs,
  topics, groups, lag and ACLs; no messages, no passwords) for bug reports and support tickets.
  Works in the built-in console and in `vayu console` (also against Apache Kafka).
- Tests: Kafka Streams exactly_once_v2 under kill -9 (`tests/streams-eos.sh`), rolling upgrade
  from the previous release under load (`tests/upgrade.sh`), DeleteRecords/OffsetDelete with
  Kafka's tools on 3 nodes (`tests/delete-records.sh`), share-group backoff
  (`tests/share-backoff.sh`).

### Changed

- `install.sh` shows the platform, a download progress bar and each step, adds the install
  directory to PATH in the shell's startup file (`VAYU_NO_MODIFY_PATH=1` skips it), and says what
  to run next.
- `vayu start` checks its ports before printing anything, so a busy port is a short error with the
  fix instead of a message under the logo; the banner shows the console URL and community links,
  and "Successfully started VayuMQ!" appears once the ports accept connections.
- Shorter README; the rendered proof images are gone (the raw output stays in `docs/proof/raw/`).
- New logo (the vortex mark) in the README, console and favicon.
- The `vayu start` banner shows the new logo, without animation (`VAYU_NO_ANIMATION` is no longer needed).

### Fixed

- serde_json 1.0.157, for two new advisories.
- **Share groups: a record could be delivered once more than `share.delivery.count.limit`** when
  the partition leader crashed during its last delivery after a snapshot had recorded that
  count. Such a record is now archived instead of delivered again (found by
  `tests/share-groups.sh`; unit test `delivery_limit_holds_across_a_reload`).
- **Replication: a reassignment that removed a partition's leader could wipe its followers.**
  A follower's fetch waiting on the leader was answered from the leader's log after the leader
  had dropped it ("out of range, log end 0"), and the follower truncated its own copy to 0; if
  it then became leader, acked records were gone. A waiting fetch now re-checks leadership and
  the leader epoch before answering, as Kafka's DelayedFetch does (found by
  `tests/cluster-ops.sh`; unit test `removed_leader_does_not_answer_a_waiting_fetch_from_its_dropped_log`).
- The built-in console on a cluster (`vayu start --peers ... --console`) only saw the data on its
  own node: messages, produce, groups and offset resets failed for partitions led and groups
  coordinated elsewhere. It now reaches every node over the internal port, as the logged-in user
  (so the brokers apply that user's ACLs), like Kafka's request forwarding (KIP-590).
- `vayu console` could not delete records or group offsets (the client did not offer
  DeleteRecords and OffsetDelete).

## [0.1.0] - 2026-12-04

First public release.

### Added

- **Kafka wire protocol** for Kafka 4.x clients: Produce, Fetch, Metadata, ApiVersions, ListOffsets,
  CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, IncrementalAlterConfigs,
  DescribeCluster, DescribeLogDirs, DescribeClientQuotas, InitProducerId (idempotent producers),
  SaslHandshake/SaslAuthenticate, Create/Describe/DeleteAcls, Describe/AlterUserScramCredentials, and the classic consumer group protocol
  (FindCoordinator, JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, OffsetFetch,
  ListGroups, DescribeGroups, DeleteGroups). Verified with the Java client, the Kafka CLI tools,
  librdkafka (Python), franz-go and kafkajs: 25/25 scenarios pass (`compat/`).
- **Storage**: segment files with sparse offset and time indexes, fsync before every ack (group
  commit), checkpointed crash recovery, size and time retention, produce validation in Kafka's
  order with Kafka's error codes, gzip/snappy/lz4/zstd batches.
- **Log compaction** with tombstones and a crash-safe segment swap; Kafka Connect runs on it
  (its internal topics are compacted).
- **Scheduled topics**: produce to `vayu.schedule` with a `vayu-target` and a `vayu-deliver-at` or
  `vayu-deliver-after` header, from any Kafka client; delivered once, also across crashes.
- **Built-in Postgres CDC** (`vayu cdc add|list|remove`): consistent snapshot plus pgoutput
  streaming into topics as Debezium-compatible JSON, exactly once across broker crashes.
- **Replication** (`vayu start --node-id N --peers ...`): Raft metadata quorum, Kafka-style ISR,
  high watermark and leader epochs, acks=all failover with no acked record lost (`tests/failover.sh`).
  Users and ACLs replicate through Raft; node-to-node traffic can be mutual TLS.
- **Cluster operations**: add and remove nodes (`vayu cluster add-node|remove-node|status`;
  removal drains the node first), partition reassignment with `kafka-reassign-partitions.sh`
  (throttled, never slowing acks=all), preferred and unclean leader election
  (`kafka-leader-election.sh`) and automatic leader rebalancing, rolling-upgrade checks, and a
  disk-full guard (`--min-free-disk-bytes`). Proven under kill -9 mid-move (`tests/cluster-ops.sh`).
- **Transactions and exactly-once**: transactional producers (KIP-890 transactions V2, and V1 for
  older clients), read_committed consumers, `kafka-transactions.sh` list/describe, producer-id expiry
  (`producer.id.expiration.ms`); on a single node and in a cluster.
- **KIP-848 consumer protocol**: `group.protocol=consumer` clients (Java 4.x, librdkafka), with the
  uniform and range server-side assignors, ConsumerGroupDescribe, and online upgrade and downgrade between classic and consumer groups
  (rolling restart onto `group.protocol=consumer` without downtime).
- **Share groups (queues, KIP-932)**: `KafkaShareConsumer` and `kafka-share-groups.sh`; per-record
  acknowledge (accept, release, reject), delivery limits, read_committed; state survives coordinator
  and leader failover.
- **MCP**: works with any Kafka-compatible cluster (requests go to partition leaders and group
  coordinators); new tools search_messages, cluster_health, diagnose_group, reset_group_offsets;
  console masking rules apply; audit log (`--audit-log`, `--mcp-audit-log`); delete_topic needs a
  confirmation.
- **Signed releases**: binaries and the image carry build-provenance attestations and an SBOM
  (`gh attestation verify`).
- **Security**: PLAINTEXT, SSL, SASL_PLAINTEXT and SASL_SSL listeners (rustls, optional mTLS);
  SASL PLAIN and SCRAM-SHA-256/512; Kafka-style ACLs (`vayu acl`, `kafka-acls.sh`); SCRAM user APIs.
- **Web console**, built in (`vayu start --console`) or standalone for any Kafka-compatible
  cluster (`vayu console`, Apache Kafka and Redpanda too): live traffic, topics and config editing,
  message browser with live tail, produce, consumer lag and offset reset with dry run, brokers,
  ACL editor, data masking, login. Prometheus `/metrics`.
- **MCP server** (`vayu mcp`, `vayu start --mcp`) so AI agents can list, read and (when allowed)
  write topics; read-only by default.
- **`vayu` CLI**: `start`, `topic`, `produce`, `consume`, `user`, `acl`, `cdc`, `console`, `mcp`,
  `bench` (load test any Kafka-compatible broker), `version`.
- Docker image (distroless, non-root), `install.sh`, documentation site (separate repo, vayumq.github.io).
- Proof suite: unit and property tests, protocol fuzzer, kill -9 crash test, client compatibility
  matrix, Kafka Connect and Debezium end-to-end runs (`docs/proof/`).

### Known limits

- Scheduled topics and CDC run on a single node only; every node is a Raft voter; one log
  directory per broker; rebalancing counts partitions, not load. Do not run critical production workloads on it yet.
- Share groups have no scheduled (delayed) delivery yet.

[Unreleased]: https://github.com/vayumq/vayumq/compare/v0.9.2...HEAD
[0.9.2]: https://github.com/vayumq/vayumq/compare/v0.9.1...v0.9.2
[0.9.1]: https://github.com/vayumq/vayumq/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/vayumq/vayumq/compare/v0.8.1...v0.9.0
[0.8.1]: https://github.com/vayumq/vayumq/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/vayumq/vayumq/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/vayumq/vayumq/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/vayumq/vayumq/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/vayumq/vayumq/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/vayumq/vayumq/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/vayumq/vayumq/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/vayumq/vayumq/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/vayumq/vayumq/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/vayumq/vayumq/releases/tag/v0.1.0
