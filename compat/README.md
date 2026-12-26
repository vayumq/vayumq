# Client compatibility suite

Proves the core promise: unmodified Apache Kafka® clients in several languages work against VayuMQ
by changing only the bootstrap address. Every client runs in a pinned Docker image with
`--network host`; nothing is installed on the host beyond Docker and the Rust toolchain.

```sh
compat/run.sh                          # build VayuMQ, start it on :19092 (fresh temp data dir), run all clients
compat/run.sh --kafka                  # baseline: start Apache Kafka 4.3.1 (KRaft) on :29092, run, remove it
BOOTSTRAP=host:port compat/run.sh      # run against any already-running broker
CLIENTS="python go" compat/run.sh      # subset
VAYU_BIN=path/to/vayu compat/run.sh    # a prebuilt broker, e.g. an older release
```

Prints a PASS/FAIL table per client and scenario and exits non-zero on any FAIL. Full client
and broker logs go to the temp dir printed on the first line.

## Clients

| name       | what                                                        | image / version |
|------------|-------------------------------------------------------------|-----------------|
| `java-cli` | official tools: kafka-topics, console producer/consumer, kafka-consumer-groups, kafka-producer-perf-test (`java/cli.sh`) | `apache/kafka:4.3.1` |
| `java`     | small program on kafka-clients 4.3.1 (`java/Compat.java`)   | `eclipse-temurin:21.0.13.1_2-jdk`, jars from the kafka image |
| `java-2.8`, `java-3.0`, `java-3.6`, `java-3.7` | the same program on kafka-clients 2.8.2, 3.0.2, 3.6.2, 3.7.2 | `eclipse-temurin:21.0.13.1_2-jdk`, jars from Maven Central, checked by sha256 |
| `python`   | confluent-kafka 2.16.2 / librdkafka (`python/compat.py`)    | `python:3.12.16-slim` |
| `python-1.9` | the same program on confluent-kafka 1.9.2                 | `python:3.10.19-slim` |
| `go`       | franz-go v1.22.3 (`go/main.go`, pinned in `go/go.mod`)     | `golang:1.26.11` |
| `node`     | kafkajs 2.2.4 (`node/compat.js`)                            | `node:22.23.5-slim` |

Old clients are there because 0.7.0 broke Java clients older than 3.9: they dropped the
connection right after ApiVersions (VayuMQ listed features with a minimum version of 0, which
those clients refuse; Kafka leaves them out below ApiVersions v4). `java-3.6` and `java-3.7` fail
every scenario against 0.7.0 and pass from 0.8.0.

Library downloads are cached in `vayumq-compat-*` Docker volumes (`docker volume rm` them to reset).

## Scenarios

Each client uses its own topic `compat-<client>-<timestamp>`.

| scenario    | checks |
|-------------|--------|
| `a-connect` | bootstrap, ApiVersions, Metadata returns at least one broker |
| `b-create`  | CreateTopics with 3 partitions; Metadata then shows 3 partitions |
| `c-produce` | 1,000 keyed messages (`k-i` / `v-i`) with client defaults plus acks=all, every send acknowledged. Java and franz-go default to idempotent producers, so this also covers InitProducerId |
| `d-consume` | assign partitions 0-2 explicitly from earliest (no group); the 1,000 key/value pairs read back match exactly |
| `e-group`   | subscribe with a consumer group, read all 1,000, commit, then read the committed offsets back (they must sum to 1,000) |
| `f-perf`    | `java-cli` only: kafka-producer-perf-test sends 10,000 records with acks=all |
| `g-txn`     | Java clients only: one committed transaction (10 records and a group offset) and one aborted (10 records); `read_committed` reads exactly the committed 10, and the group offset is there |

kafkajs has no assign API, so its `d-consume` uses a group consumer too.

## OAUTHBEARER

Run `cargo test --bin vayu oauthbearer` for the in-memory broker tests. The RS256 test uses
the `openssl` command to generate an ephemeral RSA key. The broker uses ring for verification.

Run `KAFKA_LIBS=/path/to/kafka_2.13-4.3.1/libs compat/oauthbearer.sh` with a JDK 21 or newer.
`KAFKA_LIBS` can also point to a directory with `kafka-clients-4.3.1.jar` and `slf4j-api-1.7.36.jar`.
The script builds the broker by default. Set `VAYU_BIN` to use a previously built binary.

The Java client generates local RS256 and ES256 keys and publishes them through a loopback JWKS
server. The harness sets `--oauthbearer-allow-http-jwks` for this test. It checks
re-authentication on an existing connection, the `invalid_token` error, ACLs
based on a custom principal claim, key rotation, and producing across a partition leader kill
and restart. The brokers and JWKS server use ephemeral loopback ports and the script removes its
temporary data after the run.

## Transactions

`g-txn` checks only the basics, on every Java version. Transactions and exactly-once are checked
by `tests/transactions.sh` (docs/transactions.md): kafka-clients 4.3.1 (transactions V2, Produce
v12) runs a consume-transform-produce loop with commits and deliberate aborts on 3 nodes under
`kill -9` and on a single node, checks `read_committed` / `read_uncommitted` results, and runs
`kafka-transactions.sh list`, `describe` and `describe-producers` from `apache/kafka:4.3.1`.
Clients on transactions V1 (librdkafka, older Java) are served too; start the broker with
`--transaction-version 0` to make Java 4.x use V1 as well.

## Commit order

`tests/commit-order.sh` checks that one connection's offset commits are applied in the order they
were sent. One kafka-clients 4.3.1 consumer sends commits for one partition with offsets 1, 2, 3, ...
without waiting for the answers, while the committed offset is read back on another connection
and, with the classic protocol, on the same one. The offset must never go backwards or behind an acknowledged commit, and at the
end it must be the last one sent. It runs on 1 node, on 3 nodes, and on 3 nodes with the group
coordinator killed with `kill -9` (then the end offset may be older than the last commit sent,
but not older than the last acknowledged one), with both group protocols.

## Admin scripts

`compat/admin-scripts.sh` runs Apache Kafka 4.3.1's admin tools from the `apache/kafka:4.3.1`
image against a 3-node VayuMQ cluster and checks their output, not only their exit codes.
`--kafka` runs the same scenarios against 3 Apache Kafka nodes, which shows the expectations
are Kafka's. `SCENARIOS="topics acls"` runs a subset.

| scenario | tool | checks |
|----------|------|--------|
| `topics`, `topics-errors`, `topics-assign` | kafka-topics | create (with configs, `--if-not-exists`), list (`--exclude-internal`, regex), describe (under-replicated, unavailable, overrides), grow, delete; Kafka's error messages; `--replica-assignment` on create and alter |
| `configs-topic`, `configs-broker`, `quotas`, `scram` | kafka-configs | topic overrides with synonyms, `--all`, broker and cluster-default throttles, client quotas, SCRAM credentials; invalid values and unknown names |
| `groups-classic`, `groups-consumer`, `groups-reset`, `groups-delete` | kafka-consumer-groups | list, describe (offsets, lag, members with client id and host, state), every `--reset-offsets` mode including `--to-datetime` inside one batch, `--delete-offsets`, `--delete` |
| `acls` | kafka-acls | add, list (match, principal), remove; literal, prefixed and wildcard patterns |
| `reassign` | kafka-reassign-partitions | generate, throttled execute, list, verify, cancel, completion |
| `leader-election` | kafka-leader-election | preferred and unclean elections |
| `log-dirs` | kafka-log-dirs | per-broker sizes and lag |
| `get-offsets` | kafka-get-offsets | latest, earliest, max-timestamp, by time (the record, not its batch) |
| `features`, `quorum` | kafka-features, kafka-metadata-quorum | finalized features, voters |

Not supported, with the error Kafka itself returns in the same situation:

- A broker has one log directory. `kafka-reassign-partitions.sh` with a `log_dirs` entry naming
  another directory fails with `LogDirNotFoundException`, as Kafka does for a directory that is
  not configured.
- Topic configs VayuMQ does not implement (for example `preallocate`) are refused with
  `InvalidConfigurationException: Topic config <name> is not supported by VayuMQ`; names Kafka
  does not know either get Kafka's `Unknown topic config name: <name>`.
- Broker configs other than the replication throttles are fixed at startup: `kafka-configs.sh
  --alter --entity-type brokers` with another key fails with `broker config <name> can't be
  changed at runtime`.

## Expected failures

`XFAIL` near the top of `run.sh` lists `client/scenario` globs that are "not yet" required
(currently empty: every scenario is required). They show as
`XFAIL` and don't fail the run. If one passes it shows `XPASS`, which means you can remove
it from the list. In `--kafka` mode the list is ignored: the baseline must pass every scenario,
and that is what shows the tests themselves are correct.
