# VayuMQ in Grafana

Start each broker with the admin API, `vayu start --admin` (127.0.0.1:9644 by default), to
serve `GET /metrics`. Configure one Prometheus scrape job per cluster and list each
broker's admin address as a target. For a standalone broker, use one target.

```yaml
scrape_configs:
  - job_name: vayumq
    metrics_path: /metrics
    scrape_interval: 15s
    static_configs:
      - targets:
          - '127.0.0.1:9644'
```

Use addresses reachable by Prometheus: a non-loopback `--admin` address needs `--ssl-cert` and
`--ssl-key` and a login, or `--admin-insecure-no-auth` on a trusted network. Once SASL users
exist, configure Prometheus `basic_auth` with a SASL user. With the broker authorizer enabled,
that principal needs `Describe` on the cluster. The scrape includes topic and
consumer group names. For an HTTPS admin API, set `scheme: https` and configure
Prometheus to trust its certificate.

1. Add Prometheus as a data source in Grafana 11 or later.
2. In **Dashboards → New → Import**, upload [vayumq-overview.json](vayumq-overview.json).
3. Select the **Prometheus** data source and **Cluster job** on the dashboard.

Grafana documents the same workflow in its [dashboard import guide](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/import-dashboards/).

## Reading the dashboard

The broker panels use Prometheus's built-in `up` gauge. A broker can respond to
a scrape before it can serve client requests. The controller publishes cluster
partition health. Each broker publishes its own leader count and the ISR counters
from its metadata image. The dashboard takes the highest per-broker rate for each
ISR counter to avoid summing replicated events. A broker withholds cluster and
topic series while metadata catches up, during a controller election or after
five seconds without contact with its leader or quorum.

Each broker exports the lag of the groups it coordinates (scrape every broker; the
dashboard takes the maximum per group, topic and partition) and batches remote high-watermark
reads by leader.
One scrape uses at most 16 concurrent peer calls and a shared one-second deadline.
The coordinator checks the topic ID, leader and epoch again after the calls.
Unavailable partitions and leaders running older binaries can leave gaps.
Group totals sum only the partitions with samples.

**Incomplete metrics** shows two independent flags.

- Consumer lag examines the first 4,096 committed group/topic/partition tuples
  in that order. Group IDs over 255 bytes, failed peer calls and legacy commits
  without a topic UUID also set this flag. New regular and transactional commits
  append the UUID after the existing metadata. Older brokers can read the offset.
  An older commit still works for consumers and begins reporting lag at its next
  commit. This prevents attaching an old commit to a recreated topic.
- Topic, partition or connector detail is capped independently at 10,000 local
  topics, 10,000 partition flags per family and 256 connectors, in name and
  partition order. Broker traffic and health totals include all partitions.

Topic counters include the active topic UUID. Update queries that group by all
labels if they should combine multiple incarnations of a name. On deletion the
broker drops every series for that topic. Prometheus retains historical samples
according to its retention policy.

## Metric reference

Apply `rate(...[$__rate_interval])`
to counters for rates, and aggregate request histogram buckets by
`le` and `api` for percentiles. Prometheus adds the `instance` and `job` labels.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `vayu_up` | Gauge | `version` | 1 on a responding broker. Prometheus's own `up` measures scrape success. |
| `vayu_uptime_seconds` | Gauge | | Seconds since the admin API started (with the broker). |
| `vayu_messages_in_total` | Counter | | Records accepted for append by the produce path, including internal produce calls and accepted retries. |
| `vayu_bytes_in_total` | Counter | | Record-batch bytes accepted by the produce path, with the same scope as messages in. |
| `vayu_messages_out_total` | Counter | | Records in Kafka Fetch responses, including any records before the requested offset in the first returned batch. |
| `vayu_bytes_out_total` | Counter | | Record-batch bytes in Kafka Fetch responses. Internal replica fetches use a separate path. |
| `vayu_topic_messages_in_total` | Counter | `topic`, `topic_id` | Produced records by topic. A broker restart resets the counter. A recreated topic starts a new series. |
| `vayu_topic_bytes_in_total` | Counter | `topic`, `topic_id` | Produced record-batch bytes by topic. |
| `vayu_topic_messages_out_total` | Counter | `topic`, `topic_id` | Fetched records by topic. |
| `vayu_topic_bytes_out_total` | Counter | `topic`, `topic_id` | Fetched record-batch bytes by topic. |
| `vayu_topic_partitions` | Gauge | `topic` | Partitions registered locally for the topic. |
| `vayu_topic_log_bytes` | Gauge | `topic` | Local log segment bytes by topic. Replicas contribute on their own brokers. |
| `vayu_topic_messages` | Gauge | `topic` | Sum of local high watermark minus log start across the topic's partitions, in offsets. |
| `vayu_connections` | Gauge | | Open Kafka client connections. |
| `vayu_connections_total` | Counter | | Kafka client connections accepted. |
| `vayu_lease_expired_total` | Counter | | Client Produce, Fetch and ListOffsets partition operations refused because this broker's leader lease expired or was revoked. Cluster mode only. See [leader leases](../../docs/replication.md#client-read-and-write-leases). |
| `vayu_produce_latency_seconds` | Histogram | `le` on buckets | Existing produce timing from decode to the durable result, before quota delay and response send. |
| `vayu_requests_total` | Counter | `api` | Completed or dropped Kafka listener request frames with a recognized API key. Includes SASL and no-ack Produce. |
| `vayu_request_latency_seconds` | Histogram | `api`, `le` on buckets | Time from full frame receipt through response send or drop. Includes handler waits, throttling, and response queue time. API series appear after the first observation. |
| `vayu_partition_under_replicated` | Gauge | `topic`, `partition` | 1 when a partition has a leader and fewer ISR members than its replication factor. During reassignment, uses the original replication factor. |
| `vayu_under_replicated_partitions` | Gauge | | All under-replicated partitions, including those beyond the detail limit. |
| `vayu_partition_offline` | Gauge | `topic`, `partition` | 1 when cluster metadata has no leader, or when a standalone log is offline after a write failure. |
| `vayu_offline_partitions` | Gauge | | All offline partitions, including those beyond the detail limit. |
| `vayu_isr_shrinks_total` | Counter | | Applied partition ISR transitions that removed at least one replica. |
| `vayu_isr_expands_total` | Counter | | Applied partition ISR transitions that added at least one replica. A replacement can increment both ISR counters. The counters are carried in the cluster metadata snapshot, with zero as the baseline for older snapshots. Installing an older snapshot during a rolling upgrade can flatten the reported rates until the counters catch up. |
| `vayu_leader_partitions` | Gauge | `node_id` | Partitions led by the reporting broker. |
| `vayu_consumer_group_lag` | Gauge | `group`, `topic`, `partition` | The current leader's latest `READ_UNCOMMITTED` ListOffsets position (high watermark) minus the committed next offset, floored at zero. Applies to classic and consumer-protocol groups with a commit. A missing commit, unknown topic UUID or unavailable partition has no sample. |
| `vayu_consumer_group_lag_truncated` | Gauge | | 1 for a tuple or label limit, legacy commit or failed peer call as described above. |
| `vayu_metrics_truncated` | Gauge | | 1 if topic, partition or connector detail exceeded its limit. |
| `vayu_data_dir_bytes` | Gauge | | Bytes under the broker data directory, refreshed every 10 seconds. |
| `vayu_disk_free_bytes` | Gauge | | Bytes available to the broker on the data directory filesystem, sampled at scrape time. The sample is absent if filesystem statistics are unavailable. |
| `vayu_schedule_pending` | Gauge | | Scheduled records in this broker's in-memory delivery indexes. In a cluster, only locally led `vayu.schedule` partitions contribute. Entries beyond the index horizon are excluded. |
| `vayu_schedule_delivered_total` | Counter | | Scheduled records delivered by this broker since process start. In a cluster, the broker exports both scheduler metrics while it has a local schedule index. |
| `vayu_cdc_lag_bytes` | Gauge | `connector` | Postgres WAL end minus the connector's confirmed position in bytes. Emitted once a streaming connector has both positions. In a cluster, only the leader of `__vayu_cdc_state-0` reports it. |
