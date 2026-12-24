"""AlterConfigs (the old, non-incremental API) through librdkafka on a VayuMQ cluster.

python check.py BOOTSTRAP NODE_BOOTSTRAPS TOPIC GROUP: exits non-zero on the first failure."""
import sys
import time

from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic

bootstrap, nodes, topic, group = sys.argv[1], sys.argv[2].split(","), sys.argv[3], sys.argv[4]
admin = AdminClient({"bootstrap.servers": bootstrap})


def know_all_nodes():
    """A node answers as soon as it has caught up, possibly before the others have registered.
    librdkafka drops a broker missing from any metadata answer and does not ask again for 5
    minutes, so a request for that broker's configs waits until it times out. Refresh until
    every node is listed (call it right before a request for one broker)."""
    for _ in range(60):
        if len(admin.list_topics(timeout=10).brokers) == len(nodes):
            return
        time.sleep(0.5)


know_all_nodes()
T = ConfigResource.Type


def fail(msg):
    print("FAIL:", msg)
    sys.exit(1)


def retry(call, tries=60):
    """call() until it stops failing with a retriable error (cluster or coordinator still starting)."""
    for i in range(tries):
        try:
            return call()
        except Exception as e:
            if i == tries - 1 or not any(k in str(e) for k in ("COORDINATOR_NOT_AVAILABLE", "INVALID_REPLICATION_FACTOR", "NOT_CONTROLLER", "LEADER_NOT_AVAILABLE", "finish upgrading every node")):
                raise
            time.sleep(1)


def wait(futures):
    for f in futures.values():
        f.result(timeout=30)


def describe(rtype, name, via=bootstrap):
    a = admin if via == bootstrap else AdminClient({"bootstrap.servers": via})
    res = ConfigResource(rtype, name)
    return a.describe_configs([res])[res].result(timeout=30)


def legacy(rtype, name, configs, validate_only=False):
    res = ConfigResource(rtype, name, set_config=configs)
    retry(lambda: wait(admin.alter_configs([res], validate_only=validate_only)))


retry(lambda: wait(admin.create_topics([NewTopic(topic, 3, 3)])))
default_retention = describe(T.TOPIC, topic)["retention.ms"].value
inc = ConfigResource(T.TOPIC, topic, incremental_configs=[
    ConfigEntry("retention.ms", "60000", incremental_operation=AlterConfigOpType.SET),
    ConfigEntry("cleanup.policy", "compact", incremental_operation=AlterConfigOpType.SET),
])
wait(admin.incremental_alter_configs([inc]))
# The describe below may reach a node that has not applied the change yet (as in Kafka, configs
# reach each broker through metadata): wait until the bootstrap node shows it.
for _ in range(50):
    if describe(T.TOPIC, topic)["retention.ms"].value == "60000":
        break
    time.sleep(0.1)

legacy(T.TOPIC, topic, {"segment.bytes": "1048576"}, validate_only=True)
if describe(T.TOPIC, topic)["retention.ms"].value != "60000":
    fail("validate_only changed the topic")

legacy(T.TOPIC, topic, {"segment.bytes": "1048576"})
time.sleep(0.5)
for via in nodes:  # every node sees the replaced set
    c = describe(T.TOPIC, topic, via)
    got = (c["segment.bytes"].value, c["retention.ms"].value, c["cleanup.policy"].value)
    if got != ("1048576", default_retention, "delete"):
        fail(f"node {via}: segment.bytes, retention.ms, cleanup.policy = {got}")
    if c["retention.ms"].is_default is False or c["segment.bytes"].is_default:
        fail(f"node {via}: wrong default flags")
print(f"PASS: topic: listed config set, unlisted overrides reset to defaults, on all {len(nodes)} nodes")

try:
    legacy(T.TOPIC, topic, {"segment.bytes": "nope"})
    fail("an invalid value was accepted")
except Exception as e:
    if "INVALID_CONFIG" not in str(e) and "nvalid" not in str(e):
        fail(f"invalid value: {e}")
if describe(T.TOPIC, topic)["segment.bytes"].value != "1048576":
    fail("a failed AlterConfigs changed the topic")
print("PASS: topic: an invalid value is refused and changes nothing")

rate = "leader.replication.throttled.rate"
know_all_nodes()
legacy(T.BROKER, "1", {rate: "1048576"})
time.sleep(0.5)
if describe(T.BROKER, "1")[rate].value != "1048576":
    fail("broker throttle not set")
legacy(T.BROKER, "1", {})
time.sleep(0.5)
v = describe(T.BROKER, "1").get(rate)
if v is not None and v.value not in (None, ""):
    fail(f"broker throttle not reset: {v.value}")
print("PASS: broker: dynamic throttle set, then reset by an empty AlterConfigs")

limit = "share.delivery.count.limit"
legacy(T.GROUP, group, {limit: "3", "share.auto.offset.reset": "earliest"})
c = describe(T.GROUP, group)
if (c[limit].value, c["share.auto.offset.reset"].value) != ("3", "earliest"):
    fail(f"group configs not set: {c[limit].value} {c['share.auto.offset.reset'].value}")
legacy(T.GROUP, group, {limit: "4"})
c = describe(T.GROUP, group)
if (c[limit].value, c["share.auto.offset.reset"].value) != ("4", "latest"):
    fail(f"group configs not replaced: {c[limit].value} {c['share.auto.offset.reset'].value}")
print("PASS: group: share-group configs set, then replaced (unlisted reset to default)")
