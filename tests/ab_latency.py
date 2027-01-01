# Delivery latency of an acks=all idempotent producer at a fixed rate (tests/ab-latency.sh):
#   ab_latency.py BOOTSTRAP TOPIC RATE SECONDS WARMUP  -> "acked=N p50=.. p99=.. p999=.. max=.. ms"
import sys, time
from confluent_kafka import Producer

bootstrap, topic, rate, seconds, warmup = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "linger.ms": 1,
              "batch.size": 131072})
lat, errors = [], 0
value = b"x" * 1024
start = time.monotonic()
measure = start + warmup
end = measure + seconds

def done(err, _msg, sent):
    global errors
    if err:
        errors += 1
    elif sent >= measure:
        lat.append(time.monotonic() - sent)

n = 0
while (now := time.monotonic()) < end:
    due = int((now - start) * rate)
    while n < due:
        sent = time.monotonic()
        p.produce(topic, value, on_delivery=lambda e, m, s=sent: done(e, m, s))
        n += 1
    p.poll(0)
    time.sleep(0.0005)
p.flush(60)
lat.sort()
q = lambda f: 1000 * lat[min(len(lat) - 1, int(f * len(lat)))] if lat else float("nan")
print(f"acked={len(lat)} errors={errors} p50={q(.5):.2f} p99={q(.99):.2f} p999={q(.999):.2f} max={q(1):.2f} ms")
