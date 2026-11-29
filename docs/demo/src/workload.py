"""Indian e-commerce / payments workload for the demo video (confluent-kafka / librdkafka).

  workload.py setup   BOOTSTRAP                      create the topics
  workload.py produce BOOTSTRAP STREAM RATE SECONDS  STREAM: clicks | orders | profiles; RATE records/s (0 = flat out)
  workload.py consume BOOTSTRAP GROUP TOPIC MAXRATE  consumer group; MAXRATE records/s (0 = as fast as it can)

Every producer uses acks=all. Counts are appended to $OUT/counts.log (one line per process at the end)
so docs/demo/numbers.json can cite them. Values are synthetic: random names, cities and amounts.
"""
import json, os, random, sys, time

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

OUT = os.environ.get("OUT", "/work")
CITIES = ["Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Chennai", "Pune", "Kolkata", "Ahmedabad", "Jaipur",
          "Kochi", "Lucknow", "Indore", "Surat", "Coimbatore", "Bhubaneswar", "Chandigarh", "Nagpur", "Mysuru"]
NAMES = ["asha", "ravi", "priya", "arjun", "meera", "kabir", "ananya", "vikram", "sneha", "rahul", "divya",
         "aditya", "kavya", "rohan", "isha", "nikhil", "pooja", "siddharth", "tara", "farhan", "lakshmi", "dev"]
BANKS = ["okaxis", "okhdfcbank", "oksbi", "okicici", "ybl", "ibl", "paytm"]
PAGES = ["/", "/search", "/c/mobiles", "/c/fashion", "/c/grocery", "/c/electronics", "/p/redmi-14c",
         "/p/kurta-cotton", "/p/basmati-5kg", "/p/boat-airdopes", "/cart", "/checkout", "/offers/diwali"]
EVENTS = ["view", "view", "view", "scroll", "click", "add_to_cart", "search"]
CUSTOMERS = 200_000


def admin_setup(bootstrap):
    a = AdminClient({"bootstrap.servers": bootstrap})
    topics = [NewTopic("orders", 6, 1), NewTopic("payments", 6, 1), NewTopic("clickstream", 12, 1),
              NewTopic("payment.retries", 3, 1),
              NewTopic("customer.profiles", 3, 1, config={"cleanup.policy": "compact"})]
    for t, f in a.create_topics(topics).items():
        try:
            f.result(30)
            print("created", t)
        except KafkaException as e:
            print(t, e)


def producer(bootstrap, compression="lz4"):
    return Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 20, "batch.size": 262144,
                     "compression.type": compression, "queue.buffering.max.messages": 500000, "log_level": 2,
                     "message.timeout.ms": 300000})


def run_produce(bootstrap, stream, rate, seconds):
    p, r = producer(bootstrap), random.Random(hash(stream) & 0xFFFF)
    # vayu.schedule gets its own uncompressed producer: lz4 batches to it were never acked (found while
    # making this video, reported; see docs/demo/README.md)
    ps = producer(bootstrap, "none")
    acked, sent = [0], 0
    def ok(err, _msg):
        if err is None:
            acked[0] += 1
    start = time.time()
    oid = int(start) % 100000 * 1000
    while time.time() - start < seconds:
        el = time.time() - start
        if rate and sent > el * rate:
            p.poll(0.002)
            continue
        ts = int(time.time() * 1000)
        if stream == "clicks":
            sess = f"s_{r.getrandbits(32):08x}"
            v = (f'{{"session":"{sess}","event":"{r.choice(EVENTS)}","page":"{r.choice(PAGES)}",'
                 f'"city":"{r.choice(CITIES)}","device":"{r.choice(["android", "android", "ios", "web"])}","ts":{ts}}}')
            batch = [("clickstream", sess, v, None)]
        elif stream == "orders":
            oid += 1
            cust = f"C{r.randrange(CUSTOMERS):06d}"
            amt = round(r.choice([199, 299, 499, 649, 999, 1299, 1499, 2499, 5999, 13999]) * r.uniform(.9, 1.2), 2)
            order = f"OD{oid:09d}"
            o = (f'{{"order_id":"{order}","customer":"{cust}","city":"{r.choice(CITIES)}","items":{r.randint(1, 6)},'
                 f'"amount_inr":{amt},"status":"PLACED","channel":"{r.choice(["app", "app", "web"])}","ts":{ts}}}')
            method = r.choices(["UPI", "CARD", "NETBANKING", "COD"], [70, 18, 7, 5])[0]
            failed = r.random() < 0.04
            pay = {"payment_id": f"pay_{r.getrandbits(40):010x}", "order_id": order, "method": method,
                   "amount_inr": amt, "status": "FAILED" if failed else "CAPTURED", "ts": ts}
            if method == "UPI":
                pay["vpa"] = f"{r.choice(NAMES)}.{r.randrange(10, 99)}@{r.choice(BANKS)}"
            elif method == "CARD":
                pay["card"] = f"4{r.randrange(10**14, 10**15)}"
                pay["network"] = r.choice(["RuPay", "Visa", "Mastercard"])
            pv = json.dumps(pay, separators=(",", ":"))
            batch = [("orders", order, o, None), ("payments", order, pv, None)]
            if failed and not os.environ.get("NO_SCHEDULE"):  # NO_SCHEDULE=1 for plain Kafka
                delay = str(r.choice([30000, 60000, 120000]))
                batch.append(("vayu.schedule", order, pv, [("vayu-target", "payment.retries"), ("vayu-deliver-after", delay)]))
        else:  # profiles: compacted, the same customers updated again and again
            cust = f"C{r.randrange(CUSTOMERS):06d}"
            v = (f'{{"customer":"{cust}","name":"{r.choice(NAMES).title()}","city":"{r.choice(CITIES)}",'
                 f'"tier":"{r.choice(["basic", "basic", "plus", "gold"])}","phone":"+91 9{r.randrange(10**8, 10**9)}","updated":{ts}}}')
            batch = [("customer.profiles", cust, v, None)]
        for topic, k, v, h in batch:
            while True:
                try:
                    (ps if h else p).produce(topic, v.encode(), key=k.encode(), headers=h, on_delivery=ok)
                    break
                except BufferError:
                    p.poll(0.05)
            sent += 1
        p.poll(0)
        ps.poll(0)
    p.flush(300)
    ps.flush(300)
    line = f"produce {stream} sent={sent} acked={acked[0]} seconds={time.time() - start:.1f}"
    print(line, flush=True)
    with open(f"{OUT}/counts.log", "a") as f:
        f.write(line + "\n")


def run_consume(bootstrap, group, topic, maxrate):
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "auto.offset.reset": "earliest",
                  "enable.auto.commit": True, "auto.commit.interval.ms": 1000, "log_level": 2})
    c.subscribe([topic])
    n, start = 0, time.time()
    while not os.path.exists(f"{OUT}/stop-consumers"):
        if maxrate and n > (time.time() - start) * maxrate:
            time.sleep(0.01)
            continue
        msgs = c.consume(500, 0.5)
        n += sum(1 for m in msgs if not m.error())
    c.close()
    with open(f"{OUT}/counts.log", "a") as f:
        f.write(f"consume {group} {topic} read={n}\n")


if __name__ == "__main__":
    cmd, bs = sys.argv[1], sys.argv[2]
    if cmd == "setup":
        admin_setup(bs)
    elif cmd == "produce":
        run_produce(bs, sys.argv[3], int(sys.argv[4]), float(sys.argv[5]))
    else:
        run_consume(bs, sys.argv[3], sys.argv[4], int(sys.argv[5]))
