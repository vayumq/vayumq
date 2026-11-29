"""Helpers for bench/scoreboard.sh (confluent-kafka 2.16.2, run in python:3.12.16-slim).

  probe.py startup BOOTSTRAP GOFILE   wait for GOFILE, then retry create-topic + one acks=all produce
                                      until it succeeds; print the wall-clock time of the first success
  probe.py create  BOOTSTRAP TOPIC N  create TOPIC with N partitions (ok if it exists)
"""
import os
import sys
import time

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic


def create(bootstrap, topic, n, timeout=10):
    admin = AdminClient({"bootstrap.servers": bootstrap, "log_level": 0})
    for f in admin.create_topics([NewTopic(topic, int(n), 1)], operation_timeout=timeout).values():
        try:
            f.result(timeout)
        except KafkaException as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise


def startup(bootstrap, gofile):
    while not os.path.exists(gofile):
        time.sleep(0.005)
    while True:
        try:
            create(bootstrap, "startup-probe", 1, timeout=2)
            p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "message.timeout.ms": 2000,
                          "reconnect.backoff.ms": 10, "reconnect.backoff.max.ms": 100, "log_level": 0})
            ok = []
            p.produce("startup-probe", b"x", on_delivery=lambda err, msg: ok.append(err is None))
            p.flush(3)
            if ok == [True]:
                print(f"{time.time():.3f}", flush=True)
                return
        except Exception:
            pass
        time.sleep(0.05)


if __name__ == "__main__":
    {"startup": startup, "create": create}[sys.argv[1]](*sys.argv[2:])
