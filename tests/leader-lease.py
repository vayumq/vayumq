#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited

"""SIGSTOP failover as in tests/failover.sh. VAYU_BIN selects an already built broker.
Use direct Kafka requests so no metadata refresh or automatic retry can hide a stale answer.
"""

import os
import re
import signal
import socket
import struct
import subprocess
import tempfile
import time
from pathlib import Path

VAYU = os.getenv("VAYU_BIN", Path(__file__).resolve().parents[1] / "target/release/vayu")
BASE = int(os.getenv("PORT_BASE", "26710"))
NODES = range(1, 4)
TOPIC = "lease"
os.environ["TOKIO_WORKER_THREADS"] = "2"
os.environ["RUST_LOG"] = "warn,vayu::cluster=info"


def addr(node):
    return f"127.0.0.1:{BASE + 2 * node}"


def cli(node, *args, data=None):
    return subprocess.run([VAYU, "-b", addr(node), *args], input=data, capture_output=True,
                          text=True, timeout=15, check=True).stdout


def wait_for(fn):
    deadline = time.monotonic() + 30
    last = None
    while time.monotonic() < deadline:
        for child in nodes.values():
            if child.poll() is not None:
                raise AssertionError(f"broker {child.pid} exited with {child.returncode}")
        try:
            if result := fn():
                return result
        except (subprocess.CalledProcessError, OSError) as err:
            last = getattr(err, "stderr", str(err))
        time.sleep(0.1)
    raise AssertionError(f"timed out waiting for {fn}: {last}")


def leader(node, previous=0):
    out = cli(node, "topic", "describe", TOPIC)
    found = re.search(r"Partition: 0\tLeader: (\d+)\t.*Isr: ([\d,]+)", out)
    if found and len(found[2].split(",")) == (2 if previous else 3) and int(found[1]) != previous:
        return int(found[1])


def pack(fmt, *args):
    return struct.pack(">" + fmt, *args)


def request(fetch, cid):
    # Fetch v4 or ListOffsets v1, replica_id -1, no client leader epoch.
    key, version = (1, 4) if fetch else (2, 1)
    body = pack("hhihi", key, version, cid, 0, -1)
    if fetch:
        body += pack("iiib", 0, 1, 1048576, 0)
    body += pack("ih", 1, len(TOPIC)) + TOPIC.encode() + pack("ii", 1, 0)
    body += pack("qi", 0, 1048576) if fetch else pack("q", -1)
    return pack("i", len(body)) + body


def response(stream, fetch, cid):
    size, = struct.unpack(">i", stream.read(4))
    body = stream.read(size)
    at = 4 + (4 if fetch else 0)  # correlation id and optional throttle time
    assert body[:4] == pack("i", cid)
    topic = pack("ih", 1, len(TOPIC)) + TOPIC.encode() + pack("ii", 1, 0)
    assert body[at:at + len(topic)] == topic
    at += len(topic)
    code, = struct.unpack_from(">h", body, at)
    end, = struct.unpack_from(">q", body, at + (2 if fetch else 10))
    return code, end


def connect(node):
    return socket.create_connection(("127.0.0.1", BASE + 2 * node), timeout=10)


def ready(node, expected):
    with connect(node) as sock, sock.makefile("rb") as stream:
        sock.sendall(request(False, 0))
        return response(stream, False, 0) == (0, expected)


def test(nodes):
    wait_for(lambda: cli(1, "topic", "create", TOPIC, "--partitions", "1",
                         "--replication-factor", "3", "--if-not-exists") or True)
    old = wait_for(lambda: leader(1))
    live = next(i for i in NODES if i != old)
    wait_for(lambda: ready(old, 0))
    cli(old, "produce", TOPIC, "--acks", "all", data="before\n")
    with connect(old) as sock, sock.makefile("rb") as stream:
        for cid in range(2):
            sock.sendall(request(cid, cid))
            assert response(stream, cid, cid) == (0, 1)
        nodes[old].send_signal(signal.SIGSTOP)
        start = time.monotonic()
        new = wait_for(lambda: leader(live, old))
        assert time.monotonic() - start >= 3.5, "elected before lease expiry"
        wait_for(lambda: ready(new, 1))
        cli(new, "produce", TOPIC, "--acks", "all", data="after\n")
        with connect(new) as current, current.makefile("rb") as answers:
            for cid in range(2):
                current.sendall(request(cid, cid))
                assert response(answers, cid, cid) == (0, 2)
        # Queue both APIs on a warm connection after the ack and before SIGCONT.
        sock.sendall(b"".join(request(i % 2, i) for i in range(64)))
        nodes[old].send_signal(signal.SIGCONT)
        for i in range(64):
            result = response(stream, i % 2, i)
            assert result in [(6, -1), (0, 2)], (i, result)
        print(f"PASS: leader {old} -> {new}, 64 direct reads after the ack, no stale end offset")


with tempfile.TemporaryDirectory(prefix="vayu-lease-") as work:
    nodes = {}
    peers = ",".join(f"{i}@127.0.0.1:{BASE + 2 * i + 1}" for i in NODES)
    try:
        for i in NODES:
            with open(f"{work}/n{i}.log", "w") as log:
                nodes[i] = subprocess.Popen(
                    [VAYU, "start", "--listen", addr(i), "--advertised-host", "127.0.0.1",
                     "--data-dir", f"{work}/n{i}", "--node-id", str(i), "--peers", peers],
                    stdout=log, stderr=log)
        # Brokers serve during negotiation too. Pause only after every node enforces leases.
        wait_for(lambda: all("leader leases enabled at metadata level" in (Path(work) / f"n{i}.log").read_text()
                             for i in NODES))
        test(nodes)
    except Exception:
        for path in Path(work).glob("*.log"):
            print(path.read_text()[-1800:])
        raise
    finally:
        for child in nodes.values():
            child.kill()
            child.wait()
