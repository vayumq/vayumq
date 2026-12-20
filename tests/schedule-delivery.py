# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited

"""Observe and verify Kafka consumer visibility in schedule-cluster.sh."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import struct
import sys
import time


PARTITIONS = 3
MAX_DELAY_MS = 15_000
MAX_RECOVERY_MS = 5_000


def watch(work, topic, ports):
    # Kafka OffsetFetcher.endOffsets uses ListOffsets(LATEST_TIMESTAMP) to read the high
    # watermark. Poll all brokers concurrently so SIGSTOP cannot stall the live probes.
    name = topic.encode()
    name = struct.pack(">H", len(name)) + name
    request = struct.pack(">hhihii", 2, 1, 1, -1, -1, 1) + name + struct.pack(">i", PARTITIONS)
    request += b"".join(struct.pack(">iq", p, -1) for p in range(PARTITIONS))
    request = struct.pack(">i", len(request)) + request
    header = struct.pack(">ii", 1, 1) + name + struct.pack(">i", PARTITIONS)
    size = len(header) + PARTITIONS * struct.calcsize(">ihqq")

    def sample(port):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2) as conn:
                conn.sendall(request)
                with conn.makefile("rb") as stream:
                    length = stream.read(4)
                    if len(length) < 4:  # disconnected during restart
                        return []
                    if length != struct.pack(">i", size):
                        raise ValueError(f"{topic}: invalid ListOffsets reply length on port {port}")
                    reply = stream.read(size)
        except OSError:
            return []
        if len(reply) < size:
            return []
        if not reply.startswith(header):
            raise ValueError(f"{topic}: invalid ListOffsets reply header on port {port}")
        # The shell's /proc/uptime and CLOCK_BOOTTIME share a monotonic clock.
        uptime = time.clock_gettime_ns(time.CLOCK_BOOTTIME) // 1_000_000
        wall = time.time_ns() // 1_000_000
        return [(uptime, wall, p, end)
                for p, error, _, end in struct.iter_unpack(">ihqq", reply[len(header):]) if error == 0]

    ends = [0] * PARTITIONS
    with ThreadPoolExecutor(max_workers=len(ports)) as pool, (work / "visible").open("w", buffering=1) as out:
        while not (work / "stop-watch").exists():
            samples = sorted(result for results in pool.map(sample, ports) for result in results)
            for uptime, wall, p, end in samples:
                if end > ends[p]:
                    print(p, end, uptime, wall, file=out)
                    ends[p] = end
            time.sleep(0.1)


def verify(work, topic, node, kill_elected, pause_elected):
    # DefaultRecordBatch v2 stores the delivery creation timestamp at byte 27. Keep
    # checking it for early writes, and check visibility separately after replication.
    stamps = {}
    for p in range(PARTITIONS):
        for segment in (work / "data" / f"n{node}" / f"{topic}-{p}").glob("*.log"):
            batch = segment.read_bytes()
            at = 0
            while at < len(batch):
                base, size = struct.unpack_from(">qi", batch, at)
                delta, ts, max_ts = struct.unpack_from(">iqq", batch, at + 23)
                assert batch[at + 16] == 2 and ts == max_ts, "unexpected delivery batch format"
                at += 12 + size
                assert size >= 49 and at <= len(batch), "short delivery batch"
                stamps.update(((p, o), ts) for o in range(base, base + delta + 1))

    visible = {}
    ends = [0] * PARTITIONS
    for row in (work / "visible").read_text().splitlines():
        p, end, uptime, wall = map(int, row.split())
        visible.update(((p, o), (uptime, wall)) for o in range(ends[p], end))
        ends[p] = end

    expected = {}
    for row in (work / "expected").read_text().splitlines():
        value, key, due = row.split("\t")
        expected[value] = key, int(due)
    recovery = {"record-6": ("SIGKILL", kill_elected), "during-pause": ("SIGSTOP", pause_elected)}
    seen = Counter()
    early = late = wrong_key = unexpected = unobserved = slow_recovery = 0
    worst = (-1, "")
    for row in (work / "received").read_text().splitlines():
        p, offset, key, value = row.split("\t")
        if value not in expected:
            unexpected += 1
            continue
        seen[value] += 1
        want_key, due = expected[value]
        wrong_key += key != want_key
        pos = int(p), int(offset)
        early += stamps[pos] < due
        seen_at = visible.get(pos)
        if seen_at is None:
            unobserved += 1
            print(f"No visibility sample for {topic}-{p}@{offset} ({value})")
            continue
        uptime, wall = seen_at
        delay = max(0, wall - due)
        late += delay > MAX_DELAY_MS
        worst = max(worst, (delay, f"{topic}-{p}@{offset} ({value})"))
        if value in recovery:
            signal, elected = recovery[value]
            after_election = max(0, uptime - elected)
            recovery_ms = min(after_election, delay)
            slow_recovery += recovery_ms > MAX_RECOVERY_MS
            print(f"{signal} delivery {topic}-{p}@{offset} ({value}): "
                  f"{after_election} ms after election, {recovery_ms} ms after election and due time")
    missing = len(expected.keys() - seen.keys())
    duplicates = seen.total() - len(seen)
    ok = bool(expected) and not any((missing, duplicates, early, late, wrong_key, unexpected, unobserved, slow_recovery))
    print(f"Worst due-to-visible delay: {worst[0]} ms at {worst[1]} (limit {MAX_DELAY_MS} ms)")
    print(f"{'PASS' if ok else 'FAIL'}: scheduled={len(expected)} received={seen.total() + unexpected} "
          f"missing={missing} duplicate={duplicates} early={early} late={late} wrong_key={wrong_key} "
          f"unexpected={unexpected} unobserved={unobserved} recovery_over_{MAX_RECOVERY_MS}ms={slow_recovery}")
    return ok


if __name__ == "__main__":
    mode, directory, topic, *args = sys.argv[1:]
    if mode == "watch":
        watch(Path(directory), topic, [int(port) for port in args])
    else:
        node, kill_elected, pause_elected = args
        sys.exit(not verify(Path(directory), topic, node, int(kill_elected), int(pause_elected)))
