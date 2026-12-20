# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited

"""Tests for the delivery verdict used by schedule-cluster.sh."""

from contextlib import redirect_stdout
from io import BytesIO, StringIO
from pathlib import Path
import runpy
import socket
import struct
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch


delivery = runpy.run_path(Path(__file__).with_name("schedule-delivery.py"))
verify = delivery["verify"]
watch = delivery["watch"]


class DeliveryVerdict(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        target = self.work / "data/n1/target-0"
        target.mkdir(parents=True)
        self.log = target / "0.log"
        self.expected = "record-6\tnull\t1000\nduring-pause\tnull\t1000\n"
        self.received = "0\t0\tnull\trecord-6\n0\t1\tnull\tduring-pause\n"
        self.visible = "0 1 5100 16000\n0 2 5100 16000\n"

    def verdict(self, timestamp=1000):
        batch = bytearray(61)
        struct.pack_into(">qi", batch, 0, 0, 49)
        batch[16] = 2
        struct.pack_into(">iqq", batch, 23, 1, timestamp, timestamp)
        self.log.write_bytes(batch)
        for name in ("expected", "received", "visible"):
            (self.work / name).write_text(getattr(self, name))
        output = StringIO()
        with redirect_stdout(output):
            ok = verify(self.work, "target", "1", 100, 100)
        return ok, output.getvalue()

    def test_latency_limits_include_the_boundary(self):
        self.assertTrue(self.verdict()[0])

    def test_observation_after_replication_counts_toward_latency(self):
        self.visible = self.visible.replace("16000", "16001")
        ok, output = self.verdict()
        self.assertFalse(ok)
        self.assertIn("late=2", output)
        self.assertIn("15001 ms at target-0@", output)

    def test_recovery_deadline_is_separate_from_due_time_limit(self):
        self.visible = self.visible.replace("5100", "5101").replace("16000", "7000")
        ok, output = self.verdict()
        self.assertFalse(ok)
        self.assertIn("late=0", output)
        self.assertIn("recovery_over_5000ms=2", output)

    def test_early_duplicate_and_incorrect_key_fail(self):
        self.received += "0\t0\twrong-key\trecord-6\n"
        ok, output = self.verdict(timestamp=999)
        self.assertFalse(ok)
        self.assertIn("duplicate=1 early=3", output)
        self.assertIn("wrong_key=1", output)

    def test_missing_unexpected_and_unobserved_delivery_fail(self):
        self.received = self.received.replace("during-pause", "far-future-marker")
        self.visible = ""
        ok, output = self.verdict()
        self.assertFalse(ok)
        self.assertIn("missing=1", output)
        self.assertIn("unexpected=1 unobserved=1", output)

    def test_empty_workload_fails(self):
        self.expected = self.received = self.visible = ""
        self.assertFalse(self.verdict()[0])


class VisibilityProbe(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.header = struct.pack(">iiH", 1, 1, 6) + b"target" + struct.pack(">i", 3)
        self.parts = b"".join(struct.pack(">ihqq", p, error, -1, end)
                              for p, error, end in [(0, 0, 2), (1, 6, -1), (2, 0, 0)])
        self.length = struct.pack(">i", len(self.header + self.parts))

    def sample(self, wire=None, error=None):
        conn = MagicMock()
        conn.__enter__.return_value = conn
        conn.makefile.return_value = BytesIO(wire or b"")
        stop = self.work / "stop-watch"
        stop.unlink(missing_ok=True)
        with patch.object(socket, "create_connection", return_value=conn, side_effect=error), \
             patch("time.sleep", side_effect=lambda _: stop.touch()):
            watch(self.work, "target", [1])
        return (self.work / "visible").read_text().splitlines()

    def test_records_only_advancing_leader_high_watermarks(self):
        rows = self.sample(self.length + self.header + self.parts)
        self.assertEqual([row.split()[:2] for row in rows], [["0", "2"]])

    def test_timeout_and_short_reads_are_retried(self):
        self.assertEqual(self.sample(error=TimeoutError), [])
        self.assertEqual(self.sample(self.length[:2]), [])
        self.assertEqual(self.sample(self.length + self.header), [])

    def test_incorrect_length_and_header_fail(self):
        with self.assertRaisesRegex(ValueError, "reply length"):
            self.sample(b"xxxx")
        with self.assertRaisesRegex(ValueError, "reply header"):
            self.sample(self.length + b"\0" * len(self.header) + self.parts)


if __name__ == "__main__":
    unittest.main()
