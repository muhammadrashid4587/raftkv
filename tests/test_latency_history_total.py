"""Tests for the total handler time in LATENCY
HISTORY (v0.197.0).

The HISTORY reply carries
``latency_history_total_us`` beside its entries —
the sum of exactly the filtered entries'
``elapsed_us``, 0 on an empty ring. It is bounded
by the headlines beside it (never below the peak,
never past count times the peak on a non-empty
ring), so with ``latency_history_count`` the mean
handler time is one division away. Fast calls
still never enter the ring, so a fast call never
inflates the total either.
"""

import json
import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore


class TestHistoryTotalNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def history(self, node, events=None):
        msg = {"type": "client", "op": "latency",
               "sub": "HISTORY"}
        if events:
            msg["events"] = events
        return node._on_latency(msg)

    def test_total_agrees_with_entries(self):
        node = self.make_node()
        # Empty ring: the total is present, 0.
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(
            resp["latency_history_total_us"], 0, resp)
        node._record_op_latency(
            "set", 20_000, failed=False, at=20.0,
            error_kind="not_leader")
        node._record_op_latency(
            "set", 22_000, failed=False, at=0.0,
            error_kind="timeout")
        node._record_op_latency(
            "get", 25_000, failed=False, at=1.0)
        node._record_op_latency(
            "info", 80_000, failed=True, at=31.0,
            error_kind="client_error")
        node._record_op_latency(
            "cas", 40_000, failed=True, at=32.0,
            error_kind="client_error")
        resp = self.history(node)
        entries = resp["latency_history"]
        self.assertEqual(len(entries), 5, resp)
        self.assertEqual(
            resp["latency_history_total_us"], 187_000,
            resp)
        # The total is the entries' own sum, bounded
        # by the peak and count beside it.
        self.assertEqual(
            resp["latency_history_total_us"],
            sum(e["elapsed_us"] for e in entries), resp)
        self.assertGreaterEqual(
            resp["latency_history_total_us"],
            resp["latency_history_peak_us"], resp)
        self.assertLessEqual(
            resp["latency_history_total_us"],
            resp["latency_history_count"]
            * resp["latency_history_peak_us"], resp)
        self.assertGreaterEqual(
            resp["latency_history_total_us"],
            resp["latency_history_count"]
            * resp["latency_history_threshold_us"], resp)
        # The events filter sums only what it keeps:
        # the kinded sets, the ok-only get, the two
        # failures, an unknown name.
        resp = self.history(node, ["SET"])
        self.assertEqual(len(resp["latency_history"]), 2,
                         resp)
        self.assertEqual(
            resp["latency_history_total_us"], 42_000,
            resp)
        resp = self.history(node, ["get"])
        self.assertEqual(
            resp["latency_history_total_us"], 25_000,
            resp)
        resp = self.history(node, ["info", "cas"])
        self.assertEqual(
            resp["latency_history_total_us"], 120_000,
            resp)
        resp = self.history(node, ["nosuchop"])
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(
            resp["latency_history_total_us"], 0, resp)

    def test_fast_excluded(self):
        node = self.make_node()
        # A fast call is not retained, so the total
        # never sees it.
        node._record_op_latency(
            "set", 100, failed=True, at=1000.0,
            error_kind="client_error")
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(
            resp["latency_history_total_us"], 0, resp)
        # One slow call sums once; a later fast call
        # does not inflate it.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "get", 100, failed=False, at=2000.0)
        resp = self.history(node)
        self.assertEqual(len(resp["latency_history"]), 1,
                         resp)
        self.assertEqual(
            resp["latency_history_total_us"], 20_000,
            resp)


class TestHistoryTotalCluster(unittest.TestCase):
    def test_total_over_the_wire_session_and_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            # Seed slow calls deterministically (a real
            # handler crossing 10ms is load-dependent).
            leader._record_op_latency(
                "set", 20_000, failed=False, at=4000.0,
                error_kind="not_leader")
            leader._record_op_latency(
                "incr", 21_000, failed=False, at=4015.0,
                error_kind="not_an_integer")
            leader._record_op_latency(
                "set", 80_000, failed=True, at=4031.0,
                error_kind="client_error")
            log_before = len(leader.log)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "HISTORY"})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(len(resp["latency_history"]), 3,
                             resp)
            self.assertEqual(
                resp["latency_history_total_us"], 121_000,
                resp)
            with Session(addr) as session:
                resp = session.latency_history("set")
                self.assertEqual(
                    len(resp["latency_history"]), 2, resp)
                self.assertEqual(
                    resp["latency_history_total_us"],
                    100_000, resp)
                resp = session.latency_history("incr")
                self.assertEqual(
                    len(resp["latency_history"]), 1, resp)
                self.assertEqual(
                    resp["latency_history_total_us"],
                    21_000, resp)
            # The CLI still prints the entries as JSON;
            # the total rides the wire reply, not a
            # second line that would break JSON
            # consumers.
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "history", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(
                [e["at"] for e in printed],
                [4000.0, 4031.0], printed)
            # Named RESET drops that op's entries from
            # the total with the rest of its history.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET", "events": ["set"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "HISTORY"})
            self.assertEqual(len(resp["latency_history"]), 1,
                             resp)
            self.assertEqual(
                resp["latency_history_total_us"], 21_000,
                resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
