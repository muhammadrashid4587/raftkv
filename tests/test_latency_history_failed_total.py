"""Tests for the failed-call total in LATENCY HISTORY
(v0.193.0).

The HISTORY reply carries
``latency_history_failed_calls`` beside its entries —
how many of the filtered entries carry ``failed``,
0 on an empty or ok-only ring. It stays narrower than
the ``latency_history_errors`` kind total (v0.192.0),
which also counts redirects, timeouts, and apply-time
outcomes, and it agrees with GRAPH's top-level
``failed_calls`` total (v0.190.0) for the same filter.
Fast failed calls still never enter the ring, so they
never reach the total either.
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


class TestHistoryFailedTotalNode(unittest.TestCase):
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

    def test_total_agrees_with_entries_and_graph(self):
        node = self.make_node()
        # Empty ring: the total is present, 0.
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 0, resp)
        # Two redirects beside a timeout, an apply-time
        # outcome, an ok call, and two real failures.
        node._record_op_latency(
            "set", 20_000, failed=False, at=0.0,
            error_kind="not_leader")
        node._record_op_latency(
            "set", 21_000, failed=False, at=0.5,
            error_kind="not_leader")
        node._record_op_latency(
            "set", 22_000, failed=False, at=1.0,
            error_kind="timeout")
        node._record_op_latency(
            "incr", 30_000, failed=False, at=15.0,
            error_kind="not_an_integer")
        node._record_op_latency(
            "get", 25_000, failed=False, at=20.0)
        node._record_op_latency(
            "info", 80_000, failed=True, at=31.0,
            error_kind="client_error")
        node._record_op_latency(
            "cas", 40_000, failed=True, at=32.0,
            error_kind="client_error")
        resp = self.history(node)
        entries = resp["latency_history"]
        self.assertEqual(len(entries), 7, resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 2, resp)
        # The total is the entries' own failed flags,
        # narrower than the kind total and never past
        # the entry count, and it agrees with GRAPH's
        # headline for the same ring.
        self.assertEqual(
            resp["latency_history_failed_calls"],
            sum(1 for e in entries if e["failed"]), resp)
        self.assertLess(
            resp["latency_history_failed_calls"],
            sum(resp["latency_history_errors"].values()),
            resp)
        self.assertLess(
            resp["latency_history_failed_calls"],
            len(entries), resp)
        with node.lock:
            graph = node._op_latency_graph()
        self.assertEqual(
            resp["latency_history_failed_calls"],
            graph["failed_calls"], graph)
        # The events filter recounts only what it keeps:
        # the ok/kinded sets, the ok-only get, one
        # failure, an unknown name.
        resp = self.history(node, ["SET"])
        self.assertEqual(len(resp["latency_history"]), 3,
                         resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 0, resp)
        resp = self.history(node, ["get"])
        self.assertEqual(len(resp["latency_history"]), 1,
                         resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 0, resp)
        resp = self.history(node, ["info", "cas"])
        self.assertEqual(len(resp["latency_history"]), 2,
                         resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 2, resp)
        resp = self.history(node, ["nosuchop"])
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 0, resp)

    def test_fast_excluded(self):
        node = self.make_node()
        # A fast failure is not retained, so the total
        # never sees it.
        node._record_op_latency(
            "set", 100, failed=True, at=1000.0,
            error_kind="client_error")
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 0, resp)
        # An ok slow call beside a slow failure reads 1.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "cas", 21_000, failed=True, at=1000.0,
            error_kind="client_error")
        resp = self.history(node)
        self.assertEqual(len(resp["latency_history"]), 2,
                         resp)
        self.assertEqual(
            resp["latency_history_failed_calls"], 1, resp)


class TestHistoryFailedTotalCluster(unittest.TestCase):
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
                resp["latency_history_failed_calls"], 1, resp)
            # GRAPH's headline agrees for the same ring.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "GRAPH"})
            self.assertEqual(
                resp["latency_graph"]["failed_calls"], 1, resp)
            with Session(addr) as session:
                resp = session.latency_history("set")
                self.assertEqual(
                    len(resp["latency_history"]), 2, resp)
                self.assertEqual(
                    resp["latency_history_failed_calls"], 1,
                    resp)
                resp = session.latency_history("incr")
                self.assertEqual(
                    len(resp["latency_history"]), 1, resp)
                self.assertEqual(
                    resp["latency_history_failed_calls"], 0,
                    resp)
            # The CLI still prints the entries as JSON;
            # the total rides the wire reply, not a second
            # line that would break JSON consumers.
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "history", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(
                [e["failed"] for e in printed],
                [False, True], printed)
            # Named RESET drops that op's failures from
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
                resp["latency_history_failed_calls"], 0, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
