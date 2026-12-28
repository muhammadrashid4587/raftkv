"""Tests for the error-kind total in LATENCY HISTORY
(v0.192.0).

The HISTORY reply carries ``latency_history_errors``
beside its entries — the per-kind counts of the
filtered entries' ``error_kind`` flags (v0.187.0),
sorted by kind, empty on an empty or ok-only ring. It
stays wider than the entries' ``failed`` flags, which
mark only actual failures, while the total also counts
redirects, timeouts, and apply-time outcomes, and it
agrees with GRAPH's top-level ``errors`` total
(v0.191.0) for the same filter. Fast kinded calls still
never enter the ring, so they never reach the total
either.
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


class TestHistoryErrorsTotalNode(unittest.TestCase):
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
        # Empty ring: the total is present, {}.
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(resp["latency_history_errors"],
                         {}, resp)
        # Two redirects beside a timeout, an apply-time
        # outcome, an ok call, and one real failure.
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
        resp = self.history(node)
        entries = resp["latency_history"]
        self.assertEqual(len(entries), 6, resp)
        self.assertEqual(
            resp["latency_history_errors"],
            {"client_error": 1, "not_an_integer": 1,
             "not_leader": 2, "timeout": 1}, resp)
        # Sorted by kind, like GRAPH's total.
        self.assertEqual(
            list(resp["latency_history_errors"]),
            sorted(resp["latency_history_errors"]), resp)
        # The total is the entries' own kinds, wider than
        # the failed flags and never past the entry count
        # (the ok call is in neither), and it agrees with
        # GRAPH's headline for the same ring.
        counted = {}
        for entry in entries:
            if entry["error_kind"] is not None:
                kind = entry["error_kind"]
                counted[kind] = counted.get(kind, 0) + 1
        self.assertEqual(resp["latency_history_errors"],
                         counted, resp)
        failed = sum(1 for e in entries if e["failed"])
        self.assertGreater(
            sum(resp["latency_history_errors"].values()),
            failed, resp)
        self.assertLess(
            sum(resp["latency_history_errors"].values()),
            len(entries), resp)
        with node.lock:
            graph = node._op_latency_graph()
        self.assertEqual(resp["latency_history_errors"],
                         graph["errors"], graph)
        # The events filter recounts only what it keeps:
        # the sets, the ok-only get, an unknown name.
        resp = self.history(node, ["SET"])
        self.assertEqual(len(resp["latency_history"]), 3,
                         resp)
        self.assertEqual(resp["latency_history_errors"],
                         {"not_leader": 2, "timeout": 1},
                         resp)
        resp = self.history(node, ["get"])
        self.assertEqual(len(resp["latency_history"]), 1,
                         resp)
        self.assertEqual(resp["latency_history_errors"],
                         {}, resp)
        resp = self.history(node, ["nosuchop"])
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(resp["latency_history_errors"],
                         {}, resp)

    def test_fast_excluded_and_copy_isolated(self):
        node = self.make_node()
        # A fast kinded failure is not retained, so the
        # total never sees it.
        node._record_op_latency(
            "set", 100, failed=True, at=1000.0,
            error_kind="client_error")
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assertEqual(resp["latency_history_errors"],
                         {}, resp)
        # An ok slow call beside a kinded failure reads
        # just that kind.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "cas", 21_000, failed=True, at=1000.0,
            error_kind="client_error")
        resp = self.history(node)
        self.assertEqual(len(resp["latency_history"]), 2,
                         resp)
        self.assertEqual(resp["latency_history_errors"],
                         {"client_error": 1}, resp)
        # Copies: mutating the total cannot reach the
        # ring or the next reply.
        resp["latency_history_errors"]["client_error"] = 99
        resp["latency_history_errors"]["timeout"] = 5
        fresh = self.history(node)
        self.assertEqual(fresh["latency_history_errors"],
                         {"client_error": 1}, fresh)


class TestHistoryErrorsTotalCluster(unittest.TestCase):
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
                resp["latency_history_errors"],
                {"client_error": 1, "not_an_integer": 1,
                 "not_leader": 1}, resp)
            # GRAPH's headline agrees for the same ring.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "GRAPH"})
            self.assertEqual(resp["latency_graph"]["errors"],
                             {"client_error": 1,
                              "not_an_integer": 1,
                              "not_leader": 1}, resp)
            with Session(addr) as session:
                resp = session.latency_history("set")
                self.assertEqual(
                    len(resp["latency_history"]), 2, resp)
                self.assertEqual(
                    resp["latency_history_errors"],
                    {"client_error": 1, "not_leader": 1},
                    resp)
                resp = session.latency_history("incr")
                self.assertEqual(
                    len(resp["latency_history"]), 1, resp)
                self.assertEqual(
                    resp["latency_history_errors"],
                    {"not_an_integer": 1}, resp)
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
                [e["error_kind"] for e in printed],
                ["not_leader", "client_error"], printed)
            # Named RESET drops that op's kinds from the
            # total with the rest of its history.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET", "events": ["set"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "HISTORY"})
            self.assertEqual(len(resp["latency_history"]), 1,
                             resp)
            self.assertEqual(resp["latency_history_errors"],
                             {"not_an_integer": 1}, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
