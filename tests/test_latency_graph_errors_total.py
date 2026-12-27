"""Tests for the top-level errors kind total in LATENCY
GRAPH (v0.191.0).

The GRAPH reply carries ``errors`` beside the top-level
``failed_calls`` total (v0.190.0) — the per-bucket
``errors`` kind counts (v0.188.0) summed over the
filtered ring, sorted by kind, empty on an empty or
ok-only ring. It stays wider than ``failed_calls``,
which counts only actual failures, while ``errors``
also counts redirects, timeouts, and apply-time
outcomes. Fast kinded calls still never enter the ring,
so they never reach the total either.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore


class TestGraphErrorsTotalNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def graph(self, node, events=None):
        with node.lock:
            return node._op_latency_graph(events)

    def test_total_agrees_with_buckets_and_history(self):
        node = self.make_node()
        # Empty ring: the headline total is present, {}.
        graph = self.graph(node)
        self.assertEqual(graph["count"], 0, graph)
        self.assertEqual(graph["errors"], {}, graph)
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
        graph = self.graph(node)
        self.assertEqual(graph["count"], 6, graph)
        self.assertEqual(graph["failed_calls"], 1, graph)
        self.assertEqual(
            graph["errors"],
            {"client_error": 1, "not_an_integer": 1,
             "not_leader": 2, "timeout": 1}, graph)
        # Sorted by kind, like the per-bucket counts.
        self.assertEqual(list(graph["errors"]),
                         sorted(graph["errors"]), graph)
        # The headline is the bucket sum and HISTORY's
        # per-call kinds, wider than failed_calls and
        # never past count (the ok call is in neither).
        bucket_sum = {}
        for bucket in graph["buckets"]:
            for kind, n in bucket["errors"].items():
                bucket_sum[kind] = bucket_sum.get(kind, 0) + n
        self.assertEqual(graph["errors"], bucket_sum, graph)
        with node.lock:
            history = node._op_latency_history()
        history_sum = {}
        for entry in history:
            if entry["error_kind"] is not None:
                kind = entry["error_kind"]
                history_sum[kind] = history_sum.get(kind, 0) + 1
        self.assertEqual(graph["errors"], history_sum, history)
        self.assertGreater(sum(graph["errors"].values()),
                           graph["failed_calls"], graph)
        self.assertLess(sum(graph["errors"].values()),
                        graph["count"], graph)
        # The events filter recounts only what it keeps:
        # the sets, the ok-only get, an unknown name.
        self.assertEqual(
            self.graph(node, ["SET"])["errors"],
            {"not_leader": 2, "timeout": 1})
        graph = self.graph(node, ["get"])
        self.assertEqual(graph["count"], 1, graph)
        self.assertEqual(graph["errors"], {}, graph)
        graph = self.graph(node, ["nosuchop"])
        self.assertEqual(graph["count"], 0, graph)
        self.assertEqual(graph["errors"], {}, graph)

    def test_fast_excluded_and_copy_isolated(self):
        node = self.make_node()
        # A fast kinded failure is not retained, so the
        # total never sees it.
        node._record_op_latency(
            "set", 100, failed=True, at=1000.0,
            error_kind="client_error")
        graph = self.graph(node)
        self.assertEqual(graph["count"], 0, graph)
        self.assertEqual(graph["errors"], {}, graph)
        # One stamp, one bucket: an ok slow call beside
        # a kinded failure reads just that kind.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "cas", 21_000, failed=True, at=1000.0,
            error_kind="client_error")
        graph = self.graph(node)
        self.assertEqual(graph["count"], 2, graph)
        self.assertEqual(graph["errors"],
                         {"client_error": 1}, graph)
        # Copies: mutating the total cannot reach the
        # ring, the buckets, or the next graph.
        graph["errors"]["client_error"] = 99
        graph["errors"]["timeout"] = 5
        fresh = self.graph(node)
        self.assertEqual(fresh["errors"],
                         {"client_error": 1}, fresh)
        self.assertEqual(fresh["buckets"][0]["errors"],
                         {"client_error": 1}, fresh)


class TestGraphErrorsTotalCluster(unittest.TestCase):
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
                       "sub": "GRAPH"})
            self.assertEqual(resp.get("status"), "ok", resp)
            graph = resp["latency_graph"]
            self.assertEqual(graph["count"], 3, resp)
            self.assertEqual(graph["failed_calls"], 1, resp)
            self.assertEqual(
                graph["errors"],
                {"client_error": 1, "not_an_integer": 1,
                 "not_leader": 1}, resp)
            bucket_sum = {}
            for bucket in graph["buckets"]:
                for kind, n in bucket["errors"].items():
                    bucket_sum[kind] = (
                        bucket_sum.get(kind, 0) + n)
            self.assertEqual(graph["errors"], bucket_sum, resp)
            with Session(addr) as session:
                resp = session.latency_graph("set")
                graph = resp["latency_graph"]
                self.assertEqual(graph["count"], 2, resp)
                self.assertEqual(
                    graph["errors"],
                    {"client_error": 1, "not_leader": 1}, resp)
                resp = session.latency_graph("incr")
                graph = resp["latency_graph"]
                self.assertEqual(graph["count"], 1, resp)
                self.assertEqual(
                    graph["errors"],
                    {"not_an_integer": 1}, resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "graph", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            lines = out.stdout.splitlines()
            self.assertEqual(
                lines[4],
                "error kinds total: client_error=1, "
                "not_leader=1", out.stdout)
            # Named RESET drops that op's kinds from the
            # total with the rest of its history.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET", "events": ["set"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "GRAPH"})
            graph = resp["latency_graph"]
            self.assertEqual(graph["count"], 1, resp)
            self.assertEqual(graph["errors"],
                             {"not_an_integer": 1}, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
