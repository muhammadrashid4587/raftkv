"""Tests for the top-level failed-call total in LATENCY
GRAPH (v0.190.0).

The GRAPH reply carries ``failed_calls`` beside
``count`` — how many of the retained slow calls in the
filtered ring were actual failed calls (HISTORY's
per-call ``failed``, v0.179.0), the per-bucket
``failed_calls`` sum (v0.189.0) without summing the
buckets. It stays narrower than the wider per-bucket
``errors`` kind counts (v0.188.0), which also count
redirects, timeouts, and apply-time outcomes. Fast
failed calls still never enter the ring, so they never
reach the total either.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore


class TestGraphFailedTotalNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def graph(self, node, events=None):
        with node.lock:
            return node._op_latency_graph(events)

    def test_total_agrees_with_buckets_and_history(self):
        node = self.make_node()
        # Empty ring: the headline total is present, 0.
        graph = self.graph(node)
        self.assertEqual(graph["count"], 0, graph)
        self.assertEqual(graph["failed_calls"], 0, graph)
        # Kinded is not failed: redirects, a timeout, and
        # an apply-time outcome beside two failures.
        node._record_op_latency(
            "set", 20_000, failed=False, at=0.0,
            error_kind="timeout")
        node._record_op_latency(
            "set", 21_000, failed=False, at=0.5,
            error_kind="not_leader")
        node._record_op_latency(
            "incr", 30_000, failed=False, at=15.0,
            error_kind="not_an_integer")
        node._record_op_latency(
            "info", 80_000, failed=True, at=31.0,
            error_kind="client_error")
        node._record_op_latency(
            "cas", 81_000, failed=True, at=31.0)
        graph = self.graph(node)
        self.assertEqual(graph["count"], 5, graph)
        self.assertEqual(graph["failed_calls"], 2, graph)
        # The headline is the bucket sum and HISTORY's
        # flags, under both count and the kind total.
        self.assertEqual(
            graph["failed_calls"],
            sum(b["failed_calls"] for b in graph["buckets"]),
            graph)
        with node.lock:
            history = node._op_latency_history()
        self.assertEqual(
            graph["failed_calls"],
            sum(1 for e in history if e["failed"]), history)
        self.assertLessEqual(graph["failed_calls"],
                             graph["count"], graph)
        self.assertLess(
            graph["failed_calls"],
            sum(sum(b["errors"].values())
                for b in graph["buckets"]), graph)
        # The events filter recounts only what it keeps:
        # the sets hold no failure, the cas alone one, an
        # unknown name an empty 0.
        self.assertEqual(
            self.graph(node, ["SET"])["failed_calls"], 0)
        graph = self.graph(node, ["cas"])
        self.assertEqual(graph["count"], 1, graph)
        self.assertEqual(graph["failed_calls"], 1, graph)
        graph = self.graph(node, ["nosuchop"])
        self.assertEqual(graph["count"], 0, graph)
        self.assertEqual(graph["failed_calls"], 0, graph)

    def test_fast_excluded_and_copy_isolated(self):
        node = self.make_node()
        # A fast failure counts in the aggregate but is
        # not retained, so the total never sees it.
        node._record_op_latency(
            "set", 100, failed=True, at=1000.0,
            error_kind="client_error")
        graph = self.graph(node)
        self.assertEqual(graph["count"], 0, graph)
        self.assertEqual(graph["failed_calls"], 0, graph)
        # One stamp, one bucket: an ok slow call beside a
        # kindless failure reads one of two failed.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "cas", 21_000, failed=True, at=1000.0)
        graph = self.graph(node)
        self.assertEqual(graph["count"], 2, graph)
        self.assertEqual(graph["failed_calls"], 1, graph)
        # Copies: mutating the total cannot reach the
        # ring or the next graph.
        graph["failed_calls"] = 99
        self.assertEqual(self.graph(node)["failed_calls"], 1)


class TestGraphFailedTotalCluster(unittest.TestCase):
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
                graph["failed_calls"],
                sum(b["failed_calls"]
                    for b in graph["buckets"]), resp)
            with Session(addr) as session:
                resp = session.latency_graph("set")
                graph = resp["latency_graph"]
                self.assertEqual(graph["count"], 2, resp)
                self.assertEqual(graph["failed_calls"], 1,
                                 resp)
                resp = session.latency_graph("incr")
                graph = resp["latency_graph"]
                self.assertEqual(graph["count"], 1, resp)
                self.assertEqual(graph["failed_calls"], 0,
                                 resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "graph", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            lines = out.stdout.splitlines()
            self.assertIn(
                "2 slow call(s) at or above 10000 us, "
                "1 failed,", lines[1], out.stdout)
            self.assertEqual(
                lines[3], "failed calls by bucket: #31 1",
                out.stdout)
            # Named RESET drops that op's failures from
            # the total with the rest of its history.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET", "events": ["set"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "GRAPH"})
            graph = resp["latency_graph"]
            self.assertEqual(graph["count"], 1, resp)
            self.assertEqual(graph["failed_calls"], 0, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
