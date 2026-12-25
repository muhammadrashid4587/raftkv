"""Tests for per-bucket failed-call counts in LATENCY
GRAPH (v0.189.0).

Each GRAPH bucket carries ``failed_calls`` — how many of
its retained slow calls were actual failed calls
(HISTORY's per-call ``failed``, v0.179.0) — beside the
per-kind ``errors`` counts (v0.188.0), so a bucket says
how many of its kinded calls were real failures rather
than redirects, timeouts, or apply-time outcomes the
wider kind counts cannot separate. Summing it over the
buckets counts the filtered ring's failed calls. Fast
failed calls still never enter the ring, so they never
reach a bucket either.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore


class TestGraphFailedNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def graph(self, node, events=None):
        with node.lock:
            return node._op_latency_graph(events)

    def test_buckets_separate_failures_from_kinds(self):
        node = self.make_node()
        # Span 0..31s over 32 buckets, as in the GRAPH
        # errorstats tests: bucket 0 kinded but not
        # failed (redirects/timeout), bucket 15 an
        # apply-time outcome beside an ok call, the last
        # bucket two failures beside a redirect.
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
            "get", 31_000, failed=False, at=15.2)
        node._record_op_latency(
            "info", 80_000, failed=True, at=31.0,
            error_kind="client_error")
        node._record_op_latency(
            "cas", 81_000, failed=True, at=31.0)
        node._record_op_latency(
            "set", 82_000, failed=False, at=31.0,
            error_kind="not_leader")
        graph = self.graph(node)
        # Kinded is not failed: bucket 0 and bucket 15
        # carry kinds with no failures, an empty bucket
        # neither, and the last bucket's two failures sit
        # under its three kinded calls.
        self.assertEqual(graph["buckets"][0]["failed_calls"],
                         0, graph)
        self.assertEqual(
            sum(graph["buckets"][0]["errors"].values()), 2,
            graph)
        self.assertEqual(graph["buckets"][1]["failed_calls"],
                         0, graph)
        self.assertEqual(graph["buckets"][1]["count"], 0,
                         graph)
        self.assertEqual(
            graph["buckets"][15]["failed_calls"], 0, graph)
        self.assertEqual(
            graph["buckets"][-1]["failed_calls"], 2, graph)
        self.assertEqual(
            graph["buckets"][-1]["errors"],
            {"client_error": 1, "error": 1,
             "not_leader": 1}, graph)
        # Summed over the buckets, failed_calls counts
        # the ring's failed calls — agreeing with
        # HISTORY's per-call flags and never exceeding
        # the wider kind total.
        total_failed = sum(b["failed_calls"]
                           for b in graph["buckets"])
        self.assertEqual(total_failed, 2, graph)
        with node.lock:
            history = node._op_latency_history()
        self.assertEqual(
            total_failed,
            sum(1 for e in history if e["failed"]), history)
        self.assertLessEqual(
            total_failed,
            sum(sum(b["errors"].values())
                for b in graph["buckets"]), graph)
        # The events filter buckets only what it keeps:
        # the sets hold no failure, the cas alone one.
        graph = self.graph(node, ["SET"])
        self.assertEqual(
            sum(b["failed_calls"] for b in graph["buckets"]),
            0, graph)
        graph = self.graph(node, ["cas"])
        self.assertEqual(len(graph["buckets"]), 1, graph)
        self.assertEqual(graph["buckets"][0]["failed_calls"],
                         1, graph)

    def test_single_stamp_fast_excluded_and_copy_isolated(self):
        node = self.make_node()
        # A fast failure counts in the aggregate but is
        # not retained, so no bucket ever sees it.
        node._record_op_latency(
            "set", 100, failed=True, at=1000.0,
            error_kind="client_error")
        self.assertEqual(self.graph(node)["buckets"], [])
        # One stamp is one bucket; an ok slow call beside
        # a kindless failure reads one failed call.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "cas", 21_000, failed=True, at=1000.0)
        graph = self.graph(node)
        self.assertEqual(len(graph["buckets"]), 1, graph)
        self.assertEqual(graph["buckets"][0]["failed_calls"],
                         1, graph)
        # Copies: mutating a bucket cannot reach the
        # ring or the next graph.
        graph["buckets"][0]["failed_calls"] = 99
        self.assertEqual(
            self.graph(node)["buckets"][0]["failed_calls"], 1)


class TestGraphFailedCluster(unittest.TestCase):
    def test_failed_over_the_wire_session_and_cli(self):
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
            buckets = resp["latency_graph"]["buckets"]
            self.assertEqual(buckets[0]["failed_calls"], 0,
                             resp)
            self.assertEqual(buckets[15]["failed_calls"], 0,
                             resp)
            self.assertEqual(buckets[-1]["failed_calls"], 1,
                             resp)
            self.assertEqual(buckets[1]["failed_calls"], 0,
                             resp)
            with Session(addr) as session:
                resp = session.latency_graph("set")
                buckets = resp["latency_graph"]["buckets"]
                self.assertEqual(buckets[0]["failed_calls"],
                                 0, resp)
                self.assertEqual(buckets[-1]["failed_calls"],
                                 1, resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "graph", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            lines = out.stdout.splitlines()
            self.assertEqual(
                lines[2],
                "error kinds by bucket: "
                "#0 not_leader=1; #31 client_error=1",
                out.stdout)
            self.assertEqual(
                lines[3], "failed calls by bucket: #31 1",
                out.stdout)
            # Named RESET drops that op's failed buckets
            # with the rest of its history.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET", "events": ["set"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "GRAPH"})
            buckets = resp["latency_graph"]["buckets"]
            self.assertEqual(len(buckets), 1, resp)
            self.assertEqual(buckets[0]["failed_calls"], 0,
                             resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
