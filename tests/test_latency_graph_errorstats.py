"""Tests for per-bucket error kinds in LATENCY GRAPH
(v0.188.0).

Each GRAPH bucket carries ``errors`` — the sorted
per-kind errorstats counts (v0.184.0) of the retained
slow calls in that bucket, empty for an ok-only or empty
bucket — so the sparkline's buckets say whether a slow
stretch was redirects, timeouts, or real failures.
Wider than failed calls exactly as HISTORY's per-call
``error_kind`` (v0.187.0) is, and summing ``errors``
over the buckets counts the kinds off the filtered ring.
Fast non-ok calls still never enter the ring, so they
never reach a bucket either.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore


class TestGraphErrorstatsNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def graph(self, node, events=None):
        with node.lock:
            return node._op_latency_graph(events)

    def test_buckets_carry_their_own_kinds(self):
        node = self.make_node()
        # Span 0..31s over 32 buckets, as in the GRAPH
        # tests: bucket 0 the early redirects/timeout,
        # bucket 15 an apply-time failure beside an ok
        # call, the last bucket a client error.
        node._record_op_latency(
            "set", 20_000, failed=False, at=0.0,
            error_kind="timeout")
        node._record_op_latency(
            "set", 21_000, failed=False, at=0.5,
            error_kind="not_leader")
        node._record_op_latency(
            "set", 22_000, failed=False, at=0.6,
            error_kind="not_leader")
        node._record_op_latency(
            "incr", 30_000, failed=False, at=15.0,
            error_kind="not_an_integer")
        node._record_op_latency(
            "get", 31_000, failed=False, at=15.2)
        node._record_op_latency(
            "info", 80_000, failed=True, at=31.0,
            error_kind="client_error")
        graph = self.graph(node)
        # Sorted by kind within the bucket.
        self.assertEqual(graph["buckets"][0]["errors"],
                         {"not_leader": 2, "timeout": 1},
                         graph)
        self.assertEqual(
            list(graph["buckets"][0]["errors"]),
            ["not_leader", "timeout"], graph)
        # An empty bucket and the ok call in bucket 15
        # contribute no kinds.
        self.assertEqual(graph["buckets"][1]["errors"], {},
                         graph)
        self.assertEqual(graph["buckets"][1]["count"], 0,
                         graph)
        self.assertEqual(graph["buckets"][15]["errors"],
                         {"not_an_integer": 1}, graph)
        self.assertEqual(graph["buckets"][15]["count"], 2,
                         graph)
        self.assertEqual(graph["buckets"][-1]["errors"],
                         {"client_error": 1}, graph)
        # Summed over the buckets, the kinds count the
        # ring — agreeing with HISTORY's per-call kinds
        # and with the LATEST per-op aggregate, since
        # every non-ok call here is slow and retained.
        summed = {}
        for bucket in graph["buckets"]:
            for kind, n in bucket["errors"].items():
                summed[kind] = summed.get(kind, 0) + n
        self.assertEqual(
            summed,
            {"client_error": 1, "not_an_integer": 1,
             "not_leader": 2, "timeout": 1}, graph)
        with node.lock:
            history = node._op_latency_history()
            latest = node._op_latency_latest()
        from_history = {}
        for entry in history:
            if entry["error_kind"] is not None:
                kind = entry["error_kind"]
                from_history[kind] = \
                    from_history.get(kind, 0) + 1
        self.assertEqual(summed, from_history, history)
        from_latest = {}
        for entry in latest.values():
            for kind, n in entry["errors"].items():
                from_latest[kind] = \
                    from_latest.get(kind, 0) + n
        self.assertEqual(summed, from_latest, latest)
        # The events filter buckets only what it keeps:
        # the three sets re-span 0..0.6s, so the first
        # and last buckets hold their kinds and no
        # other op's kind leaks in.
        graph = self.graph(node, ["SET"])
        self.assertEqual(graph["count"], 3, graph)
        self.assertEqual(graph["buckets"][0]["errors"],
                         {"timeout": 1}, graph)
        self.assertEqual(graph["buckets"][-1]["errors"],
                         {"not_leader": 1}, graph)
        self.assertEqual(
            sum(sum(b["errors"].values())
                for b in graph["buckets"]), 3, graph)

    def test_single_stamp_fast_excluded_and_copy_isolated(self):
        node = self.make_node()
        # A fast redirect counts in the aggregate but is
        # not retained, so no bucket ever sees it.
        node._record_op_latency(
            "set", 100, failed=False, at=1000.0,
            error_kind="not_leader")
        self.assertEqual(self.graph(node)["buckets"], [])
        # One stamp is one bucket; an ok slow call beside
        # a kindless failure reads empty beside ``error``.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "cas", 21_000, failed=True, at=1000.0)
        graph = self.graph(node)
        self.assertEqual(len(graph["buckets"]), 1, graph)
        self.assertEqual(graph["buckets"][0]["errors"],
                         {"error": 1}, graph)
        # Copies: mutating a bucket's kinds cannot reach
        # the ring or the next graph.
        graph["buckets"][0]["errors"]["injected"] = 99
        graph["buckets"][0]["errors"]["error"] = 99
        self.assertEqual(
            self.graph(node)["buckets"][0]["errors"],
            {"error": 1})


class TestGraphErrorstatsCluster(unittest.TestCase):
    def test_kinds_over_the_wire_session_and_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            # Seed slow calls deterministically (a real
            # handler crossing 10ms is load-dependent);
            # seeding through the recorder also feeds the
            # aggregate kinds INFO reports.
            leader._record_op_latency(
                "set", 20_000, failed=False, at=4000.0,
                error_kind="not_leader")
            leader._record_op_latency(
                "incr", 21_000, failed=False, at=4015.0,
                error_kind="not_an_integer")
            leader._record_op_latency(
                "set", 80_000, failed=False, at=4031.0,
                error_kind="timeout")
            log_before = len(leader.log)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "GRAPH"})
            self.assertEqual(resp.get("status"), "ok", resp)
            buckets = resp["latency_graph"]["buckets"]
            self.assertEqual(buckets[0]["errors"],
                             {"not_leader": 1}, resp)
            self.assertEqual(buckets[15]["errors"],
                             {"not_an_integer": 1}, resp)
            self.assertEqual(buckets[-1]["errors"],
                             {"timeout": 1}, resp)
            self.assertEqual(buckets[1]["errors"], {}, resp)
            # INFO errorstats on that node agrees.
            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["errorstats"]})
            section = resp["sections"]["errorstats"]
            self.assertEqual(
                section.get("errorstat_set_not_leader"),
                "count=1", resp)
            self.assertEqual(
                section.get("errorstat_set_timeout"),
                "count=1", resp)
            self.assertEqual(
                section.get("errorstat_incr_not_an_integer"),
                "count=1", resp)
            with Session(addr) as session:
                resp = session.latency_graph("incr")
                buckets = resp["latency_graph"]["buckets"]
                self.assertEqual(len(buckets), 1, resp)
                self.assertEqual(
                    buckets[0]["errors"],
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
                lines[2],
                "error kinds by bucket: "
                "#0 not_leader=1; #31 timeout=1",
                out.stdout)
            # Named RESET drops that op's kinded buckets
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
            self.assertEqual(buckets[0]["errors"],
                             {"not_an_integer": 1}, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
