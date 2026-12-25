"""Tests for raftkv LATENCY GRAPH (v0.180.0).

``latency`` GRAPH is Redis's ASCII sparkline over the
node-local slow-call ring behind LATENCY HISTORY
(v0.179.0): retained calls (at or above 10ms handler
time, at most 128) bucketed by time into at most 32
equal-width buckets from the earliest to the latest
stamp, each bucket's character scaled by its peak
handler time against the ring's peak, a space where no
slow call is retained, with exact per-bucket count and
peak alongside. The named ``events`` filter it exactly
as HISTORY. An empty sparkline means no slow call is
retained, not that none ever happened. Node-local like
HISTORY: a follower graphs its own slow calls, never
redirects. A graph call is recorded after its reply,
so a fresh node answers empty. Nothing is appended,
and it is not a pipeline op: the pipeline carries
writes only.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import latency_graph as client_graph
from raftkv.raft import (LATENCY_GRAPH_BUCKETS,
                         LATENCY_GRAPH_LEVELS,
                         LATENCY_HISTORY_MAX,
                         LATENCY_HISTORY_THRESHOLD_US,
                         RaftNode)
from raftkv.store import KVStore


def latency_req(addr, **extra):
    msg = {"type": "client", "op": "latency"}
    msg.update(extra)
    return client_request(addr, msg)


class TestLatencyGraphNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def graph(self, node, events=None):
        with node.lock:
            return node._op_latency_graph(events)

    def test_empty_and_single_stamp(self):
        node = self.make_node()
        graph = self.graph(node)
        self.assertEqual(graph["sparkline"], "")
        self.assertEqual(graph["buckets"], [])
        self.assertEqual(graph["count"], 0)
        self.assertEqual(graph["peak_us"], 0)
        self.assertIsNone(graph["from_at"])
        self.assertIsNone(graph["to_at"])
        self.assertEqual(graph["bucket_seconds"], 0.0)
        self.assertEqual(graph["threshold_us"],
                         LATENCY_HISTORY_THRESHOLD_US)
        self.assertEqual(graph["retained_max"],
                         LATENCY_HISTORY_MAX)
        self.assertIsNone(graph["events"])
        # Fast calls never enter the ring, so never graph.
        node._record_op_latency("get", 100, failed=False,
                                at=1000.0)
        self.assertEqual(self.graph(node)["sparkline"], "")
        # One stamp is one bucket at full height (it is
        # the peak), not 32 buckets of invented future.
        node._record_op_latency("get", 20_000, failed=False,
                                at=1000.0)
        node._record_op_latency("set", 10_000, failed=True,
                                at=1000.0)
        graph = self.graph(node)
        self.assertEqual(graph["sparkline"],
                         LATENCY_GRAPH_LEVELS[-1])
        self.assertEqual(graph["buckets"], [
            {"start_at": 1000.0, "count": 2,
             "max_us": 20_000, "errors": {"error": 1},
             "failed_calls": 1}])
        self.assertEqual(graph["count"], 2)
        self.assertEqual(graph["peak_us"], 20_000)
        self.assertEqual(graph["from_at"], 1000.0)
        self.assertEqual(graph["to_at"], 1000.0)
        self.assertEqual(graph["bucket_seconds"], 0.0)

    def test_buckets_scale_filter_and_gaps(self):
        node = self.make_node()
        # Span 0..31s over 32 buckets: one second each.
        node._record_op_latency("get", 10_000, failed=False,
                                at=0.0)
        node._record_op_latency("get", 20_000, failed=False,
                                at=0.5)
        node._record_op_latency("set", 40_000, failed=False,
                                at=15.0)
        node._record_op_latency("set", 80_000, failed=True,
                                at=31.0)
        graph = self.graph(node)
        self.assertEqual(len(graph["buckets"]),
                         LATENCY_GRAPH_BUCKETS)
        self.assertEqual(len(graph["sparkline"]),
                         LATENCY_GRAPH_BUCKETS)
        self.assertEqual(graph["bucket_seconds"], 31 / 32)
        self.assertEqual(graph["count"], 4)
        self.assertEqual(graph["peak_us"], 80_000)
        self.assertEqual(graph["from_at"], 0.0)
        self.assertEqual(graph["to_at"], 31.0)
        # Bucket 0 holds both early gets, peak 20ms =
        # a quarter of the 80ms peak; bucket 15 (15s in
        # a 0.96875s grid) the 40ms set, half the peak;
        # the last stamp lands in the last bucket at
        # full height; everything between is a gap.
        self.assertEqual(graph["buckets"][0],
                         {"start_at": 0.0, "count": 2,
                          "max_us": 20_000, "errors": {},
                          "failed_calls": 0})
        self.assertEqual(graph["buckets"][15]["count"], 1)
        self.assertEqual(graph["buckets"][15]["max_us"],
                         40_000)
        self.assertEqual(graph["buckets"][-1]["count"], 1)
        self.assertEqual(graph["buckets"][-1]["max_us"],
                         80_000)
        levels = LATENCY_GRAPH_LEVELS
        self.assertEqual(
            graph["sparkline"][0],
            levels[int(20_000 / 80_000 * len(levels))])
        self.assertEqual(
            graph["sparkline"][15],
            levels[int(40_000 / 80_000 * len(levels))])
        self.assertEqual(graph["sparkline"][-1], levels[-1])
        self.assertEqual(graph["sparkline"][1], " ")
        self.assertEqual(graph["sparkline"][16], " ")
        self.assertEqual(
            sum(b["count"] for b in graph["buckets"]), 4)
        # Filter: case-insensitive, duplicates once, the
        # span and peak recomputed over what remains; an
        # unknown name graphs nothing.
        graph = self.graph(node, ["SET", "set", "nosuchop"])
        self.assertEqual(graph["events"], ["nosuchop", "set"])
        self.assertEqual(graph["count"], 2)
        self.assertEqual(graph["peak_us"], 80_000)
        self.assertEqual(graph["from_at"], 15.0)
        self.assertEqual(graph["to_at"], 31.0)
        graph = self.graph(node, ["nosuchop"])
        self.assertEqual(graph["sparkline"], "")
        self.assertEqual(graph["count"], 0)
        # Copies: mutating the reply cannot reach the ring.
        graph = self.graph(node)
        graph["buckets"][0]["count"] = 99
        self.assertEqual(self.graph(node)["buckets"][0]
                         ["count"], 2)


class TestLatencyGraphCluster(unittest.TestCase):
    def test_graph_node_local_reset_and_bad_arguments(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            follower_addr = cluster.addrs[follower.id]
            # A fresh follower graphs empty: this GRAPH is
            # recorded only after its reply, and it is fast
            # enough not to enter its own ring anyway.
            resp = latency_req(follower_addr, sub="GRAPH")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["latency_graph"]["sparkline"],
                             "", resp)
            self.assertEqual(resp["latency_graph"]["count"], 0,
                             resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"),
                             "follower", resp)
            # Seed the leader deterministically.
            leader._record_op_latency("set", 20_000,
                                      failed=False, at=2000.0)
            leader._record_op_latency("get", 80_000,
                                      failed=True, at=2031.0)
            log_before = len(leader.log)
            resp = latency_req(addr, sub="graph")
            self.assertEqual(resp.get("status"), "ok", resp)
            graph = resp["latency_graph"]
            self.assertEqual(graph["count"], 2, resp)
            self.assertEqual(graph["peak_us"], 80_000, resp)
            self.assertEqual(len(graph["sparkline"]),
                             LATENCY_GRAPH_BUCKETS, resp)
            self.assertEqual(graph["sparkline"][-1],
                             LATENCY_GRAPH_LEVELS[-1], resp)
            self.assertEqual(graph["sparkline"][1], " ", resp)
            # Named filter, case-insensitive: one stamp,
            # one bucket.
            resp = latency_req(addr, sub="GRAPH",
                               events=["GET", "nosuchop"])
            graph = resp["latency_graph"]
            self.assertEqual(graph["count"], 1, resp)
            self.assertEqual(len(graph["buckets"]), 1, resp)
            # The follower's ring is its own: still empty.
            resp = latency_req(follower_addr, sub="GRAPH")
            self.assertEqual(resp["latency_graph"]["count"], 0,
                             resp)
            # Bad arguments are client errors and clear
            # nothing.
            for extra in ({"sub": "HELP"},
                          {"sub": "GRAPH", "events": "get"},
                          {"sub": "GRAPH", "events": [1]},
                          {"sub": "GRAPH", "seconds": 1}):
                resp = latency_req(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            resp = latency_req(addr, sub="GRAPH")
            self.assertEqual(resp["latency_graph"]["count"], 2,
                             resp)
            # RESET clears the ring GRAPH reads: named,
            # then full.
            resp = latency_req(addr, sub="RESET",
                               events=["set"])
            self.assertEqual(resp["latency_reset"], 1, resp)
            resp = latency_req(addr, sub="GRAPH")
            self.assertEqual(resp["latency_graph"]["count"], 1,
                             resp)
            resp = latency_req(addr, sub="RESET")
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = latency_req(addr, sub="GRAPH")
            self.assertEqual(resp["latency_graph"]["sparkline"],
                             "", resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            follower_addr = cluster.addrs[follower.id]
            leader._record_op_latency("set", 20_000,
                                      failed=False, at=3000.0)
            with Session(addr) as session:
                session.set("a", "1")
                watermark = session.last_write_index
                resp = session.latency_graph()
                self.assertEqual(resp.get("status"), "ok", resp)
                # The seeded stamp is in there; the real
                # set above may itself have crossed 10ms
                # under load and legitimately joined.
                self.assertEqual(
                    resp["latency_graph"]["from_at"], 3000.0,
                    resp)
                self.assertGreaterEqual(
                    resp["latency_graph"]["count"], 1, resp)
                self.assertEqual(resp.get("node_id"),
                                 leader.id, resp)
                resp = session.latency_graph("get")
                self.assertEqual(resp["latency_graph"]["count"],
                                 0, resp)
                # Bad events are answered locally.
                resp = session.latency_graph(events=123)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                # GRAPH moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline(
                    [{"op": "latency", "sub": "GRAPH"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower graphs the
            # follower's own (empty) ring.
            resp = client_graph(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp["latency_graph"]["count"], 0,
                             resp)
            resp = client_graph(follower_addr, events=123)
            self.assertEqual(resp.get("status"), "error", resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "graph", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            lines = out.stdout.splitlines()
            # The seeded set is the first stamp; a real
            # set above may have crossed 10ms under load
            # and joined it, so assert the shape (some
            # bucket at the peak) and the caption, not an
            # exact one-bucket line.
            self.assertIn(LATENCY_GRAPH_LEVELS[-1], lines[0],
                          out.stdout)
            self.assertIn("slow call(s) at or above 10000 us",
                          lines[1], out.stdout)
            self.assertIn("3000.0 to", lines[1], out.stdout)
            # Graph with a filter is fine; latest/doctor
            # with events stays a CLI error.
            for argv in (["latency", "doctor", "set"],
                         ["latency", "latest", "set"]):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *argv],
                    capture_output=True, text=True,
                    timeout=15)
                self.assertNotEqual(out.returncode, 0, argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
