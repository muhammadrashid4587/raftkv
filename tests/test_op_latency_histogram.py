"""Tests for the per-op latency histogram in status (v0.181.0).

Each op's status entry carries a fixed log-spaced histogram
counted over every call since the node started (or the op
was last RESET): ``histogram_bounds_us`` upper bounds,
``histogram_counts`` per bound plus a final overflow count,
and lifetime p50/p95/p99 read as the upper bound of the
bucket the nearest rank lands in (None in overflow). The
counts never evict, so a tail percentile survives past the
16-sample window LATENCY LATEST reads; the resolution is
the bucket width, honestly not an exact percentile.
"""

import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.raft import (OP_LATENCY_HISTOGRAM_BOUNDS_US,
                         OP_LATENCY_SAMPLES, RaftNode)
from raftkv.store import KVStore

BOUNDS = OP_LATENCY_HISTOGRAM_BOUNDS_US


class TestOpLatencyHistogramNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def status(self, node, op="get"):
        with node.lock:
            return node._op_latency_status()[op]

    def test_bucket_edges_and_overflow(self):
        node = self.make_node()
        # At a bound lands in that bound's bucket; one past
        # it lands in the next; past the last bound is the
        # overflow count.
        for us in (0, BOUNDS[0], BOUNDS[0] + 1, BOUNDS[-1],
                   BOUNDS[-1] + 1):
            node._record_op_latency("get", us, failed=False)
        entry = self.status(node)
        self.assertEqual(entry["histogram_bounds_us"],
                         list(BOUNDS))
        counts = entry["histogram_counts"]
        self.assertEqual(len(counts), len(BOUNDS) + 1)
        self.assertEqual(counts[0], 2)
        self.assertEqual(counts[1], 1)
        self.assertEqual(counts[-2], 1)
        self.assertEqual(counts[-1], 1)
        self.assertEqual(sum(counts), entry["calls"])
        # The reply is a copy: mutating it cannot reach
        # the live table.
        counts[0] = -1
        entry["histogram_bounds_us"][0] = -1
        again = self.status(node)
        self.assertEqual(again["histogram_counts"][0], 2)
        self.assertEqual(again["histogram_bounds_us"][0],
                         BOUNDS[0])

    def test_tail_survives_sample_window(self):
        node = self.make_node()
        # 95 fast calls, then 5 slow ones, then enough fast
        # calls to evict every slow sample from the window.
        for _ in range(95):
            node._record_op_latency("get", 100, failed=False)
        for _ in range(5):
            node._record_op_latency("get", 40_000,
                                    failed=False)
        for _ in range(OP_LATENCY_SAMPLES + 4):
            node._record_op_latency("get", 100, failed=False)
        entry = self.status(node)
        self.assertNotIn(40_000, entry["samples"])
        self.assertEqual(sum(entry["histogram_counts"]),
                         entry["calls"])
        # p50 is a fast call's bucket; the slow 5 of 120
        # still put p99 in their bucket (25ms < 40ms <=
        # 50ms), quoted as its upper bound.
        self.assertEqual(entry["histogram_p50_us"], 100)
        self.assertEqual(entry["histogram_p95_us"], 100)
        self.assertEqual(entry["histogram_p99_us"], 50_000)

    def test_percentile_in_overflow_is_none(self):
        node = self.make_node()
        for _ in range(98):
            node._record_op_latency("get", 100, failed=False)
        for _ in range(2):
            node._record_op_latency(
                "get", BOUNDS[-1] + 1, failed=True)
        entry = self.status(node)
        self.assertEqual(entry["histogram_p50_us"], 100)
        self.assertEqual(entry["histogram_p95_us"], 100)
        # The p99 rank lands past the last bound: no finite
        # bound to quote, max_us beside it carries the rest.
        self.assertIsNone(entry["histogram_p99_us"])
        self.assertEqual(entry["max_us"], BOUNDS[-1] + 1)
        # No calls, no percentile.
        self.assertIsNone(
            RaftNode._histogram_percentile_us(
                [0] * (len(BOUNDS) + 1), 0, 99))

    def test_reset_clears_histogram_with_table(self):
        node = self.make_node()
        node._record_op_latency("get", 40_000, failed=False)
        node._record_op_latency("set", 100, failed=False)
        resp = node._on_latency(
            {"type": "client", "op": "latency",
             "sub": "RESET", "events": ["get"]})
        self.assertEqual(resp["latency_reset"], 1, resp)
        with node.lock:
            status = node._op_latency_status()
        self.assertNotIn("get", status)
        self.assertEqual(
            sum(status["set"]["histogram_counts"]), 1)


class TestOpLatencyHistogramCluster(unittest.TestCase):
    def test_status_histogram_over_the_wire(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for value in ("1", "2"):
                resp = client_request(
                    addr, {"type": "client", "op": "set",
                           "key": "a", "value": value})
                self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "get",
                       "key": "a"})
            self.assertEqual(resp.get("status"), "ok", resp)
            log_before = len(leader.log)
            latency = cluster.status(leader.id)["op_latency"]
            for op, calls in (("set", 2), ("get", 1)):
                entry = latency[op]
                self.assertEqual(entry["calls"], calls, entry)
                self.assertEqual(
                    entry["histogram_bounds_us"], list(BOUNDS),
                    entry)
                self.assertEqual(
                    sum(entry["histogram_counts"]), calls,
                    entry)
                # A percentile is a bucket bound at or above
                # the fastest possible reading, never an
                # invented exact figure past the bounds.
                for pct in ("histogram_p50_us",
                            "histogram_p95_us",
                            "histogram_p99_us"):
                    self.assertIn(entry[pct],
                                  list(BOUNDS) + [None], entry)
            # Reading status appends nothing.
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
