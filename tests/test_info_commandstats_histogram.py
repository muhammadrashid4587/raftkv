"""Tests for histogram percentiles in INFO commandstats
(v0.183.0).

Each ``cmdstat_<op>`` line now ends with
``histogram_p50_us`` / ``histogram_p95_us`` /
``histogram_p99_us``: the lifetime percentiles status
(v0.181.0) and LATENCY LATEST (v0.182.0) report, as
bucket upper bounds, so the tail an operator scrapes
from INFO survives past the 16-sample window. A
percentile in the overflow bucket past the last bound
is ``null`` — the same null those replies answer in
JSON, never a fabricated bound and never 0.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import OP_LATENCY_SAMPLES, RaftNode
from raftkv.store import KVStore


def parse_cmdstat(line):
    return dict(part.split("=", 1) for part in line.split(","))


def seed_evicted_tail(node, op="get"):
    # 95 fast, 5 slow, then enough fast to evict every slow
    # sample: 120 calls, recent window all fast, lifetime
    # p99 still in the slow bucket (25ms < 40ms <= 50ms).
    for _ in range(95):
        node._record_op_latency(op, 100, failed=False)
    for _ in range(5):
        node._record_op_latency(op, 40_000, failed=False)
    for _ in range(OP_LATENCY_SAMPLES + 4):
        node._record_op_latency(op, 100, failed=False)


class TestInfoCommandstatsHistogramNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def commandstats(self, node):
        resp = node._on_info({"sections": ["commandstats"]})
        self.assertEqual(resp.get("status"), "ok", resp)
        return resp

    def test_line_quotes_lifetime_tail_window_forgot(self):
        node = self.make_node()
        # A fresh node still answers an empty section.
        resp = self.commandstats(node)
        self.assertEqual(
            resp["sections"]["commandstats"], {}, resp)
        seed_evicted_tail(node)
        with node.lock:
            status = node._op_latency_status()["get"]
        resp = self.commandstats(node)
        line = resp["sections"]["commandstats"]["cmdstat_get"]
        stat = parse_cmdstat(line)
        self.assertEqual(stat["calls"], "120", line)
        self.assertEqual(
            stat["samples"], str(OP_LATENCY_SAMPLES), line)
        # The percentiles match status exactly and still
        # show the tail the retained samples have evicted,
        # at bucket resolution.
        for pct in ("histogram_p50_us", "histogram_p95_us",
                    "histogram_p99_us"):
            self.assertEqual(stat[pct], str(status[pct]), line)
        self.assertEqual(stat["histogram_p50_us"], "100", line)
        self.assertEqual(stat["histogram_p95_us"], "100", line)
        self.assertEqual(
            stat["histogram_p99_us"], "50000", line)
        # The text form carries the same line verbatim.
        self.assertIn(f"cmdstat_get:{line}\r\n",
                      resp.get("info") or "", resp)

    def test_overflow_percentile_is_null_not_a_bound(self):
        node = self.make_node()
        # Two >5s calls among fast ones: p99 lands in the
        # overflow bucket, which has no finite bound.
        for _ in range(2):
            node._record_op_latency("set", 6_000_000,
                                    failed=False)
        for _ in range(118):
            node._record_op_latency("set", 100, failed=False)
        with node.lock:
            status = node._op_latency_status()["set"]
        self.assertIsNone(status["histogram_p99_us"], status)
        resp = self.commandstats(node)
        line = resp["sections"]["commandstats"]["cmdstat_set"]
        stat = parse_cmdstat(line)
        self.assertEqual(stat["histogram_p50_us"], "100", line)
        self.assertEqual(stat["histogram_p95_us"], "100", line)
        self.assertEqual(stat["histogram_p99_us"], "null", line)
        # max_us beside it still quotes the real worst call.
        self.assertEqual(stat["max_us"], "6000000", line)


class TestInfoCommandstatsHistogramCluster(unittest.TestCase):
    def test_commandstats_over_the_wire(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            seed_evicted_tail(leader)
            log_before = len(leader.log)
            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["commandstats"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            stat = parse_cmdstat(
                resp["sections"]["commandstats"]["cmdstat_get"])
            self.assertEqual(stat["histogram_p50_us"], "100",
                             resp)
            self.assertEqual(stat["histogram_p99_us"], "50000",
                             resp)
            self.assertIn("histogram_p99_us=50000",
                          resp.get("info") or "", resp)
            # Agrees with the status table over the wire.
            status = cluster.status(leader.id)["op_latency"]
            self.assertEqual(
                stat["histogram_p99_us"],
                str(status["get"]["histogram_p99_us"]), status)
            with Session(addr) as session:
                resp = session.info(["commandstats"])
                self.assertEqual(resp.get("status"), "ok", resp)
                stat = parse_cmdstat(
                    resp["sections"]["commandstats"]
                    ["cmdstat_get"])
                self.assertEqual(stat["histogram_p95_us"],
                                 "100", resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "info", "commandstats"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("cmdstat_get:calls=120,", out.stdout)
            self.assertIn("histogram_p99_us=50000", out.stdout)
            # Reading INFO appends nothing.
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
