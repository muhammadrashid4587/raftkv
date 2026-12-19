"""Tests for histogram percentiles in LATENCY LATEST/DOCTOR
(v0.182.0).

LATEST now carries ``histogram_p50_us`` / ``histogram_p95_us``
/ ``histogram_p99_us`` beside the recent-window percentiles:
the lifetime figures status has reported since v0.181.0, as
bucket upper bounds (None in the overflow bucket), so a tail
that has left the 16-sample window is still quoted. DOCTOR
quotes those percentiles in its slow-median / tail-spike
advice and in a no-issue answer, and names a lifetime tail
the window may have forgotten once an op has at least 100
calls — below that a histogram p99 is only the maximum of a
handful of calls, quoted in LATEST but not diagnosed from.
"""

import json
import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import OP_LATENCY_SAMPLES, RaftNode
from raftkv.store import KVStore


def latency_req(addr, **extra):
    msg = {"type": "client", "op": "latency"}
    msg.update(extra)
    return client_request(addr, msg)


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


class TestLatencyHistogramLatestDoctorNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def doctor(self, node):
        with node.lock:
            return node._op_latency_doctor()

    def test_latest_quotes_lifetime_tail_window_forgot(self):
        node = self.make_node()
        seed_evicted_tail(node)
        with node.lock:
            latest = node._op_latency_latest()["get"]
            status = node._op_latency_status()["get"]
        # The window really has forgotten the slow calls.
        self.assertEqual(latest["p50_us"], 100)
        self.assertEqual(latest["p99_us"], 100)
        self.assertEqual(latest["samples"], OP_LATENCY_SAMPLES)
        # The lifetime percentiles match status exactly and
        # still show the tail, at bucket resolution.
        for pct in ("histogram_p50_us", "histogram_p95_us",
                    "histogram_p99_us"):
            self.assertEqual(latest[pct], status[pct], pct)
        self.assertEqual(latest["histogram_p50_us"], 100)
        self.assertEqual(latest["histogram_p95_us"], 100)
        self.assertEqual(latest["histogram_p99_us"], 50_000)
        self.assertEqual(latest["calls"], 120)
        self.assertEqual(latest["max_us"], 40_000)

    def test_doctor_names_lifetime_tail(self):
        node = self.make_node()
        seed_evicted_tail(node)
        text = self.doctor(node)
        self.assertIn("a few issues to report", text)
        self.assertIn("Lifetime tail: 'get' has a histogram "
                      "p99 at most 50000 us over 120 call(s)",
                      text)
        self.assertIn("its retained window no longer shows "
                      "it (recent p50 100 us, p99 100 us",
                      text)
        self.assertIn("Lifetime histogram for 'get' over 120 "
                      "call(s): p50 at most 100 us, p95 at "
                      "most 100 us, p99 at most 50000 us "
                      "(bucket upper bounds, not exact "
                      "figures)", text)
        # Not dressed up as a recent-window problem.
        self.assertNotIn("Slow recent median", text)
        self.assertNotIn("Tail spike", text)

    def test_doctor_overflow_and_uniformly_slow_lifetime(self):
        # Overflow p99: two >5s calls early, then fast calls
        # evict them; p99 has no finite bound to quote.
        node = self.make_node()
        for _ in range(2):
            node._record_op_latency("get", 6_000_000,
                                    failed=False)
        for _ in range(118):
            node._record_op_latency("get", 100, failed=False)
        with node.lock:
            latest = node._op_latency_latest()["get"]
        self.assertIsNone(latest["histogram_p99_us"])
        text = self.doctor(node)
        self.assertIn("Lifetime tail: 'get' has a histogram "
                      "p99 past 5000000 us over 120 call(s)",
                      text)
        # Uniformly slow lifetime, fast recent window: the
        # histogram p50 itself is past the floor, so the
        # tail ratio is not what qualifies it.
        node = self.make_node()
        for _ in range(61):
            node._record_op_latency("set", 20_000,
                                    failed=False)
        for _ in range(59):
            node._record_op_latency("set", 100, failed=False)
        text = self.doctor(node)
        self.assertIn("Lifetime tail: 'set' has a histogram "
                      "p99 at most 25000 us over 120 call(s)",
                      text)
        self.assertIn("p50 at most 25000 us", text)

    def test_below_lifetime_floor_quoted_not_diagnosed(self):
        node = self.make_node()
        # 95 calls with the slow ones already evicted from
        # the window: a slow histogram p99, but under the
        # 100-call floor for diagnosing from it, so the
        # answer stays no-issue and merely quotes it.
        for _ in range(70):
            node._record_op_latency("get", 100, failed=False)
        for _ in range(5):
            node._record_op_latency("get", 40_000,
                                    failed=False)
        for _ in range(OP_LATENCY_SAMPLES + 4):
            node._record_op_latency("get", 100, failed=False)
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertNotIn("Lifetime tail", text)
        self.assertIn("slowest lifetime histogram p99 is "
                      "'get' at most 50000 us over 95 "
                      "call(s)", text)
        # A healthy table still quotes the slowest lifetime
        # histogram p99 beside the recent p50.
        node = self.make_node()
        node._record_op_latency("bop", 100, failed=False)
        node._record_op_latency("aop", 300, failed=False)
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertIn("slowest lifetime histogram p99 is "
                      "'aop' at most 500 us over 1 call(s)",
                      text)
        self.assertIn("histogram_p50_us", text)

    def test_slow_and_tail_advice_quote_histogram(self):
        node = self.make_node()
        for _ in range(3):
            node._record_op_latency("set", 20_000,
                                    failed=False)
        for us in (100, 100, 100, 50_000):
            node._record_op_latency("get", us, failed=False)
        text = self.doctor(node)
        self.assertIn("Slow recent median: 'set'", text)
        self.assertIn("Lifetime histogram for 'set' over 3 "
                      "call(s): p50 at most 25000 us", text)
        self.assertIn("Tail spike: 'get'", text)
        self.assertIn("Lifetime histogram for 'get' over 4 "
                      "call(s): p50 at most 100 us, p95 at "
                      "most 50000 us, p99 at most 50000 us",
                      text)
        # Already named ops are not named again as a
        # lifetime tail.
        self.assertNotIn("Lifetime tail", text)


class TestLatencyHistogramLatestDoctorCluster(
        unittest.TestCase):
    def test_latest_and_doctor_over_the_wire(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            seed_evicted_tail(leader)
            log_before = len(leader.log)
            resp = latency_req(addr, sub="LATEST")
            self.assertEqual(resp.get("status"), "ok", resp)
            entry = resp["latency_latest"]["get"]
            self.assertEqual(entry["p99_us"], 100, entry)
            self.assertEqual(entry["histogram_p50_us"], 100,
                             entry)
            self.assertEqual(entry["histogram_p99_us"],
                             50_000, entry)
            resp = latency_req(addr, sub="DOCTOR")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIn("Lifetime tail: 'get'",
                          resp["latency_doctor"], resp)
            with Session(addr) as session:
                resp = session.latency_latest()
                self.assertEqual(
                    resp["latency_latest"]["get"]
                    ["histogram_p99_us"], 50_000, resp)
                resp = session.latency_doctor()
                self.assertIn("Lifetime tail: 'get'",
                              resp["latency_doctor"], resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "latest"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            cli_latest = json.loads(out.stdout)
            self.assertEqual(
                cli_latest["get"]["histogram_p99_us"],
                50_000, cli_latest)
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "doctor"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("Lifetime tail: 'get'", out.stdout)
            # Reading latency appends nothing.
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
