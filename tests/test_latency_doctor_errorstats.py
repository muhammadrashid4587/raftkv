"""Tests for errorstats kinds in LATENCY DOCTOR (v0.185.0).

The failed-call advice names the dominant errorstats kind
(v0.184.0) over all non-ok outcomes — redirects, timeouts,
client errors, and apply-time failure reasons, which are
wider than ``failed_calls`` — with the runners-up beside it
and advice aimed at that kind, instead of quoting one
lumped share. A node whose failures stay under the floor
but whose non-ok outcomes clear it on a kind that is not a
failed call (a not_leader redirect storm, timeouts, CAS
mismatches) is named for those outcomes instead of passing
as healthy; kinds that are failed calls stay judged by the
failed-share floor alone. A no-issue answer quotes the
dominant kind too.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore
from raftkv.transport import send_rpc


class TestDoctorErrorstatsNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def doctor(self, node):
        with node.lock:
            return node._op_latency_doctor()

    def test_failed_advice_names_dominant_kind(self):
        node = self.make_node()
        # 6 client errors (failed), 3 redirects and 2
        # apply-time mismatches (not failed), 9 ok: the
        # failed floor clears and the kinds split what
        # failed_calls lumps — quoted against the 11
        # non-ok outcomes, not the 6 failures.
        for _ in range(6):
            node._record_op_latency(
                "info", 100, failed=True,
                error_kind="client_error")
        for _ in range(3):
            node._record_op_latency(
                "set", 100, failed=False,
                error_kind="not_leader")
        for _ in range(2):
            node._record_op_latency(
                "cas", 100, failed=False,
                error_kind="mismatch")
        for _ in range(9):
            node._record_op_latency("get", 100, failed=False)
        text = self.doctor(node)
        self.assertIn("Failed calls: 6 of 20 call(s)", text)
        self.assertIn("most of them 'info' (6 of 6)", text)
        self.assertIn(
            "By errorstats kind the non-ok outcomes are "
            "'client_error' 6, 'not_leader' 3, "
            "'mismatch' 2 of 11", text)
        self.assertIn("rejected before doing work", text)
        self.assertNotIn("Non-ok outcomes:", text)

    def test_redirect_storm_named_without_failures(self):
        node = self.make_node()
        # No failed calls at all, but 8 of 12 answers were
        # redirects: not a healthy node.
        for _ in range(8):
            node._record_op_latency(
                "set", 100, failed=False,
                error_kind="not_leader")
        for _ in range(4):
            node._record_op_latency("get", 100, failed=False)
        text = self.doctor(node)
        self.assertIn("a few issues to report", text)
        self.assertIn(
            "Non-ok outcomes: 8 of 12 call(s)", text)
        self.assertIn("only 0 counted as failed calls", text)
        self.assertIn("'not_leader' 8 of 8", text)
        self.assertIn("stale leader hint", text)
        self.assertNotIn("Failed calls:", text)

    def test_timeout_and_apply_kinds_get_own_advice(self):
        node = self.make_node()
        for _ in range(5):
            node._record_op_latency(
                "set", 100, failed=False,
                error_kind="timeout")
        for _ in range(5):
            node._record_op_latency("get", 100, failed=False)
        text = self.doctor(node)
        self.assertIn("Non-ok outcomes: 5 of 10", text)
        self.assertIn("quorum health", text)

        node = self.make_node()
        for _ in range(6):
            node._record_op_latency(
                "incr", 100, failed=False,
                error_kind="not_an_integer")
        for _ in range(4):
            node._record_op_latency("get", 100, failed=False)
        text = self.doctor(node)
        self.assertIn("Non-ok outcomes: 6 of 10", text)
        self.assertIn("'not_an_integer' 6 of 6", text)
        self.assertIn("apply-time failure", text)

    def test_failed_kinds_stay_under_failed_floor(self):
        node = self.make_node()
        # Five client errors in 100 calls: under the
        # failed share, and the non-ok path must not
        # re-diagnose a kind the failed floor judged.
        for i in range(100):
            node._record_op_latency(
                "get", 100, failed=i < 5,
                error_kind="client_error" if i < 5 else None)
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertNotIn("Non-ok outcomes:", text)
        # The healthy answer still quotes the dominant kind.
        self.assertIn(
            "dominant non-ok outcome kind is "
            "'client_error' (5 of 5)", text)

    def test_below_outcome_floor_and_no_kinds(self):
        node = self.make_node()
        # Four redirects: under the five-outcome floor.
        for _ in range(4):
            node._record_op_latency(
                "set", 100, failed=False,
                error_kind="not_leader")
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertIn(
            "dominant non-ok outcome kind is "
            "'not_leader' (4 of 4)", text)
        # No non-ok outcome at all.
        node = self.make_node()
        node._record_op_latency("get", 100, failed=False)
        text = self.doctor(node)
        self.assertIn(
            "No non-ok outcome kind has been recorded.",
            text)


class TestDoctorErrorstatsCluster(unittest.TestCase):
    def test_follower_redirect_storm_over_the_wire(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            faddr = cluster.addrs[follower.id]
            # Six writes landing on the follower: six
            # redirects, zero failed calls.
            for i in range(6):
                resp = send_rpc(
                    faddr[0], faddr[1],
                    {"type": "client", "op": "set",
                     "key": f"k{i}", "value": "1"},
                    timeout=5.0)
                self.assertEqual(resp.get("status"),
                                 "not_leader", resp)
            log_before = len(follower.log)
            resp = client_request(
                faddr, {"type": "client", "op": "latency",
                        "sub": "DOCTOR"})
            self.assertEqual(resp.get("status"), "ok", resp)
            text = resp["latency_doctor"]
            self.assertIn("Non-ok outcomes: 6 of 6", text)
            self.assertIn("'not_leader' 6 of 6", text)
            self.assertIn("stale leader hint", text)
            # INFO errorstats agrees with the diagnosis.
            resp = client_request(
                faddr, {"type": "client", "op": "info",
                        "sections": ["errorstats"]})
            self.assertEqual(
                resp["sections"]["errorstats"].get(
                    "errorstat_set_not_leader"),
                "count=6", resp)
            with Session(faddr) as session:
                resp = session.latency_doctor()
                self.assertIn("Non-ok outcomes:",
                              resp["latency_doctor"], resp)
            host, port = faddr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "doctor"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("'not_leader' 6", out.stdout)
            self.assertEqual(len(follower.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
