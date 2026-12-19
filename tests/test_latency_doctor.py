"""Tests for raftkv LATENCY DOCTOR (v0.178.0).

``latency`` DOCTOR is Redis's latency advice over the
node-local per-op samples (v0.176.0), the subset the LATEST
figures (v0.177.0) support honestly: a slowest recent p50
at or above 10ms, a tail spike whose window maximum dwarfs
its p50, a failed-call share worth reporting, and an
``unknown`` bucket of malformed or invented op names — each
quoted against LATEST — or a no-issue answer quoting the
slowest p50 and the failed share. No event history is kept,
so no fork/fsync diagnosis is invented. Node-local like
LATEST: a follower diagnoses its own handler times, never
redirects. A doctor call is recorded after its reply, so a
fresh node examines an empty table. Nothing is appended,
and it is not a pipeline op: the pipeline carries writes
only.
"""

import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import latency_doctor as client_doctor
from raftkv.raft import RaftNode
from raftkv.store import KVStore


def latency_req(addr, **extra):
    msg = {"type": "client", "op": "latency"}
    msg.update(extra)
    return client_request(addr, msg)


class TestLatencyDoctorNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def doctor(self, node):
        with node.lock:
            return node._op_latency_doctor()

    def test_empty_and_healthy_quote_latest_figures(self):
        node = self.make_node()
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertIn("no samples to examine", text)
        self.assertIn("not CPU time", text)
        self.assertIn("LATENCY HISTORY retains", text)
        # Ties for slowest p50 break to the smallest name.
        for name in ("bop", "aop"):
            node._record_op_latency(name, 100, failed=False)
        node._record_op_latency("aop", 300, failed=True)
        with node.lock:
            before = node._op_latency_latest()
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertIn("slowest recent p50 is 'aop' at 100 us",
                      text)
        self.assertIn("across 2 op(s) and 3 call(s)", text)
        self.assertIn("failed calls are 1 of 3 (33.3%)", text)
        # Pure read: the table is untouched.
        with node.lock:
            self.assertEqual(node._op_latency_latest(), before)

    def test_slow_tail_failed_and_unknown_issues(self):
        node = self.make_node()
        for _ in range(3):
            node._record_op_latency("set", 20_000,
                                    failed=False)
        for us in (100, 100, 100, 50_000):
            node._record_op_latency("get", us, failed=False)
        for i in range(10):
            node._record_op_latency("bogusop", 100,
                                    failed=i < 6)
        node._record_op_latency(None, 100, failed=True)
        text = self.doctor(node)
        self.assertIn("a few issues to report", text)
        self.assertIn("Slow recent median: 'set' has a p50 "
                      "of 20000 us over 3 retained "
                      "sample(s)", text)
        self.assertIn("commit wait", text)
        self.assertIn("Tail spike: 'get' reached 50000 us",
                      text)
        self.assertIn("500.0x its p50 of 100 us", text)
        self.assertIn("Failed calls: 7 of 18 call(s)", text)
        self.assertIn("most of them 'bogusop' (6 of 10)",
                      text)
        # Kindless failures count as the 'error' kind
        # (v0.185.0): the advice names it instead of
        # lumping redirects into failed calls.
        self.assertIn("By errorstats kind", text)
        self.assertIn("'error' 7 of 7", text)
        self.assertIn("Unknown ops: 1 call(s)", text)
        self.assertIn("window maximum, not a lifetime tail",
                      text)

    def test_thresholds_do_not_fire_below_the_floor(self):
        node = self.make_node()
        # p50 just under 10ms, and a spike over too few
        # samples to call a tail.
        for us in (9_999, 9_999, 500_000):
            node._record_op_latency("get", us, failed=False)
        # Four failures: under the five-failure floor.
        for i in range(4):
            node._record_op_latency("set", 100, failed=True)
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertNotIn("Slow recent median", text)
        self.assertNotIn("Tail spike", text)
        self.assertNotIn("Failed calls:", text)
        # Five failures but under a tenth of all calls.
        node = self.make_node()
        for i in range(100):
            node._record_op_latency("get", 100,
                                    failed=i < 5)
        text = self.doctor(node)
        self.assertIn("can't find any latency issue", text)
        self.assertIn("failed calls are 5 of 100 (5.0%)",
                      text)


class TestLatencyDoctorCluster(unittest.TestCase):
    def test_doctor_node_local_and_bad_arguments(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            follower_addr = cluster.addrs[follower.id]
            # A fresh follower examines an empty table: this
            # DOCTOR is recorded only after its reply.
            resp = latency_req(follower_addr, sub="DOCTOR")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIn("no samples to examine",
                          resp["latency_doctor"], resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"),
                             "follower", resp)
            # Seed the leader's table deterministically and
            # diagnose it over the wire.
            for _ in range(3):
                leader._record_op_latency("set", 20_000,
                                          failed=False)
            for us in (100, 100, 100, 50_000):
                leader._record_op_latency("get", us,
                                          failed=False)
            log_before = len(leader.log)
            resp = latency_req(addr, sub="doctor")
            self.assertEqual(resp.get("status"), "ok", resp)
            text = resp["latency_doctor"]
            self.assertIn("Slow recent median: 'set'", text,
                          resp)
            self.assertIn("Tail spike: 'get'", text, resp)
            # The follower's own table is unaffected: only
            # its first DOCTOR's recording is there.
            resp = latency_req(follower_addr, sub="LATEST")
            self.assertEqual(list(resp["latency_latest"]),
                             ["latency"], resp)
            # Events with DOCTOR and un-offered subcommands
            # are client errors and clear nothing.
            for extra in ({"sub": "DOCTOR",
                           "events": ["set"]},
                          {"sub": "HELP"},
                          {"sub": "DOCTOR", "seconds": 1}):
                resp = latency_req(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            resp = latency_req(addr, sub="LATEST")
            self.assertIn("set", resp["latency_latest"], resp)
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
            for _ in range(3):
                leader._record_op_latency("set", 20_000,
                                          failed=False)
            with Session(addr) as session:
                session.set("a", "1")
                watermark = session.last_write_index
                resp = session.latency_doctor()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertIn("Slow recent median: 'set'",
                              resp["latency_doctor"], resp)
                self.assertEqual(resp.get("node_id"),
                                 leader.id, resp)
                # DOCTOR moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline(
                    [{"op": "latency", "sub": "DOCTOR"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower diagnoses the
            # follower's own (near-empty) table.
            resp = client_doctor(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertIn("no samples to examine",
                          resp["latency_doctor"], resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "doctor"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("Slow recent median: 'set'",
                          out.stdout)
            # Doctor (and latest) with events is a CLI
            # error.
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
