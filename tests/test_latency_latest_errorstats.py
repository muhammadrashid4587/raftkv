"""Tests for errorstats kinds in LATENCY LATEST (v0.186.0).

Each per-op LATEST entry carries ``errors`` — the sorted
per-kind non-ok outcome counts (v0.184.0) status and INFO
errorstats report, empty when the op has answered nothing
non-ok — beside ``failed_calls``, so the split DOCTOR
(v0.185.0) names is checkable against the entry its advice
quotes. Wider than ``failed_calls``: redirects, timeouts,
and apply-time failures count in ``errors`` without
counting as failed calls; a client error counts in both.
"""

import json
import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore
from raftkv.transport import send_rpc


class TestLatestErrorstatsNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def latest(self, node):
        with node.lock:
            return node._op_latency_latest()

    def test_kinds_sorted_per_op_agreeing_with_status(self):
        node = self.make_node()
        # Recorded out of kind order on purpose: the reply
        # sorts by kind, exactly as status does.
        for _ in range(3):
            node._record_op_latency(
                "set", 100, failed=False,
                error_kind="not_leader")
        for _ in range(2):
            node._record_op_latency(
                "set", 100, failed=True,
                error_kind="client_error")
        node._record_op_latency(
            "cas", 100, failed=False, error_kind="mismatch")
        node._record_op_latency("get", 100, failed=False)
        latest = self.latest(node)
        self.assertEqual(
            latest["set"]["errors"],
            {"client_error": 2, "not_leader": 3}, latest)
        self.assertEqual(
            list(latest["set"]["errors"]),
            ["client_error", "not_leader"], latest)
        self.assertEqual(latest["cas"]["errors"],
                         {"mismatch": 1}, latest)
        # An ok-only op answers empty, not missing.
        self.assertEqual(latest["get"]["errors"], {}, latest)
        # Status reports the identical split per op.
        with node.lock:
            status = node._op_latency_status()
        for op in latest:
            self.assertEqual(latest[op]["errors"],
                             status[op]["errors"], op)

    def test_wider_than_failed_calls(self):
        node = self.make_node()
        # Redirects and an apply-time mismatch are not
        # failed calls; client errors are both.
        for _ in range(4):
            node._record_op_latency(
                "set", 100, failed=False,
                error_kind="not_leader")
        node._record_op_latency(
            "incr", 100, failed=False,
            error_kind="not_an_integer")
        for _ in range(2):
            node._record_op_latency(
                "info", 100, failed=True,
                error_kind="client_error")
        latest = self.latest(node)
        self.assertEqual(latest["set"]["failed_calls"], 0)
        self.assertEqual(latest["set"]["errors"],
                         {"not_leader": 4}, latest)
        self.assertEqual(latest["incr"]["failed_calls"], 0)
        self.assertEqual(latest["incr"]["errors"],
                         {"not_an_integer": 1}, latest)
        self.assertEqual(latest["info"]["failed_calls"], 2)
        self.assertEqual(latest["info"]["errors"],
                         {"client_error": 2}, latest)

    def test_errors_is_a_copy(self):
        node = self.make_node()
        node._record_op_latency(
            "set", 100, failed=False, error_kind="not_leader")
        latest = self.latest(node)
        latest["set"]["errors"]["not_leader"] = 99
        latest["set"]["errors"]["injected"] = 1
        again = self.latest(node)
        self.assertEqual(again["set"]["errors"],
                         {"not_leader": 1}, again)


class TestLatestErrorstatsCluster(unittest.TestCase):
    def test_redirects_and_apply_failure_over_the_wire(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            faddr = cluster.addrs[follower.id]
            laddr = cluster.addrs[leader.id]
            # Three writes landing on the follower: three
            # redirects, zero failed calls there.
            for i in range(3):
                resp = send_rpc(
                    faddr[0], faddr[1],
                    {"type": "client", "op": "set",
                     "key": f"k{i}", "value": "1"},
                    timeout=5.0)
                self.assertEqual(resp.get("status"),
                                 "not_leader", resp)
            resp = client_request(
                faddr, {"type": "client", "op": "latency",
                        "sub": "LATEST"})
            self.assertEqual(resp.get("status"), "ok", resp)
            entry = resp["latency_latest"]["set"]
            self.assertEqual(entry["errors"],
                             {"not_leader": 3}, entry)
            self.assertEqual(entry["failed_calls"], 0, entry)
            # INFO errorstats on that node agrees.
            resp = client_request(
                faddr, {"type": "client", "op": "info",
                        "sections": ["errorstats"]})
            self.assertEqual(
                resp["sections"]["errorstats"].get(
                    "errorstat_set_not_leader"),
                "count=3", resp)
            # An apply-time failure on the leader lands
            # under its reason, still not a failed call.
            with Session(laddr) as session:
                resp = session.set("n", "abc")
                self.assertEqual(resp.get("status"), "ok", resp)
                resp = session.incr("n")
                self.assertEqual(resp.get("status"),
                                 "incr_failed", resp)
                # Latency reads from here append nothing.
                llog_before = len(leader.log)
                resp = session.latency_latest()
                entry = resp["latency_latest"]["incr"]
                self.assertEqual(
                    entry["errors"],
                    {"not_an_integer": 1}, entry)
                self.assertEqual(entry["failed_calls"], 0,
                                 entry)
                # The ok-only set on the leader is empty.
                self.assertEqual(
                    resp["latency_latest"]["set"]["errors"],
                    {}, resp)
            with Session(faddr) as session:
                resp = session.latency_latest()
                self.assertEqual(
                    resp["latency_latest"]["set"]["errors"],
                    {"not_leader": 3}, resp)
            host, port = faddr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "latest"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            cli_latest = json.loads(out.stdout)
            self.assertEqual(cli_latest["set"]["errors"],
                             {"not_leader": 3}, cli_latest)
            self.assertEqual(len(leader.log), llog_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
