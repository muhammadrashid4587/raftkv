"""Tests for the INFO errorstats section (v0.184.0).

One ``errorstat_<op>_<kind>:count=N`` line per non-ok
outcome kind this node has answered, sorted by op then
kind: client errors split into wrongtype / removed /
unknown / in_progress / client_error, apply-time
failures by their reason, and not_leader redirects and
timeouts under their own names. Wider than
commandstats' failed_calls (error replies and
exceptions only): a redirect or a CAS mismatch counts
here without being a failed call. The same per-op
counts ride status op_latency as ``errors``; LATENCY
RESET clears them with the table.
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


class TestErrorKindClassification(unittest.TestCase):
    def test_kinds(self):
        kind = RaftNode._error_kind
        self.assertIsNone(kind({"status": "ok"}))
        self.assertIsNone(kind({}))
        self.assertIsNone(kind("nope"))
        self.assertEqual(kind({"status": "not_leader"}),
                         "not_leader")
        self.assertEqual(kind({"status": "timeout"}),
                         "timeout")
        self.assertEqual(
            kind({"status": "incr_failed",
                  "reason": "not_an_integer"}),
            "not_an_integer")
        self.assertEqual(kind({"status": "cas_failed"}),
                         "cas_failed")
        self.assertEqual(
            kind({"status": "error",
                  "error": "WRONGTYPE Operation against "
                           "a key holding the wrong kind"}),
            "wrongtype")
        self.assertEqual(
            kind({"status": "error",
                  "error": "this node was removed from "
                           "the cluster"}),
            "removed")
        self.assertEqual(
            kind({"status": "error",
                  "error": "unknown getex option: x"}),
            "unknown")
        self.assertEqual(
            kind({"status": "error",
                  "error": "Background save already in "
                           "progress"}),
            "in_progress")
        self.assertEqual(
            kind({"status": "error",
                  "error": "info sections must be a list"}),
            "client_error")


class TestInfoErrorstatsNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def test_section_sorted_and_status_agrees(self):
        node = self.make_node()
        resp = node._on_info({"sections": ["errorstats"]})
        self.assertEqual(
            resp["sections"]["errorstats"], {}, resp)
        node._record_op_latency("set", 10, failed=False,
                                error_kind="not_leader")
        node._record_op_latency("set", 10, failed=False,
                                error_kind="not_leader")
        node._record_op_latency("info", 10, failed=True,
                                error_kind="client_error")
        # A failed call with no kind, and an unshaped kind
        # folding to other instead of breaking the text.
        node._record_op_latency("get", 10, failed=True)
        node._record_op_latency("get", 10, failed=True,
                                error_kind="bad\nkind:x")
        node._record_op_latency("get", 10, failed=False)
        resp = node._on_info({"sections": ["errorstats"]})
        stats = resp["sections"]["errorstats"]
        self.assertEqual(list(stats), [
            "errorstat_get_error", "errorstat_get_other",
            "errorstat_info_client_error",
            "errorstat_set_not_leader"], resp)
        self.assertEqual(stats["errorstat_set_not_leader"],
                         "count=2", resp)
        self.assertIn("# Errorstats\r\n", resp.get("info") or "", resp)
        self.assertIn("errorstat_set_not_leader:count=2\r\n",
                      resp.get("info") or "", resp)
        with node.lock:
            status = node._op_latency_status()
        self.assertEqual(status["set"]["errors"],
                         {"not_leader": 2}, status)
        # Redirects are counted, not failed; the reply is
        # a copy.
        self.assertEqual(status["set"]["failed_calls"], 0)
        status["set"]["errors"]["not_leader"] = 99
        with node.lock:
            again = node._op_latency_status()
        self.assertEqual(again["set"]["errors"],
                         {"not_leader": 2}, again)


class TestInfoErrorstatsCluster(unittest.TestCase):
    def test_errorstats_over_the_wire(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            faddr = cluster.addrs[follower.id]
            # A redirect charged to the follower.
            resp = send_rpc(faddr[0], faddr[1],
                            {"type": "client", "op": "set",
                             "key": "a", "value": "1"},
                            timeout=5.0)
            self.assertEqual(resp.get("status"), "not_leader",
                             resp)
            # A client error and an apply-time failure on
            # the leader.
            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": "server"})
            self.assertEqual(resp.get("status"), "error", resp)
            resp = client_request(
                addr, {"type": "client", "op": "set",
                       "key": "n", "value": "abc"})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "incr",
                       "key": "n"})
            self.assertEqual(resp.get("status"),
                             "incr_failed", resp)
            log_before = len(leader.log)

            resp = client_request(
                faddr, {"type": "client", "op": "info",
                        "sections": ["errorstats"]})
            self.assertEqual(
                resp["sections"]["errorstats"],
                {"errorstat_set_not_leader": "count=1"}, resp)

            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["errorstats"]})
            stats = resp["sections"]["errorstats"]
            self.assertEqual(
                stats.get("errorstat_info_client_error"),
                "count=1", resp)
            self.assertEqual(
                stats.get("errorstat_incr_not_an_integer"),
                "count=1", resp)
            self.assertIn(
                "errorstat_incr_not_an_integer:count=1",
                resp.get("info") or "", resp)
            # Status agrees; incr_failed is not a failed
            # call, the malformed INFO is.
            latency = cluster.status(leader.id)["op_latency"]
            self.assertEqual(latency["incr"]["errors"],
                             {"not_an_integer": 1}, latency)
            self.assertEqual(latency["incr"]["failed_calls"],
                             0, latency)
            self.assertEqual(latency["info"]["failed_calls"],
                             1, latency)
            with Session(addr) as session:
                resp = session.info(["errorstats"])
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertIn("errorstat_info_client_error",
                              resp["sections"]["errorstats"],
                              resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "info", "errorstats"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn(
                "errorstat_incr_not_an_integer:count=1",
                out.stdout)
            # LATENCY RESET clears errorstats with the table
            # (its own call is recorded after the reply, ok,
            # so the section answers empty next).
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET"})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["errorstats"]})
            self.assertEqual(
                resp["sections"]["errorstats"], {}, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
