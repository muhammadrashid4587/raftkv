"""Tests for per-op client latency samples (v0.176.0).

Every client op a node handles is timed (handler elapsed
microseconds, commit/blocking wait included) and recorded
node-locally: the status RPC carries ``op_latency`` — per op
calls, failed_calls, total/avg/max/last microseconds, and the
most recent samples — and INFO gains a commandstats section
with one ``cmdstat_<op>`` line per handled op. Nothing is
appended to the log, samples are in-memory only, and an INFO
call is recorded after its reply is built, so it first
appears in the next INFO.
"""

import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.raft import (OP_LATENCY_MAX_OPS, OP_LATENCY_SAMPLES,
                         RaftNode)
from raftkv.store import KVStore
from raftkv.transport import send_rpc


def parse_cmdstat(line):
    return dict(part.split("=", 1) for part in line.split(","))


class TestOpLatencyTable(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def test_aggregation_and_sample_cap(self):
        node = self.make_node()
        for us in range(1, OP_LATENCY_SAMPLES + 5):
            node._record_op_latency("get", us, failed=(us == 3))
        with node.lock:
            status = node._op_latency_status()
        entry = status["get"]
        calls = OP_LATENCY_SAMPLES + 4
        self.assertEqual(entry["calls"], calls)
        self.assertEqual(entry["failed_calls"], 1)
        self.assertEqual(entry["total_us"],
                         sum(range(1, calls + 1)))
        self.assertEqual(entry["avg_us"],
                         entry["total_us"] // calls)
        self.assertEqual(entry["max_us"], calls)
        self.assertEqual(entry["last_us"], calls)
        # Only the most recent samples are retained, oldest
        # first, and the reply is a copy.
        self.assertEqual(
            entry["samples"],
            list(range(5, calls + 1)))
        entry["samples"].append(-1)
        with node.lock:
            again = node._op_latency_status()
        self.assertNotIn(-1, again["get"]["samples"])

    def test_unknown_names_fold_and_table_is_bounded(self):
        node = self.make_node()
        node._record_op_latency(None, 10, failed=True)
        node._record_op_latency(123, 20, failed=True)
        node._record_op_latency("", 30, failed=False)
        # A name that would break INFO's text form folds too.
        node._record_op_latency("x\ncmdstat_fake:calls=9", 40,
                                failed=False)
        for i in range(OP_LATENCY_MAX_OPS + 5):
            node._record_op_latency(f"invented{i}", 1,
                                    failed=False)
        with node.lock:
            status = node._op_latency_status()
        self.assertLessEqual(len(status), OP_LATENCY_MAX_OPS)
        # The three malformed names share the unknown bucket,
        # and invented names past the cap fold into it too.
        self.assertGreaterEqual(status["unknown"]["calls"], 4)
        self.assertEqual(status["unknown"]["failed_calls"], 2)
        self.assertEqual(list(status), sorted(status))


class TestOpLatencyCluster(unittest.TestCase):
    def test_info_commandstats_and_status_samples(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            # A fresh node: commandstats exists but is empty —
            # this INFO is recorded only after its reply.
            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["commandstats"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                resp["sections"]["commandstats"], {}, resp)
            log_before = len(leader.log)
            for value in ("1", "2"):
                resp = client_request(
                    addr, {"type": "client", "op": "set",
                           "key": "a", "value": value})
                self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "get",
                       "key": "a"})
            self.assertEqual(resp.get("status"), "ok", resp)
            # A malformed INFO is an error and counts failed.
            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": "server"})
            self.assertEqual(resp.get("status"), "error", resp)

            status = cluster.status(leader.id)
            latency = status["op_latency"]
            self.assertEqual(latency["set"]["calls"], 2, status)
            self.assertEqual(latency["get"]["calls"], 1, status)
            # The first INFO plus the malformed one.
            self.assertEqual(latency["info"]["calls"], 2, status)
            self.assertEqual(latency["info"]["failed_calls"], 1,
                             status)
            entry = latency["set"]
            self.assertEqual(len(entry["samples"]), 2, status)
            self.assertEqual(entry["total_us"],
                             sum(entry["samples"]), status)
            self.assertEqual(entry["last_us"],
                             entry["samples"][-1], status)
            self.assertEqual(entry["max_us"],
                             max(entry["samples"]), status)
            self.assertGreater(entry["total_us"], 0, status)

            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["commandstats"]})
            stats = resp["sections"]["commandstats"]
            set_stat = parse_cmdstat(stats["cmdstat_set"])
            self.assertEqual(set_stat["calls"], "2", resp)
            self.assertEqual(set_stat["failed_calls"], "0", resp)
            self.assertEqual(set_stat["samples"], "2", resp)
            self.assertEqual(int(set_stat["total_us"]),
                             entry["total_us"], resp)
            info_stat = parse_cmdstat(stats["cmdstat_info"])
            self.assertEqual(info_stat["calls"], "2", resp)
            self.assertEqual(info_stat["failed_calls"], "1", resp)
            self.assertIn("# Commandstats\r\ncmdstat_get:",
                          resp.get("info") or "", resp)
            self.assertIn("\r\ncmdstat_set:calls=2,",
                          resp.get("info") or "", resp)
            # Timing appends nothing beyond the two sets.
            self.assertEqual(len(leader.log), log_before + 2)
        finally:
            cluster.stop_all()

    def test_follower_redirect_counts_on_the_follower(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            host, port = cluster.addrs[follower.id]
            resp = send_rpc(host, port,
                            {"type": "client", "op": "set",
                             "key": "a", "value": "1"},
                            timeout=5.0)
            self.assertEqual(resp.get("status"), "not_leader",
                             resp)
            latency = cluster.status(follower.id)["op_latency"]
            # Node-local: the redirect cost the follower time,
            # and a redirect is not a failure.
            self.assertEqual(latency["set"]["calls"], 1, latency)
            self.assertEqual(latency["set"]["failed_calls"], 0,
                             latency)
            leader_latency = cluster.status(
                leader.id)["op_latency"]
            self.assertNotIn("set", leader_latency,
                             leader_latency)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
