"""Tests for raftkv LATENCY LATEST / RESET (v0.177.0).

``latency`` is Redis's latency introspection over the
node-local per-op samples (v0.176.0): LATEST reads the table
back per op — lifetime calls / failed_calls / avg / max /
last handler microseconds plus p50/p95/p99 nearest-rank
percentiles over only the retained recent samples — and
RESET clears the table, every op or only the named events,
answering how many entries went. Node-local like INFO: a
follower reports and clears its own table, never redirects.
A latency call is recorded after its reply, so a fresh node
answers LATEST empty and a RESET leaves its own ``latency``
entry behind. Nothing is appended, and it is not a pipeline
op: the pipeline carries writes only.
"""

import json
import subprocess
import tempfile
import sys
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import latency_latest as client_latest
from raftkv.client import latency_reset as client_reset
from raftkv.raft import RaftNode
from raftkv.store import KVStore


def latency_req(addr, **extra):
    msg = {"type": "client", "op": "latency"}
    msg.update(extra)
    return client_request(addr, msg)


class TestLatencyPercentiles(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def test_nearest_rank_percentiles(self):
        pct = RaftNode._latency_percentile
        self.assertEqual(pct([7], 50), 7)
        self.assertEqual(pct([7], 99), 7)
        samples = [10, 20, 30, 40]
        self.assertEqual(pct(samples, 50), 20)
        self.assertEqual(pct(samples, 95), 40)
        self.assertEqual(pct(samples, 99), 40)

    def test_latest_window_percentiles_lifetime_counts(self):
        node = self.make_node()
        # 20 calls, only the last 16 samples (5..20) retained:
        # percentiles describe that window, calls/avg/max the
        # lifetime.
        for us in range(1, 21):
            node._record_op_latency("get", us, failed=(us == 20))
        node._record_op_latency("set", 100, failed=False)
        with node.lock:
            latest = node._op_latency_latest()
        self.assertEqual(list(latest), ["get", "set"])
        entry = latest["get"]
        self.assertEqual(entry["calls"], 20)
        self.assertEqual(entry["failed_calls"], 1)
        self.assertEqual(entry["samples"], 16)
        self.assertEqual(entry["avg_us"], 210 // 20)
        self.assertEqual(entry["max_us"], 20)
        self.assertEqual(entry["last_us"], 20)
        # Window 5..20: p50 is the 8th smallest, p95/p99 the
        # window maximum.
        self.assertEqual(entry["p50_us"], 12)
        self.assertEqual(entry["p95_us"], 20)
        self.assertEqual(entry["p99_us"], 20)
        self.assertEqual(latest["set"]["p50_us"], 100)


class TestLatencyCluster(unittest.TestCase):
    def test_latest_reset_and_self_recording(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            # A fresh node answers empty: this LATEST is
            # recorded only after its reply.
            resp = latency_req(addr, sub="LATEST")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["latency_latest"], {}, resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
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

            resp = latency_req(addr, sub="latest")
            latest = resp["latency_latest"]
            self.assertEqual(list(latest), sorted(latest), resp)
            self.assertEqual(latest["set"]["calls"], 2, resp)
            self.assertEqual(latest["get"]["calls"], 1, resp)
            # The first LATEST, recorded after its reply.
            self.assertEqual(latest["latency"]["calls"], 1, resp)
            entry = latest["set"]
            self.assertEqual(entry["samples"], 2, resp)
            self.assertLessEqual(entry["p50_us"],
                                 entry["p95_us"], resp)
            self.assertLessEqual(entry["p95_us"],
                                 entry["p99_us"], resp)
            self.assertLessEqual(entry["p99_us"],
                                 entry["max_us"], resp)
            # Agrees with the status table behind it.
            status = cluster.status(leader.id)["op_latency"]
            self.assertEqual(entry["last_us"],
                             status["set"]["last_us"], status)
            self.assertEqual(entry["max_us"],
                             status["set"]["max_us"], status)

            # RESET named events: case-insensitive, duplicates
            # count once, an unknown name resets nothing.
            resp = latency_req(
                addr, sub="RESET",
                events=["SET", "set", "nosuchop"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["latency_reset"], 1, resp)
            resp = latency_req(addr, sub="LATEST")
            latest = resp["latency_latest"]
            self.assertNotIn("set", latest, resp)
            self.assertIn("get", latest, resp)

            # RESET everything: get and latency (the LATESTs
            # and the named RESET) go, and the reset's own
            # recording is all the next LATEST sees.
            resp = latency_req(addr, sub="RESET")
            self.assertEqual(resp["latency_reset"], 2, resp)
            resp = latency_req(addr, sub="LATEST")
            latest = resp["latency_latest"]
            self.assertEqual(list(latest), ["latency"], resp)
            self.assertEqual(latest["latency"]["calls"], 1, resp)
            # Latency appends nothing beyond the two sets.
            self.assertEqual(len(leader.log), log_before + 2)
        finally:
            cluster.stop_all()

    def test_bad_arguments_are_errors_and_clear_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            log_before = len(leader.log)
            for extra in ({"sub": "GRAPH"},
                          {"sub": "HISTORY"},
                          {},
                          {"sub": 1},
                          {"sub": "LATEST", "events": ["set"]},
                          {"sub": "RESET", "events": "set"},
                          {"sub": "RESET", "events": [1]},
                          {"sub": "RESET", "seconds": 1}):
                resp = latency_req(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            # The failed RESETs cleared nothing.
            resp = latency_req(addr, sub="LATEST")
            self.assertIn("set", resp["latency_latest"], resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_follower_reports_and_clears_its_own_table(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            follower_addr = cluster.addrs[follower.id]
            resp = latency_req(follower_addr, sub="LATEST")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["latency_latest"], {}, resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            # A write on the leader never lands in the
            # follower's table.
            client_request(cluster.addrs[leader.id],
                           {"type": "client", "op": "set",
                            "key": "a", "value": "1"})
            resp = latency_req(follower_addr, sub="LATEST")
            self.assertEqual(list(resp["latency_latest"]),
                             ["latency"], resp)
            # Clearing the follower leaves the leader's table.
            resp = latency_req(follower_addr, sub="RESET")
            self.assertEqual(resp["latency_reset"], 1, resp)
            resp = latency_req(cluster.addrs[leader.id],
                               sub="LATEST")
            self.assertIn("set", resp["latency_latest"], resp)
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
            with Session(addr) as session:
                session.set("a", "1")
                watermark = session.last_write_index
                resp = session.latency_latest()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertIn("set", resp["latency_latest"],
                              resp)
                self.assertEqual(resp.get("node_id"), leader.id,
                                 resp)
                # Bad events are answered locally.
                resp = session.latency_reset(events=123)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                resp = session.latency_reset("set")
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp["latency_reset"], 1, resp)
                # LATENCY moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline(
                    [{"op": "latency", "sub": "LATEST"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower reports the
            # follower's own (near-empty) table.
            resp = client_latest(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertNotIn("set", resp["latency_latest"],
                             resp)
            resp = client_reset(follower_addr, ["latency"])
            self.assertEqual(resp["latency_reset"], 1, resp)
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "latest"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            # Only the module RESET's own recording remains.
            self.assertEqual(list(printed), ["latency"], printed)
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "reset", "latency", "nosuchop"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "1", out.stdout)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
