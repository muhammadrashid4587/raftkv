"""Tests for raftkv TIME (v0.159.0), Redis's server-clock
reply.

``time`` answers ``[unix seconds, microseconds]`` from the
answering node's own wall clock. It is node-local, like INFO,
ROLE, and PING / ECHO: a follower reports itself instead of
redirecting, and even an unstarted / candidate node answers —
the point is reading that node's clock, e.g. to spot skew
between replicas. Nothing is appended, and it is not a
pipeline op: the pipeline carries writes only.
"""

import json
import subprocess
import sys
import time as wall_time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import time as client_time


def time_req(addr, **extra):
    msg = {"type": "client", "op": "time"}
    msg.update(extra)
    return client_request(addr, msg)


def assert_fresh(test, resp):
    """The reply's clock pair is well-formed and brackets now:
    seconds/micros are ints, micros in range, and the instant
    is within a few seconds of this process's clock (the nodes
    run in-process, so a stale or fabricated clock fails)."""
    pair = resp.get("time")
    test.assertIsInstance(pair, list, resp)
    test.assertEqual(len(pair), 2, resp)
    seconds, micros = pair
    test.assertIsInstance(seconds, int, resp)
    test.assertIsInstance(micros, int, resp)
    test.assertGreaterEqual(micros, 0, resp)
    test.assertLess(micros, 1_000_000, resp)
    test.assertAlmostEqual(seconds + micros / 1e6,
                           wall_time.time(), delta=5)


class TestTimeCluster(unittest.TestCase):
    def test_leader_answers_fresh_clock_nothing_logs(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            log_before = len(leader.log)
            before = wall_time.time()
            resp = time_req(addr)
            after = wall_time.time()
            self.assertEqual(resp.get("status"), "ok", resp)
            assert_fresh(self, resp)
            seconds, micros = resp["time"]
            self.assertGreaterEqual(seconds + micros / 1e6,
                                    before - 1)
            self.assertLessEqual(seconds + micros / 1e6,
                                 after + 1)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            self.assertEqual(resp.get("raft_role"), "leader", resp)
            self.assertEqual(resp.get("leader_id"), leader.id, resp)
            self.assertEqual(resp.get("removed"), False, resp)
            # A second read never goes backwards.
            resp2 = time_req(addr)
            self.assertGreaterEqual(
                resp2["time"][0] * 1_000_000 + resp2["time"][1],
                seconds * 1_000_000 + micros)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_follower_answers_itself_no_redirect(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            # The follower may not have heard a heartbeat yet
            # when the leader is first elected; poll until it
            # names the leader (its clock answers throughout).
            deadline = wall_time.time() + 5
            resp = time_req(cluster.addrs[follower.id])
            while (resp.get("leader_id") != leader.id
                   and wall_time.time() < deadline):
                wall_time.sleep(0.05)
                resp = time_req(cluster.addrs[follower.id])
            self.assertEqual(resp.get("status"), "ok", resp)
            assert_fresh(self, resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            self.assertEqual(resp.get("leader_id"), leader.id,
                             resp)
        finally:
            cluster.stop_all()

    def test_arguments_are_an_error_and_append_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            log_before = len(leader.log)
            # TIME takes no arguments, as in Redis.
            for resp in (time_req(addr, message="x"),
                         time_req(addr, seconds=1)):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_unstarted_and_candidate_answer(self):
        # The clock is the process's, not the role's: a node
        # that has not started (and a candidate) still
        # answers, with raft_role telling the truth.
        cluster = Cluster(3)
        try:
            node = next(iter(cluster.nodes.values()))
            resp = node._on_time({})
            self.assertEqual(resp.get("status"), "ok", resp)
            assert_fresh(self, resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            with node.lock:
                node.role = "candidate"
            resp = node._on_time({"type": "client", "op": "time"})
            assert_fresh(self, resp)
            self.assertEqual(resp.get("raft_role"), "candidate",
                             resp)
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
                resp = session.time()
                self.assertEqual(resp.get("status"), "ok", resp)
                assert_fresh(self, resp)
                self.assertEqual(resp.get("node_id"), leader.id,
                                 resp)
                # TIME moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline([{"op": "time"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower reports the
            # follower's clock, not the leader's.
            resp = client_time(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            assert_fresh(self, resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "time"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(len(printed), 2, out.stdout)
            self.assertAlmostEqual(
                printed[0] + printed[1] / 1e6,
                wall_time.time(), delta=5)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
