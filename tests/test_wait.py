"""Tests for raftkv WAIT (v0.154.0), blocking until a write
is acknowledged by a given number of replicas.

``wait numreplicas timeout`` (timeout in milliseconds, 0 =
the server's 25s cap) blocks on the leader until that many
followers hold the target log index — the session's last
acknowledged write when a session names one, else the
leader's commit index at arrival — and answers how many
followers had acknowledged when it returned, plus
``timed_out``. A committed write already has a majority, so
WAIT only ever blocks for the followers past that majority.
Nothing is appended: WAIT is a wait instruction for this
leader, not a log entry. It is not a pipeline op, like
blpop.
"""

import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import wait as client_wait


def wait_req(addr, numreplicas=2, timeout_ms=5000, **extra):
    msg = {"type": "client", "op": "wait",
           "numreplicas": numreplicas,
           "timeout_ms": timeout_ms}
    msg.update(extra)
    return client_request(addr, msg)


def set_key(addr, key, value):
    return client_request(addr, {"type": "client", "op": "set",
                                 "key": key, "value": value})


class TestWaitCluster(unittest.TestCase):
    def test_all_followers_ack_and_nothing_logs(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = set_key(addr, "a", "1")
            self.assertEqual(resp.get("status"), "ok", resp)
            # One follower is the commit majority: immediate.
            start = time.monotonic()
            resp = wait_req(addr, numreplicas=1)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertGreaterEqual(resp.get("wait"), 1, resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            # Both followers: waits for the second ack if it
            # has not landed yet, then answers 2 — the leader
            # itself never counts.
            log_before = len(leader.log)
            resp = wait_req(addr, numreplicas=2)
            self.assertEqual(resp.get("wait"), 2, resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertEqual(resp.get("index"),
                             leader.commit_index, resp)
            # WAIT appends no log entry of its own.
            self.assertEqual(len(leader.log), log_before)
            # numreplicas 0 answers at once with the count.
            start = time.monotonic()
            resp = wait_req(addr, numreplicas=0,
                            timeout_ms=5000)
            self.assertEqual(resp.get("wait"), 2, resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
        finally:
            cluster.stop_all()

    def test_timeout_then_wakes_when_follower_returns(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            cluster.stop_node(follower.id)
            # Commits on the surviving majority.
            resp = set_key(addr, "a", "1")
            self.assertEqual(resp.get("status"), "ok", resp)
            # The stopped follower cannot ack the new entry:
            # WAIT 2 times out answering the one that did.
            start = time.monotonic()
            resp = wait_req(addr, numreplicas=2,
                            timeout_ms=600)
            elapsed = time.monotonic() - start
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("wait"), 1, resp)
            self.assertIs(resp.get("timed_out"), True, resp)
            self.assertGreaterEqual(elapsed, 0.6)
            self.assertLess(elapsed, 4)
            # A longer WAIT blocks, then wakes when the
            # follower returns and acks — it does not wait
            # out its timeout.
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=wait_req(
                    addr, numreplicas=2, timeout_ms=10000)),
                daemon=True)
            start = time.monotonic()
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(), "WAIT did not block")
            cluster.restart_node(follower.id)
            t.join(timeout=8)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            self.assertEqual(resp.get("wait"), 2, resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 8)
        finally:
            cluster.stop_all()

    def test_bad_args_append_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            set_key(addr, "a", "1")
            log_before = len(leader.log)
            for resp in (
                    wait_req(addr, numreplicas=-1),
                    wait_req(addr, numreplicas="2"),
                    wait_req(addr, numreplicas=True),
                    wait_req(addr, numreplicas=1.5),
                    wait_req(addr, timeout_ms=-1),
                    wait_req(addr, timeout_ms="x"),
                    wait_req(addr, timeout_ms=True),
                    client_request(
                        addr, {"type": "client", "op": "wait",
                               "timeout_ms": 100}),
                    wait_req(addr, min_commit_index=-1),
                    wait_req(addr, min_commit_index="x")):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.set("a", "1")
                watermark = session.last_write_index
                resp = session.wait(2, timeout_ms=5000)
                self.assertEqual(resp.get("wait"), 2, resp)
                self.assertIs(resp.get("timed_out"), False,
                              resp)
                # The session's own write is the target, and
                # the watermark does not move for a wait.
                self.assertEqual(resp.get("index"), watermark,
                                 resp)
                self.assertEqual(session.last_write_index,
                                 watermark)
                self.assertEqual(
                    session.wait(-1).get("status"), "error")
                self.assertEqual(
                    session.wait(1, timeout_ms=-1)
                    .get("status"), "error")
                self.assertEqual(
                    session.wait(True).get("status"), "error")
                replies = session.pipeline([
                    {"op": "wait", "numreplicas": 1,
                     "timeout_ms": 100}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                # The session still writes normally after.
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_wait(cluster.addrs[follower.id], 2,
                               timeout_ms=5000)
            self.assertEqual(resp.get("wait"), 2, resp)
            self.assertEqual(
                client_wait(addr, -1).get("status"), "error")
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "wait", "2", "5000"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
            # More replicas than exist: the timeout answers
            # with the count there is.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "wait", "3", "300"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
