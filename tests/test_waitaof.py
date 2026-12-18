"""Tests for raftkv WAITAOF (v0.155.0), blocking until a
write is fsynced locally and on a given number of replicas.

``waitaof numlocal numreplicas timeout`` (timeout in
milliseconds, 0 = the server's 25s cap) blocks on the leader
until the target log index — the session's last acknowledged
write when a session names one, else the leader's commit
index at arrival — is fsynced on the leader (numlocal 1) and
on that many followers, answering [local, replicas] plus
``timed_out``. log.jsonl is the AOF: appends fsync before
they return and a follower acks only after its own append
fsynced, so match_index proves the replica fsync. Nothing
is appended: WAITAOF is a wait instruction for this leader,
not a log entry. It is not a pipeline op, like wait.
"""

import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import waitaof as client_waitaof


def waitaof_req(addr, numlocal=1, numreplicas=2,
                timeout_ms=5000, **extra):
    msg = {"type": "client", "op": "waitaof",
           "numlocal": numlocal,
           "numreplicas": numreplicas,
           "timeout_ms": timeout_ms}
    msg.update(extra)
    return client_request(addr, msg)


def set_key(addr, key, value):
    return client_request(addr, {"type": "client", "op": "set",
                                 "key": key, "value": value})


class TestWaitaofCluster(unittest.TestCase):
    def test_local_and_replicas_fsynced_nothing_logs(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = set_key(addr, "a", "1")
            self.assertEqual(resp.get("status"), "ok", resp)
            log_before = len(leader.log)
            resp = waitaof_req(addr, numlocal=1, numreplicas=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("waitaof"), [1, 2], resp)
            self.assertEqual(resp.get("local"), 1, resp)
            self.assertEqual(resp.get("replicas"), 2, resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertEqual(resp.get("index"),
                             leader.commit_index, resp)
            # The local leg is the tracked fsync frontier:
            # at least the target, exactly the log end.
            self.assertGreaterEqual(
                resp.get("durable_index"), resp.get("index"),
                resp)
            self.assertEqual(
                leader._durable_index,
                leader.snapshot_index + len(leader.log))
            status = client_request(addr, {"type": "status"})
            self.assertEqual(status.get("durable_index"),
                             leader._durable_index, status)
            # WAITAOF appends no log entry of its own.
            self.assertEqual(len(leader.log), log_before)
            # 0 0 answers at once with the current pair, and
            # numlocal 0 does not require the local leg.
            start = time.monotonic()
            resp = waitaof_req(addr, numlocal=0, numreplicas=0)
            self.assertEqual(resp.get("waitaof"), [1, 2], resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            resp = waitaof_req(addr, numlocal=0, numreplicas=2)
            self.assertEqual(resp.get("waitaof"), [1, 2], resp)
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
            resp = set_key(addr, "a", "1")
            self.assertEqual(resp.get("status"), "ok", resp)
            # Local is fsynced, the stopped follower is not:
            # WAITAOF 1 2 times out answering [1, 1].
            start = time.monotonic()
            resp = waitaof_req(addr, numlocal=1, numreplicas=2,
                               timeout_ms=600)
            elapsed = time.monotonic() - start
            self.assertEqual(resp.get("waitaof"), [1, 1], resp)
            self.assertIs(resp.get("timed_out"), True, resp)
            self.assertGreaterEqual(elapsed, 0.6)
            self.assertLess(elapsed, 4)
            # A longer WAITAOF blocks, then wakes when the
            # follower returns and fsyncs the entry.
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=waitaof_req(
                    addr, numlocal=1, numreplicas=2,
                    timeout_ms=10000)),
                daemon=True)
            start = time.monotonic()
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(),
                            "WAITAOF did not block")
            cluster.restart_node(follower.id)
            t.join(timeout=8)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            self.assertEqual(resp.get("waitaof"), [1, 2], resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 8)
        finally:
            cluster.stop_all()

    def test_local_leg_blocks_for_future_target(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            set_key(addr, "a", "1")
            # A target past the log end is not fsynced
            # locally yet: WAITAOF 1 0 times out [0, 0].
            future = leader.commit_index + 5
            resp = waitaof_req(addr, numlocal=1, numreplicas=0,
                               timeout_ms=600,
                               min_commit_index=future)
            self.assertEqual(resp.get("waitaof"), [0, 0], resp)
            self.assertIs(resp.get("timed_out"), True, resp)
            self.assertEqual(resp.get("index"), future, resp)
            # numlocal 0 does not wait for it at all.
            start = time.monotonic()
            resp = waitaof_req(addr, numlocal=0, numreplicas=0,
                               timeout_ms=5000,
                               min_commit_index=future)
            self.assertEqual(resp.get("waitaof"), [0, 0], resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            # A blocked local leg wakes when the next append
            # fsyncs past its target.
            target = leader._durable_index + 1
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=waitaof_req(
                    addr, numlocal=1, numreplicas=0,
                    timeout_ms=10000,
                    min_commit_index=target)),
                daemon=True)
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(),
                            "WAITAOF local leg did not block")
            set_key(addr, "b", "2")
            t.join(timeout=8)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            self.assertEqual(resp.get("local"), 1, resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertGreaterEqual(resp.get("durable_index"),
                                    target, resp)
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
                    waitaof_req(addr, numlocal=2),
                    waitaof_req(addr, numlocal=-1),
                    waitaof_req(addr, numlocal="1"),
                    waitaof_req(addr, numlocal=True),
                    waitaof_req(addr, numlocal=1.0),
                    waitaof_req(addr, numreplicas=-1),
                    waitaof_req(addr, numreplicas="2"),
                    waitaof_req(addr, numreplicas=True),
                    waitaof_req(addr, timeout_ms=-1),
                    waitaof_req(addr, timeout_ms="x"),
                    waitaof_req(addr, timeout_ms=True),
                    client_request(
                        addr, {"type": "client", "op": "waitaof",
                               "numreplicas": 1,
                               "timeout_ms": 100}),
                    client_request(
                        addr, {"type": "client", "op": "waitaof",
                               "numlocal": 1,
                               "timeout_ms": 100}),
                    waitaof_req(addr, min_commit_index=-1),
                    waitaof_req(addr, min_commit_index="x")):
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
                resp = session.waitaof(1, 2, timeout_ms=5000)
                self.assertEqual(resp.get("waitaof"), [1, 2],
                                 resp)
                self.assertIs(resp.get("timed_out"), False,
                              resp)
                # The session's own write is the target, and
                # the watermark does not move for a wait.
                self.assertEqual(resp.get("index"), watermark,
                                 resp)
                self.assertEqual(session.last_write_index,
                                 watermark)
                self.assertEqual(
                    session.waitaof(2, 1).get("status"),
                    "error")
                self.assertEqual(
                    session.waitaof(1, -1).get("status"),
                    "error")
                self.assertEqual(
                    session.waitaof(True, 1).get("status"),
                    "error")
                self.assertEqual(
                    session.waitaof(1, 1, timeout_ms=-1)
                    .get("status"), "error")
                replies = session.pipeline([
                    {"op": "waitaof", "numlocal": 1,
                     "numreplicas": 1, "timeout_ms": 100}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_waitaof(cluster.addrs[follower.id],
                                  1, 2, timeout_ms=5000)
            self.assertEqual(resp.get("waitaof"), [1, 2], resp)
            self.assertEqual(
                client_waitaof(addr, 2, 1).get("status"),
                "error")
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "waitaof", "1", "2", "5000"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "[1, 2]")
            # More replicas than exist: the timeout answers
            # with the pair there is.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "waitaof", "1", "3", "300"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "[1, 2]")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
