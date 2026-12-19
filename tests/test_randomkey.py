"""Tests for raftkv RANDOMKEY (v0.167.0).

``randomkey`` picks one key uniformly from the keyspace —
Redis RANDOMKEY, None when the store is empty and every value
kind equally likely. It is a data read, not node-local
introspection: it rides the same ReadIndex/lease path as
``dbsize`` / ``scan``, so the named key existed at the read
index the reply names, a session read carries the same
watermark, and a stale pick is served from a follower lease.
The draw is serving-node randomness, never replicated.
Not a pipeline op: the pipeline carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import randomkey as client_randomkey
from raftkv.store import KVStore


def randomkey(addr, **extra):
    msg = {"type": "client", "op": "randomkey"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestRandomkeyStore(unittest.TestCase):
    def test_empty_single_and_uniform_index(self):
        store = KVStore()
        self.assertIsNone(store.randomkey())
        self.assertIsNone(store.randomkey(rand=0.0))
        store.apply({"op": "set", "key": "only", "value": ""})
        for draw in (0.0, 0.5, 0.999999):
            self.assertEqual(store.randomkey(rand=draw), "only")
        # Every value kind is in the draw, and the pick is a
        # uniform index into the sorted key index: with four
        # keys each quarter of [0, 1) names one of them.
        store.apply({"op": "hset", "key": "aaa",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "zadd", "key": "mmm",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "xadd", "key": "zzz", "id": "1-0",
                     "pairs": [["f", "v"]]})
        self.assertEqual(
            [store.randomkey(rand=d)
             for d in (0.0, 0.25, 0.5, 0.75, 0.999999)],
            ["aaa", "mmm", "only", "zzz", "zzz"])
        # A bad draw is an error, not a clamped end key.
        for bad in (-0.1, 1.0, "0.5", True, float("nan")):
            with self.assertRaises(ValueError):
                store.randomkey(rand=bad)
        # Picking notes no access on the picked key.
        before = store.object_idletime("only", now=1000.0)
        store.randomkey(rand=0.5)
        self.assertEqual(
            store.object_idletime("only", now=1000.0), before)
        # Deleting down to empty answers None again.
        for key in ("aaa", "mmm", "only", "zzz"):
            store.apply({"op": "del", "key": key})
        self.assertIsNone(store.randomkey())

    def test_log_ttl_expiry(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v",
                     "ttl_entries": 2}, index=1)
        self.assertEqual(store.randomkey(rand=0.0), "k")
        store.expire_up_to(3)
        store.apply({"op": "set", "key": "b", "value": "2"},
                    index=3)
        self.assertEqual(store.randomkey(rand=0.0), "b")


class TestRandomkeyCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = randomkey(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("randomkey"), resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "set", key="a", value="1")
            # One key: the pick is that key, every time.
            for _ in range(5):
                self.assertEqual(
                    randomkey(addr).get("randomkey"), "a")
            write(addr, "hset", key="h", pairs=[["f", "v"]])
            write(addr, "set", key="z", value="3")
            picks = {randomkey(addr).get("randomkey")
                     for _ in range(30)}
            self.assertTrue(picks <= {"a", "h", "z"}, picks)
            # RANDOMKEY takes no arguments, and bad read
            # params are client errors, not picks.
            for extra in ({"key": "a"}, {"count": 1},
                          {"min_commit_index": -1},
                          {"min_commit_index": "x"}):
                resp = randomkey(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            # A follower redirects (client_request follows
            # it): the pick is the leader's linearizable one.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = randomkey(cluster.addrs[follower])
            self.assertIn(resp.get("randomkey"),
                          {"a", "h", "z"}, resp)
            # A wall-expired key is never picked: once it is
            # the only key and its deadline passes, the read
            # purges it first and answers None, like a get.
            write(addr, "flushdb")
            write(addr, "psetex", key="short", value="v",
                  milliseconds=700)
            self.assertEqual(
                randomkey(addr).get("randomkey"), "short")
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = randomkey(addr)
                if resp.get("randomkey") is None:
                    break
                time.sleep(0.05)
            self.assertIsNone(resp.get("randomkey"), resp)
        finally:
            cluster.stop_all()

    def test_stale_served_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = write(cluster.addrs[leader.id], "set",
                         key="a", value="1")
            self.assertEqual(resp.get("status"), "ok", resp)
            # Bounded-stale by design: wait until the follower
            # has applied the write before asserting it serves
            # the pick, like the stale dbsize test.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = randomkey(cluster.addrs[follower.id],
                                 stale_ok=True)
                if (resp.get("randomkey") == "a"
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("randomkey"), "a", resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.live
                            if n != leader.id)
            with Session(addr) as session:
                self.assertIsNone(
                    session.randomkey().get("randomkey"))
                session.set("a", "1")
                # Read-your-writes: the pick draws from a
                # keyspace including the session's own write.
                self.assertEqual(
                    session.randomkey().get("randomkey"), "a")
                replies = session.pipeline(
                    [{"op": "randomkey"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's redirect.
            self.assertEqual(
                client_randomkey(
                    cluster.addrs[follower]).get("randomkey"),
                "a")
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "randomkey"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "a")
            # Empty store: the CLI prints (nil), like Redis.
            write(addr, "flushdb")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "randomkey"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
