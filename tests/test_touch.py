"""Tests for raftkv TOUCH (v0.120.0).

``touch key [key ...]`` counts how many of the named keys
exist — a key named twice counts twice, Redis TOUCH. In
Redis TOUCH also updates each key's LRU clock, but that
clock is local eviction metadata (Redis marks the command
readonly and never replicates it), and this store keeps no
access metadata or eviction policy, so there is no clock
to update: the count is the whole observable effect, and
TOUCH rides the same ReadIndex/lease path as a ``get``
instead of appending a log entry. A session read carries
the same watermark, a stale read is served from a follower
lease, and it is not a pipeline op: the pipeline carries
writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import touch as client_touch
from raftkv.store import KVStore


def touch(addr, keys, **extra):
    msg = {"type": "client", "op": "touch", "keys": keys}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestTouchStore(unittest.TestCase):
    def test_every_value_kind_and_duplicates(self):
        store = KVStore()
        self.assertEqual(store.touch(["nope"]), 0)
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "set", "key": "empty", "value": ""})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        # Every kind counts, an empty string is present, and
        # duplicates count per naming, like Redis.
        self.assertEqual(
            store.touch(["s", "h", "z", "x", "g", "pf",
                         "empty", "nope", "s"]), 8)
        self.assertEqual(store.touch(["nope", "also-nope"]), 0)
        store.apply({"op": "del", "key": "s"})
        self.assertEqual(store.touch(["s", "s"]), 0)

    def test_bad_keys_and_no_state_change(self):
        store = KVStore()
        for bad in ([], ["a"] * 1001, [1], "a", None):
            with self.assertRaises(ValueError):
                store.touch(bad)
        store.apply({"op": "set", "key": "k", "value": "v",
                     "ttl_entries": 5}, index=1)
        before = store.items()
        self.assertEqual(store.touch(["k", "k", "nope"]), 2)
        # A pure read: value and deadline exactly as they were.
        self.assertEqual(store.items(), before)
        self.assertEqual(store.ttl("k", 1), (5, 6))

    def test_log_ttl_expiry(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v",
                     "ttl_entries": 2}, index=1)
        self.assertEqual(store.touch(["k"]), 1)
        store.expire_up_to(3)
        store.apply({"op": "set", "key": "b", "value": "2"},
                    index=3)
        self.assertEqual(store.touch(["k"]), 0)


class TestTouchCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = touch(addr, ["a", "b"])
            self.assertEqual(resp.get("touch"), 0, resp)
            write(addr, "set", key="a", value="1")
            write(addr, "hset", key="h", pairs=[["f", "v"]])
            resp = touch(addr, ["a", "h", "b", "a"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("touch"), 3, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            for bad in ([], ["a"] * 1001, [1], "a", None):
                resp = touch(addr, bad)
                self.assertEqual(resp.get("status"), "error", resp)
            # A follower redirects (client_request follows it).
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = touch(cluster.addrs[follower], ["a"])
            self.assertEqual(resp.get("touch"), 1, resp)
        finally:
            cluster.stop_all()

    def test_stale_served_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = write(cluster.addrs[leader.id], "set", key="a",
                         value="1")
            self.assertEqual(resp.get("status"), "ok", resp)
            # Bounded-stale by design: wait until the follower
            # has applied the write before asserting it serves
            # it, like the stale exists test.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = touch(cluster.addrs[follower.id], ["a", "a"],
                             stale_ok=True)
                if (resp.get("touch") == 2
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("touch"), 2, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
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
                # Read-your-writes: the count sees the session's
                # own write.
                self.assertEqual(
                    session.touch(["a", "b", "a"]).get("touch"), 2)
                self.assertEqual(
                    session.touch([]).get("status"), "error")
                self.assertEqual(
                    session.touch([1]).get("status"), "error")
                replies = session.pipeline(
                    [{"op": "touch", "keys": ["a"]}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            self.assertEqual(client_touch(addr, ["a", "b"]).get(
                "touch"), 1)
            self.assertEqual(client_touch(addr, []).get(
                "status"), "error")
            host, port = addr
            for argv, expected in (
                    (["touch", "a", "b", "a"], "2"),
                    (["touch", "b"], "0")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
