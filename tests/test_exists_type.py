"""Tests for raftkv EXISTS / TYPE (v0.115.0).

``exists key [key ...]`` counts how many of the named keys
exist — a key named twice counts twice, Redis EXISTS — and
``type key`` names the type of the value at a key: "none"
for a missing key, else "string" / "hash" / "zset" /
"stream", a geo set answering "zset" and a HyperLogLog
"string" exactly as Redis TYPE answers. The reply fields
are ``exists`` and ``key_type`` (``type`` names the frame
kind). Both are reads: they ride the same ReadIndex/lease
path as a ``get``, so they are exactly as linearizable, a
session read carries the same watermark, and a stale read
is served from a follower lease. Neither is a pipeline op:
the pipeline carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import exists as client_exists
from raftkv.client import type as client_type
from raftkv.store import KVStore


def exists(addr, keys, **extra):
    msg = {"type": "client", "op": "exists", "keys": keys}
    msg.update(extra)
    return client_request(addr, msg)


def key_type(addr, key, **extra):
    msg = {"type": "client", "op": "type", "key": key}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestExistsTypeStore(unittest.TestCase):
    def test_every_value_kind(self):
        store = KVStore()
        self.assertEqual(store.exists(["nope"]), 0)
        self.assertEqual(store.key_type("nope"), "none")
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
        self.assertEqual(store.key_type("s"), "string")
        # An empty string value is present, not missing.
        self.assertEqual(store.key_type("empty"), "string")
        self.assertEqual(store.key_type("h"), "hash")
        self.assertEqual(store.key_type("z"), "zset")
        self.assertEqual(store.key_type("x"), "stream")
        # Redis's own answers: geo is a zset, an HLL a string.
        self.assertEqual(store.key_type("g"), "zset")
        self.assertEqual(store.key_type("pf"), "string")
        # Duplicates count per naming, like Redis.
        self.assertEqual(
            store.exists(["s", "h", "nope", "s", "empty"]), 4)
        self.assertEqual(store.exists(["nope", "also-nope"]), 0)
        store.apply({"op": "del", "key": "s"})
        self.assertEqual(store.exists(["s", "s"]), 0)
        self.assertEqual(store.key_type("s"), "none")
        # Removing the last field deletes the key, type and all.
        store.apply({"op": "hdel", "key": "h", "fields": ["f"]})
        self.assertEqual(store.key_type("h"), "none")

    def test_bad_keys_and_hand_built_state(self):
        store = KVStore()
        for bad in ([], ["a"] * 1001, [1], "a", None):
            with self.assertRaises(ValueError):
                store.exists(bad)
        store.load({"n": 42})
        self.assertEqual(store.exists(["n"]), 1)
        with self.assertRaises(TypeError):
            store.key_type("n")

    def test_log_ttl_expiry(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v",
                     "ttl_entries": 2}, index=1)
        self.assertEqual(store.exists(["k"]), 1)
        store.apply({"op": "set", "key": "a", "value": "1"},
                    index=2)
        self.assertEqual(store.exists(["k"]), 1)
        # The Raft layer purges deadlines before applying the
        # entry at the deadline index.
        store.expire_up_to(3)
        store.apply({"op": "set", "key": "b", "value": "2"},
                    index=3)
        self.assertEqual(store.exists(["k"]), 0)
        self.assertEqual(store.key_type("k"), "none")


class TestExistsTypeCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = exists(addr, ["a", "b"])
            self.assertEqual(resp.get("exists"), 0, resp)
            self.assertEqual(key_type(addr, "a").get("key_type"),
                             "none")
            write(addr, "set", key="a", value="1")
            write(addr, "hset", key="h", pairs=[["f", "v"]])
            resp = exists(addr, ["a", "h", "b", "a"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("exists"), 3, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            self.assertEqual(key_type(addr, "a").get("key_type"),
                             "string")
            self.assertEqual(key_type(addr, "h").get("key_type"),
                             "hash")
            for bad in ([], ["a"] * 1001, [1], "a", None):
                resp = exists(addr, bad)
                self.assertEqual(resp.get("status"), "error", resp)
            resp = key_type(addr, None)
            self.assertEqual(resp.get("status"), "error", resp)
            # A follower redirects (client_request follows it).
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = exists(cluster.addrs[follower], ["a"])
            self.assertEqual(resp.get("exists"), 1, resp)
            resp = key_type(cluster.addrs[follower], "h")
            self.assertEqual(resp.get("key_type"), "hash", resp)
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
            # it, like the stale keys test.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = exists(cluster.addrs[follower.id], ["a"],
                              stale_ok=True)
                if (resp.get("exists") == 1
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("exists"), 1, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                resp = key_type(cluster.addrs[follower.id], "a",
                                stale_ok=True)
                if (resp.get("key_type") == "string"
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("key_type"), "string", resp)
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
                # Read-your-writes: the count and type see the
                # session's own write.
                self.assertEqual(
                    session.exists(["a", "b", "a"]).get("exists"),
                    2)
                self.assertEqual(
                    session.type("a").get("key_type"), "string")
                self.assertEqual(
                    session.type("b").get("key_type"), "none")
                self.assertEqual(
                    session.exists([]).get("status"), "error")
                self.assertEqual(
                    session.exists([1]).get("status"), "error")
                for op in ({"op": "exists", "keys": ["a"]},
                           {"op": "type", "key": "a"}):
                    replies = session.pipeline([op])
                    self.assertEqual(replies[0].get("status"),
                                     "error", replies[0])
            self.assertEqual(client_exists(addr, ["a"]).get(
                "exists"), 1)
            self.assertEqual(client_exists(addr, []).get(
                "status"), "error")
            self.assertEqual(client_type(addr, "a").get(
                "key_type"), "string")
            host, port = addr
            for argv, expected in (
                    (["exists", "a", "b", "a"], "2"),
                    (["type", "a"], "string"),
                    (["type", "b"], "none")):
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
