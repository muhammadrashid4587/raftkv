"""Tests for raftkv lists: LPUSH / LRANGE (v0.121.0).

``lpush key element [element ...]`` prepends each element to
the head in argument order (LPUSH k a b c leaves c, b, a) and
answers the new length; ``lrange key start stop`` reads the
inclusive slice, negative indexes counting back from the tail.
A list rides in the keyspace as a marker-prefixed JSON blob,
like a hash, so snapshots, TTL expiry, copy/rename, and
DUMP/RESTORE treat it like any other key, and TYPE answers
"list". LPUSH is a log write decided at apply time (dedup,
watch event, deadline kept); LRANGE rides the ReadIndex/lease
path like a get. There is no RPUSH/LPOP/LLEN yet, and no SORT
STORE into a list yet.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import lpush as client_lpush
from raftkv.client import lrange as client_lrange
from raftkv.store import KVStore


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestListStore(unittest.TestCase):
    def test_push_order_and_ranges(self):
        store = KVStore()
        self.assertEqual(store.lrange("nope", 0, -1), [])
        resp = store.apply({"op": "lpush", "key": "k",
                            "elements": ["a", "b", "c"]})
        self.assertEqual(resp.get("lpush"), 3, resp)
        self.assertEqual(store.lrange("k", 0, -1), ["c", "b", "a"])
        resp = store.apply({"op": "lpush", "key": "k",
                            "elements": ["d", "e"]})
        self.assertEqual(resp.get("lpush"), 5, resp)
        self.assertEqual(store.lrange("k", 0, -1),
                         ["e", "d", "c", "b", "a"])
        # Inclusive bounds, negatives from the tail, clamping.
        self.assertEqual(store.lrange("k", 1, 3), ["d", "c", "b"])
        self.assertEqual(store.lrange("k", -2, -1), ["b", "a"])
        self.assertEqual(store.lrange("k", -100, 100),
                         ["e", "d", "c", "b", "a"])
        self.assertEqual(store.lrange("k", 0, 0), ["e"])
        # Empty ranges: past the tail, start after stop.
        self.assertEqual(store.lrange("k", 5, 9), [])
        self.assertEqual(store.lrange("k", 3, 1), [])
        self.assertEqual(store.lrange("k", 0, -6), [])
        self.assertEqual(store.key_type("k"), "list")
        self.assertEqual(store.touch(["k"]), 1)
        self.assertEqual(store.exists(["k", "k"]), 2)

    def test_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        for key in ("s", "h"):
            resp = store.apply({"op": "lpush", "key": key,
                                "elements": ["x"]})
            self.assertEqual(resp.get("status"), "lpush_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            with self.assertRaises(TypeError):
                store.lrange(key, 0, -1)
        # A failed push wrote nothing.
        self.assertEqual(store.get("s"), "v")
        for bad in ([], ["a", 1], "a", None):
            with self.assertRaises(ValueError):
                store.apply({"op": "lpush", "key": "k",
                             "elements": bad})
        for start, stop in ((True, -1), (0, "x"), (None, -1)):
            with self.assertRaises(ValueError):
                store.lrange("s", start, stop)

    def test_deadline_kept_and_expiry(self):
        store = KVStore()
        store.apply({"op": "lpush", "key": "k",
                     "elements": ["a"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        # A push is an update, not a fresh set: deadline stays.
        store.apply({"op": "lpush", "key": "k",
                     "elements": ["b"]}, index=3)
        self.assertEqual(store.lrange("k", 0, -1), ["b", "a"])
        store.expire_up_to(7)
        self.assertEqual(store.lrange("k", 0, -1), [])
        self.assertEqual(store.key_type("k"), "none")


class TestListCluster(unittest.TestCase):
    def test_push_range_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = write(addr, "lpush", key="k",
                         elements=["a", "b", "c"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lpush"), 3, resp)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"), ["c", "b", "a"],
                             resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = write(addr, "type", key="k")
            self.assertEqual(resp.get("key_type"), "list", resp)
            # Wrongtype both ways, decided at apply / serve time.
            write(addr, "set", key="s", value="v")
            resp = write(addr, "lpush", key="s", elements=["x"])
            self.assertEqual(resp.get("status"), "lpush_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            resp = write(addr, "lrange", key="s", start=0, stop=-1)
            self.assertEqual(resp.get("status"), "error", resp)
            # Bad args are client errors, nothing logged.
            for bad in ([], ["a"] * 1001, [1], "a", None):
                resp = write(addr, "lpush", key="k", elements=bad)
                self.assertEqual(resp.get("status"), "error", resp)
            for start, stop in ((True, -1), (0, "x"), (None, None)):
                resp = write(addr, "lrange", key="k",
                             start=start, stop=stop)
                self.assertEqual(resp.get("status"), "error", resp)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"), ["c", "b", "a"],
                             resp)
            # A follower redirects (client_request follows it).
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = write(cluster.addrs[follower], "lrange",
                         key="k", start=-1, stop=-1)
            self.assertEqual(resp.get("elements"), ["a"], resp)
        finally:
            cluster.stop_all()

    def test_stale_served_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = write(cluster.addrs[leader.id], "lpush",
                         key="k", elements=["a", "b"])
            self.assertEqual(resp.get("status"), "ok", resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id], "lrange",
                             key="k", start=0, stop=-1,
                             stale_ok=True)
                if (resp.get("elements") == ["b", "a"]
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("elements"), ["b", "a"], resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.lpush("k", ["a", "b"]).get("lpush"), 2)
                # Read-your-writes: the slice sees the push.
                self.assertEqual(
                    session.lrange("k").get("elements"), ["b", "a"])
                self.assertEqual(
                    session.lrange("k", 0, 0).get("elements"),
                    ["b"])
                replies = session.pipeline(
                    [{"op": "lpush", "key": "k",
                      "elements": ["c"]}])
                self.assertEqual(replies[0].get("lpush"), 3,
                                 replies[0])
                replies = session.pipeline(
                    [{"op": "lrange", "key": "k",
                      "start": 0, "stop": -1}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            self.assertEqual(
                client_lpush(addr, "k", ["d"]).get("lpush"), 4)
            self.assertEqual(
                client_lrange(addr, "k", 0, 1).get("elements"),
                ["d", "c"])
            host, port = addr
            for argv, expected in (
                    (["lpush", "k", "e"], "5"),
                    (["lrange", "k", "0", "1"], '["e", "d"]'),
                    (["type", "k"], "list")):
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
