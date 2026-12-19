"""Tests for raftkv MEMORY USAGE (v0.170.0).

``memory_usage`` answers the approximate bytes one key
occupies — Redis MEMORY USAGE, None when the key does not
exist. The estimate is this store's actual representation:
the key and value strings (every value kind is one flat
blob), amortized dict/index overhead, any deadline entry,
and the serving node's local access-metadata entry — not
Redis's allocator figure and not RSS. SAMPLES is accepted
and validated but cannot change the answer, since there is
no nested value to sample. It is a data read, not
node-local introspection like INFO: it rides the same
ReadIndex/lease path as ``object`` / ``dbsize``, so the
value measured is the committed one at the read index the
reply names, a session read carries the same watermark,
and a stale read is served from a follower lease. Not a
pipeline op: the pipeline carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import memory_usage as client_memory_usage
from raftkv.store import KVStore


def memory(addr, **extra):
    msg = {"type": "client", "op": "memory", "sub": "USAGE"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestMemoryUsageStore(unittest.TestCase):
    def test_missing_empty_and_growth(self):
        store = KVStore()
        self.assertIsNone(store.memory_usage("nope"))
        store.apply({"op": "set", "key": "empty", "value": ""})
        empty = store.memory_usage("empty")
        self.assertIsInstance(empty, int)
        self.assertGreater(empty, 0)
        store.apply({"op": "set", "key": "k",
                     "value": "x" * 10})
        small = store.memory_usage("k")
        store.apply({"op": "set", "key": "k",
                     "value": "x" * 110})
        # Same key, same metadata: the figure grows by
        # exactly the value's growth.
        self.assertEqual(store.memory_usage("k") - small, 100)
        # A longer key costs more than a short one holding
        # the same value.
        store.apply({"op": "set", "key": "a", "value": "v"})
        store.apply({"op": "set", "key": "a" * 50,
                     "value": "v"})
        self.assertGreater(store.memory_usage("a" * 50),
                           store.memory_usage("a"))
        store.apply({"op": "del", "keys": ["k"]})
        self.assertIsNone(store.memory_usage("k"))

    def test_every_value_kind_measures_its_blob(self):
        store = KVStore()
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f1", "v" * 40],
                               ["f2", "v" * 40]]})
        store.apply({"op": "lpush", "key": "l",
                     "elements": ["e" * 40]})
        store.apply({"op": "sadd", "key": "s",
                     "members": ["m" * 40]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m" * 40, 1.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v" * 40]]})
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        for key in ("h", "l", "s", "z", "x", "g", "pf"):
            usage = store.memory_usage(key)
            self.assertIsInstance(usage, int, key)
            self.assertGreater(usage, 0, key)
        # The HyperLogLog register blob is the big one:
        # 16384 registers ride in the value.
        self.assertGreater(store.memory_usage("pf"), 16384)
        # Growing a hash grows its blob and its figure.
        before = store.memory_usage("h")
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f3", "v" * 100]]})
        self.assertGreater(store.memory_usage("h"), before)

    def test_samples_validated_but_invariant(self):
        store = KVStore()
        store.apply({"op": "hset", "key": "h",
                     "pairs": [[f"f{i}", "v"] for i in range(20)]})
        base = store.memory_usage("h")
        for samples in (0, 1, 5, 1000):
            self.assertEqual(
                store.memory_usage("h", samples), base)
        for bad in (-1, True, 1.5, "5", None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.memory_usage("h", bad)
            # A bad count is an error even for a missing key.
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.memory_usage("nope", bad)

    def test_deadline_and_access_entries_count(self):
        store = KVStore()
        store.apply({"op": "set", "key": "plain", "value": "v"})
        plain = store.memory_usage("plain")
        store.apply({"op": "set", "key": "timed", "value": "v",
                     "ttl_entries": 100}, index=1)
        # Same key length and value; the deadline entry is
        # the difference.
        self.assertGreater(store.memory_usage("timed"), plain)
        store.apply({"op": "setex", "key": "wall", "value": "v",
                     "wall_deadline": 9999999999.0})
        self.assertGreater(store.memory_usage("wall"), plain)
        # The access-metadata entry is node-local: a key
        # this node never noted an access for measures
        # smaller until one is noted.
        store._data["hand"] = "v"
        store._keys.append("hand")
        before = store.memory_usage("hand")
        # The query itself notes no access.
        self.assertEqual(store.memory_usage("hand"), before)
        self.assertNotIn("hand", store._access)
        store.note_access("hand", now=1000.0)
        self.assertGreater(store.memory_usage("hand"), before)
        # And asking does not restart the idle clock.
        idle = store.object_idletime("plain", now=2000.0)
        store.memory_usage("plain")
        self.assertEqual(
            store.object_idletime("plain", now=2000.0), idle)

    def test_non_string_value_is_type_error(self):
        store = KVStore()
        store._data["bad"] = 123
        with self.assertRaises(TypeError):
            store.memory_usage("bad")


class TestMemoryUsageCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = memory(addr, key="nope")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("memory_usage"), resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "set", key="k", value="v" * 100)
            resp = memory(addr, key="k")
            self.assertEqual(resp.get("status"), "ok", resp)
            usage = resp.get("memory_usage")
            self.assertIsInstance(usage, int, resp)
            self.assertGreater(usage, 100, resp)
            # SAMPLES rides along and changes nothing.
            for samples in (0, 1, 50):
                resp = memory(addr, key="k", samples=samples)
                self.assertEqual(resp.get("memory_usage"),
                                 usage, resp)
            # Bad subcommand, key, samples, extra field, and
            # bad read params are client errors.
            for extra in ({"key": "k", "sub": "STATS"},
                          {"key": "k", "sub": 1},
                          {"samples": 5},
                          {"key": 1},
                          {"key": "k", "samples": -1},
                          {"key": "k", "samples": True},
                          {"key": "k", "samples": "5"},
                          {"key": "k", "db": 0},
                          {"key": "k", "min_commit_index": -1}):
                resp = memory(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(
                memory(addr, key="k").get("memory_usage"),
                usage)
            # A follower redirects (client_request follows
            # it): the figure measures the leader's
            # committed value, not a lagging local one.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = memory(cluster.addrs[follower], key="k")
            self.assertEqual(resp.get("memory_usage"), usage,
                             resp)
            # A wall-expired key measures as missing: the
            # read purges it first, like a get would.
            write(addr, "psetex", key="short", value="v",
                  milliseconds=700)
            self.assertIsNotNone(
                memory(addr, key="short").get("memory_usage"))
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = memory(addr, key="short")
                if resp.get("memory_usage") is None:
                    break
                time.sleep(0.05)
            self.assertIsNone(resp.get("memory_usage"), resp)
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
                         key="k", value="v" * 50)
            self.assertEqual(resp.get("status"), "ok", resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = memory(cluster.addrs[follower.id],
                              key="k", stale_ok=True)
                if (isinstance(resp.get("memory_usage"), int)
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertGreater(resp.get("memory_usage"), 50,
                               resp)
            self.assertEqual(resp.get("lease"), "follower",
                             resp)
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
                    session.memory_usage("k").get(
                        "memory_usage"))
                session.set("k", "v" * 10)
                # Read-your-writes: the figure measures the
                # value the session's own write produced.
                small = session.memory_usage("k").get(
                    "memory_usage")
                self.assertIsInstance(small, int)
                session.set("k", "v" * 210)
                big = session.memory_usage(
                    "k", samples=0).get("memory_usage")
                self.assertEqual(big - small, 200)
                # A bad samples count never goes on the wire.
                resp = session.memory_usage("k", samples=-1)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                replies = session.pipeline(
                    [{"op": "memory", "sub": "USAGE",
                      "key": "k"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's
            # redirect and agrees with the session's figure.
            self.assertEqual(
                client_memory_usage(
                    cluster.addrs[follower], "k").get(
                        "memory_usage"), big)
            self.assertEqual(
                client_memory_usage(addr, "k", samples=-1).get(
                    "status"), "error")
            host, port = addr
            for argv, expected in (
                    (["memory", "usage", "k"], str(big)),
                    (["memory", "usage", "k", "--samples", "0"],
                     str(big)),
                    (["memory", "usage", "nope"], "(nil)")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *argv],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0,
                                 (argv, out.stderr))
                self.assertEqual(out.stdout.strip(), expected,
                                 argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
