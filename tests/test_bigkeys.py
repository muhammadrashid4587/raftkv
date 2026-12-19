"""Tests for raftkv BIGKEYS (v0.173.0).

``bigkeys`` answers the largest key of each type —
redis-cli ``--bigkeys`` as one read instead of a
client-side SCAN walk, the scan MEMORY DOCTOR's
dominant-key line points at: per type name (string,
hash, list, set, zset, stream) a count, the biggest
key, its size in the type's own length (string
characters, hash fields, list elements, set/zset
members, stream entries — not bytes; MEMORY USAGE is
the byte figure), and the average size. A geo set
counts as a zset and a HyperLogLog as a string, as
TYPE answers; ties break to the smallest key name.
Like DBSIZE / MEMORY it is a data read on the
ReadIndex/lease path, not node-local introspection
like INFO. Not a pipeline op: the pipeline carries
writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import bigkeys as client_bigkeys
from raftkv.store import KVStore


def bigkeys(addr, **extra):
    msg = {"type": "client", "op": "bigkeys"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestBigkeysStore(unittest.TestCase):
    def test_empty_and_per_type_biggest(self):
        store = KVStore()
        report = store.bigkeys()
        self.assertEqual(report["keys"], 0)
        for name in ("string", "hash", "list", "set",
                     "zset", "stream"):
            self.assertEqual(
                report["types"][name],
                {"count": 0, "biggest": None, "size": 0,
                 "avg_size": 0.0}, name)
        store.apply({"op": "set", "key": "small",
                     "value": "v"})
        store.apply({"op": "set", "key": "big",
                     "value": "v" * 100})
        store.apply({"op": "hset", "key": "h1",
                     "pairs": [["f1", "v"]]})
        store.apply({"op": "hset", "key": "h2",
                     "pairs": [["f1", "v"], ["f2", "v"],
                               ["f3", "v"]]})
        store.apply({"op": "lpush", "key": "l",
                     "elements": ["a", "b"]})
        store.apply({"op": "sadd", "key": "s",
                     "members": ["a", "b", "c", "d"]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["a", 1.0], ["b", 2.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "xadd", "key": "x", "id": "2-0",
                     "pairs": [["f", "v"]]})
        report = store.bigkeys()
        self.assertEqual(report["keys"], store.dbsize())
        types = report["types"]
        self.assertEqual(types["string"]["count"], 2)
        self.assertEqual(types["string"]["biggest"], "big")
        self.assertEqual(types["string"]["size"], 100)
        self.assertEqual(types["string"]["avg_size"], 50.5)
        self.assertEqual(types["hash"]["biggest"], "h2")
        self.assertEqual(types["hash"]["size"], 3)
        self.assertEqual(types["hash"]["avg_size"], 2.0)
        self.assertEqual(types["list"],
                         {"count": 1, "biggest": "l",
                          "size": 2, "avg_size": 2.0})
        self.assertEqual(types["set"]["size"], 4)
        self.assertEqual(types["zset"]["biggest"], "z")
        self.assertEqual(types["stream"]["size"], 2)
        # Deleting the biggest promotes the runner-up.
        store.apply({"op": "del", "keys": ["big"]})
        types = store.bigkeys()["types"]
        self.assertEqual(types["string"]["biggest"], "small")
        self.assertEqual(types["string"]["size"], 1)

    def test_ties_geo_hll_and_length_not_bytes(self):
        store = KVStore()
        # Equal sizes: the smallest key name wins,
        # whatever the insertion order.
        store.apply({"op": "set", "key": "bkey",
                     "value": "xxxx"})
        store.apply({"op": "set", "key": "akey",
                     "value": "yyyy"})
        self.assertEqual(
            store.bigkeys()["types"]["string"]["biggest"],
            "akey")
        # A geo set is a zset, as TYPE answers, sized by
        # members; a HyperLogLog is a string sized by its
        # register blob, so it is the biggest string.
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"],
                                 [1.0, 1.0, "other"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        types = store.bigkeys()["types"]
        self.assertEqual(types["zset"]["biggest"], "g")
        self.assertEqual(types["zset"]["size"], 2)
        self.assertEqual(types["string"]["biggest"], "pf")
        self.assertGreater(types["string"]["size"], 16384)
        # Size is length, not bytes: three huge hash
        # fields lose to four tiny ones.
        store.apply({"op": "hset", "key": "huge",
                     "pairs": [[f"f{i}", "v" * 10000]
                               for i in range(3)]})
        store.apply({"op": "hset", "key": "many",
                     "pairs": [[f"f{i}", "v"]
                               for i in range(4)]})
        types = store.bigkeys()["types"]
        self.assertEqual(types["hash"]["biggest"], "many")
        self.assertGreater(store.memory_usage("huge"),
                           store.memory_usage("many"))

    def test_no_access_and_non_string(self):
        store = KVStore()
        store._data["hand"] = "v"
        store._keys.append("hand")
        before = store.bigkeys()
        self.assertEqual(store.bigkeys(), before)
        self.assertNotIn("hand", store._access)
        store._data["bad"] = 123
        with self.assertRaises(TypeError):
            store.bigkeys()


class TestBigkeysCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = bigkeys(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["bigkeys"]["keys"], 0)
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "set", key="small", value="v")
            write(addr, "set", key="big", value="v" * 100)
            write(addr, "hset", key="h",
                  pairs=[["f1", "v"], ["f2", "v"]])
            resp = bigkeys(addr)
            report = resp.get("bigkeys", {})
            self.assertEqual(report.get("keys"), 3, resp)
            self.assertEqual(
                report["types"]["string"]["biggest"], "big")
            self.assertEqual(
                report["types"]["hash"]["size"], 2)
            # BIGKEYS takes no arguments; an extra field or
            # bad read params are client errors.
            for extra in ({"key": "big"},
                          {"db": 0},
                          {"min_commit_index": -1}):
                resp = bigkeys(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(bigkeys(addr).get("bigkeys"),
                             report)
            # A follower redirects (client_request follows
            # it): the scan is on the leader's committed
            # keyspace.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = bigkeys(cluster.addrs[follower])
            self.assertEqual(resp.get("bigkeys"), report, resp)
            # A wall-expired key drops out of the scan: the
            # read purges it first, like a get would.
            write(addr, "psetex", key="short",
                  value="v" * 100000, milliseconds=700)
            self.assertEqual(
                bigkeys(addr)["bigkeys"]["types"]["string"]
                ["biggest"], "short")
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = bigkeys(addr)
                if (resp["bigkeys"]["types"]["string"]
                        ["biggest"] != "short"):
                    break
                time.sleep(0.05)
            self.assertEqual(
                resp["bigkeys"]["types"]["string"]["biggest"],
                "big", resp)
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
                         key="big", value="v" * 100)
            self.assertEqual(resp.get("status"), "ok", resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = bigkeys(cluster.addrs[follower.id],
                               stale_ok=True)
                if (resp.get("lease") == "follower"
                        and resp.get("bigkeys", {})
                        .get("types", {}).get("string", {})
                        .get("biggest") == "big"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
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
                self.assertEqual(
                    session.bigkeys()["bigkeys"]["keys"], 0)
                session.set("big", "v" * 100)
                session.set("small", "v")
                # Read-your-writes: the scan measures the
                # keyspace the session's own writes made.
                report = session.bigkeys().get("bigkeys", {})
                self.assertEqual(
                    report["types"]["string"]["biggest"],
                    "big")
                replies = session.pipeline(
                    [{"op": "bigkeys"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's
            # redirect and agrees with the session's report.
            self.assertEqual(
                client_bigkeys(cluster.addrs[follower])
                .get("bigkeys"), report)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "bigkeys"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("keys: 2", out.stdout)
            self.assertIn("biggest string: 'big' size 100",
                          out.stdout)
            self.assertIn("biggest hash: (none)", out.stdout)
            # dbsize still works alongside it.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "dbsize"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
