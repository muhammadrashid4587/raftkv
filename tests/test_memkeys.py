"""Tests for raftkv MEMKEYS (v0.174.0).

``memkeys`` answers the largest key of each type by
memory estimate — redis-cli ``--memkeys`` as one read
instead of a client-side SCAN walk calling MEMORY USAGE
per key, the byte-ranked sibling of BIGKEYS: per type
name (string, hash, list, set, zset, stream) a count,
the biggest key, its size in estimated bytes (exactly
its ``memory_usage`` figure), and the average size. A
geo set counts as a zset and a HyperLogLog as a string,
as TYPE answers; ties break to the smallest key name.
Like BIGKEYS / MEMORY it is a data read on the
ReadIndex/lease path, not node-local introspection like
INFO. Not a pipeline op: the pipeline carries writes
only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import memkeys as client_memkeys
from raftkv.store import KVStore


def memkeys(addr, **extra):
    msg = {"type": "client", "op": "memkeys"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestMemkeysStore(unittest.TestCase):
    def test_empty_and_per_type_biggest(self):
        store = KVStore()
        report = store.memkeys()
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
                     "pairs": [["f1", "v" * 5000]]})
        store.apply({"op": "lpush", "key": "l",
                     "elements": ["a", "b"]})
        store.apply({"op": "sadd", "key": "s",
                     "members": ["a", "b", "c", "d"]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["a", 1.0], ["b", 2.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        report = store.memkeys()
        self.assertEqual(report["keys"], store.dbsize())
        types = report["types"]
        self.assertEqual(types["string"]["count"], 2)
        self.assertEqual(types["string"]["biggest"], "big")
        # Size is the key's MEMORY USAGE estimate, and
        # the average is the mean of the two estimates.
        self.assertEqual(types["string"]["size"],
                         store.memory_usage("big"))
        self.assertEqual(
            types["string"]["avg_size"],
            (store.memory_usage("big")
             + store.memory_usage("small")) / 2)
        self.assertEqual(types["hash"]["biggest"], "h2")
        self.assertEqual(types["hash"]["size"],
                         store.memory_usage("h2"))
        for name, key in (("list", "l"), ("set", "s"),
                          ("zset", "z"), ("stream", "x")):
            self.assertEqual(types[name]["count"], 1, name)
            self.assertEqual(types[name]["biggest"], key, name)
            self.assertEqual(types[name]["size"],
                             store.memory_usage(key), name)
            self.assertEqual(types[name]["avg_size"],
                             float(store.memory_usage(key)),
                             name)
        # Deleting the biggest promotes the runner-up.
        store.apply({"op": "del", "keys": ["big"]})
        types = store.memkeys()["types"]
        self.assertEqual(types["string"]["biggest"], "small")
        self.assertEqual(types["string"]["size"],
                         store.memory_usage("small"))

    def test_bytes_not_length_ties_geo_hll(self):
        store = KVStore()
        # The ranking BIGKEYS cannot see: three huge hash
        # fields beat four tiny ones here, and lose there.
        store.apply({"op": "hset", "key": "huge",
                     "pairs": [[f"f{i}", "v" * 10000]
                               for i in range(3)]})
        store.apply({"op": "hset", "key": "many",
                     "pairs": [[f"f{i}", "v"]
                               for i in range(4)]})
        self.assertEqual(
            store.memkeys()["types"]["hash"]["biggest"],
            "huge")
        self.assertEqual(
            store.bigkeys()["types"]["hash"]["biggest"],
            "many")
        # Equal estimates: the smallest key name wins,
        # whatever the insertion order. Same-length key
        # names and values estimate identically.
        store.apply({"op": "set", "key": "bkey",
                     "value": "xxxx"})
        store.apply({"op": "set", "key": "akey",
                     "value": "yyyy"})
        self.assertEqual(store.memory_usage("akey"),
                         store.memory_usage("bkey"))
        self.assertEqual(
            store.memkeys()["types"]["string"]["biggest"],
            "akey")
        # A geo set is a zset, as TYPE answers; a
        # HyperLogLog is a string whose register blob
        # makes it the biggest string by bytes too.
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"],
                                 [1.0, 1.0, "other"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        types = store.memkeys()["types"]
        self.assertEqual(types["zset"]["biggest"], "g")
        self.assertEqual(types["zset"]["size"],
                         store.memory_usage("g"))
        self.assertEqual(types["string"]["biggest"], "pf")
        self.assertGreater(types["string"]["size"], 16384)

    def test_no_access_and_non_string(self):
        store = KVStore()
        store._data["hand"] = "v"
        store._keys.append("hand")
        before = store.memkeys()
        self.assertEqual(store.memkeys(), before)
        self.assertNotIn("hand", store._access)
        store._data["bad"] = 123
        with self.assertRaises(TypeError):
            store.memkeys()


class TestMemkeysCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = memkeys(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["memkeys"]["keys"], 0)
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "set", key="small", value="v")
            write(addr, "set", key="big", value="v" * 100)
            write(addr, "hset", key="h",
                  pairs=[["f1", "v" * 5000]])
            resp = memkeys(addr)
            report = resp.get("memkeys", {})
            self.assertEqual(report.get("keys"), 3, resp)
            self.assertEqual(
                report["types"]["string"]["biggest"], "big")
            self.assertEqual(
                report["types"]["hash"]["biggest"], "h")
            self.assertGreater(
                report["types"]["hash"]["size"],
                report["types"]["string"]["size"])
            # MEMKEYS takes no arguments; an extra field
            # or bad read params are client errors.
            for extra in ({"key": "big"},
                          {"samples": 0},
                          {"min_commit_index": -1}):
                resp = memkeys(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(memkeys(addr).get("memkeys"),
                             report)
            # A follower redirects (client_request follows
            # it): the scan is on the leader's committed
            # keyspace.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = memkeys(cluster.addrs[follower])
            self.assertEqual(resp.get("memkeys"), report, resp)
            # A wall-expired key drops out of the scan: the
            # read purges it first, like a get would.
            write(addr, "psetex", key="short",
                  value="v" * 100000, milliseconds=700)
            self.assertEqual(
                memkeys(addr)["memkeys"]["types"]["string"]
                ["biggest"], "short")
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = memkeys(addr)
                if (resp["memkeys"]["types"]["string"]
                        ["biggest"] != "short"):
                    break
                time.sleep(0.05)
            self.assertEqual(
                resp["memkeys"]["types"]["string"]["biggest"],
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
                resp = memkeys(cluster.addrs[follower.id],
                               stale_ok=True)
                if (resp.get("lease") == "follower"
                        and resp.get("memkeys", {})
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
                    session.memkeys()["memkeys"]["keys"], 0)
                session.set("big", "v" * 100)
                session.set("small", "v")
                # Read-your-writes: the scan measures the
                # keyspace the session's own writes made.
                report = session.memkeys().get("memkeys", {})
                self.assertEqual(
                    report["types"]["string"]["biggest"],
                    "big")
                replies = session.pipeline(
                    [{"op": "memkeys"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's
            # redirect and agrees with the session's report.
            self.assertEqual(
                client_memkeys(cluster.addrs[follower])
                .get("memkeys"), report)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "memkeys"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("keys: 2", out.stdout)
            self.assertRegex(
                out.stdout,
                r"biggest string: 'big' size \d+ bytes "
                r"\(count 2, avg size \d+\.\d\d\)")
            self.assertIn("biggest hash: (none)", out.stdout)
            # bigkeys still works alongside it.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "bigkeys"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("biggest string: 'big' size 100",
                          out.stdout)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
