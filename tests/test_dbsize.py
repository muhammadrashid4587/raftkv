"""Tests for raftkv DBSIZE (v0.164.0).

``dbsize`` counts how many keys the store holds — Redis
DBSIZE, every value kind counting once and an empty string
value counting as present. It is a data read, not node-local
introspection like INFO / TIME / LASTSAVE: it rides the same
ReadIndex/lease path as ``exists`` / ``keys``, so it is
exactly as linearizable, a session read carries the same
watermark, and a stale read is served from a follower lease.
INFO's keyspace ``keys=`` is the node-local view of the same
number. Not a pipeline op: the pipeline carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import dbsize as client_dbsize
from raftkv.store import KVStore


def dbsize(addr, **extra):
    msg = {"type": "client", "op": "dbsize"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestDbsizeStore(unittest.TestCase):
    def test_every_value_kind_counts_once(self):
        store = KVStore()
        self.assertEqual(store.dbsize(), 0)
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "set", "key": "empty", "value": ""})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f1", "v"], ["f2", "v"]]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        # Seven keys; the two-field hash is still one key.
        self.assertEqual(store.dbsize(), 7)
        self.assertEqual(store.dbsize(), len(store))
        # Overwriting a key does not grow the keyspace.
        store.apply({"op": "set", "key": "s", "value": "w"})
        self.assertEqual(store.dbsize(), 7)
        store.apply({"op": "del", "key": "s"})
        self.assertEqual(store.dbsize(), 6)
        # Removing the last field deletes the key, count and all.
        store.apply({"op": "hdel", "key": "h",
                     "fields": ["f1", "f2"]})
        self.assertEqual(store.dbsize(), 5)
        # Counting notes no access on any key.
        before = store.object_idletime("empty", now=1000.0)
        store.dbsize()
        self.assertEqual(
            store.object_idletime("empty", now=1000.0), before)

    def test_log_ttl_expiry(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v",
                     "ttl_entries": 2}, index=1)
        self.assertEqual(store.dbsize(), 1)
        # The Raft layer purges deadlines before applying the
        # entry at the deadline index.
        store.expire_up_to(3)
        store.apply({"op": "set", "key": "b", "value": "2"},
                    index=3)
        self.assertEqual(store.dbsize(), 1)


class TestDbsizeCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = dbsize(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("dbsize"), 0, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "set", key="a", value="1")
            write(addr, "hset", key="h", pairs=[["f", "v"]])
            write(addr, "set", key="a", value="2")
            resp = dbsize(addr)
            self.assertEqual(resp.get("dbsize"), 2, resp)
            # INFO's node-local keyspace count agrees once the
            # leader has applied the same writes.
            info = write(addr, "info", sections=["keyspace"])
            self.assertIn("keys=2", info.get("info") or "", info)
            # DBSIZE takes no arguments, and bad read params
            # are client errors, not counts.
            for extra in ({"key": "a"}, {"db": 0},
                          {"min_commit_index": -1},
                          {"min_commit_index": "x"}):
                resp = dbsize(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(dbsize(addr).get("dbsize"), 2)
            # A follower redirects (client_request follows it):
            # the count is the leader's linearizable one, not
            # the follower's local view.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = dbsize(cluster.addrs[follower])
            self.assertEqual(resp.get("dbsize"), 2, resp)
            # A wall-expired key drops out of the count: the
            # read purges it first, like a get would.
            write(addr, "psetex", key="short", value="v",
                  milliseconds=700)
            self.assertEqual(dbsize(addr).get("dbsize"), 3)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = dbsize(addr)
                if resp.get("dbsize") == 2:
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("dbsize"), 2, resp)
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
            # the count, like the stale exists test.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = dbsize(cluster.addrs[follower.id],
                              stale_ok=True)
                if (resp.get("dbsize") == 1
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("dbsize"), 1, resp)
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
                session.set("a", "1")
                # Read-your-writes: the count includes the key
                # the session's own write created.
                self.assertEqual(session.dbsize().get("dbsize"), 1)
                session.set("b", "2")
                self.assertEqual(session.dbsize().get("dbsize"), 2)
                replies = session.pipeline([{"op": "dbsize"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's redirect.
            self.assertEqual(
                client_dbsize(cluster.addrs[follower]).get(
                    "dbsize"), 2)
            host, port = addr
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
