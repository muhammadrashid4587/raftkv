"""Tests for raftkv SCAN (v0.166.0).

``scan`` walks the keyspace a page at a time — Redis SCAN:
the cursor is an offset into the sorted key index, ``count``
keys are examined per page (matching or not), ``match`` is a
glob over key names, and ``key_type`` is Redis's TYPE filter.
It is a data read, not a replicated write: it rides the same
ReadIndex/lease path as ``dbsize`` / ``keys``, so each page is
exactly as linearizable, a session read carries the same
watermark, and a stale read is served from a follower lease.
The walk as a whole is not a snapshot. Not a pipeline op: the
pipeline carries writes only.
"""

import json
import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import scan as client_scan
from raftkv.client import scan_all as client_scan_all
from raftkv.store import KVStore


def scan(addr, **extra):
    msg = {"type": "client", "op": "scan"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def seeded_store():
    store = KVStore()
    for key in ("user:1", "user:2", "user:3", "order:1", "cache"):
        store.apply({"op": "set", "key": key, "value": "v"})
    store.apply({"op": "hset", "key": "profile",
                 "pairs": [["f", "v"]]})
    store.apply({"op": "zadd", "key": "board",
                 "pairs": [["m", 1.0]]})
    return store


class TestScanStore(unittest.TestCase):
    def test_pages_rebuild_sorted_keyspace(self):
        store = seeded_store()
        seen, cursor, pages = [], 0, 0
        while True:
            cursor, page = store.scan(cursor, count=3)
            seen.extend(page)
            pages += 1
            if cursor == 0:
                break
        self.assertEqual(seen, sorted(seen))
        self.assertEqual(len(seen), 7)
        self.assertEqual(pages, 3)  # 3 + 3 + 1 examined
        # A cursor past the end finishes with an empty page.
        self.assertEqual(store.scan(99), (0, []))
        self.assertEqual(KVStore().scan(), (0, []))

    def test_match_and_type_examine_count_keys(self):
        store = seeded_store()
        # Sorted: board, cache, order:1, profile, user:1..3.
        # A selective match can answer an empty page with a
        # cursor still to go: count is keys examined.
        cursor, page = store.scan(0, match="user:*", count=2)
        self.assertEqual((cursor, page), (2, []))
        seen, cursor = [], 0
        while True:
            cursor, page = store.scan(cursor, match="user:*",
                                      count=2)
            seen.extend(page)
            if cursor == 0:
                break
        self.assertEqual(seen, ["user:1", "user:2", "user:3"])
        self.assertEqual(store.scan(match="user:?", count=100),
                         (0, ["user:1", "user:2", "user:3"]))
        self.assertEqual(store.scan(key_type="hash", count=100),
                         (0, ["profile"]))
        self.assertEqual(store.scan(key_type="zset", count=100),
                         (0, ["board"]))
        self.assertEqual(
            store.scan(match="user:*", key_type="hash",
                       count=100), (0, []))
        # Scanning notes no access on any key.
        before = store.object_idletime("cache", now=1000.0)
        store.scan(count=100)
        self.assertEqual(
            store.object_idletime("cache", now=1000.0), before)

    def test_bad_args_raise(self):
        store = seeded_store()
        for kwargs in ({"cursor": -1}, {"cursor": True},
                       {"cursor": "0"}, {"count": 0},
                       {"count": 1001}, {"count": True},
                       {"match": 3}, {"key_type": "geo"},
                       {"key_type": "none"}):
            with self.assertRaises(ValueError, msg=kwargs):
                store.scan(**kwargs)


class TestScanCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = scan(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("cursor"), 0, resp)
            self.assertEqual(resp.get("keys"), [], resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            for key in ("user:1", "user:2", "order:1"):
                write(addr, "set", key=key, value="v")
            write(addr, "hset", key="profile", pairs=[["f", "v"]])
            resp = scan(addr, cursor=0, count=2)
            self.assertEqual(resp.get("keys"),
                             ["order:1", "profile"], resp)
            self.assertEqual(resp.get("cursor"), 2, resp)
            resp = scan(addr, cursor=resp["cursor"], count=2)
            self.assertEqual(resp.get("keys"),
                             ["user:1", "user:2"], resp)
            self.assertEqual(resp.get("cursor"), 0, resp)
            resp = scan(addr, match="user:*", count=100)
            self.assertEqual(resp.get("keys"),
                             ["user:1", "user:2"], resp)
            resp = scan(addr, key_type="hash", count=100)
            self.assertEqual(resp.get("keys"), ["profile"], resp)
            # Bad args are client errors, not pages; SCAN names
            # no key (that is hscan).
            for extra in ({"key": "user:1"}, {"cursor": -1},
                          {"cursor": True}, {"count": 0},
                          {"count": 1001}, {"match": 3},
                          {"key_type": "geo"},
                          {"min_commit_index": -1}):
                resp = scan(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            # A follower redirects (client_request follows it):
            # the page is the leader's linearizable one.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = scan(cluster.addrs[follower], count=100)
            self.assertEqual(len(resp.get("keys") or []), 4, resp)
            # A wall-expired key drops out of the walk: the
            # read purges it first, like a get would.
            write(addr, "psetex", key="short", value="v",
                  milliseconds=700)
            self.assertIn("short",
                          scan(addr, count=100).get("keys") or [])
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = scan(addr, count=100)
                if "short" not in (resp.get("keys") or []):
                    break
                time.sleep(0.05)
            self.assertNotIn("short", resp.get("keys") or [], resp)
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
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = scan(cluster.addrs[follower.id],
                            stale_ok=True)
                if (resp.get("keys") == ["a"]
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("keys"), ["a"], resp)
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
                session.set("user:1", "1")
                session.set("user:2", "2")
                session.set("order:1", "3")
                # Read-your-writes: the walk names the keys the
                # session's own writes created.
                resp = session.scan_all(match="user:*", count=1)
                self.assertEqual(resp.get("keys"),
                                 ["user:1", "user:2"], resp)
                self.assertGreater(resp.get("pages") or 0, 1, resp)
                self.assertEqual(
                    session.scan(cursor=-1).get("status"), "error")
                replies = session.pipeline([{"op": "scan"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module forms follow the follower's redirect.
            self.assertEqual(
                client_scan(cluster.addrs[follower],
                            count=100).get("keys"),
                ["order:1", "user:1", "user:2"])
            resp = client_scan_all(cluster.addrs[follower],
                                   count=2)
            self.assertEqual(resp.get("keys"),
                             ["order:1", "user:1", "user:2"], resp)
            self.assertEqual(resp.get("cursor"), 0, resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "scan", "0",
                 "--match", "user:*", "--count", "100"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             {"cursor": 0,
                              "keys": ["user:1", "user:2"]})
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "scan", "0",
                 "--type", "hash", "--count", "100"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             {"cursor": 0, "keys": []})
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
