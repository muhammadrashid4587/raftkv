"""MSETNX: atomic multi-key set-if-none-exist (v0.148.0).

Redis MSETNX: many key/value pairs in one request, appended as
ONE log entry; at that entry's position either every pair is
set (reply ``msetnx`` 1) or — if even one named key already
exists — nothing is written at all (``msetnx`` 0). The outcome
is decided at apply time, like a CAS, so concurrent batches
naming a common key race in log order and exactly one wins,
and a dedup retry returns the first attempt's result instead
of re-deciding against keys the first attempt created. A
duplicate key inside one call does not block its own batch
(the check runs before any write, as in Redis) and keeps its
last value. No TTL, as in Redis. These spin up real nodes
(real TCP, real threads, real disk) on localhost, like the
rest of the suite.
"""

import subprocess
import sys
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session, mget
from raftkv.client import msetnx as client_msetnx
from raftkv.store import KVStore


def _req(addr, pairs, **extra):
    msg = {"type": "client", "op": "msetnx", "pairs": pairs}
    msg.update(extra)
    return client_request(addr, msg)


def _get(addr, key):
    return client_request(
        addr, {"type": "client", "op": "get", "key": key})


class TestMsetnxStore(unittest.TestCase):
    def test_sets_all_when_none_exist(self):
        store = KVStore()
        result = store.apply(
            {"op": "msetnx",
             "pairs": [["b", "2"], ["a", "1"], ["c", "3"]]})
        self.assertEqual(
            result,
            {"type": "client_response", "status": "ok",
             "msetnx": 1})
        self.assertEqual(
            [store.get(k) for k in ("a", "b", "c")],
            ["1", "2", "3"])
        # New keys join the sorted index, like an mset's.
        self.assertEqual(store.keys()[0], ["a", "b", "c"])

    def test_one_existing_key_blocks_whole_batch(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "old",
                     "ttl_entries": 50}, index=10)
        result = store.apply(
            {"op": "msetnx",
             "pairs": [["a", "1"], ["b", "2"], ["c", "3"]]},
            index=11)
        self.assertEqual(result.get("msetnx"), 0)
        # Nothing was written: the existing key keeps its
        # value and deadline, the absent keys stay absent.
        self.assertIsNone(store.get("a"))
        self.assertEqual(store.get("b"), "old")
        self.assertIsNone(store.get("c"))
        self.assertEqual(store.expiries(), {"b": 60})
        self.assertEqual(store.keys()[0], ["b"])

    def test_duplicate_key_in_one_call_last_wins(self):
        # Redis checks every key before writing any, so a
        # duplicate does not block its own batch; the pairs
        # then apply in order and the last value wins.
        store = KVStore()
        result = store.apply(
            {"op": "msetnx",
             "pairs": [["a", "first"], ["b", "2"],
                       ["a", "last"]]})
        self.assertEqual(result.get("msetnx"), 1)
        self.assertEqual(store.get("a"), "last")
        self.assertEqual(store.get("b"), "2")
        self.assertEqual(store.keys()[0], ["a", "b"])
        # But a duplicate of a key that already existed
        # before the call still blocks the whole batch.
        result = store.apply(
            {"op": "msetnx",
             "pairs": [["c", "3"], ["a", "x"], ["a", "y"]]})
        self.assertEqual(result.get("msetnx"), 0)
        self.assertIsNone(store.get("c"))
        self.assertEqual(store.get("a"), "last")


class TestMsetnxCluster(unittest.TestCase):
    def test_msetnx_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("w", events.append)
            # A winning batch sets every pair in one entry,
            # replicates to every node, and fires one set
            # watch event per pair.
            log_before = len(leader.log)
            resp = _req(addr, [["w", "1"], ["x", "2"]])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("msetnx"), 1, resp)
            self.assertEqual(len(leader.log), log_before + 1)
            self.assertEqual(
                mget(addr, ["w", "x"]).get("values"), ["1", "2"])
            for node in cluster.nodes.values():
                self.assertTrue(wait_for_key(node, "x", "2"),
                                node.id)
            self.assertTrue(
                any(e.get("op") == "set"
                    and e.get("value") == "1" for e in events),
                events)
            # A batch naming one existing key writes nothing
            # at all, on any node, and fires nothing.
            events.clear()
            resp = _req(addr, [["y", "3"], ["x", "other"]])
            self.assertEqual(resp.get("msetnx"), 0, resp)
            self.assertIsNone(_get(addr, "y").get("value"))
            self.assertEqual(_get(addr, "x").get("value"), "2")
            for node in cluster.nodes.values():
                self.assertTrue(wait_for_key(node, "y", None),
                                node.id)
            self.assertEqual(events, [])
            # Duplicate keys in one call: last value wins,
            # the batch still answers 1.
            resp = _req(addr, [["d", "first"], ["d", "last"]])
            self.assertEqual(resp.get("msetnx"), 1, resp)
            self.assertEqual(_get(addr, "d").get("value"),
                             "last")
            # Malformed batches are client errors appending
            # nothing; so is a ttl_entries (no TTL in Redis).
            log_before = len(leader.log)
            for pairs, extra in (
                    ([], {}),
                    ("nope", {}),
                    ([["only-key"]], {}),
                    ([["k", 1]], {}),
                    ([[1, "v"]], {}),
                    ([["k%d" % i, "v"] for i in range(1001)],
                     {}),
                    ([["t", "v"]], {"ttl_entries": 5})):
                resp = _req(addr, pairs, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (pairs, extra, resp))
            self.assertEqual(len(leader.log), log_before)
            self.assertIsNone(_get(addr, "t").get("value"))
            # Session form is read-your-writes; pipeline form
            # answers in position, malformed ops refused in
            # theirs, and a losing pipeline batch answers 0
            # without blocking its neighbours.
            with Session(addr) as session:
                resp = session.msetnx([["s1", "a"], ["s2", "b"]])
                self.assertEqual(resp.get("msetnx"), 1, resp)
                self.assertEqual(session.get("s2").get("value"),
                                 "b")
                resp = session.msetnx([])
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                replies = session.pipeline([
                    {"op": "msetnx",
                     "pairs": [["p1", "1"], ["p2", "2"]]},
                    {"op": "msetnx", "pairs": [["p3", "3"],
                                               ["p1", "x"]]},
                    {"op": "msetnx", "pairs": []},
                    {"op": "msetnx", "pairs": [["p4", "4"]],
                     "ttl_entries": 5},
                    {"op": "set", "key": "after", "value": "1"},
                ])
                self.assertEqual(replies[0].get("msetnx"), 1,
                                 replies)
                self.assertEqual(replies[1].get("msetnx"), 0,
                                 replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("status"),
                                 "error", replies)
                self.assertEqual(replies[4].get("status"), "ok",
                                 replies)
                self.assertIsNone(session.get("p3").get("value"))
                self.assertEqual(session.get("p1").get("value"),
                                 "1")
            # Module form through a follower redirect.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_msetnx(cluster.addrs[follower.id],
                                 [["mod", "v"]])
            self.assertEqual(resp.get("msetnx"), 1, resp)
            self.assertEqual(_get(addr, "mod").get("value"), "v")
            self.assertEqual(
                client_msetnx(addr, []).get("status"), "error")
            # Dedup: a retry of a winning batch returns the
            # first attempt's 1 and index — not a fresh 0
            # against the keys it created — and appends no
            # second entry; a losing batch's retry returns
            # the same 0.
            msg = {"type": "client", "op": "msetnx",
                   "pairs": [["dd", "1"]],
                   "client_id": "c1", "request_id": "r1"}
            first = client_request(addr, msg)
            log_before = len(leader.log)
            second = client_request(addr, msg)
            self.assertEqual(first.get("msetnx"), 1, first)
            self.assertEqual(second.get("msetnx"), 1, second)
            self.assertEqual(second.get("index"),
                             first.get("index"))
            self.assertEqual(len(leader.log), log_before)
            msg = {"type": "client", "op": "msetnx",
                   "pairs": [["dd", "2"], ["fresh", "3"]],
                   "client_id": "c1", "request_id": "r2"}
            first = client_request(addr, msg)
            second = client_request(addr, msg)
            self.assertEqual(first.get("msetnx"), 0, first)
            self.assertEqual(second.get("msetnx"), 0, second)
            self.assertEqual(second.get("index"),
                             first.get("index"))
            self.assertIsNone(_get(addr, "fresh").get("value"))
            # CLI prints 1 on a set, 0 when blocked; an odd
            # argument count is a usage error.
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "msetnx",
                 "cli1", "a", "cli2", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(), "1")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "msetnx",
                 "cli3", "c", "cli1", "z"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(), "0")
            self.assertIsNone(_get(addr, "cli3").get("value"))
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "msetnx",
                 "lonely"],
                capture_output=True, text=True, timeout=15)
            self.assertNotEqual(out.returncode, 0)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
