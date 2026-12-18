"""LMPOP: multi-key list pop (v0.149.0).

Redis LMPOP: keys are tried in order, missing ones skipped,
and the first key holding elements pops up to ``count`` of
them (default 1) — head first under LEFT, tail first under
RIGHT. The reply carries ``lmpop`` — [key, [element, ...]] —
or None when every key is missing. Decided at apply time, so
a dedup retry returns the first attempt's key and elements
instead of popping twice. A non-list at the first existing
key fails WRONGTYPE writing nothing, even when a later key
holds a list. These spin up real nodes (real TCP, real
threads, real disk) on localhost, like the rest of the suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import lmpop as client_lmpop
from raftkv.store import KVStore


def _req(addr, keys, **extra):
    msg = {"type": "client", "op": "lmpop", "keys": keys}
    msg.update(extra)
    return client_request(addr, msg)


def _write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def _lrange(addr, key):
    return _write(addr, "lrange", key=key, start=0,
                  stop=-1).get("elements")


class TestLmpopStore(unittest.TestCase):
    def test_first_non_empty_key_left_and_right(self):
        store = KVStore()
        store.apply({"op": "rpush", "key": "a",
                     "elements": ["1", "2", "3"]})
        store.apply({"op": "rpush", "key": "b",
                     "elements": ["x", "y"]})
        # Missing keys are skipped; LEFT pops head first and
        # only from the first non-empty key.
        result = store.apply(
            {"op": "lmpop", "keys": ["nope", "a", "b"],
             "where": "LEFT", "count": 2})
        self.assertEqual(result.get("lmpop"), ["a", ["1", "2"]])
        self.assertNotIn("deleted", result)
        # RIGHT pops tail first, capped at what the list holds;
        # popping the last element deletes the key.
        result = store.apply(
            {"op": "lmpop", "keys": ["b", "a"],
             "where": "right", "count": 5})
        self.assertEqual(result.get("lmpop"), ["b", ["y", "x"]])
        self.assertTrue(result.get("deleted"))
        self.assertIsNone(store.get("b"))
        # Defaults: LEFT, count 1.
        result = store.apply({"op": "lmpop", "keys": ["a"]})
        self.assertEqual(result.get("lmpop"), ["a", ["3"]])
        self.assertTrue(result.get("deleted"))
        # Every key missing answers None and writes nothing.
        result = store.apply(
            {"op": "lmpop", "keys": ["a", "b", "nope"]})
        self.assertEqual(result.get("status"), "ok")
        self.assertIsNone(result.get("lmpop"))

    def test_wrongtype_first_existing_key_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "rpush", "key": "a",
                     "elements": ["1"]})
        # A non-list at the first existing key fails, even
        # though a later key holds a list; nothing is popped.
        result = store.apply(
            {"op": "lmpop", "keys": ["nope", "s", "a"]})
        self.assertEqual(result.get("status"), "lmpop_failed")
        self.assertEqual(result.get("reason"), "wrongtype")
        # A non-list after the key popped from is never seen.
        result = store.apply(
            {"op": "lmpop", "keys": ["a", "s"]})
        self.assertEqual(result.get("lmpop"), ["a", ["1"]])
        for bad in ({"keys": []}, {"keys": ["a"] * 1001},
                    {"keys": [1]}, {"keys": "a"},
                    {"keys": ["a"], "where": "MIDDLE"},
                    {"keys": ["a"], "where": 1},
                    {"keys": ["a"], "count": 0},
                    {"keys": ["a"], "count": -1},
                    {"keys": ["a"], "count": True}):
            with self.assertRaises(ValueError, msg=str(bad)):
                store.apply({"op": "lmpop", **bad})

    def test_deadline_kept_then_taken_on_delete(self):
        store = KVStore()
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b"]})
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 50}, index=10)
        store.apply({"op": "lmpop", "keys": ["k"]}, index=11)
        self.assertEqual(store.expiries(), {"k": 60})
        store.apply({"op": "lmpop", "keys": ["k"]}, index=12)
        self.assertEqual(store.expiries(), {})
        self.assertIsNone(store.get("k"))


class TestLmpopCluster(unittest.TestCase):
    def test_lmpop_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("w", events.append)
            _write(addr, "rpush", key="w",
                   elements=["a", "b", "c"])
            _write(addr, "rpush", key="v", elements=["x"])
            # One entry pops from the first non-empty key and
            # replicates; the watch fires set on that key.
            log_before = len(leader.log)
            resp = _req(addr, ["nope", "w", "v"],
                        where="LEFT", count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lmpop"),
                             ["w", ["a", "b"]], resp)
            self.assertEqual(len(leader.log), log_before + 1)
            self.assertEqual(_lrange(addr, "w"), ["c"])
            self.assertEqual(_lrange(addr, "v"), ["x"])
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not any(
                    e.get("op") == "set" for e in events):
                time.sleep(0.05)
            self.assertTrue(
                any(e.get("op") == "set" for e in events),
                events)
            # RIGHT pops the tail; last element deletes the
            # key on every node and fires del.
            events.clear()
            resp = _req(addr, ["v", "w"], where="RIGHT",
                        count=5)
            self.assertEqual(resp.get("lmpop"), ["v", ["x"]],
                             resp)
            self.assertTrue(resp.get("deleted"), resp)
            for node in cluster.nodes.values():
                self.assertTrue(wait_for_key(node, "v", None),
                                node.id)
            # All missing answers None; wrongtype at the first
            # existing key fails and pops nothing.
            resp = _req(addr, ["nope", "gone"])
            self.assertIsNone(resp.get("lmpop"), resp)
            _write(addr, "set", key="s", value="str")
            resp = _req(addr, ["s", "w"])
            self.assertEqual(resp.get("status"),
                             "lmpop_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            self.assertEqual(_lrange(addr, "w"), ["c"])
            # Malformed requests are client errors appending
            # nothing.
            log_before = len(leader.log)
            for keys, extra in (
                    ([], {}), ("w", {}), ([1], {}),
                    (["k%d" % i for i in range(1001)], {}),
                    (["w"], {"where": "MIDDLE"}),
                    (["w"], {"where": 1}),
                    (["w"], {"count": 0}),
                    (["w"], {"count": -1}),
                    (["w"], {"count": True}),
                    (["w"], {"count": "2"})):
                resp = _req(addr, keys, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (keys, extra, resp))
            self.assertEqual(len(leader.log), log_before)
            # Session form; bad args answered locally.
            with Session(addr) as session:
                resp = session.lmpop(["nope", "w"],
                                     where="right")
                self.assertEqual(resp.get("lmpop"),
                                 ["w", ["c"]], resp)
                self.assertEqual(
                    session.lmpop([]).get("status"), "error")
                self.assertEqual(
                    session.lmpop(["w"], where="up")
                    .get("status"), "error")
                self.assertEqual(
                    session.lmpop(["w"], count=0)
                    .get("status"), "error")
                # Pipeline form answers in position, malformed
                # ops refused in theirs.
                _write(addr, "rpush", key="p",
                       elements=["1", "2", "3"])
                replies = session.pipeline([
                    {"op": "lmpop", "keys": ["nope", "p"],
                     "count": 2},
                    {"op": "lmpop", "keys": []},
                    {"op": "lmpop", "keys": ["p"],
                     "where": "MIDDLE"},
                    {"op": "lmpop", "keys": ["p"],
                     "where": "right"},
                    {"op": "set", "key": "after",
                     "value": "1"},
                ])
                self.assertEqual(replies[0].get("lmpop"),
                                 ["p", ["1", "2"]], replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("lmpop"),
                                 ["p", ["3"]], replies)
                self.assertEqual(replies[4].get("status"),
                                 "ok", replies)
            # Module form through a follower redirect.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            _write(addr, "rpush", key="m",
                   elements=["a", "b"])
            resp = client_lmpop(cluster.addrs[follower.id],
                                ["nope", "m"], count=1)
            self.assertEqual(resp.get("lmpop"), ["m", ["a"]],
                             resp)
            self.assertEqual(
                client_lmpop(addr, []).get("status"), "error")
            self.assertEqual(
                client_lmpop(addr, ["m"], where="up")
                .get("status"), "error")
            # Dedup: a retry returns the first attempt's key
            # and elements and appends no second entry.
            msg = {"type": "client", "op": "lmpop",
                   "keys": ["m"], "where": "LEFT", "count": 1,
                   "client_id": "c1", "request_id": "r1"}
            first = client_request(addr, msg)
            log_before = len(leader.log)
            second = client_request(addr, msg)
            self.assertEqual(first.get("lmpop"), ["m", ["b"]],
                             first)
            self.assertEqual(second.get("lmpop"),
                             ["m", ["b"]], second)
            self.assertEqual(second.get("index"),
                             first.get("index"))
            self.assertEqual(len(leader.log), log_before)
            # CLI prints [key, [elements]] as JSON, (nil) when
            # every key is missing.
            _write(addr, "rpush", key="cli",
                   elements=["a", "b", "c"])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "lmpop",
                 "nope", "cli", "--where", "RIGHT",
                 "--count", "2"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(),
                             '["cli", ["c", "b"]]')
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "lmpop",
                 "nope", "gone"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
