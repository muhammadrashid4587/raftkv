"""LMOVE: atomic list-to-list move (v0.151.0).

Redis LMOVE: pop one element from the head (WHEREFROM LEFT)
or tail (RIGHT) of the source list and push it onto the head
(WHERETO LEFT) or tail (RIGHT) of the destination list,
answering the element moved — or None when the source does
not exist, in which case the destination is not even
created. Moving within one key rotates it and keeps its
deadline. Decided at apply time, so a dedup retry returns
the first attempt's element instead of moving the next one.
A non-list source — or, with an element to move, a non-list
destination — fails WRONGTYPE writing nothing. These spin
up real nodes (real TCP, real threads, real disk) on
localhost, like the rest of the suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import lmove as client_lmove
from raftkv.store import KVStore


def _req(addr, source, destination, **extra):
    msg = {"type": "client", "op": "lmove", "key": source,
           "destination": destination}
    msg.update(extra)
    return client_request(addr, msg)


def _write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def _lrange(addr, key):
    return _write(addr, "lrange", key=key, start=0,
                  stop=-1).get("elements")


class TestLmoveStore(unittest.TestCase):
    def test_all_four_directions_and_defaults(self):
        store = KVStore()
        store.apply({"op": "rpush", "key": "src",
                     "elements": ["a", "b", "c"]})
        store.apply({"op": "rpush", "key": "dst",
                     "elements": ["x", "y"]})
        # LEFT to LEFT: head of src onto head of dst.
        result = store.apply(
            {"op": "lmove", "key": "src", "destination": "dst",
             "wherefrom": "LEFT", "whereto": "LEFT"})
        self.assertEqual(result.get("lmove"), "a")
        self.assertFalse(result.get("deleted"))
        self.assertEqual(store.lrange("src", 0, -1), ["b", "c"])
        self.assertEqual(store.lrange("dst", 0, -1),
                         ["a", "x", "y"])
        # RIGHT to RIGHT: tail of src onto tail of dst,
        # directions matched case-insensitively.
        result = store.apply(
            {"op": "lmove", "key": "src", "destination": "dst",
             "wherefrom": "right", "whereto": "right"})
        self.assertEqual(result.get("lmove"), "c")
        self.assertEqual(store.lrange("src", 0, -1), ["b"])
        self.assertEqual(store.lrange("dst", 0, -1),
                         ["a", "x", "y", "c"])
        # Defaults are LEFT / LEFT; taking the last element
        # deletes the source.
        result = store.apply(
            {"op": "lmove", "key": "src", "destination": "dst"})
        self.assertEqual(result.get("lmove"), "b")
        self.assertTrue(result.get("deleted"))
        self.assertIsNone(store.get("src"))
        self.assertEqual(store.lrange("dst", 0, -1),
                         ["b", "a", "x", "y", "c"])
        # RIGHT to LEFT and LEFT to RIGHT into a destination
        # that does not exist yet creates it.
        result = store.apply(
            {"op": "lmove", "key": "dst", "destination": "new",
             "wherefrom": "RIGHT", "whereto": "LEFT"})
        self.assertEqual(result.get("lmove"), "c")
        self.assertEqual(store.lrange("new", 0, -1), ["c"])
        result = store.apply(
            {"op": "lmove", "key": "dst", "destination": "new",
             "wherefrom": "LEFT", "whereto": "RIGHT"})
        self.assertEqual(result.get("lmove"), "b")
        self.assertEqual(store.lrange("new", 0, -1), ["c", "b"])
        # An empty-string element is a real move, not a nil.
        store.apply({"op": "rpush", "key": "e",
                     "elements": [""]})
        result = store.apply(
            {"op": "lmove", "key": "e", "destination": "new"})
        self.assertEqual(result.get("status"), "ok")
        self.assertEqual(result.get("lmove"), "")
        self.assertTrue(result.get("deleted"))

    def test_missing_source_and_wrongtype_order(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        # A missing source answers None and does not create
        # the destination — and never looks at it, so a
        # non-list destination is not an error either.
        result = store.apply(
            {"op": "lmove", "key": "nope", "destination": "dst"})
        self.assertEqual(result.get("status"), "ok")
        self.assertIsNone(result.get("lmove"))
        self.assertIsNone(store.get("dst"))
        result = store.apply(
            {"op": "lmove", "key": "nope", "destination": "s"})
        self.assertIsNone(result.get("lmove"))
        # A non-list source fails WRONGTYPE.
        result = store.apply(
            {"op": "lmove", "key": "s", "destination": "dst"})
        self.assertEqual(result.get("status"), "lmove_failed")
        self.assertEqual(result.get("reason"), "wrongtype")
        self.assertIsNone(store.get("dst"))
        # With an element to move, a non-list destination
        # fails WRONGTYPE and the element stays put.
        store.apply({"op": "rpush", "key": "src",
                     "elements": ["a", "b"]})
        result = store.apply(
            {"op": "lmove", "key": "src", "destination": "s"})
        self.assertEqual(result.get("status"), "lmove_failed")
        self.assertEqual(result.get("reason"), "wrongtype")
        self.assertEqual(store.lrange("src", 0, -1), ["a", "b"])
        self.assertEqual(store.get("s"), "v")
        for bad in ({"destination": 1}, {"destination": None},
                    {"destination": "dst", "wherefrom": "MIDDLE"},
                    {"destination": "dst", "wherefrom": 1},
                    {"destination": "dst", "whereto": "up"},
                    {"destination": "dst", "whereto": None}):
            with self.assertRaises(ValueError, msg=str(bad)):
                store.apply({"op": "lmove", "key": "src", **bad})

    def test_same_key_rotation_and_deadlines(self):
        store = KVStore()
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "c"]})
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 50}, index=10)
        # LEFT to RIGHT rotates the head to the tail.
        result = store.apply(
            {"op": "lmove", "key": "k", "destination": "k",
             "wherefrom": "LEFT", "whereto": "RIGHT"},
            index=11)
        self.assertEqual(result.get("lmove"), "a")
        self.assertTrue(result.get("changed"))
        self.assertFalse(result.get("deleted"))
        self.assertEqual(store.lrange("k", 0, -1),
                         ["b", "c", "a"])
        self.assertEqual(store.expiries(), {"k": 60})
        # RIGHT to LEFT rotates it back.
        result = store.apply(
            {"op": "lmove", "key": "k", "destination": "k",
             "wherefrom": "RIGHT", "whereto": "LEFT"},
            index=12)
        self.assertEqual(result.get("lmove"), "a")
        self.assertEqual(store.lrange("k", 0, -1),
                         ["a", "b", "c"])
        # LEFT to LEFT changes nothing but still answers the
        # head element, deadline untouched.
        result = store.apply(
            {"op": "lmove", "key": "k", "destination": "k"},
            index=13)
        self.assertEqual(result.get("lmove"), "a")
        self.assertFalse(result.get("changed"))
        self.assertEqual(store.lrange("k", 0, -1),
                         ["a", "b", "c"])
        self.assertEqual(store.expiries(), {"k": 60})
        # A one-element list moved within itself keeps its
        # key and deadline instead of being deleted and
        # recreated without one.
        store.apply({"op": "rpush", "key": "one",
                     "elements": ["z"]})
        store.apply({"op": "expire", "key": "one",
                     "ttl_entries": 50}, index=10)
        result = store.apply(
            {"op": "lmove", "key": "one", "destination": "one",
             "wherefrom": "LEFT", "whereto": "RIGHT"},
            index=14)
        self.assertEqual(result.get("lmove"), "z")
        self.assertFalse(result.get("changed"))
        self.assertEqual(store.expiries(),
                         {"k": 60, "one": 60})
        # Deadlines: a source keeping elements and an
        # existing destination both keep theirs; a source
        # emptied by the move takes its deadline with it.
        store.apply({"op": "rpush", "key": "dst",
                     "elements": ["x"]})
        store.apply({"op": "expire", "key": "dst",
                     "ttl_entries": 70}, index=10)
        store.apply({"op": "lmove", "key": "k",
                     "destination": "dst"}, index=15)
        self.assertEqual(store.expiries(),
                         {"k": 60, "one": 60, "dst": 80})
        store.apply({"op": "lmove", "key": "one",
                     "destination": "dst"}, index=16)
        self.assertEqual(store.expiries(),
                         {"k": 60, "dst": 80})


class TestLmoveCluster(unittest.TestCase):
    def test_lmove_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("src", events.append)
            leader.watch.watch("dst", events.append)
            _write(addr, "rpush", key="src",
                   elements=["a", "b", "c"])
            _write(addr, "rpush", key="dst", elements=["x"])
            events.clear()
            # One entry moves the element and replicates; the
            # watch fires destination first, then the source.
            log_before = len(leader.log)
            resp = _req(addr, "src", "dst",
                        wherefrom="RIGHT", whereto="LEFT")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lmove"), "c", resp)
            self.assertEqual(len(leader.log), log_before + 1)
            self.assertEqual(_lrange(addr, "src"), ["a", "b"])
            self.assertEqual(_lrange(addr, "dst"), ["c", "x"])
            deadline = time.monotonic() + 5.0
            while len(events) < 2 and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertEqual(
                [(e["key"], e["op"]) for e in events],
                [("dst", "set"), ("src", "set")], events)
            # Taking the last elements deletes the source on
            # every node and fires del for it.
            _req(addr, "src", "dst")
            events.clear()
            resp = _req(addr, "src", "dst")
            self.assertEqual(resp.get("lmove"), "b", resp)
            self.assertTrue(resp.get("deleted"), resp)
            for node in cluster.nodes.values():
                self.assertTrue(wait_for_key(node, "src", None),
                                node.id)
            deadline = time.monotonic() + 5.0
            while len(events) < 2 and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertEqual(
                [(e["key"], e["op"]) for e in events],
                [("dst", "set"), ("src", "del")], events)
            # A missing source answers None and creates
            # nothing; wrongtype on either side fails and
            # moves nothing.
            resp = _req(addr, "src", "fresh")
            self.assertIsNone(resp.get("lmove"), resp)
            self.assertEqual(
                _write(addr, "type", key="fresh")
                .get("key_type"), "none")
            _write(addr, "set", key="s", value="str")
            resp = _req(addr, "s", "dst")
            self.assertEqual(resp.get("status"),
                             "lmove_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            before = _lrange(addr, "dst")
            resp = _req(addr, "dst", "s")
            self.assertEqual(resp.get("status"),
                             "lmove_failed", resp)
            self.assertEqual(_lrange(addr, "dst"), before)
            # Malformed requests are client errors appending
            # nothing.
            log_before = len(leader.log)
            for extra in ({"destination": 1},
                          {"wherefrom": "MIDDLE"},
                          {"wherefrom": 1},
                          {"whereto": "up"},
                          {"whereto": None}):
                msg = {"type": "client", "op": "lmove",
                       "key": "dst", "destination": "other"}
                msg.update(extra)
                resp = client_request(addr, msg)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            msg = {"type": "client", "op": "lmove", "key": "dst"}
            resp = client_request(addr, msg)
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertEqual(len(leader.log), log_before)
            # Session form; bad directions answered locally.
            with Session(addr) as session:
                resp = session.lmove("dst", "out",
                                     wherefrom="right",
                                     whereto="right")
                self.assertEqual(resp.get("lmove"), "x", resp)
                self.assertEqual(
                    session.lmove("dst", "out", wherefrom="up")
                    .get("status"), "error")
                self.assertEqual(
                    session.lmove("dst", "out", whereto=1)
                    .get("status"), "error")
                # Pipeline form answers in position, malformed
                # ops refused in theirs.
                _write(addr, "rpush", key="p",
                       elements=["1", "2", "3"])
                replies = session.pipeline([
                    {"op": "lmove", "key": "p",
                     "destination": "q"},
                    {"op": "lmove", "key": "p"},
                    {"op": "lmove", "key": "p",
                     "destination": "q", "whereto": "MIDDLE"},
                    {"op": "lmove", "key": "p",
                     "destination": "q",
                     "wherefrom": "right",
                     "whereto": "right"},
                    {"op": "set", "key": "after", "value": "1"},
                ])
                self.assertEqual(replies[0].get("lmove"), "1",
                                 replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("lmove"), "3",
                                 replies)
                self.assertEqual(replies[4].get("status"), "ok",
                                 replies)
                self.assertEqual(_lrange(addr, "q"), ["1", "3"])
            # Module form through a follower redirect.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            _write(addr, "rpush", key="m", elements=["a", "b"])
            resp = client_lmove(cluster.addrs[follower.id],
                                "m", "n", wherefrom="RIGHT")
            self.assertEqual(resp.get("lmove"), "b", resp)
            self.assertEqual(
                client_lmove(addr, "m", "n", whereto="up")
                .get("status"), "error")
            # Dedup: a retry returns the first attempt's
            # element and appends no second entry.
            msg = {"type": "client", "op": "lmove", "key": "m",
                   "destination": "n", "wherefrom": "LEFT",
                   "whereto": "LEFT", "client_id": "c1",
                   "request_id": "r1"}
            first = client_request(addr, msg)
            log_before = len(leader.log)
            second = client_request(addr, msg)
            self.assertEqual(first.get("lmove"), "a", first)
            self.assertEqual(second.get("lmove"), "a", second)
            self.assertEqual(second.get("index"),
                             first.get("index"))
            self.assertEqual(len(leader.log), log_before)
            self.assertEqual(_lrange(addr, "n"), ["a", "b"])
            # CLI prints the element, (nil) for a missing
            # source.
            _write(addr, "rpush", key="cli",
                   elements=["a", "b", "c"])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "lmove",
                 "cli", "cliout", "RIGHT", "LEFT"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(), "c")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "lmove",
                 "gone", "cliout"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
