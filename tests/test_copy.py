"""Tests for raftkv COPY (v0.117.0).

``copy key newkey [REPLACE]`` duplicates a key's value —
whatever kind it is — under a new name, leaving the source
exactly as it was, Redis COPY. Without REPLACE an existing
destination answers ``copy`` 0 and writes nothing; with it the
destination is overwritten. A missing source also answers 0
(unlike RENAME's error), and naming the source itself is a
client error — Redis answers "source and destination objects
are the same". The source's deadline is copied with the value
and the source keeps its own. The outcome is decided at apply
time, at the entry's position in the log, so a retry with the
same session id returns the first attempt's result instead of
copying whatever a later write put at the source.
"""

import subprocess
import sys
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import copy as client_copy
from raftkv.store import KVStore


def copy(addr, key="a", newkey="b", **extra):
    msg = {"type": "client", "op": "copy", "key": key,
           "newkey": newkey}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def read(addr, key):
    return client_request(addr, {"type": "client", "op": "get",
                                 "key": key})


class TestCopyStore(unittest.TestCase):
    def test_copy_keeps_source_and_needs_replace(self):
        store = KVStore()
        store.apply({"op": "set", "key": "a", "value": "1"})
        store.apply({"op": "set", "key": "b", "value": "old"})
        self.assertEqual(
            store.apply({"op": "copy", "key": "a", "newkey": "c"}),
            {"type": "client_response", "status": "ok", "copy": 1})
        self.assertEqual(store.get("a"), "1")
        self.assertEqual(store.get("c"), "1")
        self.assertEqual(store.keys(), (["a", "b", "c"], False))
        # Existing destination without REPLACE: 0, untouched.
        self.assertEqual(
            store.apply({"op": "copy", "key": "a", "newkey": "b"}),
            {"type": "client_response", "status": "ok", "copy": 0})
        self.assertEqual(store.get("b"), "old")
        # REPLACE overwrites; source still untouched.
        self.assertEqual(
            store.apply({"op": "copy", "key": "a", "newkey": "b",
                         "replace": True})["copy"], 1)
        self.assertEqual(store.get("a"), "1")
        self.assertEqual(store.get("b"), "1")
        # An empty-string value is present and copies like any other.
        store.apply({"op": "set", "key": "e", "value": ""})
        store.apply({"op": "copy", "key": "e", "newkey": "f"})
        self.assertEqual(store.exists(["e", "f"]), 2)
        self.assertEqual(store.get("f"), "")

    def test_missing_source_zero_and_same_key_fails(self):
        store = KVStore()
        self.assertEqual(
            store.apply({"op": "copy", "key": "nope",
                         "newkey": "b"}),
            {"type": "client_response", "status": "ok", "copy": 0})
        self.assertEqual(store.exists(["b"]), 0)
        # Same-name is an error even when the key is missing: it
        # depends only on the names (dispatch rejects it pre-log).
        resp = store.apply({"op": "copy", "key": "nope",
                            "newkey": "nope"})
        self.assertEqual(resp["status"], "copy_failed", resp)
        self.assertEqual(resp["reason"], "same_key", resp)
        store.apply({"op": "set", "key": "a", "value": "1"})
        resp = store.apply({"op": "copy", "key": "a",
                            "newkey": "a", "replace": True})
        self.assertEqual(resp["status"], "copy_failed", resp)
        self.assertEqual(resp["reason"], "same_key", resp)
        self.assertEqual(store.get("a"), "1")

    def test_value_kind_copies_and_stays_independent(self):
        store = KVStore()
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "copy", "key": "h", "newkey": "h2"})
        self.assertEqual(store.key_type("h"), "hash")
        self.assertEqual(store.key_type("h2"), "hash")
        self.assertEqual(store.hgetall("h2"), {"f": "v"})
        # Mutating one copy never touches the other.
        store.apply({"op": "hset", "key": "h2",
                     "pairs": [["g", "w"]]})
        self.assertEqual(store.hgetall("h"), {"f": "v"})
        self.assertEqual(store.hgetall("h2"),
                         {"f": "v", "g": "w"})

    def test_deadline_copied_source_keeps_its_own(self):
        store = KVStore()
        # Source log-TTL deadline replaces the destination's,
        # and the source keeps the same deadline.
        store.apply({"op": "set", "key": "a", "value": "1",
                     "ttl_entries": 10}, index=1)
        store.apply({"op": "set", "key": "b", "value": "old",
                     "ttl_entries": 100}, index=2)
        store.apply({"op": "copy", "key": "a", "newkey": "b",
                     "replace": True}, index=3)
        self.assertEqual(store.ttl("a", 3), (8, 11))
        self.assertEqual(store.ttl("b", 3), (8, 11))
        # A source with no deadline leaves the destination none.
        store.apply({"op": "set", "key": "c", "value": "3"},
                    index=4)
        store.apply({"op": "copy", "key": "c", "newkey": "b",
                     "replace": True}, index=5)
        self.assertEqual(store.ttl("b", 5), (-1, None))
        # Both copies purge at the copied deadline.
        store.apply({"op": "set", "key": "x", "value": "1",
                     "ttl_entries": 2}, index=6)
        store.apply({"op": "copy", "key": "x", "newkey": "y"},
                    index=7)
        store.expire_up_to(8)
        self.assertEqual(store.exists(["x", "y"]), 0)
        # A wall-clock deadline copies the same way.
        store.apply({"op": "setex", "key": "w", "value": "1",
                     "wall_deadline": 9999999999.0}, index=9)
        store.apply({"op": "copy", "key": "w", "newkey": "w2"},
                    index=10)
        self.assertEqual(store.wall_ttl("w", 0.0),
                         (9999999999, 9999999999.0))
        self.assertEqual(store.wall_ttl("w2", 0.0),
                         (9999999999, 9999999999.0))


class TestCopyCluster(unittest.TestCase):
    def test_copy_replace_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            write(addr, "set", key="a", value="1")
            write(addr, "set", key="b", value="old")
            resp = copy(addr)
            self.assertEqual(resp.get("copy"), 0, resp)
            self.assertEqual(read(addr, "b").get("value"), "old")
            resp = copy(addr, replace=True)
            self.assertEqual(resp.get("copy"), 1, resp)
            self.assertEqual(read(addr, "a").get("value"), "1")
            self.assertEqual(read(addr, "b").get("value"), "1")
            # Replicates: every node ends with both keys.
            for node in cluster.nodes.values():
                self.assertTrue(
                    wait_for_key(node, "a", "1", timeout=5.0))
                self.assertTrue(
                    wait_for_key(node, "b", "1", timeout=5.0))
            resp = copy(addr, key="nope", newkey="e")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("copy"), 0, resp)
            self.assertIsNone(read(addr, "e").get("value"))
            # Same-name, bad newkey, and non-boolean replace are
            # client errors: no entry.
            before = len(leader.log)
            for fields in ({"key": "b", "newkey": "b"},
                           {"key": "b", "newkey": 1},
                           {"key": "b", "newkey": None},
                           {"key": 1, "newkey": "z"},
                           {"key": "a", "newkey": "z",
                            "replace": "yes"},
                           {"key": "a", "newkey": "z",
                            "replace": 1}):
                resp = copy(addr, **fields)
                self.assertEqual(resp.get("status"), "error", resp)
            self.assertEqual(len(leader.log), before)
            self.assertIsNone(read(addr, "z").get("value"))
        finally:
            cluster.stop_all()

    def test_dedup_retry_and_watch_events(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k:", events.append, prefix=True)
            write(addr, "set", key="k:a", value="1")
            resp = copy(addr, key="k:a", newkey="k:b",
                        client_id="s1", request_id="r1")
            self.assertEqual(resp.get("copy"), 1, resp)
            # A later write changes the source; the retry must
            # return the first result, not re-copy the new value.
            write(addr, "set", key="k:a", value="2")
            retry = copy(addr, key="k:a", newkey="k:b",
                         client_id="s1", request_id="r1")
            self.assertEqual(retry.get("copy"), 1, retry)
            self.assertEqual(retry.get("index"), resp.get("index"))
            self.assertEqual(read(addr, "k:a").get("value"), "2")
            self.assertEqual(read(addr, "k:b").get("value"), "1")
            entries = [e for e in leader.log
                       if e["command"].get("request_id") == "r1"]
            self.assertEqual(len(entries), 1)
            # A 0 copy (missing source) dedups the same way.
            resp = copy(addr, key="k:nope", newkey="k:c",
                        client_id="s1", request_id="r2")
            self.assertEqual(resp.get("copy"), 0, resp)
            write(addr, "set", key="k:nope", value="now")
            retry = copy(addr, key="k:nope", newkey="k:c",
                         client_id="s1", request_id="r2")
            self.assertEqual(retry.get("copy"), 0, retry)
            self.assertIsNone(read(addr, "k:c").get("value"))
            # Watch: one destination set at the copy's index; the
            # source got no event from the copy, and the 0 copy
            # fired nothing.
            copy_events = [e for e in events
                           if e["key"] == "k:b"
                           and e.get("index") is not None]
            self.assertEqual(
                [(e["op"], e["value"]) for e in copy_events],
                [("set", "1")], copy_events)
            self.assertFalse(
                [e for e in events if e["key"] == "k:c"
                 and e.get("index") is not None])
        finally:
            cluster.stop_all()

    def test_session_module_pipeline_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.set("a", "1")
                resp = session.copy("a", "b")
                self.assertEqual(resp.get("copy"), 1, resp)
                # Read-your-writes sees both keys.
                self.assertEqual(session.get("a").get("value"), "1")
                self.assertEqual(session.get("b").get("value"), "1")
                self.assertEqual(session.copy("a", "b").get("copy"),
                                 0)
                self.assertEqual(
                    session.copy("b", "b").get("status"), "error")
                session.set("a", "2")
                self.assertEqual(
                    session.copy("a", "b", replace=True).get("copy"),
                    1)
                self.assertEqual(session.get("b").get("value"), "2")
                replies = session.pipeline([
                    {"op": "copy", "key": "a", "newkey": "c"},
                    {"op": "copy", "key": "a", "newkey": "c"},
                    {"op": "copy", "key": "a", "newkey": "c",
                     "replace": True},
                    {"op": "copy", "key": "c", "newkey": "c"},
                    {"op": "copy", "key": "c"},
                    {"op": "copy", "key": "c", "newkey": "d",
                     "replace": "yes"},
                    {"op": "copy", "key": "nope", "newkey": "d"},
                ])
                self.assertEqual(replies[0].get("copy"), 1, replies)
                self.assertEqual(replies[1].get("copy"), 0, replies)
                self.assertEqual(replies[2].get("copy"), 1, replies)
                self.assertEqual(replies[3].get("status"),
                                 "error", replies)
                self.assertEqual(replies[4].get("status"),
                                 "error", replies)
                self.assertEqual(replies[5].get("status"),
                                 "error", replies)
                self.assertEqual(replies[6].get("copy"), 0, replies)
                self.assertEqual(session.get("c").get("value"), "2")
            self.assertEqual(client_copy(addr, "c", "e").get("copy"),
                             1)
            self.assertEqual(client_copy(addr, "c", "e").get("copy"),
                             0)
            self.assertEqual(
                client_copy(addr, "c", "e", replace=True).get("copy"),
                1)
            self.assertEqual(
                client_copy(addr, "nope", "f").get("copy"), 0)
            host, port = addr
            for argv, expected, code in (
                    (["copy", "e", "g"], "1", 0),
                    (["copy", "e", "g"], "0", 0),
                    (["copy", "e", "g", "--replace"], "1", 0),
                    (["copy", "nope", "h"], "0", 0),
                    (["copy", "g", "g"], "", 1)):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, code,
                                 (argv, out.stdout, out.stderr))
                self.assertEqual(out.stdout.strip(), expected, argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
