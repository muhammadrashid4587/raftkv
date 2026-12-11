"""Tests for raftkv RENAME / RENAMENX (v0.116.0).

``rename key newkey`` moves a key's value — whatever kind it
is — to a new name, overwriting ``newkey`` when it exists,
Redis RENAME; ``renamenx key newkey`` moves it only when
``newkey`` does not exist and answers 0 when it does, Redis
RENAMENX. A missing source is an error (``rename_failed`` /
``renamenx_failed``, reason ``no_such_key``), not a no-op, and
naming the source itself is a client error — Redis answers
"source and destination objects are the same", it is not a
successful no-op. The deadline moves with the value. The
outcome is decided at apply time, at the entry's position in
the log, so a retry with the same session id returns the
first attempt's result instead of renaming whatever a later
write put at the source.
"""

import subprocess
import sys
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import rename as client_rename
from raftkv.client import renamenx as client_renamenx
from raftkv.store import KVStore


def rename(addr, op="rename", key="a", newkey="b", **extra):
    msg = {"type": "client", "op": op, "key": key, "newkey": newkey}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def read(addr, key):
    return client_request(addr, {"type": "client", "op": "get",
                                 "key": key})


class TestRenameStore(unittest.TestCase):
    def test_rename_moves_and_overwrites(self):
        store = KVStore()
        store.apply({"op": "set", "key": "a", "value": "1"})
        store.apply({"op": "set", "key": "b", "value": "old"})
        store.apply({"op": "set", "key": "c", "value": "3"})
        self.assertEqual(
            store.apply({"op": "rename", "key": "a", "newkey": "b"}),
            {"type": "client_response", "status": "ok", "rename": 1})
        self.assertIsNone(store.get("a"))
        self.assertEqual(store.get("b"), "1")
        self.assertEqual(store.keys(), (["b", "c"], False))
        # An empty-string value is present and moves like any other.
        store.apply({"op": "set", "key": "e", "value": ""})
        store.apply({"op": "rename", "key": "e", "newkey": "f"})
        self.assertEqual(store.exists(["e", "f"]), 1)
        self.assertEqual(store.get("f"), "")

    def test_renamenx_only_when_destination_absent(self):
        store = KVStore()
        store.apply({"op": "set", "key": "a", "value": "1"})
        store.apply({"op": "set", "key": "b", "value": "2"})
        self.assertEqual(
            store.apply({"op": "renamenx", "key": "a",
                         "newkey": "b"}),
            {"type": "client_response", "status": "ok",
             "renamenx": 0})
        # Neither key was touched by the losing renamenx.
        self.assertEqual(store.get("a"), "1")
        self.assertEqual(store.get("b"), "2")
        self.assertEqual(
            store.apply({"op": "renamenx", "key": "a",
                         "newkey": "d"})["renamenx"], 1)
        self.assertIsNone(store.get("a"))
        self.assertEqual(store.get("d"), "1")

    def test_missing_source_and_same_key_fail(self):
        store = KVStore()
        for op in ("rename", "renamenx"):
            resp = store.apply({"op": op, "key": "nope",
                                "newkey": "b"})
            self.assertEqual(resp["status"], f"{op}_failed", resp)
            self.assertEqual(resp["reason"], "no_such_key", resp)
            # Missing wins over same-name, like Redis's lookup.
            resp = store.apply({"op": op, "key": "nope",
                                "newkey": "nope"})
            self.assertEqual(resp["reason"], "no_such_key", resp)
        store.apply({"op": "set", "key": "a", "value": "1"})
        for op in ("rename", "renamenx"):
            resp = store.apply({"op": op, "key": "a", "newkey": "a"})
            self.assertEqual(resp["status"], f"{op}_failed", resp)
            self.assertEqual(resp["reason"], "same_key", resp)
        self.assertEqual(store.get("a"), "1")

    def test_value_kind_moves_verbatim(self):
        store = KVStore()
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "rename", "key": "h", "newkey": "h2"})
        self.assertEqual(store.key_type("h"), "none")
        self.assertEqual(store.key_type("h2"), "hash")
        self.assertEqual(store.hgetall("h2"), {"f": "v"})

    def test_deadline_moves_with_value(self):
        store = KVStore()
        # Source log-TTL deadline replaces the destination's.
        store.apply({"op": "set", "key": "a", "value": "1",
                     "ttl_entries": 10}, index=1)
        store.apply({"op": "set", "key": "b", "value": "old",
                     "ttl_entries": 100}, index=2)
        store.apply({"op": "rename", "key": "a", "newkey": "b"},
                    index=3)
        self.assertEqual(store.ttl("b", 3), (8, 11))
        self.assertEqual(store.ttl("a", 3), (-2, None))
        # A source with no deadline leaves the destination none.
        store.apply({"op": "set", "key": "c", "value": "3"},
                    index=4)
        store.apply({"op": "rename", "key": "c", "newkey": "b"},
                    index=5)
        self.assertEqual(store.ttl("b", 5), (-1, None))
        # The moved deadline still purges, at the new name.
        store.apply({"op": "set", "key": "x", "value": "1",
                     "ttl_entries": 2}, index=6)
        store.apply({"op": "rename", "key": "x", "newkey": "y"},
                    index=7)
        store.expire_up_to(8)
        self.assertEqual(store.exists(["x", "y"]), 0)
        # A wall-clock deadline moves the same way.
        store.apply({"op": "setex", "key": "w", "value": "1",
                     "wall_deadline": 9999999999.0}, index=9)
        store.apply({"op": "rename", "key": "w", "newkey": "w2"},
                    index=10)
        self.assertEqual(store.wall_ttl("w2", 0.0),
                         (9999999999, 9999999999.0))


class TestRenameCluster(unittest.TestCase):
    def test_rename_renamenx_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            write(addr, "set", key="a", value="1")
            write(addr, "set", key="b", value="old")
            resp = rename(addr)
            self.assertEqual(resp.get("rename"), 1, resp)
            self.assertIsNone(read(addr, "a").get("value"))
            self.assertEqual(read(addr, "b").get("value"), "1")
            # Replicates: every node ends with the moved value.
            for node in cluster.nodes.values():
                self.assertTrue(
                    wait_for_key(node, "b", "1", timeout=5.0))
                self.assertTrue(
                    wait_for_key(node, "a", None, timeout=5.0))
            write(addr, "set", key="c", value="3")
            resp = rename(addr, op="renamenx", key="c", newkey="b")
            self.assertEqual(resp.get("renamenx"), 0, resp)
            self.assertEqual(read(addr, "c").get("value"), "3")
            resp = rename(addr, op="renamenx", key="c", newkey="d")
            self.assertEqual(resp.get("renamenx"), 1, resp)
            resp = rename(addr, key="nope", newkey="e")
            self.assertEqual(resp.get("status"), "rename_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "no_such_key",
                             resp)
            # Same-name and bad newkey are client errors: no entry.
            before = len(leader.log)
            for fields in ({"key": "b", "newkey": "b"},
                           {"key": "b", "newkey": 1},
                           {"key": "b", "newkey": None},
                           {"key": 1, "newkey": "z"}):
                resp = rename(addr, **fields)
                self.assertEqual(resp.get("status"), "error", resp)
            self.assertEqual(len(leader.log), before)
            self.assertEqual(read(addr, "b").get("value"), "1")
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
            resp = rename(addr, key="k:a", newkey="k:b",
                          client_id="s1", request_id="r1")
            self.assertEqual(resp.get("rename"), 1, resp)
            # A later write recreates the source; the retry must
            # return the first result, not rename the new value.
            write(addr, "set", key="k:a", value="2")
            retry = rename(addr, key="k:a", newkey="k:b",
                           client_id="s1", request_id="r1")
            self.assertEqual(retry.get("rename"), 1, retry)
            self.assertEqual(retry.get("index"), resp.get("index"))
            self.assertEqual(read(addr, "k:a").get("value"), "2")
            self.assertEqual(read(addr, "k:b").get("value"), "1")
            entries = [e for e in leader.log
                       if e["command"].get("request_id") == "r1"]
            self.assertEqual(len(entries), 1)
            # A failed rename dedups the same way.
            resp = rename(addr, key="k:nope", newkey="k:c",
                          client_id="s1", request_id="r2")
            self.assertEqual(resp.get("status"), "rename_failed",
                             resp)
            write(addr, "set", key="k:nope", value="now")
            retry = rename(addr, key="k:nope", newkey="k:c",
                           client_id="s1", request_id="r2")
            self.assertEqual(retry.get("status"), "rename_failed",
                             retry)
            self.assertIsNone(read(addr, "k:c").get("value"))
            # Watch: destination set, then source del, same index;
            # the losing/failed renames above fired nothing.
            rename_events = [e for e in events
                             if e["key"] in ("k:a", "k:b")
                             and e.get("index") is not None]
            kinds = [(e["key"], e["op"], e["value"])
                     for e in rename_events]
            self.assertIn(("k:b", "set", "1"), kinds)
            self.assertIn(("k:a", "del", None), kinds)
            moved = [e for e in rename_events
                     if (e["key"], e["op"]) in (("k:b", "set"),
                                                ("k:a", "del"))]
            self.assertEqual(len(moved), 2, moved)
            self.assertEqual(moved[0]["key"], "k:b")
            self.assertEqual(moved[0]["index"], moved[1]["index"])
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
                resp = session.rename("a", "b")
                self.assertEqual(resp.get("rename"), 1, resp)
                # Read-your-writes sees the move.
                self.assertEqual(session.get("b").get("value"), "1")
                self.assertIsNone(session.get("a").get("value"))
                self.assertEqual(
                    session.renamenx("b", "b").get("status"),
                    "error")
                session.set("c", "3")
                self.assertEqual(
                    session.renamenx("c", "b").get("renamenx"), 0)
                replies = session.pipeline([
                    {"op": "rename", "key": "c", "newkey": "d"},
                    {"op": "renamenx", "key": "d", "newkey": "e"},
                    {"op": "rename", "key": "e", "newkey": "e"},
                    {"op": "rename", "key": "e"},
                    {"op": "rename", "key": "nope",
                     "newkey": "f"},
                ])
                self.assertEqual(replies[0].get("rename"), 1,
                                 replies)
                self.assertEqual(replies[1].get("renamenx"), 1,
                                 replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("status"),
                                 "error", replies)
                self.assertEqual(replies[4].get("status"),
                                 "rename_failed", replies)
                self.assertEqual(session.get("e").get("value"),
                                 "3")
            self.assertEqual(client_rename(addr, "e", "g").get(
                "rename"), 1)
            self.assertEqual(client_renamenx(addr, "g", "b").get(
                "renamenx"), 0)
            self.assertEqual(client_rename(addr, "nope", "h").get(
                "status"), "rename_failed")
            host, port = addr
            for argv, expected, code in (
                    (["rename", "g", "h"], "OK", 0),
                    (["renamenx", "h", "b"], "0", 0),
                    (["renamenx", "h", "i"], "1", 0),
                    (["rename", "nope", "j"], "", 1),
                    (["rename", "i", "i"], "", 1)):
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
