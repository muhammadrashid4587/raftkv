"""Tests for raftkv multi-key DEL (v0.169.0).

``del key [key ...]`` removes the named keys as one
replicated log entry — Redis DEL, with the reply carrying
``del``, how many actually went (a missing key counts 0, a
key named twice counts once). The pre-v0.169.0 wire form
(``{"op": "del", "key": k}``) and a pre-v0.169.0 log entry
of the same shape still work and answer 1 or 0, so old
clients and old logs need no migration. Deadlines and
access metadata go with their keys, one ``del`` watch
event fires per key actually removed (a missing key fires
nothing), and a dedup retry returns the first attempt's
count instead of deleting keys recreated since. It is a
pipeline op in both its ``key`` and ``keys`` forms, like
every other write.
"""

import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import delete as client_delete
from raftkv.store import KVStore


def delete(addr, keys, **extra):
    msg = {"type": "client", "op": "del", "keys": keys}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class EventLog:
    """Thread-safe sink for watch events, with a wait helper."""

    def __init__(self):
        self.events: list[dict] = []
        self._cond = threading.Condition()

    def __call__(self, event):
        with self._cond:
            self.events.append(event)
            self._cond.notify_all()

    def wait_for(self, count: int, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while len(self.events) < count:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(remaining)
            return True


class TestDelStore(unittest.TestCase):
    def test_removes_named_kinds_deadlines_and_access(self):
        store = KVStore()
        # Deleting only missing keys succeeds, removes none.
        self.assertEqual(
            store.apply({"op": "del", "keys": ["nope"]}),
            {"type": "client_response", "status": "ok",
             "del": 0})
        store.apply({"op": "set", "key": "s", "value": "v",
                     "ttl_entries": 50}, index=1)
        store.apply({"op": "setex", "key": "w", "value": "v",
                     "wall_deadline": 9999999999.0})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "set", "key": "keep", "value": "v"})
        # A duplicate name counts once, a missing name 0;
        # the unnamed key is untouched.
        resp = store.apply(
            {"op": "del", "keys": ["s", "h", "s", "gone"]},
            index=5)
        self.assertEqual(resp.get("del"), 2, resp)
        self.assertEqual(store.all_keys(), ["keep", "w"])
        self.assertEqual(store.expiries(), {})
        self.assertEqual(
            set(store.wall_expiries()), {"w"})
        # A recreated key inherits no deadline from the
        # deleted one.
        store.apply({"op": "set", "key": "s", "value": "new"},
                    index=6)
        self.assertEqual(store.ttl("s", 6), (-1, None))
        self.assertIsNotNone(store.object_idletime("s"))

    def test_legacy_single_key_entry_answers_count(self):
        # A log entry written before v0.169.0 names one
        # ``key``; replaying it answers 1, then 0.
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        self.assertEqual(
            store.apply({"op": "del", "key": "k"}),
            {"type": "client_response", "status": "ok",
             "del": 1})
        self.assertEqual(
            store.apply({"op": "del", "key": "k"}).get("del"), 0)

    def test_bad_key_lists_raise(self):
        store = KVStore()
        for keys in ([], "s", [1], ["a"] * 1001, None):
            with self.assertRaises(ValueError, msg=repr(keys)):
                store.delete(keys)


class TestDelCluster(unittest.TestCase):
    def test_del_watch_bad_args_and_dedup(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            log = EventLog()
            leader.watch.watch("", log, prefix=True)
            write(addr, "set", key="b", value="2")
            write(addr, "hset", key="a", pairs=[["f", "v"]])
            write(addr, "set", key="keep", value="k")
            self.assertTrue(log.wait_for(3), log.events)
            # Bad arguments are client errors, append nothing,
            # and remove nothing: a bad list, both key forms
            # at once, neither, a non-string key, an extra
            # field.
            for msg in ({"keys": []}, {"keys": "a"},
                        {"keys": [1]}, {"keys": ["a"] * 1001},
                        {"keys": ["a"], "key": "a"},
                        {"keys": ["a"], "async": True},
                        {"key": 1}, {}):
                resp = write(addr, "del", **msg)
                self.assertEqual(resp.get("status"), "error",
                                 (msg, resp))
            resp = write(addr, "dbsize")
            self.assertEqual(resp.get("dbsize"), 3, resp)
            # Asked of a follower, the delete redirects to
            # the leader (client_request follows it) and
            # removes the named keys on every replica at the
            # entry's position; the duplicate and missing
            # names do not inflate the count.
            resp = delete(cluster.addrs[follower.id],
                          ["b", "a", "b", "gone"],
                          client_id="del-test",
                          request_id="1")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("del"), 2, resp)
            self.assertIsNotNone(resp.get("index"), resp)
            # One del watch event per key actually removed,
            # in the order named, all at the delete entry's
            # index; the missing name fires nothing.
            self.assertTrue(log.wait_for(5), log.events)
            removed = log.events[3:]
            self.assertEqual(
                [(e["key"], e["value"], e["op"])
                 for e in removed],
                [("b", None, "del"), ("a", None, "del")])
            self.assertEqual(
                {e["index"] for e in removed}, {resp["index"]})
            resp = write(addr, "get", key="keep")
            self.assertEqual(resp.get("value"), "k", resp)
            # A dedup retry returns the first attempt's count
            # and does not delete keys recreated since.
            write(addr, "set", key="a", value="again")
            resp = delete(addr, ["b", "a", "b", "gone"],
                          client_id="del-test",
                          request_id="1")
            self.assertEqual(resp.get("del"), 2, resp)
            resp = write(addr, "get", key="a")
            self.assertEqual(resp.get("value"), "again", resp)
            # The legacy single-key wire form still works
            # and answers its 1 or 0.
            self.assertEqual(
                write(addr, "del", key="a").get("del"), 1)
            self.assertEqual(
                write(addr, "del", key="a").get("del"), 0)
            # Deleting what remains, then only missing keys,
            # counts down honestly.
            self.assertEqual(
                delete(addr, ["keep"]).get("del"), 1)
            self.assertEqual(
                delete(addr, ["keep"]).get("del"), 0)
        finally:
            cluster.stop_all()

    def test_session_module_pipeline_and_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.live
                            if n != leader.id)
            with Session(addr) as session:
                session.set("a", "1")
                session.set("b", "2")
                session.set("keep", "k")
                resp = session.delete("a", "gone", "a")
                self.assertEqual(resp.get("del"), 1, resp)
                # The session watermark moved past the
                # delete: its own reads see the removal.
                self.assertEqual(
                    session.dbsize().get("dbsize"), 2)
                # Too many keys never go on the wire.
                self.assertEqual(
                    session.delete(
                        *(["x"] * 1001)).get("status"), "error")
                # Pipelined deletes run in order with the
                # writes around them, in both the keys form
                # and the legacy key form; malformed ones
                # error in their position and remove nothing.
                replies = session.pipeline([
                    {"op": "set", "key": "c", "value": "3"},
                    {"op": "del", "keys": "c"},
                    {"op": "del", "keys": ["b", "c"],
                     "key": "b"},
                    {"op": "del", "keys": ["b", "c", "gone"]},
                    {"op": "set", "key": "d", "value": "4"},
                    {"op": "del", "key": "d"},
                ])
                self.assertEqual(replies[0].get("status"),
                                 "ok", replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("del"), 2,
                                 replies)
                self.assertEqual(replies[4].get("status"),
                                 "ok", replies)
                self.assertEqual(replies[5].get("del"), 1,
                                 replies)
                self.assertEqual(
                    session.dbsize().get("dbsize"), 1)
            # The module form follows the follower's
            # redirect, and too many keys are refused
            # client-side.
            write(addr, "set", key="e", value="5")
            self.assertEqual(
                client_delete(cluster.addrs[follower],
                              "e", "gone").get("del"), 1)
            self.assertEqual(
                client_delete(
                    addr, *(["x"] * 1001)).get("status"),
                "error")
            write(addr, "set", key="f", value="6")
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "del",
                 "f", "keep", "gone"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
