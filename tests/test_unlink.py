"""Tests for raftkv UNLINK (v0.168.0).

``unlink`` removes the named keys as one replicated log
entry — Redis UNLINK, with the reply carrying how many
actually went (a missing key counts 0, a key named twice
counts once). Unlike Redis there is no asynchronous
reclamation: the values drop synchronously at apply time
on every replica, which is the observable semantics.
Deadlines and access metadata go with their keys, one
``del`` watch event fires per key actually removed, and a
dedup retry returns the first attempt's count instead of
unlinking keys recreated since. It is a pipeline op, like
every other write.
"""

import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import unlink as client_unlink
from raftkv.store import KVStore


def unlink(addr, keys, **extra):
    msg = {"type": "client", "op": "unlink", "keys": keys}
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


class TestUnlinkStore(unittest.TestCase):
    def test_removes_named_kinds_deadlines_and_access(self):
        store = KVStore()
        # Unlinking only missing keys succeeds, removes none.
        self.assertEqual(
            store.apply({"op": "unlink", "keys": ["nope"]}),
            {"type": "client_response", "status": "ok",
             "unlink": 0})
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
            {"op": "unlink", "keys": ["s", "h", "s", "gone"]},
            index=5)
        self.assertEqual(resp.get("unlink"), 2, resp)
        self.assertEqual(store.all_keys(), ["keep", "w"])
        self.assertEqual(store.expiries(), {})
        self.assertEqual(
            set(store.wall_expiries()), {"w"})
        # A recreated key inherits no deadline from the
        # unlinked one.
        store.apply({"op": "set", "key": "s", "value": "new"},
                    index=6)
        self.assertEqual(store.ttl("s", 6), (-1, None))
        self.assertIsNotNone(store.object_idletime("s"))

    def test_bad_key_lists_raise(self):
        store = KVStore()
        for keys in ([], "s", [1], ["a"] * 1001, None):
            with self.assertRaises(ValueError, msg=repr(keys)):
                store.unlink(keys)


class TestUnlinkCluster(unittest.TestCase):
    def test_unlink_watch_bad_args_and_dedup(self):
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
            # and remove nothing.
            for keys, extra in (([], {}), ("a", {}),
                                ([1], {}), (["a"] * 1001, {}),
                                (["a"], {"key": "a"}),
                                (["a"], {"async": True})):
                resp = unlink(addr, keys, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (keys, extra, resp))
            resp = write(addr, "dbsize")
            self.assertEqual(resp.get("dbsize"), 3, resp)
            # Asked of a follower, the unlink redirects to the
            # leader (client_request follows it) and removes
            # the named keys on every replica at the entry's
            # position; the duplicate and missing names do
            # not inflate the count.
            resp = unlink(cluster.addrs[follower.id],
                          ["b", "a", "b", "gone"],
                          client_id="unlink-test",
                          request_id="1")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("unlink"), 2, resp)
            self.assertIsNotNone(resp.get("index"), resp)
            # One del watch event per key actually removed,
            # in the order named, all at the unlink entry's
            # index.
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
            # and does not unlink keys recreated since.
            write(addr, "set", key="a", value="again")
            resp = unlink(addr, ["b", "a", "b", "gone"],
                          client_id="unlink-test",
                          request_id="1")
            self.assertEqual(resp.get("unlink"), 2, resp)
            resp = write(addr, "get", key="a")
            self.assertEqual(resp.get("value"), "again", resp)
            # Unlinking what remains, then only missing keys,
            # counts down honestly.
            self.assertEqual(
                unlink(addr, ["a", "keep"]).get("unlink"), 2)
            self.assertEqual(
                unlink(addr, ["a"]).get("unlink"), 0)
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
                resp = session.unlink(["a", "gone", "a"])
                self.assertEqual(resp.get("unlink"), 1, resp)
                # The session watermark moved past the unlink:
                # its own reads see the removal.
                self.assertEqual(
                    session.dbsize().get("dbsize"), 2)
                # A bad key list never goes on the wire.
                self.assertEqual(
                    session.unlink([]).get("status"), "error")
                # A pipelined unlink runs in order with the
                # writes around it; a malformed one errors in
                # its position and removes nothing.
                replies = session.pipeline([
                    {"op": "set", "key": "c", "value": "3"},
                    {"op": "unlink", "keys": "c"},
                    {"op": "unlink", "keys": ["b", "c"]},
                    {"op": "set", "key": "d", "value": "4"},
                ])
                self.assertEqual(replies[0].get("status"),
                                 "ok", replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("unlink"), 2,
                                 replies)
                self.assertEqual(replies[3].get("status"),
                                 "ok", replies)
                self.assertEqual(
                    session.dbsize().get("dbsize"), 2)
            # The module form follows the follower's redirect,
            # and a bad list is refused client-side.
            self.assertEqual(
                client_unlink(cluster.addrs[follower],
                              ["d", "gone"]).get("unlink"), 1)
            self.assertEqual(
                client_unlink(addr, []).get("status"), "error")
            write(addr, "set", key="e", value="5")
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "unlink",
                 "e", "keep", "gone"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
