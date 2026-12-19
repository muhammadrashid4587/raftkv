"""Tests for raftkv FLUSHDB (v0.165.0).

``flushdb`` removes every key in the store as one
replicated log entry — Redis FLUSHDB, with the reply
carrying how many keys the entry removed at its position
(Redis answers plain OK). Every replica empties at the
same log point, deadlines and access metadata go with
their keys, one ``del`` watch event fires per removed
key, and a dedup retry returns the first attempt's count
instead of flushing keys written since. It is a pipeline
op, like every other write.
"""

import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import flushdb as client_flushdb
from raftkv.store import KVStore


def flushdb(addr, **extra):
    msg = {"type": "client", "op": "flushdb"}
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


class TestFlushdbStore(unittest.TestCase):
    def test_clears_every_kind_deadline_and_access(self):
        store = KVStore()
        # Flushing an empty store succeeds and removes none.
        self.assertEqual(store.apply({"op": "flushdb"}),
                         {"type": "client_response",
                          "status": "ok", "flushdb": 0})
        store.apply({"op": "set", "key": "s", "value": "v",
                     "ttl_entries": 50}, index=1)
        store.apply({"op": "setex", "key": "w", "value": "v",
                     "wall_deadline": 9999999999.0})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        self.assertEqual(store.all_keys(),
                         ["h", "s", "w", "x", "z"])
        resp = store.apply({"op": "flushdb"}, index=6)
        self.assertEqual(resp.get("flushdb"), 5, resp)
        self.assertEqual(len(store), 0)
        self.assertEqual(store.dbsize(), 0)
        self.assertEqual(store.all_keys(), [])
        self.assertEqual(store.expiries(), {})
        self.assertEqual(store.wall_expiries(), {})
        # A recreated key inherits no deadline and no access
        # record from the flushed one.
        store.apply({"op": "set", "key": "s", "value": "new"},
                    index=7)
        self.assertEqual(store.ttl("s", 7), (-1, None))
        self.assertIsNotNone(store.object_idletime("s"))


class TestFlushdbCluster(unittest.TestCase):
    def test_flush_watch_bad_args_and_dedup(self):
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
            self.assertTrue(log.wait_for(2), log.events)
            # Bad arguments are client errors, append nothing,
            # and flush nothing.
            for extra in ({"key": "a"}, {"async": True},
                          {"db": 0}):
                resp = flushdb(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            resp = write(addr, "dbsize")
            self.assertEqual(resp.get("dbsize"), 2, resp)
            # Asked of a follower, the flush redirects to the
            # leader (client_request follows it) and empties
            # every replica at the entry's position.
            resp = flushdb(cluster.addrs[follower.id],
                           client_id="flush-test",
                           request_id="1")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("flushdb"), 2, resp)
            self.assertIsNotNone(resp.get("index"), resp)
            # One del watch event per removed key, sorted, all
            # at the flush entry's index.
            self.assertTrue(log.wait_for(4), log.events)
            flushed = log.events[2:]
            self.assertEqual(
                [(e["key"], e["value"], e["op"])
                 for e in flushed],
                [("a", None, "del"), ("b", None, "del")])
            self.assertEqual(
                {e["index"] for e in flushed}, {resp["index"]})
            resp = write(addr, "dbsize")
            self.assertEqual(resp.get("dbsize"), 0, resp)
            # A dedup retry returns the first attempt's count
            # and does not flush keys written since.
            write(addr, "set", key="c", value="3")
            resp = flushdb(addr, client_id="flush-test",
                           request_id="1")
            self.assertEqual(resp.get("flushdb"), 2, resp)
            resp = write(addr, "get", key="c")
            self.assertEqual(resp.get("value"), "3", resp)
            # Flushing the now one-key store, then the empty
            # store, counts down honestly.
            self.assertEqual(flushdb(addr).get("flushdb"), 1)
            self.assertEqual(flushdb(addr).get("flushdb"), 0)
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
                resp = session.flushdb()
                self.assertEqual(resp.get("flushdb"), 2, resp)
                # The session watermark moved past the flush:
                # its own reads see the empty store.
                self.assertEqual(
                    session.dbsize().get("dbsize"), 0)
                session.set("c", "3")
                # A pipelined flush runs in order with the
                # writes around it; a malformed one errors in
                # its position and flushes nothing.
                replies = session.pipeline([
                    {"op": "set", "key": "d", "value": "4"},
                    {"op": "flushdb", "key": "c"},
                    {"op": "flushdb"},
                    {"op": "set", "key": "e", "value": "5"},
                ])
                self.assertEqual(replies[0].get("status"),
                                 "ok", replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("flushdb"), 2,
                                 replies)
                self.assertEqual(replies[3].get("status"),
                                 "ok", replies)
                self.assertEqual(
                    session.dbsize().get("dbsize"), 1)
            # The module form follows the follower's redirect.
            self.assertEqual(
                client_flushdb(cluster.addrs[follower]).get(
                    "flushdb"), 1)
            write(addr, "set", key="f", value="6")
            write(addr, "set", key="g", value="7")
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "flushdb"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
