"""Tests for raftkv BZMPOP (v0.113.0), the blocking form of ZMPOP.

``bzmpop timeout key [key ...] [--where MIN|MAX] [--count n]``
pops from the first non-empty sorted set among the keys like a
zmpop, but when every key is missing/empty the leader waits up
to ``timeout`` seconds (0 = the server's 25s cap) for a member
to land on any candidate key. The reply carries ``bzmpop`` —
[key, [[member, score], ...]] or None on expiry — plus
``timed_out``. A plain string at the first existing key fails
at once with ``bzmpop_failed`` / wrongtype instead of waiting.
The wait is a leader-side instruction only: the pop entry that
finally logs is decided at apply time like a zmpop, so a retry
with the same session id returns the first attempt's result
without waiting again. It is not a pipeline op.
"""

import json
import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import bzmpop as client_bzmpop
from raftkv.store import KVStore


def bzmpop(addr, keys=None, timeout=1, where="MIN", count=1,
           client_id=None, request_id=None):
    msg = {"type": "client", "op": "bzmpop",
           "keys": keys if keys is not None else ["a", "b"],
           "timeout": timeout, "where": where, "count": count}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zadd(addr, key, pairs):
    return client_request(addr, {"type": "client", "op": "zadd",
                                 "key": key, "pairs": pairs})


class TestBzmpopStore(unittest.TestCase):
    def test_ready_and_apply(self):
        store = KVStore()
        self.assertFalse(store.bzmpop_ready(["a", "b"]))
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # First existing key is a string: submit now, never wait,
        # even though a later key could still fill.
        self.assertTrue(store.bzmpop_ready(["nope", "s", "b"]))
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["dan", 0.5], ["eve", 1.0]]})
        self.assertTrue(store.bzmpop_ready(["nope", "b"]))
        resp = store.apply({"op": "bzmpop", "keys": ["nope", "b"],
                            "where": "MAX", "count": 1})
        self.assertEqual(resp.get("bzmpop"),
                         ["b", [["eve", 1.0]]], resp)
        resp = store.apply({"op": "bzmpop", "keys": ["s", "b"]})
        self.assertEqual(resp.get("status"), "bzmpop_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        resp = store.apply({"op": "bzmpop", "keys": ["x", "y"]})
        self.assertIsNone(resp.get("bzmpop"), resp)
        for bad in ([], ["a"] * 1001, [1], "a", None):
            with self.assertRaises(ValueError):
                store.bzmpop_ready(bad)


class TestBzmpopCluster(unittest.TestCase):
    def test_waits_for_member_then_pops(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=bzmpop(
                    addr, keys=["a", "b"], timeout=5,
                    where="MAX", count=2)),
                daemon=True)
            start = time.monotonic()
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(), "bzmpop did not block")
            self.assertEqual(
                zadd(addr, "b", [["dan", 0.5], ["eve", 1.0]])
                .get("zadd"), 2)
            t.join(timeout=6)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            self.assertEqual(resp.get("bzmpop"),
                             ["b", [["eve", 1.0], ["dan", 0.5]]],
                             resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertTrue(resp.get("deleted"), resp)
            self.assertGreaterEqual(time.monotonic() - start, 0.5)
        finally:
            cluster.stop_all()

    def test_timeout_answers_nil(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            start = time.monotonic()
            resp = bzmpop(addr, keys=["a", "b"], timeout=0.6)
            elapsed = time.monotonic() - start
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("bzmpop"), resp)
            self.assertIs(resp.get("timed_out"), True, resp)
            self.assertGreaterEqual(elapsed, 0.6)
            self.assertLess(elapsed, 4)
        finally:
            cluster.stop_all()

    def test_immediate_pop_and_wrongtype_do_not_wait(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            zadd(addr, "a", [["alice", 1.0]])
            start = time.monotonic()
            resp = bzmpop(addr, keys=["a"], timeout=5)
            self.assertEqual(resp.get("bzmpop"),
                             ["a", [["alice", 1.0]]], resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "s", "value": "plain"})
            zadd(addr, "b", [["dan", 0.5]])
            start = time.monotonic()
            resp = bzmpop(addr, keys=["nope", "s", "b"], timeout=5)
            self.assertEqual(resp.get("status"), "bzmpop_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertLess(time.monotonic() - start, 2)
        finally:
            cluster.stop_all()

    def test_bad_args_and_retry_skips_wait(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (bzmpop(addr, keys=[]),
                         bzmpop(addr, keys=["a"], timeout=-1),
                         bzmpop(addr, keys=["a"], timeout="x"),
                         bzmpop(addr, keys=["a"], timeout=True),
                         bzmpop(addr, keys=["a"], where="MIDDLE"),
                         bzmpop(addr, keys=["a"], count=0)):
                self.assertEqual(resp.get("status"), "error", resp)
            zadd(addr, "a", [["alice", 1.0]])
            first = bzmpop(addr, keys=["a"], timeout=5,
                           client_id="s1", request_id="1")
            self.assertEqual(first.get("bzmpop"),
                             ["a", [["alice", 1.0]]], first)
            # a is now empty: a retry must return the first
            # result at once, not wait out the timeout.
            start = time.monotonic()
            retry = bzmpop(addr, keys=["a"], timeout=5,
                           client_id="s1", request_id="1")
            self.assertEqual(retry.get("bzmpop"),
                             ["a", [["alice", 1.0]]], retry)
            self.assertEqual(retry.get("index"), first.get("index"))
            self.assertLess(time.monotonic() - start, 2)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.zadd("a", {"alice": 1.0, "bob": 2.0})
                resp = session.bzmpop(["nope", "a"], timeout=5,
                                      where="MAX")
                self.assertEqual(resp.get("bzmpop"),
                                 ["a", [["bob", 2.0]]], resp)
                self.assertEqual(
                    session.bzmpop([], timeout=1).get("status"),
                    "error")
                self.assertEqual(
                    session.bzmpop(["a"], timeout=-1).get("status"),
                    "error")
                replies = session.pipeline([
                    {"op": "bzmpop", "keys": ["a"], "timeout": 1}])
                self.assertEqual(replies[0].get("status"), "error",
                                 replies[0])
            resp = client_bzmpop(addr, ["a"], timeout=5)
            self.assertEqual(resp.get("bzmpop"),
                             ["a", [["alice", 1.0]]], resp)
            self.assertEqual(
                client_bzmpop(addr, ["a"], timeout=-1)
                .get("status"), "error")
            zadd(addr, "a", [["carol", 3.0]])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "bzmpop", "5", "nope", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout.strip()),
                             ["a", [["carol", 3.0]]])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "bzmpop", "0.3", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
