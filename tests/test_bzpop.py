"""Tests for raftkv BZPOPMIN / BZPOPMAX (v0.114.0).

``bzpopmin timeout key [key ...]`` / ``bzpopmax ...`` pop
exactly one member — the lowest- / highest-scored — from the
first non-empty sorted set among the keys, like Redis
BZPOPMIN / BZPOPMAX, but when every key is missing/empty the
leader waits up to ``timeout`` seconds (0 = the server's 25s
cap) for a member to land on any candidate key. The reply
carries ``bzpopmin`` / ``bzpopmax`` — [key, member, score] or
None on expiry — plus ``timed_out``. A plain string at the
first existing key fails at once with ``bzpopmin_failed`` /
``bzpopmax_failed`` and reason wrongtype instead of waiting.
The wait is a leader-side instruction only: the pop entry that
finally logs is decided at apply time, so a retry with the
same session id returns the first attempt's result without
waiting again. Neither is a pipeline op.
"""

import json
import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import bzpopmax as client_bzpopmax
from raftkv.client import bzpopmin as client_bzpopmin
from raftkv.store import KVStore


def bzpop(addr, op="bzpopmin", keys=None, timeout=1,
          client_id=None, request_id=None):
    msg = {"type": "client", "op": op,
           "keys": keys if keys is not None else ["a", "b"],
           "timeout": timeout}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zadd(addr, key, pairs):
    return client_request(addr, {"type": "client", "op": "zadd",
                                 "key": key, "pairs": pairs})


class TestBzpopStore(unittest.TestCase):
    def test_ready_and_apply(self):
        store = KVStore()
        self.assertFalse(store.bzpop_ready(["a", "b"]))
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # First existing key is a string: submit now, never wait.
        self.assertTrue(store.bzpop_ready(["nope", "s", "b"]))
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["dan", 0.5], ["eve", 1.0]]})
        self.assertTrue(store.bzpop_ready(["nope", "b"]))
        resp = store.apply({"op": "bzpopmin",
                            "keys": ["nope", "b"]})
        self.assertEqual(resp.get("bzpopmin"),
                         ["b", "dan", 0.5], resp)
        resp = store.apply({"op": "bzpopmax", "keys": ["b"]})
        self.assertEqual(resp.get("bzpopmax"),
                         ["b", "eve", 1.0], resp)
        self.assertTrue(resp.get("deleted"), resp)
        for op in ("bzpopmin", "bzpopmax"):
            resp = store.apply({"op": op, "keys": ["s", "b"]})
            self.assertEqual(resp.get("status"), f"{op}_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            resp = store.apply({"op": op, "keys": ["x", "y"]})
            self.assertIsNone(resp.get(op), resp)
        for bad in ([], ["a"] * 1001, [1], "a", None):
            with self.assertRaises(ValueError):
                store.bzpop_ready(bad)


class TestBzpopCluster(unittest.TestCase):
    def test_waits_for_member_then_pops(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=bzpop(
                    addr, op="bzpopmax", keys=["a", "b"],
                    timeout=5)),
                daemon=True)
            start = time.monotonic()
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(), "bzpopmax did not block")
            self.assertEqual(
                zadd(addr, "b", [["dan", 0.5], ["eve", 1.0]])
                .get("zadd"), 2)
            t.join(timeout=6)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            # Exactly one member pops, the highest.
            self.assertEqual(resp.get("bzpopmax"),
                             ["b", "eve", 1.0], resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertGreaterEqual(time.monotonic() - start, 0.5)
            # dan remains for a bzpopmin.
            resp = bzpop(addr, keys=["b"], timeout=5)
            self.assertEqual(resp.get("bzpopmin"),
                             ["b", "dan", 0.5], resp)
            self.assertTrue(resp.get("deleted"), resp)
        finally:
            cluster.stop_all()

    def test_timeout_answers_nil(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for op in ("bzpopmin", "bzpopmax"):
                start = time.monotonic()
                resp = bzpop(addr, op=op, keys=["a", "b"],
                             timeout=0.6)
                elapsed = time.monotonic() - start
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertIsNone(resp.get(op), resp)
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
            zadd(addr, "a", [["alice", 1.0], ["bob", 2.0]])
            start = time.monotonic()
            resp = bzpop(addr, keys=["nope", "a"], timeout=5)
            self.assertEqual(resp.get("bzpopmin"),
                             ["a", "alice", 1.0], resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "s", "value": "plain"})
            for op in ("bzpopmin", "bzpopmax"):
                start = time.monotonic()
                resp = bzpop(addr, op=op, keys=["nope", "s", "a"],
                             timeout=5)
                self.assertEqual(resp.get("status"),
                                 f"{op}_failed", resp)
                self.assertEqual(resp.get("reason"), "wrongtype",
                                 resp)
                self.assertLess(time.monotonic() - start, 2)
        finally:
            cluster.stop_all()

    def test_bad_args_and_retry_skips_wait(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for op in ("bzpopmin", "bzpopmax"):
                for resp in (bzpop(addr, op=op, keys=[]),
                             bzpop(addr, op=op, keys=["a"],
                                   timeout=-1),
                             bzpop(addr, op=op, keys=["a"],
                                   timeout="x"),
                             bzpop(addr, op=op, keys=["a"],
                                   timeout=True),
                             bzpop(addr, op=op, keys=[1])):
                    self.assertEqual(resp.get("status"), "error",
                                     resp)
            zadd(addr, "a", [["alice", 1.0]])
            first = bzpop(addr, keys=["a"], timeout=5,
                          client_id="s1", request_id="1")
            self.assertEqual(first.get("bzpopmin"),
                             ["a", "alice", 1.0], first)
            # a is now empty: a retry returns the first result
            # at once, not after waiting out the timeout.
            start = time.monotonic()
            retry = bzpop(addr, keys=["a"], timeout=5,
                          client_id="s1", request_id="1")
            self.assertEqual(retry.get("bzpopmin"),
                             ["a", "alice", 1.0], retry)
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
                session.zadd("a", {"alice": 1.0, "bob": 2.0,
                                   "carol": 3.0})
                resp = session.bzpopmax(["nope", "a"], timeout=5)
                self.assertEqual(resp.get("bzpopmax"),
                                 ["a", "carol", 3.0], resp)
                resp = session.bzpopmin(["a"], timeout=5)
                self.assertEqual(resp.get("bzpopmin"),
                                 ["a", "alice", 1.0], resp)
                self.assertEqual(
                    session.bzpopmin([], timeout=1).get("status"),
                    "error")
                self.assertEqual(
                    session.bzpopmax(["a"], timeout=-1)
                    .get("status"), "error")
                for op in ("bzpopmin", "bzpopmax"):
                    replies = session.pipeline([
                        {"op": op, "keys": ["a"], "timeout": 1}])
                    self.assertEqual(replies[0].get("status"),
                                     "error", replies[0])
            resp = client_bzpopmin(addr, ["a"], timeout=5)
            self.assertEqual(resp.get("bzpopmin"),
                             ["a", "bob", 2.0], resp)
            self.assertEqual(
                client_bzpopmax(addr, ["a"], timeout=-1)
                .get("status"), "error")
            zadd(addr, "a", [["dan", 4.0], ["eve", 5.0]])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "bzpopmax", "5", "nope", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout.strip()),
                             ["a", "eve", 5.0])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "bzpopmin", "5", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout.strip()),
                             ["a", "dan", 4.0])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "bzpopmin", "0.3", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
