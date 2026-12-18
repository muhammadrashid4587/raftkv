"""Tests for raftkv BLPOP / BRPOP (v0.153.0), the blocking
single-element list pops.

``blpop timeout key [key ...]`` / ``brpop timeout key
[key ...]`` pop one element — the head for blpop, the tail
for brpop — from the first non-empty list among the keys,
but when every key is missing/empty the leader waits up to
``timeout`` seconds (0 = the server's 25s cap) for an
element to land on any candidate. The reply carries
``blpop`` / ``brpop`` — [key, element] or None on expiry —
plus ``timed_out``. A non-list at the first existing key
fails at once with ``blpop_failed`` / ``brpop_failed``
wrongtype instead of waiting. The wait is a leader-side
instruction only: the pop entry that finally logs is
decided at apply time like an lmpop, so a retry with the
same session id returns the first attempt's result without
waiting again. Neither is a pipeline op, like blmpop.
"""

import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import blpop as client_blpop
from raftkv.client import brpop as client_brpop
from raftkv.store import KVStore


def bpop(addr, op="blpop", keys=("a", "b"), timeout=1,
         client_id=None, request_id=None):
    msg = {"type": "client", "op": op, "keys": list(keys),
           "timeout": timeout}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def rpush(addr, key, elements):
    return client_request(addr, {"type": "client", "op": "rpush",
                                 "key": key,
                                 "elements": elements})


def lrange(addr, key):
    return client_request(
        addr, {"type": "client", "op": "lrange", "key": key,
               "start": 0, "stop": -1}).get("elements")


class TestBlpopStore(unittest.TestCase):
    def test_ready_and_apply(self):
        store = KVStore()
        self.assertFalse(store.blpop_ready(["a", "b"]))
        self.assertFalse(store.brpop_ready(["a", "b"]))
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # A non-list first existing key: submit now, never
        # wait — even with a real list behind it.
        store.apply({"op": "rpush", "key": "b",
                     "elements": ["x", "y", "z"]})
        self.assertTrue(store.blpop_ready(["s", "b"]))
        self.assertTrue(store.brpop_ready(["gone", "s"]))
        self.assertTrue(store.blpop_ready(["gone", "b"]))
        # Wrongtype at the first existing key writes nothing.
        resp = store.apply({"op": "blpop", "keys": ["s", "b"]})
        self.assertEqual(resp.get("status"), "blpop_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.lrange("b", 0, -1),
                         ["x", "y", "z"])
        resp = store.apply({"op": "brpop", "keys": ["s", "b"]})
        self.assertEqual(resp.get("status"), "brpop_failed",
                         resp)
        # Head for blpop, tail for brpop, first non-empty
        # key in order, missing keys skipped.
        resp = store.apply({"op": "blpop",
                            "keys": ["gone", "b"]})
        self.assertEqual(resp.get("blpop"), ["b", "x"], resp)
        resp = store.apply({"op": "brpop",
                            "keys": ["gone", "b"]})
        self.assertEqual(resp.get("brpop"), ["b", "z"], resp)
        self.assertEqual(store.lrange("b", 0, -1), ["y"])
        # A non-list after the key popped from is unexamined.
        resp = store.apply({"op": "blpop", "keys": ["b", "s"]})
        self.assertEqual(resp.get("blpop"), ["b", "y"], resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertIsNone(store.get("b"))
        # Every key missing (the wait-expired apply): None.
        for op in ("blpop", "brpop"):
            resp = store.apply({"op": op, "keys": ["nope"]})
            self.assertIsNone(resp.get(op), resp)
        # Deadline kept while elements remain, taken with
        # the last element; an empty-string element is a
        # real pop, not a nil.
        store.apply({"op": "rpush", "key": "e",
                     "elements": ["", "tail"]})
        store.apply({"op": "expire", "key": "e",
                     "ttl_entries": 50}, index=10)
        resp = store.apply({"op": "blpop", "keys": ["e"]},
                           index=11)
        self.assertEqual(resp.get("blpop"), ["e", ""], resp)
        self.assertEqual(store.expiries(), {"e": 60})
        resp = store.apply({"op": "brpop", "keys": ["e"]},
                           index=12)
        self.assertEqual(resp.get("brpop"), ["e", "tail"],
                         resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertEqual(store.expiries(), {})
        for bad in ("a", [], [1], ["a"] * 1001, None):
            with self.assertRaises(ValueError):
                store.blpop_ready(bad)
            with self.assertRaises(ValueError):
                store.brpop_ready(bad)
            with self.assertRaises(ValueError):
                store.apply({"op": "blpop", "keys": bad})
            with self.assertRaises(ValueError):
                store.apply({"op": "brpop", "keys": bad})


class TestBlpopCluster(unittest.TestCase):
    def test_waits_for_element_then_pops(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("b", events.append)
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=bpop(
                    addr, op="brpop", timeout=5)),
                daemon=True)
            start = time.monotonic()
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(), "brpop did not block")
            self.assertEqual(
                rpush(addr, "b", ["1", "2"]).get("rpush"), 2)
            t.join(timeout=6)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            self.assertEqual(resp.get("brpop"), ["b", "2"],
                             resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertGreaterEqual(time.monotonic() - start, 0.5)
            self.assertEqual(lrange(addr, "b"), ["1"])
            # Watch fired for the pop (after the push's set).
            deadline = time.monotonic() + 5.0
            while len(events) < 2 and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertEqual(
                [(e["key"], e["op"]) for e in events[-1:]],
                [("b", "set")], events)
        finally:
            cluster.stop_all()

    def test_timeout_answers_nil(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for op in ("blpop", "brpop"):
                start = time.monotonic()
                resp = bpop(addr, op=op, timeout=0.6)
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
            rpush(addr, "a", ["1", "2", "3"])
            start = time.monotonic()
            resp = bpop(addr, timeout=5)
            self.assertEqual(resp.get("blpop"), ["a", "1"],
                             resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            resp = bpop(addr, op="brpop", timeout=5)
            self.assertEqual(resp.get("brpop"), ["a", "3"],
                             resp)
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "s", "value": "plain"})
            for op in ("blpop", "brpop"):
                start = time.monotonic()
                resp = bpop(addr, op=op, keys=("s", "a"),
                            timeout=5)
                self.assertEqual(resp.get("status"),
                                 f"{op}_failed", resp)
                self.assertEqual(resp.get("reason"),
                                 "wrongtype", resp)
                self.assertLess(time.monotonic() - start, 2)
            self.assertEqual(lrange(addr, "a"), ["2"])
        finally:
            cluster.stop_all()

    def test_bad_args_and_retry_skips_wait(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            log_before = len(leader.log)
            for resp in (bpop(addr, timeout=-1),
                         bpop(addr, timeout="x"),
                         bpop(addr, timeout=True),
                         bpop(addr, keys=()),
                         bpop(addr, keys=(1,)),
                         bpop(addr, op="brpop", timeout=-1),
                         client_request(
                             addr, {"type": "client",
                                    "op": "blpop",
                                    "timeout": 1}),
                         client_request(
                             addr, {"type": "client",
                                    "op": "brpop",
                                    "keys": "a",
                                    "timeout": 1})):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            self.assertEqual(len(leader.log), log_before)
            rpush(addr, "a", ["1"])
            first = bpop(addr, timeout=5, client_id="s1",
                         request_id="1")
            self.assertEqual(first.get("blpop"), ["a", "1"],
                             first)
            # a is now empty: a retry must return the first
            # result at once, not wait out the timeout.
            start = time.monotonic()
            retry = bpop(addr, timeout=5, client_id="s1",
                         request_id="1")
            self.assertEqual(retry.get("blpop"), ["a", "1"],
                             retry)
            self.assertEqual(retry.get("index"),
                             first.get("index"))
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
                session.rpush("a", ["1", "2", "3"])
                resp = session.blpop(["gone", "a"], timeout=5)
                self.assertEqual(resp.get("blpop"), ["a", "1"],
                                 resp)
                resp = session.brpop(["a"], timeout=5)
                self.assertEqual(resp.get("brpop"), ["a", "3"],
                                 resp)
                self.assertEqual(
                    session.blpop(["a"], timeout=-1)
                    .get("status"), "error")
                self.assertEqual(
                    session.brpop("a").get("status"), "error")
                self.assertEqual(
                    session.blpop([]).get("status"), "error")
                replies = session.pipeline([
                    {"op": "blpop", "keys": ["a"],
                     "timeout": 1},
                    {"op": "brpop", "keys": ["a"],
                     "timeout": 1}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error", "error"], replies)
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_blpop(cluster.addrs[follower.id],
                                ["a"], timeout=5)
            self.assertEqual(resp.get("blpop"), ["a", "2"],
                             resp)
            self.assertEqual(
                client_brpop(addr, ["a"], timeout=-1)
                .get("status"), "error")
            rpush(addr, "a", ["8", "9"])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "brpop", "5", "gone", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), '["a", "9"]')
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "blpop", "0.3", "gone"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
