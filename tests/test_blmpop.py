"""Tests for raftkv BLMPOP (v0.150.0), the blocking form of LMPOP.

``blmpop timeout key [key ...] [--where LEFT|RIGHT] [--count n]``
pops from the first non-empty list among the keys like an
lmpop, but when every key is missing/empty the leader waits up
to ``timeout`` seconds (0 = the server's 25s cap) for an element
to land on any candidate key. The reply carries ``blmpop`` —
[key, [element, ...]] or None on expiry — plus ``timed_out``.
A non-list at the first existing key fails at once with
``blmpop_failed`` / wrongtype instead of waiting. The wait is a
leader-side instruction only: the pop entry that finally logs
is decided at apply time like an lmpop, so a retry with the
same session id returns the first attempt's result without
waiting again. It is not a pipeline op, like bzmpop.
"""

import json
import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import blmpop as client_blmpop
from raftkv.store import KVStore


def blmpop(addr, keys=None, timeout=1, where="LEFT", count=1,
           client_id=None, request_id=None):
    msg = {"type": "client", "op": "blmpop",
           "keys": keys if keys is not None else ["a", "b"],
           "timeout": timeout, "where": where, "count": count}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def rpush(addr, key, elements):
    return client_request(addr, {"type": "client", "op": "rpush",
                                 "key": key,
                                 "elements": elements})


class TestBlmpopStore(unittest.TestCase):
    def test_ready_and_apply(self):
        store = KVStore()
        self.assertFalse(store.blmpop_ready(["a", "b"]))
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # First existing key is a string: submit now, never wait,
        # even though a later key could still fill.
        self.assertTrue(store.blmpop_ready(["nope", "s", "b"]))
        store.apply({"op": "rpush", "key": "b",
                     "elements": ["x", "y", "z"]})
        self.assertTrue(store.blmpop_ready(["nope", "b"]))
        resp = store.apply({"op": "blmpop", "keys": ["nope", "b"],
                            "where": "RIGHT", "count": 2})
        self.assertEqual(resp.get("blmpop"),
                         ["b", ["z", "y"]], resp)
        self.assertNotIn("deleted", resp)
        resp = store.apply({"op": "blmpop", "keys": ["s", "b"]})
        self.assertEqual(resp.get("status"), "blmpop_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        resp = store.apply({"op": "blmpop", "keys": ["x", "y"]})
        self.assertIsNone(resp.get("blmpop"), resp)
        # Defaults LEFT/count 1; last element deletes the key.
        resp = store.apply({"op": "blmpop", "keys": ["b"]})
        self.assertEqual(resp.get("blmpop"), ["b", ["x"]], resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertIsNone(store.get("b"))
        for bad in ([], ["a"] * 1001, [1], "a", None):
            with self.assertRaises(ValueError):
                store.blmpop_ready(bad)
        for bad in ({"keys": []}, {"keys": ["a"], "where": "UP"},
                    {"keys": ["a"], "count": 0},
                    {"keys": ["a"], "count": True}):
            with self.assertRaises(ValueError, msg=str(bad)):
                store.apply({"op": "blmpop", **bad})


class TestBlmpopCluster(unittest.TestCase):
    def test_waits_for_element_then_pops(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=blmpop(
                    addr, keys=["a", "b"], timeout=5,
                    where="RIGHT", count=2)),
                daemon=True)
            start = time.monotonic()
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(), "blmpop did not block")
            self.assertEqual(
                rpush(addr, "b", ["x", "y"]).get("rpush"), 2)
            t.join(timeout=6)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            self.assertEqual(resp.get("blmpop"),
                             ["b", ["y", "x"]], resp)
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
            resp = blmpop(addr, keys=["a", "b"], timeout=0.6)
            elapsed = time.monotonic() - start
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("blmpop"), resp)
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
            rpush(addr, "a", ["1", "2"])
            start = time.monotonic()
            resp = blmpop(addr, keys=["a"], timeout=5)
            self.assertEqual(resp.get("blmpop"),
                             ["a", ["1"]], resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "s", "value": "plain"})
            rpush(addr, "b", ["x"])
            start = time.monotonic()
            resp = blmpop(addr, keys=["nope", "s", "b"], timeout=5)
            self.assertEqual(resp.get("status"), "blmpop_failed",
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
            log_before = len(leader.log)
            for resp in (blmpop(addr, keys=[]),
                         blmpop(addr, keys=["a"], timeout=-1),
                         blmpop(addr, keys=["a"], timeout="x"),
                         blmpop(addr, keys=["a"], timeout=True),
                         blmpop(addr, keys=["a"], where="MIDDLE"),
                         blmpop(addr, keys=["a"], count=0)):
                self.assertEqual(resp.get("status"), "error", resp)
            self.assertEqual(len(leader.log), log_before)
            rpush(addr, "a", ["1"])
            first = blmpop(addr, keys=["a"], timeout=5,
                           client_id="s1", request_id="1")
            self.assertEqual(first.get("blmpop"),
                             ["a", ["1"]], first)
            # a is now empty: a retry must return the first
            # result at once, not wait out the timeout.
            start = time.monotonic()
            retry = blmpop(addr, keys=["a"], timeout=5,
                           client_id="s1", request_id="1")
            self.assertEqual(retry.get("blmpop"),
                             ["a", ["1"]], retry)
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
                session.rpush("a", ["1", "2", "3"])
                resp = session.blmpop(["nope", "a"], timeout=5,
                                      where="right", count=2)
                self.assertEqual(resp.get("blmpop"),
                                 ["a", ["3", "2"]], resp)
                self.assertEqual(
                    session.blmpop([], timeout=1).get("status"),
                    "error")
                self.assertEqual(
                    session.blmpop(["a"], timeout=-1).get("status"),
                    "error")
                self.assertEqual(
                    session.blmpop(["a"], where="up")
                    .get("status"), "error")
                replies = session.pipeline([
                    {"op": "blmpop", "keys": ["a"], "timeout": 1}])
                self.assertEqual(replies[0].get("status"), "error",
                                 replies[0])
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_blmpop(cluster.addrs[follower.id],
                                 ["a"], timeout=5)
            self.assertEqual(resp.get("blmpop"),
                             ["a", ["1"]], resp)
            self.assertEqual(
                client_blmpop(addr, ["a"], timeout=-1)
                .get("status"), "error")
            rpush(addr, "a", ["9"])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "blmpop", "5", "nope", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout.strip()),
                             ["a", ["9"]])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "blmpop", "0.3", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
