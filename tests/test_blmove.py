"""Tests for raftkv BLMOVE (v0.152.0), the blocking form of LMOVE.

``blmove timeout source destination [LEFT|RIGHT] [LEFT|RIGHT]``
moves one element from the source list to the destination
list like an lmove, but when the source is missing/empty the
leader waits up to ``timeout`` seconds (0 = the server's 25s
cap) for an element to land on it. The reply carries
``blmove`` — the element moved or None on expiry — plus
``timed_out``. A non-list source fails at once with
``blmove_failed`` / wrongtype instead of waiting; the
destination is only examined once there is an element to
move, exactly as in lmove. The wait is a leader-side
instruction only: the move entry that finally logs is
decided at apply time like an lmove, so a retry with the
same session id returns the first attempt's element without
waiting again. It is not a pipeline op, like blmpop.
"""

import subprocess
import sys
import threading
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import blmove as client_blmove
from raftkv.store import KVStore


def blmove(addr, source="src", destination="dst", timeout=1,
           wherefrom="LEFT", whereto="LEFT",
           client_id=None, request_id=None):
    msg = {"type": "client", "op": "blmove", "key": source,
           "destination": destination, "timeout": timeout,
           "wherefrom": wherefrom, "whereto": whereto}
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


class TestBlmoveStore(unittest.TestCase):
    def test_ready_and_apply(self):
        store = KVStore()
        self.assertFalse(store.blmove_ready("src"))
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # A non-list source: submit now, never wait.
        self.assertTrue(store.blmove_ready("s"))
        store.apply({"op": "rpush", "key": "src",
                     "elements": ["a", "b", "c"]})
        store.apply({"op": "rpush", "key": "dst",
                     "elements": ["x"]})
        self.assertTrue(store.blmove_ready("src"))
        # RIGHT to RIGHT, directions case-insensitive.
        resp = store.apply({"op": "blmove", "key": "src",
                            "destination": "dst",
                            "wherefrom": "right",
                            "whereto": "right"})
        self.assertEqual(resp.get("blmove"), "c", resp)
        self.assertFalse(resp.get("deleted"), resp)
        self.assertEqual(store.lrange("src", 0, -1), ["a", "b"])
        self.assertEqual(store.lrange("dst", 0, -1), ["x", "c"])
        # Defaults LEFT / LEFT.
        resp = store.apply({"op": "blmove", "key": "src",
                            "destination": "dst"})
        self.assertEqual(resp.get("blmove"), "a", resp)
        self.assertEqual(store.lrange("dst", 0, -1),
                         ["a", "x", "c"])
        # Missing source (the wait-expired apply): None, and
        # the destination is not created or even examined.
        resp = store.apply({"op": "blmove", "key": "nope",
                            "destination": "fresh"})
        self.assertIsNone(resp.get("blmove"), resp)
        self.assertIsNone(store.get("fresh"))
        resp = store.apply({"op": "blmove", "key": "nope",
                            "destination": "s"})
        self.assertIsNone(resp.get("blmove"), resp)
        # Wrongtype on either side writes nothing.
        resp = store.apply({"op": "blmove", "key": "s",
                            "destination": "dst"})
        self.assertEqual(resp.get("status"), "blmove_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        resp = store.apply({"op": "blmove", "key": "src",
                            "destination": "s"})
        self.assertEqual(resp.get("status"), "blmove_failed",
                         resp)
        self.assertEqual(store.lrange("src", 0, -1), ["b"])
        # Same-key rotation keeps the key and its deadline;
        # taking the last element deletes the source.
        store.apply({"op": "expire", "key": "src",
                     "ttl_entries": 50}, index=10)
        resp = store.apply({"op": "blmove", "key": "src",
                            "destination": "src",
                            "wherefrom": "LEFT",
                            "whereto": "RIGHT"}, index=11)
        self.assertEqual(resp.get("blmove"), "b", resp)
        self.assertFalse(resp.get("changed"), resp)
        self.assertEqual(store.expiries(), {"src": 60})
        resp = store.apply({"op": "blmove", "key": "src",
                            "destination": "dst"}, index=12)
        self.assertEqual(resp.get("blmove"), "b", resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertIsNone(store.get("src"))
        self.assertEqual(store.expiries(), {})
        # An empty-string element is a real move, not a nil.
        store.apply({"op": "rpush", "key": "e",
                     "elements": [""]})
        resp = store.apply({"op": "blmove", "key": "e",
                            "destination": "dst"})
        self.assertEqual(resp.get("blmove"), "", resp)
        for bad in (1, None, ["src"]):
            with self.assertRaises(ValueError):
                store.blmove_ready(bad)
        for bad in ({"destination": 1}, {"destination": None},
                    {"destination": "dst", "wherefrom": "UP"},
                    {"destination": "dst", "whereto": 1}):
            with self.assertRaises(ValueError, msg=str(bad)):
                store.apply({"op": "blmove", "key": "dst",
                             **bad})


class TestBlmoveCluster(unittest.TestCase):
    def test_waits_for_element_then_moves(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("src", events.append)
            leader.watch.watch("dst", events.append)
            slot = {}
            t = threading.Thread(
                target=lambda: slot.update(resp=blmove(
                    addr, timeout=5, wherefrom="RIGHT",
                    whereto="LEFT")),
                daemon=True)
            start = time.monotonic()
            t.start()
            time.sleep(0.5)
            self.assertTrue(t.is_alive(), "blmove did not block")
            self.assertEqual(
                rpush(addr, "src", ["a", "b"]).get("rpush"), 2)
            t.join(timeout=6)
            self.assertFalse(t.is_alive())
            resp = slot["resp"]
            self.assertEqual(resp.get("blmove"), "b", resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertGreaterEqual(time.monotonic() - start, 0.5)
            self.assertEqual(lrange(addr, "src"), ["a"])
            self.assertEqual(lrange(addr, "dst"), ["b"])
            # Watch fires destination first, then the source,
            # like an lmove (the push that woke it fired src
            # first, before the move's pair).
            deadline = time.monotonic() + 5.0
            while len(events) < 3 and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertEqual(
                [(e["key"], e["op"]) for e in events[-2:]],
                [("dst", "set"), ("src", "set")], events)
        finally:
            cluster.stop_all()

    def test_timeout_answers_nil(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            start = time.monotonic()
            resp = blmove(addr, timeout=0.6)
            elapsed = time.monotonic() - start
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("blmove"), resp)
            self.assertIs(resp.get("timed_out"), True, resp)
            self.assertGreaterEqual(elapsed, 0.6)
            self.assertLess(elapsed, 4)
            # The destination was never created.
            self.assertEqual(
                client_request(addr, {"type": "client",
                                      "op": "type",
                                      "key": "dst"})
                .get("key_type"), "none")
        finally:
            cluster.stop_all()

    def test_immediate_move_and_wrongtype_do_not_wait(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            rpush(addr, "src", ["1", "2"])
            start = time.monotonic()
            resp = blmove(addr, timeout=5)
            self.assertEqual(resp.get("blmove"), "1", resp)
            self.assertIs(resp.get("timed_out"), False, resp)
            self.assertLess(time.monotonic() - start, 2)
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "s", "value": "plain"})
            start = time.monotonic()
            resp = blmove(addr, source="s", timeout=5)
            self.assertEqual(resp.get("status"), "blmove_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            self.assertLess(time.monotonic() - start, 2)
            # Element waiting, destination a string: fails at
            # once, element stays put.
            start = time.monotonic()
            resp = blmove(addr, destination="s", timeout=5)
            self.assertEqual(resp.get("status"), "blmove_failed",
                             resp)
            self.assertLess(time.monotonic() - start, 2)
            self.assertEqual(lrange(addr, "src"), ["2"])
        finally:
            cluster.stop_all()

    def test_bad_args_and_retry_skips_wait(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            log_before = len(leader.log)
            for resp in (blmove(addr, timeout=-1),
                         blmove(addr, timeout="x"),
                         blmove(addr, timeout=True),
                         blmove(addr, destination=1),
                         blmove(addr, wherefrom="MIDDLE"),
                         blmove(addr, whereto=1),
                         client_request(
                             addr, {"type": "client",
                                    "op": "blmove", "key": 1,
                                    "destination": "dst",
                                    "timeout": 1}),
                         client_request(
                             addr, {"type": "client",
                                    "op": "blmove",
                                    "key": "src",
                                    "timeout": 1})):
                self.assertEqual(resp.get("status"), "error", resp)
            self.assertEqual(len(leader.log), log_before)
            rpush(addr, "src", ["1"])
            first = blmove(addr, timeout=5, client_id="s1",
                           request_id="1")
            self.assertEqual(first.get("blmove"), "1", first)
            # src is now empty: a retry must return the first
            # result at once, not wait out the timeout.
            start = time.monotonic()
            retry = blmove(addr, timeout=5, client_id="s1",
                           request_id="1")
            self.assertEqual(retry.get("blmove"), "1", retry)
            self.assertEqual(retry.get("index"),
                             first.get("index"))
            self.assertLess(time.monotonic() - start, 2)
            self.assertEqual(lrange(addr, "dst"), ["1"])
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.rpush("src", ["1", "2", "3"])
                resp = session.blmove("src", "dst", timeout=5,
                                      wherefrom="right",
                                      whereto="right")
                self.assertEqual(resp.get("blmove"), "3", resp)
                self.assertEqual(
                    session.blmove("src", "dst", timeout=-1)
                    .get("status"), "error")
                self.assertEqual(
                    session.blmove("src", "dst", wherefrom="up")
                    .get("status"), "error")
                self.assertEqual(
                    session.blmove("src", 1).get("status"),
                    "error")
                replies = session.pipeline([
                    {"op": "blmove", "key": "src",
                     "destination": "dst", "timeout": 1}])
                self.assertEqual(replies[0].get("status"), "error",
                                 replies[0])
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_blmove(cluster.addrs[follower.id],
                                 "src", "dst", timeout=5)
            self.assertEqual(resp.get("blmove"), "1", resp)
            self.assertEqual(
                client_blmove(addr, "src", "dst", timeout=-1)
                .get("status"), "error")
            rpush(addr, "src", ["9"])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "blmove", "5", "src", "dst",
                 "RIGHT", "RIGHT"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "9")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client", "--node",
                 f"{host}:{port}", "blmove", "0.3", "gone",
                 "dst"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
