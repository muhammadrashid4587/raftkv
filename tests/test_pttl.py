"""PTTL (v0.143.0).

``pttl key`` reports how many more wall-clock milliseconds a
key has left before it expires — Redis PTTL: -2 the key does
not exist, -1 it exists with no wall-clock deadline,
otherwise the milliseconds left. This store has two kinds of
deadline and a key holds at most one, so the reply also
carries ``wall_deadline`` (the exact deadline, or None) and
``deadline`` (the log-entry deadline index, or None): a key
expiring by log position has no wall-clock duration to
report — inventing one would promise a moment the log may
reach much sooner or later — so it answers -1 for the wall
side and still names the index at which it is purged, the
same dual reporting the TTL query does. The query rides the
ReadIndex/lease path like ``ttl``, notes no access, is never
a pipeline op, and never appends a log entry. These spin up
real nodes (real TCP, real threads, real disk) on localhost,
like the rest of the suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import pttl as client_pttl
from raftkv.store import KVStore


def _req(addr, op, key, **extra):
    msg = {"type": "client", "op": op, "key": key}
    msg.update(extra)
    return client_request(addr, msg)


class TestPttlStore(unittest.TestCase):
    def test_store_pttl_convention(self):
        """-2 missing, -1 plain, the milliseconds left for a
        wall key (rounded to the nearest millisecond, clamped
        at zero once the deadline is reached), with the exact
        wall deadline and no log deadline beside it."""
        store = KVStore()
        self.assertEqual(store.pttl("nope", 999.0), (-2, None, None))
        store.apply({"op": "set", "key": "plain", "value": "v"},
                    index=10)
        self.assertEqual(store.pttl("plain", 999.0), (-1, None, None))
        store.apply({"op": "setex", "key": "wall", "value": "v",
                     "wall_deadline": 1000.123}, index=10)
        self.assertEqual(store.pttl("wall", 999.0),
                         (1123, 1000.123, None))
        self.assertEqual(store.pttl("wall", 1000.0),
                         (123, 1000.123, None))
        # At (or past) the deadline the answer clamps at zero
        # rather than going negative: the purge normally
        # retires the key first, so this is the floor.
        self.assertEqual(store.pttl("wall", 1000.123),
                         (0, 1000.123, None))
        self.assertEqual(store.pttl("wall", 1001.0),
                         (0, 1000.123, None))

    def test_store_log_deadline_answers_minus_one_with_index(self):
        """A log-entry key has no wall-clock duration: -1 for
        the wall side, with its purge index named — never the
        entries left dressed up as milliseconds."""
        store = KVStore()
        store.apply({"op": "set", "key": "log", "value": "v",
                     "ttl_entries": 50}, index=10)
        self.assertEqual(store.pttl("log", 999.0), (-1, None, 60))

    def test_store_deadline_kind_transitions(self):
        """Switching a key's deadline kind switches the answer:
        expire (log) after a wall deadline answers -1 with the
        index, expireat after a log deadline answers the
        milliseconds left with no index, and a plain set
        clears both."""
        store = KVStore()
        store.apply({"op": "setex", "key": "k", "value": "v",
                     "wall_deadline": 1000.0}, index=10)
        self.assertEqual(store.pttl("k", 999.0), (1000, 1000.0, None))
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=11)
        self.assertEqual(store.pttl("k", 999.0), (-1, None, 16))
        store.apply({"op": "expireat", "key": "k",
                     "wall_deadline": 1000.5}, index=12)
        self.assertEqual(store.pttl("k", 999.0), (1500, 1000.5, None))
        store.apply({"op": "set", "key": "k", "value": "v2"},
                    index=13)
        self.assertEqual(store.pttl("k", 999.0), (-1, None, None))

    def test_store_expired_and_deleted_answer_minus_two(self):
        """Once the wall purge or a delete takes the key, the
        query answers -2 like any missing key; and a
        hand-built log command naming the op is unknown, since
        the read form never logs."""
        store = KVStore()
        store.apply({"op": "setex", "key": "k", "value": "v",
                     "wall_deadline": 1000.0}, index=10)
        self.assertEqual(store.expire_wall_up_to(1000.0), ["k"])
        self.assertEqual(store.pttl("k", 999.0), (-2, None, None))
        store.apply({"op": "set", "key": "d", "value": "v"},
                    index=11)
        store.apply({"op": "del", "key": "d"}, index=12)
        self.assertEqual(store.pttl("d", 999.0), (-2, None, None))
        with self.assertRaises(ValueError):
            store.apply({"op": "pttl", "key": "k"}, index=13)


class TestPttlCluster(unittest.TestCase):
    def test_pttl_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("wall", events.append)
            ts_ms = (int(time.time()) + 3600) * 1000 + 123
            self.assertEqual(
                _req(addr, "set", "wall", value="v")
                .get("status"), "ok")
            self.assertEqual(
                _req(addr, "pexpireat", "wall",
                     timestamp_ms=ts_ms).get("pexpireat"), 1)
            log_resp = _req(addr, "set", "log", value="v",
                            ttl_entries=100000)
            self.assertEqual(log_resp.get("status"), "ok",
                             log_resp)
            log_deadline = log_resp["index"] + 100000
            self.assertEqual(
                _req(addr, "set", "plain", value="v")
                .get("status"), "ok")
            events.clear()
            # The query itself logs nothing and fires no watch
            # event, and the milliseconds left agree with the
            # exact deadline it names.
            before = len(leader.log)
            resp = _req(addr, "pttl", "wall")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("wall_deadline"),
                             ts_ms / 1000, resp)
            self.assertIsNone(resp.get("deadline"), resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            remaining_ms = ts_ms - int(time.time() * 1000)
            self.assertLessEqual(
                abs(resp.get("pttl") - remaining_ms), 5000, resp)
            self.assertGreater(resp.get("pttl"), 3590 * 1000, resp)
            # Log-entry key: -1, with its purge index named.
            resp = _req(addr, "pttl", "log")
            self.assertEqual(resp.get("pttl"), -1, resp)
            self.assertIsNone(resp.get("wall_deadline"), resp)
            self.assertEqual(resp.get("deadline"), log_deadline,
                             resp)
            # Plain and missing keys.
            resp = _req(addr, "pttl", "plain")
            self.assertEqual(resp.get("pttl"), -1, resp)
            self.assertIsNone(resp.get("wall_deadline"), resp)
            self.assertIsNone(resp.get("deadline"), resp)
            resp = _req(addr, "pttl", "nope")
            self.assertEqual(resp.get("pttl"), -2, resp)
            self.assertIsNone(resp.get("wall_deadline"), resp)
            self.assertIsNone(resp.get("deadline"), resp)
            self.assertEqual(len(leader.log), before)
            self.assertEqual(
                [e for e in events
                 if e.get("index") is not None], [], events)
            # The query notes no access, like ttl: a fresh
            # key's FREQ stays at its write value.
            _req(addr, "set", "fresh", value="v")
            _req(addr, "pttl", "fresh")
            resp = _req(addr, "object", "fresh", sub="FREQ")
            self.assertEqual(resp.get("freq"), 5, resp)
            # Session form: read-your-writes for both kinds,
            # and never a pipeline op (the op after the refused
            # one still runs).
            with Session(addr) as session:
                session.set("swall", "v")
                session.pexpireat("swall", ts_ms)
                resp = session.pttl("swall")
                self.assertGreater(resp.get("pttl"),
                                   3590 * 1000, resp)
                self.assertEqual(resp.get("wall_deadline"),
                                 ts_ms / 1000, resp)
                session.set("slog", "v", ttl_entries=100000)
                resp = session.pttl("slog")
                self.assertEqual(resp.get("pttl"), -1, resp)
                self.assertIsInstance(resp.get("deadline"), int,
                                      resp)
                replies = session.pipeline([
                    {"op": "pttl", "key": "wall"},
                    {"op": "set", "key": "x", "value": "1"},
                ])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies)
                self.assertEqual(replies[1].get("status"),
                                 "ok", replies)
            # Module-level form.
            resp = client_pttl(addr, "wall")
            self.assertGreater(resp.get("pttl"), 3590 * 1000, resp)
            self.assertEqual(client_pttl(addr, "nope")
                             .get("pttl"), -2)
            # A follower redirects (client_request follows),
            # and a stale read is served from its lease.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = _req(cluster.addrs[follower.id], "pttl", "wall")
            self.assertGreater(resp.get("pttl"), 3590 * 1000, resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = _req(cluster.addrs[follower.id], "pttl",
                            "wall", stale_ok=True)
                if (resp.get("lease") == "follower"
                        and (resp.get("pttl") or 0)
                        > 3590 * 1000):
                    break
                time.sleep(0.05)
            self.assertGreater(resp.get("pttl"), 3590 * 1000, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
            # CLI prints the bare answer.
            host, port = addr
            for args, expected in (
                    (["pttl", "log"], "-1"),
                    (["pttl", "plain"], "-1"),
                    (["pttl", "nope"], "-2")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + args,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0,
                                 (args, out.stdout, out.stderr))
                self.assertEqual(out.stdout.strip(), expected,
                                 args)
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "pttl", "wall"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertGreater(int(out.stdout.strip()),
                               3590 * 1000, out.stdout)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
