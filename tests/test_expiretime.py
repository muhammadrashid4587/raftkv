"""EXPIRETIME / PEXPIRETIME (v0.142.0).

``expiretime key`` / ``pexpiretime key`` report when a key dies
as an absolute Unix time — seconds / milliseconds, Redis
EXPIRETIME / PEXPIRETIME: -2 the key does not exist, -1 it
exists with no wall-clock deadline, otherwise its wall
deadline. This store has two kinds of deadline and a key holds
at most one, so the reply also carries ``wall_deadline`` (the
exact deadline, or None) and ``deadline`` (the log-entry
deadline index, or None): a key expiring by log position has
no Unix time to report — inventing one would promise a moment
the log may reach much sooner or later — so it answers -1 for
the wall side and still names the index at which it is purged,
the same dual reporting the TTL query does. The query rides
the ReadIndex/lease path like ``ttl``, notes no access, is
never a pipeline op, and never appends a log entry. These spin
up real nodes (real TCP, real threads, real disk) on localhost,
like the rest of the suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import expiretime as client_expiretime
from raftkv.client import pexpiretime as client_pexpiretime
from raftkv.store import KVStore


def _req(addr, op, key, **extra):
    msg = {"type": "client", "op": op, "key": key}
    msg.update(extra)
    return client_request(addr, msg)


class TestExpiretimeStore(unittest.TestCase):
    def test_store_expiretime_convention(self):
        """-2 missing, -1 plain, the deadline in whole seconds
        for a wall key (fraction dropped) and in milliseconds
        for pexpiretime (rounded), with the exact wall
        deadline and no log deadline beside both."""
        store = KVStore()
        self.assertEqual(store.expiretime("nope"), (-2, None, None))
        self.assertEqual(store.pexpiretime("nope"), (-2, None, None))
        store.apply({"op": "set", "key": "plain", "value": "v"},
                    index=10)
        self.assertEqual(store.expiretime("plain"), (-1, None, None))
        self.assertEqual(store.pexpiretime("plain"), (-1, None, None))
        store.apply({"op": "setex", "key": "wall", "value": "v",
                     "wall_deadline": 1893456000.123}, index=10)
        self.assertEqual(store.expiretime("wall"),
                         (1893456000, 1893456000.123, None))
        self.assertEqual(store.pexpiretime("wall"),
                         (1893456000123, 1893456000.123, None))

    def test_store_log_deadline_answers_minus_one_with_index(self):
        """A log-entry key has no Unix time: -1 for the wall
        side, with its purge index named — never the index
        dressed up as a timestamp."""
        store = KVStore()
        store.apply({"op": "set", "key": "log", "value": "v",
                     "ttl_entries": 50}, index=10)
        self.assertEqual(store.expiretime("log"), (-1, None, 60))
        self.assertEqual(store.pexpiretime("log"), (-1, None, 60))

    def test_store_deadline_kind_transitions(self):
        """Switching a key's deadline kind switches the answer:
        expire (log) after a wall deadline answers -1 with the
        index, expireat after a log deadline answers the Unix
        time with no index, and a plain set clears both."""
        store = KVStore()
        store.apply({"op": "setex", "key": "k", "value": "v",
                     "wall_deadline": 1893456000.0}, index=10)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=11)
        self.assertEqual(store.expiretime("k"), (-1, None, 16))
        store.apply({"op": "expireat", "key": "k",
                     "wall_deadline": 1893456000.5}, index=12)
        self.assertEqual(store.expiretime("k"),
                         (1893456000, 1893456000.5, None))
        self.assertEqual(store.pexpiretime("k"),
                         (1893456000500, 1893456000.5, None))
        store.apply({"op": "set", "key": "k", "value": "v2"},
                    index=13)
        self.assertEqual(store.expiretime("k"), (-1, None, None))
        # getex agrees: a log option drops the wall deadline,
        # and PERSIST clears whichever kind is recorded.
        store.apply({"op": "setex", "key": "g", "value": "v",
                     "wall_deadline": 1893456000.0}, index=14)
        store.apply({"op": "getex", "key": "g", "ex": 5},
                    index=15)
        self.assertEqual(store.expiretime("g"), (-1, None, 20))
        store.apply({"op": "expireat", "key": "g",
                     "wall_deadline": 1893456000.0}, index=16)
        store.apply({"op": "getex", "key": "g", "persist": True},
                    index=17)
        self.assertEqual(store.expiretime("g"), (-1, None, None))

    def test_store_expired_and_deleted_answer_minus_two(self):
        """Once the wall purge or a delete takes the key, both
        queries answer -2 like any missing key; and a
        hand-built log command naming either op is unknown,
        since the read form never logs."""
        store = KVStore()
        store.apply({"op": "setex", "key": "k", "value": "v",
                     "wall_deadline": 1000.0}, index=10)
        self.assertEqual(store.expire_wall_up_to(1000.0), ["k"])
        self.assertEqual(store.expiretime("k"), (-2, None, None))
        store.apply({"op": "set", "key": "d", "value": "v"},
                    index=11)
        store.apply({"op": "del", "key": "d"}, index=12)
        self.assertEqual(store.pexpiretime("d"), (-2, None, None))
        for op in ("expiretime", "pexpiretime"):
            with self.assertRaises(ValueError):
                store.apply({"op": op, "key": "k"}, index=13)


class TestExpiretimeCluster(unittest.TestCase):
    def test_expiretime_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("wall", events.append)
            ts = int(time.time()) + 3600
            ts_ms = ts * 1000 + 123
            self.assertEqual(
                _req(addr, "set", "wall", value="v")
                .get("status"), "ok")
            self.assertEqual(
                _req(addr, "expireat", "wall", timestamp=ts)
                .get("expireat"), 1)
            self.assertEqual(
                _req(addr, "set", "wallms", value="v")
                .get("status"), "ok")
            self.assertEqual(
                _req(addr, "pexpireat", "wallms",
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
            # The queries themselves log nothing and fire no
            # watch event.
            before = len(leader.log)
            resp = _req(addr, "expiretime", "wall")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("expiretime"), ts, resp)
            self.assertEqual(resp.get("wall_deadline"),
                             float(ts), resp)
            self.assertIsNone(resp.get("deadline"), resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = _req(addr, "pexpiretime", "wallms")
            self.assertEqual(resp.get("pexpiretime"), ts_ms, resp)
            self.assertEqual(resp.get("wall_deadline"),
                             ts_ms / 1000, resp)
            self.assertIsNone(resp.get("deadline"), resp)
            # Seconds form of a millisecond deadline drops the
            # fraction; millisecond form of a seconds deadline
            # is exact.
            self.assertEqual(
                _req(addr, "expiretime", "wallms")
                .get("expiretime"), ts)
            self.assertEqual(
                _req(addr, "pexpiretime", "wall")
                .get("pexpiretime"), ts * 1000)
            # Log-entry key: -1, with its purge index named.
            for op in ("expiretime", "pexpiretime"):
                resp = _req(addr, op, "log")
                self.assertEqual(resp.get(op), -1, resp)
                self.assertIsNone(resp.get("wall_deadline"), resp)
                self.assertEqual(resp.get("deadline"),
                                 log_deadline, resp)
            # Plain and missing keys.
            for op in ("expiretime", "pexpiretime"):
                resp = _req(addr, op, "plain")
                self.assertEqual(resp.get(op), -1, resp)
                self.assertIsNone(resp.get("wall_deadline"), resp)
                self.assertIsNone(resp.get("deadline"), resp)
                resp = _req(addr, op, "nope")
                self.assertEqual(resp.get(op), -2, resp)
                self.assertIsNone(resp.get("wall_deadline"), resp)
                self.assertIsNone(resp.get("deadline"), resp)
            self.assertEqual(len(leader.log), before)
            self.assertEqual(
                [e for e in events
                 if e.get("index") is not None], [], events)
            # The query notes no access, like ttl: a fresh
            # key's FREQ stays at its write value.
            _req(addr, "set", "fresh", value="v")
            _req(addr, "expiretime", "fresh")
            _req(addr, "pexpiretime", "fresh")
            resp = _req(addr, "object", "fresh", sub="FREQ")
            self.assertEqual(resp.get("freq"), 5, resp)
            # Session form: read-your-writes for both kinds,
            # and never a pipeline op (the ops around the
            # refused ones still run).
            with Session(addr) as session:
                session.set("swall", "v")
                session.expireat("swall", ts)
                self.assertEqual(
                    session.expiretime("swall")
                    .get("expiretime"), ts)
                self.assertEqual(
                    session.pexpiretime("swall")
                    .get("pexpiretime"), ts * 1000)
                session.set("slog", "v", ttl_entries=100000)
                resp = session.expiretime("slog")
                self.assertEqual(resp.get("expiretime"), -1, resp)
                self.assertIsInstance(resp.get("deadline"), int,
                                      resp)
                replies = session.pipeline([
                    {"op": "expiretime", "key": "wall"},
                    {"op": "pexpiretime", "key": "wall"},
                    {"op": "set", "key": "x", "value": "1"},
                ])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "ok", replies)
            # Module-level forms.
            self.assertEqual(
                client_expiretime(addr, "wall")
                .get("expiretime"), ts)
            self.assertEqual(
                client_pexpiretime(addr, "wallms")
                .get("pexpiretime"), ts_ms)
            # A follower redirects (client_request follows),
            # and a stale read is served from its lease.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = _req(cluster.addrs[follower.id],
                        "expiretime", "wall")
            self.assertEqual(resp.get("expiretime"), ts, resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = _req(cluster.addrs[follower.id],
                            "pexpiretime", "wallms",
                            stale_ok=True)
                if (resp.get("pexpiretime") == ts_ms
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("pexpiretime"), ts_ms, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
            # CLI: both spellings print the bare answer.
            host, port = addr
            for args, expected in (
                    (["expiretime", "wall"], str(ts)),
                    (["pexpiretime", "wallms"], str(ts_ms)),
                    (["expiretime", "log"], "-1"),
                    (["pexpiretime", "nope"], "-2")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + args,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0,
                                 (args, out.stdout, out.stderr))
                self.assertEqual(out.stdout.strip(), expected,
                                 args)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
