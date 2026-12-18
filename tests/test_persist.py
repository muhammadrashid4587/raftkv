"""PERSIST (v0.144.0).

``persist key`` removes a key's deadline — Redis PERSIST:
1 when a timeout was removed, 0 when the key does not exist
or has no timeout. This store has two kinds of deadline and
a key holds at most one, so PERSIST clears whichever kind is
recorded and the reply names what went — ``deadline``, the
cleared log-entry purge index, and ``wall_deadline``, the
cleared absolute Unix time, each None when that kind was not
the one recorded — the same dual reporting the TTL queries
do. It is a write like ``expire``: it appends a log entry,
carries a session request id (a retry returns the first
attempt's 1 instead of the second clear's 0), is a pipeline
op, and fires no watch event, since only the deadline
changed. These spin up real nodes (real TCP, real threads,
real disk) on localhost, like the rest of the suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import persist as client_persist
from raftkv.store import KVStore


def _req(addr, op, key, **extra):
    msg = {"type": "client", "op": op, "key": key}
    msg.update(extra)
    return client_request(addr, msg)


class TestPersistStore(unittest.TestCase):
    def test_store_persist_clears_log_deadline(self):
        """A log-entry deadline is removed and named: 1 with
        its purge index, no wall deadline, the value
        untouched, and the key survives past where the
        purge would have taken it. A second persist answers
        0, like Redis."""
        store = KVStore()
        store.apply({"op": "set", "key": "log", "value": "v",
                     "ttl_entries": 50}, index=10)
        resp = store.apply({"op": "persist", "key": "log"},
                           index=11)
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("persist"), 1, resp)
        self.assertEqual(resp.get("deadline"), 60, resp)
        self.assertIsNone(resp.get("wall_deadline"), resp)
        self.assertEqual(store.get("log"), "v")
        self.assertEqual(store.ttl("log", 11), (-1, None))
        self.assertEqual(store.expire_up_to(1000), [])
        self.assertEqual(store.get("log"), "v")
        resp = store.apply({"op": "persist", "key": "log"},
                           index=12)
        self.assertEqual(resp.get("persist"), 0, resp)
        self.assertIsNone(resp.get("deadline"), resp)
        self.assertIsNone(resp.get("wall_deadline"), resp)

    def test_store_persist_clears_wall_deadline(self):
        """A wall-clock deadline is removed and named: 1 with
        its absolute Unix time, no log index, and the wall
        purge no longer takes the key."""
        store = KVStore()
        store.apply({"op": "setex", "key": "wall", "value": "v",
                     "wall_deadline": 1000.123}, index=10)
        resp = store.apply({"op": "persist", "key": "wall"},
                           index=11)
        self.assertEqual(resp.get("persist"), 1, resp)
        self.assertIsNone(resp.get("deadline"), resp)
        self.assertEqual(resp.get("wall_deadline"), 1000.123,
                         resp)
        self.assertEqual(store.pttl("wall", 999.0),
                         (-1, None, None))
        self.assertEqual(store.expire_wall_up_to(2000.0), [])
        self.assertEqual(store.get("wall"), "v")

    def test_store_persist_plain_and_missing_answer_zero(self):
        """A plain key and a missing key both answer 0 with
        nothing named — no-ops, not errors — and neither
        creates a key nor touches another key's deadline."""
        store = KVStore()
        store.apply({"op": "set", "key": "plain", "value": "v"},
                    index=10)
        store.apply({"op": "set", "key": "log", "value": "v",
                     "ttl_entries": 50}, index=10)
        for key in ("plain", "nope"):
            resp = store.apply({"op": "persist", "key": key},
                               index=11)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("persist"), 0, resp)
            self.assertIsNone(resp.get("deadline"), resp)
            self.assertIsNone(resp.get("wall_deadline"), resp)
        self.assertIsNone(store.get("nope"))
        self.assertEqual(store.ttl("log", 11), (49, 60))

    def test_store_persist_after_deadline_kind_switch(self):
        """Whichever kind is recorded is the one cleared:
        after expire switches a wall key to a log deadline,
        persist names the index, not the old wall time."""
        store = KVStore()
        store.apply({"op": "setex", "key": "k", "value": "v",
                     "wall_deadline": 1000.0}, index=10)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=11)
        resp = store.apply({"op": "persist", "key": "k"},
                           index=12)
        self.assertEqual(resp.get("persist"), 1, resp)
        self.assertEqual(resp.get("deadline"), 16, resp)
        self.assertIsNone(resp.get("wall_deadline"), resp)


class TestPersistCluster(unittest.TestCase):
    def test_persist_cluster(self):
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
            # A persist is a write: it appends a log entry,
            # answers 1 naming the wall deadline it cleared,
            # and fires no watch event — only the deadline
            # changed, like an expire.
            before = len(leader.log)
            resp = _req(addr, "persist", "wall")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("persist"), 1, resp)
            self.assertIsNone(resp.get("deadline"), resp)
            self.assertEqual(resp.get("wall_deadline"),
                             ts_ms / 1000, resp)
            self.assertGreater(len(leader.log), before)
            self.assertEqual(
                [e for e in events
                 if e.get("index") is not None], [], events)
            resp = _req(addr, "pttl", "wall")
            self.assertEqual(resp.get("pttl"), -1, resp)
            self.assertIsNone(resp.get("wall_deadline"), resp)
            # The log-entry kind clears the same way, naming
            # its purge index.
            resp = _req(addr, "persist", "log")
            self.assertEqual(resp.get("persist"), 1, resp)
            self.assertEqual(resp.get("deadline"), log_deadline,
                             resp)
            self.assertIsNone(resp.get("wall_deadline"), resp)
            resp = _req(addr, "ttl", "log")
            self.assertEqual(resp.get("ttl"), -1, resp)
            self.assertIsNone(resp.get("deadline"), resp)
            # Plain and missing keys answer 0.
            for key in ("plain", "nope", "wall"):
                resp = _req(addr, "persist", key)
                self.assertEqual(resp.get("persist"), 0,
                                 (key, resp))
                self.assertIsNone(resp.get("deadline"), resp)
                self.assertIsNone(resp.get("wall_deadline"),
                                  resp)
            # Session form, and a pipeline persist beside a
            # running op: replies stay aligned by position.
            with Session(addr) as session:
                session.set("swall", "v")
                session.pexpireat("swall", ts_ms)
                resp = session.persist("swall")
                self.assertEqual(resp.get("persist"), 1, resp)
                self.assertEqual(resp.get("wall_deadline"),
                                 ts_ms / 1000, resp)
                session.set("slog", "v", ttl_entries=100000)
                replies = session.pipeline([
                    {"op": "persist", "key": "slog"},
                    {"op": "set", "key": "x", "value": "1"},
                    {"op": "persist", "key": "nope"},
                ])
                self.assertEqual(replies[0].get("persist"), 1,
                                 replies)
                self.assertIsInstance(
                    replies[0].get("deadline"), int, replies)
                self.assertEqual(replies[1].get("status"),
                                 "ok", replies)
                self.assertEqual(replies[2].get("persist"), 0,
                                 replies)
            # Module-level form.
            _req(addr, "set", "mod", value="v",
                 ttl_entries=100000)
            resp = client_persist(addr, "mod")
            self.assertEqual(resp.get("persist"), 1, resp)
            self.assertEqual(client_persist(addr, "mod")
                             .get("persist"), 0)
            # A follower redirects (client_request follows).
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            _req(addr, "set", "fol", value="v",
                 ttl_entries=100000)
            resp = _req(cluster.addrs[follower.id],
                        "persist", "fol")
            self.assertEqual(resp.get("persist"), 1, resp)
            # CLI prints the bare answer, and a retry with
            # the same client/request ids returns the first
            # attempt's 1 from the dedup table, not 0.
            host, port = addr
            _req(addr, "set", "cli", value="v",
                 ttl_entries=100000)
            for args, expected in (
                    (["persist", "cli", "--client-id", "c1",
                      "--request-id", "r1"], "1"),
                    (["persist", "cli", "--client-id", "c1",
                      "--request-id", "r1"], "1"),
                    (["persist", "cli"], "0"),
                    (["persist", "nope"], "0")):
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
