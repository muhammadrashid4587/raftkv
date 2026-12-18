"""PEXPIRE: relative wall-clock millisecond expiry (v0.146.0).

Redis PEXPIRE on an existing key: the key dies a given number
of wall-clock milliseconds after the leader logs the entry.
The leader fixes the absolute deadline at log time
(``time.time() + milliseconds / 1000``, like a ``setex``), so
every replica applies the same deadline and a dedup retry
returns the first attempt's deadline instead of re-fixing a
later one. The value is untouched, a log-entry deadline the
key had is dropped (a key holds at most one kind of TTL), a
missing key answers 0, and the NX / XX / GT / LT condition
flags (v0.145.0) are decided at apply time exactly as on
``pexpireat``. ``milliseconds`` must be an integer from 1 to
1,000,000,000, the cap SET ... PX carries; a bad value is a
client error that appends no log entry. These spin up real
nodes (real TCP, real threads, real disk) on localhost, like
the rest of the suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import pexpire as client_pexpire
from raftkv.store import KVStore


def _req(addr, op, key, **extra):
    msg = {"type": "client", "op": op, "key": key}
    msg.update(extra)
    return client_request(addr, msg)


class TestPexpireStore(unittest.TestCase):
    def _store(self):
        store = KVStore()
        store.apply({"op": "set", "key": "plain", "value": "v"},
                    index=10)
        store.apply({"op": "set", "key": "log", "value": "v",
                     "ttl_entries": 50}, index=10)  # deadline 60
        store.apply({"op": "setex", "key": "wall", "value": "v",
                     "wall_deadline": 1000.0}, index=10)
        return store

    def test_sets_wall_deadline_and_drops_log_deadline(self):
        """A pexpire records the leader-fixed wall deadline,
        answers 1 with it, leaves the value untouched, and
        drops a log-entry deadline so the key holds one kind;
        a missing key answers 0 and records nothing; a
        command with no wall_deadline raises instead of
        recording a deadline nobody could agree on; the wall
        purge then takes the key at the deadline."""
        store = self._store()
        resp = store.apply({"op": "pexpire", "key": "log",
                            "milliseconds": 5000,
                            "wall_deadline": 2000.0}, index=11)
        self.assertEqual(resp.get("pexpire"), 1, resp)
        self.assertEqual(resp.get("wall_deadline"), 2000.0, resp)
        self.assertEqual(store.get("log"), "v")
        self.assertEqual(store.wall_expiries().get("log"), 2000.0)
        self.assertNotIn("log", store.expiries())
        resp = store.apply({"op": "pexpire", "key": "nope",
                            "milliseconds": 5000,
                            "wall_deadline": 2000.0}, index=12)
        self.assertEqual(resp.get("pexpire"), 0, resp)
        self.assertNotIn("nope", store.wall_expiries())
        with self.assertRaises(ValueError):
            store.apply({"op": "pexpire", "key": "plain",
                         "milliseconds": 5000}, index=13)
        self.assertEqual(store.expire_wall_up_to(999.0), [])
        self.assertEqual(store.expire_wall_up_to(2000.0),
                         ["log", "wall"])
        self.assertIsNone(store.get("log"))

    def test_condition_flags(self):
        """NX / XX are kind-blind, GT / LT compare strictly
        against the recorded wall deadline (equal is
        neither), a persistent key counts as infinite (GT
        refuses, LT sets), and GT / LT against a log-entry
        deadline is never met and names it. A refusal answers
        0 and leaves value and deadline untouched."""
        store = self._store()
        for key, flags in (("log", {"nx": True}),
                           ("wall", {"nx": True}),
                           ("plain", {"xx": True}),
                           ("plain", {"gt": True}),
                           ("wall", {"gt": True}),   # equal: 1000
                           ("wall", {"lt": True}),   # equal: 1000
                           ("log", {"gt": True}),    # cross-kind
                           ("log", {"lt": True})):   # cross-kind
            resp = store.apply(
                {"op": "pexpire", "key": key,
                 "milliseconds": 1000, "wall_deadline": 1000.0,
                 **flags}, index=11)
            self.assertEqual(resp.get("pexpire"), 0, (key, flags, resp))
            self.assertEqual(store.get(key), "v")
        self.assertEqual(store.expiries().get("log"), 60)
        self.assertEqual(store.wall_expiries().get("wall"), 1000.0)
        resp = store.apply({"op": "pexpire", "key": "log",
                            "milliseconds": 1000,
                            "wall_deadline": 1000.0,
                            "lt": True}, index=12)
        # Cross-kind LT above refused naming the log deadline.
        self.assertEqual(resp.get("deadline"), 60, resp)
        self.assertIsNone(resp.get("wall_deadline"), resp)
        # LT on the persistent key sets (infinite), XX+GT then
        # extends, XX+LT with a later deadline refuses.
        resp = store.apply({"op": "pexpire", "key": "plain",
                            "milliseconds": 1000,
                            "wall_deadline": 1000.0,
                            "lt": True}, index=13)
        self.assertEqual(resp.get("pexpire"), 1, resp)
        resp = store.apply({"op": "pexpire", "key": "plain",
                            "milliseconds": 2000,
                            "wall_deadline": 2000.0,
                            "xx": True, "gt": True}, index=14)
        self.assertEqual(resp.get("pexpire"), 1, resp)
        resp = store.apply({"op": "pexpire", "key": "plain",
                            "milliseconds": 3000,
                            "wall_deadline": 3000.0,
                            "xx": True, "lt": True}, index=15)
        self.assertEqual(resp.get("pexpire"), 0, resp)
        self.assertEqual(store.wall_expiries().get("plain"), 2000.0)


class TestPexpireCluster(unittest.TestCase):
    def test_pexpire_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            _req(addr, "set", "k", value="v")
            # The deadline is the leader's clock at log time
            # plus the relative count, readable back through
            # ttl / pttl, and a pure deadline change fires no
            # watch event.
            before = time.time()
            resp = _req(addr, "pexpire", "k", milliseconds=60000)
            after = time.time()
            self.assertEqual(resp.get("pexpire"), 1, resp)
            self.assertGreaterEqual(resp.get("wall_deadline"),
                                    before + 59.0, resp)
            self.assertLessEqual(resp.get("wall_deadline"),
                                 after + 61.0, resp)
            self.assertEqual(
                _req(addr, "ttl", "k").get("wall_deadline"),
                resp.get("wall_deadline"))
            pttl = _req(addr, "pttl", "k").get("pttl")
            self.assertTrue(0 < pttl <= 60000, pttl)
            self.assertEqual(
                [e for e in events
                 if e.get("index") is not None
                 and e.get("index") >= resp.get("index")], [],
                events)
            # Missing key answers 0; NX refuses on the now
            # volatile key naming its deadline; GT with a
            # shorter count refuses, LT with one sets.
            resp = _req(addr, "pexpire", "nope", milliseconds=1000)
            self.assertEqual(resp.get("pexpire"), 0, resp)
            resp = _req(addr, "pexpire", "k", milliseconds=1000,
                        nx=True)
            self.assertEqual(resp.get("pexpire"), 0, resp)
            self.assertIsNotNone(resp.get("wall_deadline"), resp)
            resp = _req(addr, "pexpire", "k", milliseconds=1000,
                        gt=True)
            self.assertEqual(resp.get("pexpire"), 0, resp)
            resp = _req(addr, "pexpire", "k", milliseconds=30000,
                        lt=True)
            self.assertEqual(resp.get("pexpire"), 1, resp)
            # A short count actually kills the key.
            _req(addr, "set", "short", value="v")
            resp = _req(addr, "pexpire", "short", milliseconds=700)
            self.assertEqual(resp.get("pexpire"), 1, resp)
            self.assertEqual(
                _req(addr, "get", "short").get("value"), "v")
            deadline = time.time() + 5.0
            while time.time() < deadline:
                if _req(addr, "get", "short").get("value") is None:
                    break
                time.sleep(0.05)
            self.assertIsNone(
                _req(addr, "get", "short").get("value"))
            # Bad counts and invalid flag combinations are
            # client errors appending nothing.
            log_before = len(leader.log)
            for extra in ({"milliseconds": 0},
                          {"milliseconds": -1},
                          {"milliseconds": 1_000_000_001},
                          {"milliseconds": True},
                          {"milliseconds": 1.5},
                          {"milliseconds": "1000"},
                          {},
                          {"milliseconds": 1000, "nx": True,
                           "gt": True},
                          {"milliseconds": 1000, "gt": True,
                           "lt": True},
                          {"milliseconds": 1000, "nx": 1}):
                resp = _req(addr, "pexpire", "k", **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(len(leader.log), log_before)
            # Session form, and pipeline form beside a running
            # op with malformed ops refused in their positions.
            with Session(addr) as session:
                session.set("s", "v")
                resp = session.pexpire("s", 60000, nx=True)
                self.assertEqual(resp.get("pexpire"), 1, resp)
                resp = session.pexpire("s", 60000, nx=True)
                self.assertEqual(resp.get("pexpire"), 0, resp)
                session.set("p", "v")
                replies = session.pipeline([
                    {"op": "pexpire", "key": "p",
                     "milliseconds": 60000},
                    {"op": "pexpire", "key": "p",
                     "milliseconds": 0},
                    {"op": "pexpire", "key": "p",
                     "milliseconds": 1000, "nx": True,
                     "lt": True},
                    {"op": "set", "key": "x", "value": "1"},
                ])
                self.assertEqual(replies[0].get("pexpire"), 1,
                                 replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("status"), "ok",
                                 replies)
            # Module form through a follower redirect, and a
            # dedup retry returning the first attempt's exact
            # deadline instead of re-fixing a later one.
            _req(addr, "set", "mod", value="v")
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_pexpire(cluster.addrs[follower.id],
                                  "mod", 60000, nx=True)
            self.assertEqual(resp.get("pexpire"), 1, resp)
            _req(addr, "set", "dedup", value="v")
            msg = {"type": "client", "op": "pexpire",
                   "key": "dedup", "milliseconds": 60000,
                   "client_id": "c1", "request_id": "r1"}
            first = client_request(addr, msg)
            time.sleep(0.05)
            second = client_request(addr, msg)
            self.assertEqual(first.get("pexpire"), 1, first)
            self.assertEqual(second.get("pexpire"), 1, second)
            self.assertEqual(second.get("index"),
                             first.get("index"))
            self.assertEqual(second.get("wall_deadline"),
                             first.get("wall_deadline"))
            # CLI prints the bare answer; flags ride along; a
            # bad count exits non-zero.
            host, port = addr
            _req(addr, "set", "cli", value="v")
            for args, expected in (
                    (["pexpire", "cli", "60000", "--nx"], "1"),
                    (["pexpire", "cli", "60000", "--nx"], "0"),
                    (["pexpire", "cli", "30000", "--xx",
                      "--lt"], "1"),
                    (["pexpire", "nope", "60000"], "0")):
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
                 "--node", f"{host}:{port}", "pexpire", "cli",
                 "0"], capture_output=True, text=True,
                timeout=15)
            self.assertNotEqual(out.returncode, 0)
            self.assertIn("milliseconds", out.stderr)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
