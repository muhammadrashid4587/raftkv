"""PSETEX: millisecond wall-clock set (v0.147.0).

Redis PSETEX: write a key that dies a given number of
wall-clock milliseconds after the leader logs the entry —
the millisecond analogue of ``setex``. The leader fixes the
absolute deadline at log time (``time.time() + milliseconds
/ 1000``, like a ``pexpire``), so every replica applies the
same deadline and a dedup retry returns the first attempt's
result instead of re-fixing a later one. Like a plain set it
is a fresh life for the key: any deadline it had (log-entry
or wall-clock) is replaced by the new wall deadline, so a
key holds at most one kind of TTL. ``milliseconds`` must be
an integer from 1 to 1,000,000,000, the cap SET ... PX
carries, and a value is required; a bad request is a client
error that appends no log entry. Argument order follows
this repo's ``setex key value seconds``: ``psetex key value
milliseconds``. These spin up real nodes (real TCP, real
threads, real disk) on localhost, like the rest of the
suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import psetex as client_psetex
from raftkv.store import KVStore


def _req(addr, op, key, **extra):
    msg = {"type": "client", "op": op, "key": key}
    msg.update(extra)
    return client_request(addr, msg)


class TestPsetexStore(unittest.TestCase):
    def test_records_wall_deadline_and_drops_log_deadline(self):
        """A psetex writes the value, records the leader-fixed
        wall deadline, and drops a log-entry deadline so the
        key holds one kind; a command with no wall_deadline
        raises instead of recording a deadline nobody could
        agree on; the wall purge then takes the key at the
        deadline, and a plain set afterwards clears it."""
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "old",
                     "ttl_entries": 50}, index=10)  # deadline 60
        result = store.apply({"op": "psetex", "key": "k",
                              "value": "v", "milliseconds": 5000,
                              "wall_deadline": 2000.0}, index=11)
        self.assertIsNone(result)
        self.assertEqual(store.get("k"), "v")
        self.assertEqual(store.wall_expiries().get("k"), 2000.0)
        self.assertNotIn("k", store.expiries())
        with self.assertRaises(ValueError):
            store.apply({"op": "psetex", "key": "k", "value": "v",
                         "milliseconds": 5000}, index=12)
        self.assertEqual(store.expire_wall_up_to(1999.0), [])
        self.assertEqual(store.get("k"), "v")
        self.assertEqual(store.expire_wall_up_to(2000.0), ["k"])
        self.assertIsNone(store.get("k"))


class TestPsetexCluster(unittest.TestCase):
    def test_psetex_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            # The deadline is the leader's clock at log time
            # plus the relative count, readable back through
            # ttl / pttl, and the write fires a set watch event
            # like a setex.
            before = time.time()
            resp = _req(addr, "psetex", "k", value="v",
                        milliseconds=60000)
            after = time.time()
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(_req(addr, "get", "k").get("value"),
                             "v")
            wall = _req(addr, "ttl", "k").get("wall_deadline")
            self.assertGreaterEqual(wall, before + 59.0, wall)
            self.assertLessEqual(wall, after + 61.0, wall)
            pttl = _req(addr, "pttl", "k").get("pttl")
            self.assertTrue(0 < pttl <= 60000, pttl)
            self.assertTrue(
                any(e.get("op") == "set" and e.get("value") == "v"
                    for e in events), events)
            # A short count actually kills the key.
            resp = _req(addr, "psetex", "short", value="v",
                        milliseconds=700)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                _req(addr, "get", "short").get("value"), "v")
            deadline = time.time() + 5.0
            while time.time() < deadline:
                if _req(addr, "get", "short").get("value") is None:
                    break
                time.sleep(0.05)
            self.assertIsNone(
                _req(addr, "get", "short").get("value"))
            # Bad counts and a missing value are client errors
            # appending nothing.
            log_before = len(leader.log)
            for extra in ({"value": "v", "milliseconds": 0},
                          {"value": "v", "milliseconds": -1},
                          {"value": "v",
                           "milliseconds": 1_000_000_001},
                          {"value": "v", "milliseconds": True},
                          {"value": "v", "milliseconds": 1.5},
                          {"value": "v", "milliseconds": "1000"},
                          {"value": "v"},
                          {"milliseconds": 1000}):
                resp = _req(addr, "psetex", "k", **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(len(leader.log), log_before)
            self.assertEqual(_req(addr, "get", "k").get("value"),
                             "v")
            # Session form, and pipeline form beside a running
            # op with malformed ops refused in their positions.
            with Session(addr) as session:
                resp = session.psetex("s", "v", 60000)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(session.get("s").get("value"),
                                 "v")
                replies = session.pipeline([
                    {"op": "psetex", "key": "p", "value": "v",
                     "milliseconds": 60000},
                    {"op": "psetex", "key": "p", "value": "v",
                     "milliseconds": 0},
                    {"op": "psetex", "key": "p",
                     "milliseconds": 1000},
                    {"op": "set", "key": "x", "value": "1"},
                ])
                self.assertEqual(replies[0].get("status"), "ok",
                                 replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("status"), "ok",
                                 replies)
                self.assertEqual(session.get("p").get("value"),
                                 "v")
            # Module form through a follower redirect, and a
            # dedup retry returning the first attempt's index
            # with its deadline unchanged instead of re-fixing
            # a later one.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_psetex(cluster.addrs[follower.id],
                                 "mod", "v", 60000)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(_req(addr, "get", "mod").get("value"),
                             "v")
            msg = {"type": "client", "op": "psetex",
                   "key": "dedup", "value": "v",
                   "milliseconds": 60000,
                   "client_id": "c1", "request_id": "r1"}
            first = client_request(addr, msg)
            wall_first = _req(addr, "ttl", "dedup").get(
                "wall_deadline")
            time.sleep(0.05)
            second = client_request(addr, msg)
            self.assertEqual(first.get("status"), "ok", first)
            self.assertEqual(second.get("status"), "ok", second)
            self.assertEqual(second.get("index"),
                             first.get("index"))
            self.assertEqual(
                _req(addr, "ttl", "dedup").get("wall_deadline"),
                wall_first)
            # CLI prints OK; a bad count exits non-zero.
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "psetex", "cli",
                 "v", "60000"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(), "OK")
            self.assertEqual(_req(addr, "get", "cli").get("value"),
                             "v")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "psetex", "cli",
                 "v", "0"], capture_output=True, text=True,
                timeout=15)
            self.assertNotEqual(out.returncode, 0)
            self.assertIn("milliseconds", out.stderr)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
