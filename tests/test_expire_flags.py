"""EXPIRE NX / XX / GT / LT condition flags (v0.145.0).

Redis 7's conditional expiry, on ``expire`` (log-entry
deadline), ``expireat``, and ``pexpireat`` (wall-clock):
NX sets only when the key has no deadline, XX only when it
has one, GT / LT only when the new deadline is strictly
greater / less than the recorded one. A key with no deadline
counts as infinite for GT / LT, so GT never sets on it and
LT always does; XX may combine with GT or LT, NX with
nothing, GT and LT never together — the invalid combinations
are client errors that append no log entry. The condition is
decided at apply time, at the entry's exact position in the
log, against whichever deadline kind is recorded: NX / XX
are kind-blind (a key holds at most one kind), GT / LT
compare like with like, and a cross-kind GT / LT — a new log
index against a recorded Unix time, or the reverse — is
never met and leaves the recorded deadline untouched,
naming it in the reply, since the two name no order. A
condition not met answers 0, like a missing key, and the
entry still commits, so a dedup retry returns the first
attempt's answer. These spin up real nodes (real TCP, real
threads, real disk) on localhost, like the rest of the
suite.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import expire as client_expire
from raftkv.store import KVStore


def _req(addr, op, key, **extra):
    msg = {"type": "client", "op": op, "key": key}
    msg.update(extra)
    return client_request(addr, msg)


class TestExpireFlagsStore(unittest.TestCase):
    def _store(self):
        store = KVStore()
        store.apply({"op": "set", "key": "plain", "value": "v"},
                    index=10)
        store.apply({"op": "set", "key": "log", "value": "v",
                     "ttl_entries": 50}, index=10)  # deadline 60
        store.apply({"op": "setex", "key": "wall", "value": "v",
                     "wall_deadline": 1000.0}, index=10)
        return store

    def test_nx_and_xx_are_kind_blind(self):
        """NX sets only on a key with no deadline of either
        kind; XX only on one with a deadline of either kind,
        and a winning XX expire switches a wall key to a log
        deadline like an unconditional expire. A refusal
        answers 0, names the recorded deadline, and leaves
        value and deadline untouched; a missing key answers
        0 under both."""
        store = self._store()
        resp = store.apply({"op": "expire", "key": "plain",
                            "ttl_entries": 5, "nx": True},
                           index=11)
        self.assertEqual(resp.get("expire"), 1, resp)
        self.assertEqual(resp.get("deadline"), 16, resp)
        for key, deadline, wall in (("log", 60, None),
                                    ("wall", None, 1000.0)):
            resp = store.apply({"op": "expire", "key": key,
                                "ttl_entries": 5, "nx": True},
                               index=12)
            self.assertEqual(resp.get("expire"), 0, resp)
            self.assertEqual(resp.get("deadline"), deadline,
                             resp)
            self.assertEqual(resp.get("wall_deadline"), wall,
                             resp)
            self.assertEqual(store.get(key), "v")
        self.assertEqual(store.expiries().get("log"), 60)
        self.assertEqual(store.wall_expiries().get("wall"),
                         1000.0)
        # XX on the now-plain-again key (persist first) fails;
        # on log and wall keys it sets, switching kind.
        store.apply({"op": "persist", "key": "plain"}, index=13)
        resp = store.apply({"op": "expire", "key": "plain",
                            "ttl_entries": 5, "xx": True},
                           index=14)
        self.assertEqual(resp.get("expire"), 0, resp)
        self.assertIsNone(resp.get("deadline"), resp)
        self.assertIsNone(resp.get("wall_deadline"), resp)
        resp = store.apply({"op": "expire", "key": "wall",
                            "ttl_entries": 5, "xx": True},
                           index=15)
        self.assertEqual(resp.get("expire"), 1, resp)
        self.assertEqual(resp.get("deadline"), 20, resp)
        self.assertNotIn("wall", store.wall_expiries())
        resp = store.apply({"op": "expireat", "key": "log",
                            "wall_deadline": 2000.0, "xx": True},
                           index=16)
        self.assertEqual(resp.get("expireat"), 1, resp)
        self.assertEqual(store.wall_expiries().get("log"),
                         2000.0)
        self.assertNotIn("log", store.expiries())
        for flag in ("nx", "xx", "gt", "lt"):
            resp = store.apply({"op": "expire", "key": "nope",
                                "ttl_entries": 5, flag: True},
                               index=17)
            self.assertEqual(resp.get("expire"), 0, resp)

    def test_gt_lt_compare_strictly_same_kind(self):
        """GT sets only a strictly later deadline, LT only a
        strictly earlier one; equal is neither. The same for
        the wall family, pexpireat included."""
        store = self._store()
        # log deadline 60; at index 11, ttl 49 -> 60 (equal),
        # 48 -> 59 (less), 50 -> 61 (greater).
        for ttl, flag, want in ((49, "gt", 0), (49, "lt", 0),
                                (48, "gt", 0), (50, "lt", 0),
                                (50, "gt", 1)):
            resp = store.apply({"op": "expire", "key": "log",
                                "ttl_entries": ttl, flag: True},
                               index=11)
            self.assertEqual(resp.get("expire"), want,
                             (ttl, flag, resp))
        self.assertEqual(store.expiries().get("log"), 61)
        resp = store.apply({"op": "expire", "key": "log",
                            "ttl_entries": 10, "lt": True},
                           index=12)
        self.assertEqual(resp.get("expire"), 1, resp)
        self.assertEqual(store.expiries().get("log"), 22)
        # wall deadline 1000.0
        for op, deadline, flag, want in (
                ("expireat", 1000.0, "gt", 0),
                ("expireat", 1000.0, "lt", 0),
                ("expireat", 999.0, "gt", 0),
                ("pexpireat", 1001.0, "lt", 0),
                ("pexpireat", 1001.0, "gt", 1)):
            resp = store.apply({"op": op, "key": "wall",
                                "wall_deadline": deadline,
                                flag: True}, index=13)
            self.assertEqual(resp.get(op), want,
                             (op, deadline, flag, resp))
        self.assertEqual(store.wall_expiries().get("wall"),
                         1001.0)
        resp = store.apply({"op": "expireat", "key": "wall",
                            "wall_deadline": 500.0, "lt": True},
                           index=14)
        self.assertEqual(resp.get("expireat"), 1, resp)
        self.assertEqual(store.wall_expiries().get("wall"),
                         500.0)

    def test_no_deadline_counts_as_infinite(self):
        """GT never sets on a persistent key, LT always does
        — and XX combined with either still requires an
        existing deadline, so XX+LT on a plain key refuses
        where LT alone sets. XX+GT / XX+LT on a volatile key
        behave as GT / LT."""
        store = self._store()
        resp = store.apply({"op": "expire", "key": "plain",
                            "ttl_entries": 5, "gt": True},
                           index=11)
        self.assertEqual(resp.get("expire"), 0, resp)
        self.assertNotIn("plain", store.expiries())
        resp = store.apply({"op": "expire", "key": "plain",
                            "ttl_entries": 5, "xx": True,
                            "lt": True}, index=11)
        self.assertEqual(resp.get("expire"), 0, resp)
        self.assertNotIn("plain", store.expiries())
        resp = store.apply({"op": "expire", "key": "plain",
                            "ttl_entries": 5, "lt": True},
                           index=11)
        self.assertEqual(resp.get("expire"), 1, resp)
        self.assertEqual(store.expiries().get("plain"), 16)
        # Now volatile: XX+GT with a later deadline sets,
        # XX+LT with a later one refuses.
        resp = store.apply({"op": "expire", "key": "plain",
                            "ttl_entries": 100, "xx": True,
                            "gt": True}, index=12)
        self.assertEqual(resp.get("expire"), 1, resp)
        resp = store.apply({"op": "expire", "key": "plain",
                            "ttl_entries": 100, "xx": True,
                            "lt": True}, index=13)
        self.assertEqual(resp.get("expire"), 0, resp)
        self.assertEqual(store.expiries().get("plain"), 112)

    def test_cross_kind_gt_lt_never_met(self):
        """A log-index deadline and a Unix time name no
        order: GT and LT across kinds both refuse, leave the
        recorded deadline untouched, and name it in the
        reply — in both directions."""
        store = self._store()
        for flag in ("gt", "lt"):
            resp = store.apply({"op": "expire", "key": "wall",
                                "ttl_entries": 5, flag: True},
                               index=11)
            self.assertEqual(resp.get("expire"), 0, resp)
            self.assertIsNone(resp.get("deadline"), resp)
            self.assertEqual(resp.get("wall_deadline"), 1000.0,
                             resp)
            resp = store.apply({"op": "expireat", "key": "log",
                                "wall_deadline": 2000.0,
                                flag: True}, index=11)
            self.assertEqual(resp.get("expireat"), 0, resp)
            self.assertEqual(resp.get("deadline"), 60, resp)
            self.assertIsNone(resp.get("wall_deadline"), resp)
        self.assertEqual(store.expiries().get("log"), 60)
        self.assertEqual(store.wall_expiries().get("wall"),
                         1000.0)
        self.assertEqual(store.get("log"), "v")
        self.assertEqual(store.get("wall"), "v")

    def test_past_deadline_delete_is_conditional_too(self):
        """An expireat already past deletes outright only
        when its condition is met: NX and LT delete a plain
        key, XX and GT refuse and delete nothing; against a
        future wall deadline GT refuses the past deadline
        and LT accepts it."""
        store = self._store()
        for key, flags, want in (
                ("plain", {"xx": True}, 0),
                ("plain", {"gt": True}, 0),
                ("wall", {"gt": True}, 0)):
            resp = store.apply(
                {"op": "expireat", "key": key,
                 "wall_deadline": 1.0, "delete_now": True,
                 **flags}, index=11)
            self.assertEqual(resp.get("expireat"), want, resp)
            self.assertEqual(store.get(key), "v")
        resp = store.apply({"op": "expireat", "key": "wall",
                            "wall_deadline": 1.0,
                            "delete_now": True, "lt": True},
                           index=12)
        self.assertEqual(resp.get("expireat"), 1, resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertIsNone(store.get("wall"))
        resp = store.apply({"op": "expireat", "key": "plain",
                            "wall_deadline": 1.0,
                            "delete_now": True, "nx": True},
                           index=13)
        self.assertEqual(resp.get("expireat"), 1, resp)
        self.assertIsNone(store.get("plain"))


class TestExpireFlagsCluster(unittest.TestCase):
    def test_expire_flags_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            _req(addr, "set", "k", value="v")
            # GT on a persistent key refuses (infinite), LT
            # sets; then NX refuses, XX+GT extends, GT with a
            # shorter count refuses naming the deadline.
            resp = _req(addr, "expire", "k", ttl_entries=100000,
                        gt=True)
            self.assertEqual(resp.get("expire"), 0, resp)
            resp = _req(addr, "expire", "k", ttl_entries=100000,
                        lt=True)
            self.assertEqual(resp.get("expire"), 1, resp)
            deadline = resp["index"] + 100000
            self.assertEqual(resp.get("deadline"), deadline,
                             resp)
            resp = _req(addr, "expire", "k", ttl_entries=5,
                        nx=True)
            self.assertEqual(resp.get("expire"), 0, resp)
            self.assertEqual(resp.get("deadline"), deadline,
                             resp)
            resp = _req(addr, "expire", "k", ttl_entries=5,
                        gt=True)
            self.assertEqual(resp.get("expire"), 0, resp)
            self.assertEqual(
                _req(addr, "ttl", "k").get("deadline"), deadline)
            events.clear()
            resp = _req(addr, "expire", "k", ttl_entries=200000,
                        xx=True, gt=True)
            self.assertEqual(resp.get("expire"), 1, resp)
            self.assertEqual(
                [e for e in events
                 if e.get("index") is not None], [], events)
            # Cross-kind: GT expireat against the log deadline
            # refuses and names it; NX expireat refuses too;
            # XX expireat switches kind, then expire GT
            # against the wall deadline refuses naming it.
            ts = int(time.time()) + 3600
            resp = _req(addr, "expireat", "k", timestamp=ts,
                        gt=True)
            self.assertEqual(resp.get("expireat"), 0, resp)
            self.assertIsInstance(resp.get("deadline"), int,
                                  resp)
            resp = _req(addr, "expireat", "k", timestamp=ts,
                        xx=True)
            self.assertEqual(resp.get("expireat"), 1, resp)
            self.assertEqual(resp.get("wall_deadline"),
                             float(ts), resp)
            resp = _req(addr, "expire", "k", ttl_entries=5,
                        lt=True)
            self.assertEqual(resp.get("expire"), 0, resp)
            self.assertEqual(resp.get("wall_deadline"),
                             float(ts), resp)
            # Invalid combinations and malformed flags are
            # client errors appending nothing.
            before = len(leader.log)
            for extra in ({"nx": True, "xx": True},
                          {"nx": True, "gt": True},
                          {"nx": True, "lt": True},
                          {"gt": True, "lt": True},
                          {"gt": 1}, {"nx": "yes"}):
                resp = _req(addr, "expire", "k", ttl_entries=5,
                            **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
                resp = _req(addr, "pexpireat", "k",
                            timestamp_ms=ts * 1000, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(len(leader.log), before)
            # Session form + pipeline expireat with a flag
            # beside a running op; a malformed pipeline flag
            # is refused client-side in its position.
            with Session(addr) as session:
                session.set("s", "v")
                resp = session.expire("s", 100000, nx=True)
                self.assertEqual(resp.get("expire"), 1, resp)
                resp = session.expire("s", 100000, nx=True)
                self.assertEqual(resp.get("expire"), 0, resp)
                session.set("p", "v")
                session.expireat("p", ts)
                replies = session.pipeline([
                    {"op": "expireat", "key": "p",
                     "timestamp": ts + 3600, "gt": True},
                    {"op": "expireat", "key": "p",
                     "timestamp": ts, "nx": True, "gt": True},
                    {"op": "set", "key": "x", "value": "1"},
                ])
                self.assertEqual(replies[0].get("expireat"), 1,
                                 replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "ok", replies)
            # Module form, follower redirect, dedup retry: a
            # retried NX expire returns the first attempt's 1,
            # not the second attempt's refusal.
            _req(addr, "set", "mod", value="v")
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = client_expire(cluster.addrs[follower.id],
                                 "mod", 100000, nx=True)
            self.assertEqual(resp.get("expire"), 1, resp)
            _req(addr, "set", "dedup", value="v")
            msg = {"type": "client", "op": "expire",
                   "key": "dedup", "ttl_entries": 100000,
                   "nx": True, "client_id": "c1",
                   "request_id": "r1"}
            first = client_request(addr, msg)
            second = client_request(addr, msg)
            self.assertEqual(first.get("expire"), 1, first)
            self.assertEqual(second.get("expire"), 1, second)
            self.assertEqual(second.get("index"),
                             first.get("index"))
            # CLI flags print the bare answer; an invalid
            # combination exits non-zero naming the conflict.
            host, port = addr
            _req(addr, "set", "cli", value="v")
            for args, expected in (
                    (["expire", "cli", "100000", "--nx"], "1"),
                    (["expire", "cli", "100000", "--nx"], "0"),
                    (["expire", "cli", "200000", "--xx",
                      "--gt"], "1"),
                    (["expireat", "cli", str(ts), "--lt"], "0")):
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
                 "--node", f"{host}:{port}", "expire", "cli",
                 "5", "--nx", "--gt"],
                capture_output=True, text=True, timeout=15)
            self.assertNotEqual(out.returncode, 0)
            self.assertIn("not compatible", out.stderr)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
