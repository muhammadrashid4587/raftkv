"""Tests for raftkv sets: SADD / SMEMBERS (v0.130.0),
SREM / SCARD / SISMEMBER (v0.131.0),
SINTER / SUNION / SDIFF (v0.132.0),
SINTERSTORE / SUNIONSTORE / SDIFFSTORE (v0.133.0),
SPOP / SRANDMEMBER (v0.134.0), SMOVE (v0.135.0).

``sadd key member [member ...]`` adds members to the set at
the key and answers how many were not already present, Redis
SADD; ``smembers key`` answers every member, sorted (Redis
promises no order; sorted is deterministic), Redis SMEMBERS.
A set rides in the keyspace as a marker-prefixed JSON blob of
sorted unique members, like a list, so snapshots, TTL expiry,
copy/rename, and DUMP/RESTORE treat it like any other key,
TYPE answers "set", and SORT takes it as a source (nosort in
member-name order). SADD is a log write decided at apply time
(dedup, watch event only when a member was added, deadline
kept); SMEMBERS rides the ReadIndex/lease path like a get.
``srem key member [member ...]`` removes members and answers
how many were present, deleting the key when the last member
goes, Redis SREM; ``scard key`` answers the size and
``sismember key member`` 1/0 presence, Redis SCARD/SISMEMBER,
both on the same read path. ``sinter key [key ...]`` /
``sunion key [key ...]`` / ``sdiff key [key ...]`` answer the
members in every / any / only the first source, sorted, a
missing source counting as empty, Redis SINTER/SUNION/SDIFF,
on the same read path. ``sinterstore dest key [key ...]`` /
``sunionstore`` / ``sdiffstore`` store that algebra at the
destination and answer how many members were stored, Redis
SINTERSTORE/SUNIONSTORE/SDIFFSTORE: log writes decided at
apply time (dedup, watch set/del, destination deadline
cleared, empty result deletes the destination).
``spop key [count]`` removes and answers random member(s),
Redis SPOP: a log write whose draw seed the leader fixes in
the entry, so every replica pops the same members from the
set as of the entry's log position (dedup, watch set/del,
deadline kept while members remain, last member deletes the
key). ``srandmember key [count]`` draws random member(s)
without removing them, Redis SRANDMEMBER, on the read path.
``smove source destination member`` moves one member between
sets and answers 1 when it moved, 0 when the source does not
hold it, Redis SMOVE: a log write decided at apply time
(dedup, watch destination-then-source, deadlines kept, the
source deleted with its last member).
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import sadd as client_sadd
from raftkv.client import scard as client_scard
from raftkv.client import sdiff as client_sdiff
from raftkv.client import sdiffstore as client_sdiffstore
from raftkv.client import sinterstore as client_sinterstore
from raftkv.client import sunionstore as client_sunionstore
from raftkv.client import sinter as client_sinter
from raftkv.client import sunion as client_sunion
from raftkv.client import sismember as client_sismember
from raftkv.client import smembers as client_smembers
from raftkv.client import srem as client_srem
from raftkv.client import spop as client_spop
from raftkv.client import smove as client_smove
from raftkv.client import srandmember as client_srandmember
from raftkv.store import KVStore


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestSetStore(unittest.TestCase):
    def test_add_and_members(self):
        store = KVStore()
        self.assertEqual(store.smembers("nope"), [])
        resp = store.apply({"op": "sadd", "key": "k",
                            "members": ["b", "a", "b", ""]})
        # A repeat in one call counts once; "" is a member.
        self.assertEqual(resp.get("sadd"), 3, resp)
        self.assertEqual(store.smembers("k"), ["", "a", "b"])
        resp = store.apply({"op": "sadd", "key": "k",
                            "members": ["a", "c"]})
        self.assertEqual(resp.get("sadd"), 1, resp)
        self.assertEqual(store.smembers("k"),
                         ["", "a", "b", "c"])
        # Adding only existing members changes nothing.
        before = store.get("k")
        resp = store.apply({"op": "sadd", "key": "k",
                            "members": ["c", "a"]})
        self.assertEqual(resp.get("sadd"), 0, resp)
        self.assertEqual(store.get("k"), before)
        self.assertEqual(store.key_type("k"), "set")
        self.assertEqual(store.touch(["k"]), 1)
        self.assertEqual(store.exists(["k", "k"]), 2)
        # SORT takes a set source; nosort is member-name order.
        self.assertEqual(store.sort("k", alpha=True),
                         ["", "a", "b", "c"])
        self.assertEqual(store.sort("k", by="nosort"),
                         ["", "a", "b", "c"])
        store.apply({"op": "sadd", "key": "n",
                     "members": ["10", "2", "1"]})
        self.assertEqual(store.sort("n"), ["1", "2", "10"])
        self.assertEqual(store.sort("n", desc=True),
                         ["10", "2", "1"])
        # A set blob is not a string weight for BY/GET lookups.
        store.apply({"op": "sadd", "key": "w",
                     "members": ["5"]})
        self.assertEqual(
            store.sort("n", get=["w"]), [None, None, None])

    def test_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "lpush", "key": "l",
                     "elements": ["a"]})
        store.apply({"op": "sadd", "key": "k",
                     "members": ["a"]})
        for key in ("s", "l"):
            resp = store.apply({"op": "sadd", "key": key,
                                "members": ["x"]})
            self.assertEqual(resp.get("status"), "sadd_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            with self.assertRaises(TypeError):
                store.smembers(key)
        # A list op on a set is wrongtype too.
        resp = store.apply({"op": "lpush", "key": "k",
                            "elements": ["x"]})
        self.assertEqual(resp.get("status"), "lpush_failed",
                         resp)
        # Failed adds wrote nothing.
        self.assertEqual(store.get("s"), "v")
        self.assertEqual(store.smembers("k"), ["a"])
        for bad in ([], ["a", 1], "a", None):
            with self.assertRaises(ValueError):
                store.apply({"op": "sadd", "key": "k",
                             "members": bad})

    def test_deadline_kept_and_expiry(self):
        store = KVStore()
        store.apply({"op": "sadd", "key": "k",
                     "members": ["a"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        store.apply({"op": "sadd", "key": "k",
                     "members": ["b"]}, index=3)
        self.assertEqual(store.smembers("k"), ["a", "b"])
        store.expire_up_to(7)
        self.assertEqual(store.smembers("k"), [])
        self.assertEqual(store.key_type("k"), "none")


class TestSetCluster(unittest.TestCase):
    def test_add_members_watch_dedup_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            resp = write(addr, "sadd", key="k",
                         members=["b", "a", "b"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("sadd"), 2, resp)
            resp = write(addr, "smembers", key="k")
            self.assertEqual(resp.get("members"), ["a", "b"],
                             resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = write(addr, "type", key="k")
            self.assertEqual(resp.get("key_type"), "set", resp)
            # No-new-member add answers 0.
            resp = write(addr, "sadd", key="k", members=["a"])
            self.assertEqual(resp.get("sadd"), 0, resp)
            # SORT over the set, read and STORE forms.
            write(addr, "sadd", key="n",
                  members=["10", "2", "1"])
            resp = write(addr, "sort", key="n")
            self.assertEqual(resp.get("members"),
                             ["1", "2", "10"], resp)
            resp = write(addr, "sort", key="n", store="out")
            self.assertEqual(resp.get("sort"), 3, resp)
            resp = write(addr, "lrange", key="out", start=0,
                         stop=-1)
            self.assertEqual(resp.get("elements"),
                             ["1", "2", "10"], resp)
            # Wrongtype both ways.
            write(addr, "set", key="s", value="v")
            resp = write(addr, "sadd", key="s", members=["x"])
            self.assertEqual(resp.get("status"), "sadd_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            resp = write(addr, "smembers", key="s")
            self.assertEqual(resp.get("status"), "error", resp)
            # Bad args are client errors, nothing logged.
            for bad in ([], ["a"] * 1001, [1], "a", None):
                resp = write(addr, "sadd", key="k", members=bad)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            # Dedup: a retry returns the first count.
            first = write(addr, "sadd", key="k",
                          members=["c"], client_id="adder",
                          request_id="1")
            retry = write(addr, "sadd", key="k",
                          members=["c"], client_id="adder",
                          request_id="1")
            self.assertEqual(first.get("sadd"), 1, first)
            self.assertEqual(retry.get("sadd"), 1, retry)
            resp = write(addr, "smembers", key="k")
            self.assertEqual(resp.get("members"),
                             ["a", "b", "c"], resp)
            # Events: first add + deduped add = 2 set; the
            # no-new-member add, failed add, bad args, and
            # retry fired nothing.
            deadline = time.monotonic() + 5.0
            while len(events) < 2 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual([e["op"] for e in events],
                             ["set", "set"], events)
            # Stale smembers from a follower lease.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id],
                             "smembers", key="k", stale_ok=True)
                if (resp.get("members") == ["a", "b", "c"]
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("members"),
                             ["a", "b", "c"], resp)
            self.assertEqual(resp.get("lease"), "follower",
                             resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.sadd("k", ["b", "a"]).get("sadd"), 2)
                # Read-your-writes through the session.
                self.assertEqual(
                    session.smembers("k").get("members"),
                    ["a", "b"])
                self.assertEqual(
                    session.sadd("k", ["a"]).get("sadd"), 0)
                replies = session.pipeline(
                    [{"op": "sadd", "key": "k",
                      "members": ["c", "c"]}])
                self.assertEqual(replies[0].get("sadd"), 1,
                                 replies[0])
                replies = session.pipeline(
                    [{"op": "sadd", "key": "k", "members": []},
                     {"op": "smembers", "key": "k"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
                self.assertEqual(replies[1].get("status"),
                                 "error", replies[1])
            self.assertEqual(
                client_sadd(addr, "k", ["d"]).get("sadd"), 1)
            self.assertEqual(
                client_smembers(addr, "k").get("members"),
                ["a", "b", "c", "d"])
            self.assertEqual(
                client_smembers(addr, "nope").get("members"), [])
            host, port = addr
            for argv, expected in (
                    (["sadd", "k", "e", "a"], "1"),
                    (["smembers", "k"],
                     '["a", "b", "c", "d", "e"]'),
                    (["smembers", "nope"], "[]"),
                    (["type", "k"], "set")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
            # Dedup flags wire through the CLI.
            for _ in range(2):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", "sadd", "k",
                     "f", "--client-id", "cli-adder",
                     "--request-id", "1"],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), "1")
        finally:
            cluster.stop_all()


class TestSetRemoveStore(unittest.TestCase):
    def test_remove_card_ismember(self):
        store = KVStore()
        self.assertEqual(store.scard("nope"), 0)
        self.assertEqual(store.sismember("nope", "a"), 0)
        resp = store.apply({"op": "srem", "key": "nope",
                            "members": ["a"]})
        self.assertEqual(resp.get("srem"), 0, resp)
        store.apply({"op": "sadd", "key": "k",
                     "members": ["a", "b", "c", ""]})
        self.assertEqual(store.scard("k"), 4)
        self.assertEqual(store.sismember("k", ""), 1)
        self.assertEqual(store.sismember("k", "z"), 0)
        # A repeat counts once; an absent member not at all.
        resp = store.apply({"op": "srem", "key": "k",
                            "members": ["a", "a", "z"]})
        self.assertEqual(resp.get("srem"), 1, resp)
        self.assertNotIn("deleted", resp)
        self.assertEqual(store.smembers("k"), ["", "b", "c"])
        # Removing nothing changes nothing.
        before = store.get("k")
        resp = store.apply({"op": "srem", "key": "k",
                            "members": ["z"]})
        self.assertEqual(resp.get("srem"), 0, resp)
        self.assertEqual(store.get("k"), before)
        # Removing the last members deletes the key.
        resp = store.apply({"op": "srem", "key": "k",
                            "members": ["", "b", "c"]})
        self.assertEqual(resp.get("srem"), 3, resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertEqual(store.key_type("k"), "none")
        self.assertEqual(store.scard("k"), 0)
        self.assertEqual(store.exists(["k"]), 0)

    def test_wrongtype_bad_args_and_deadline(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        resp = store.apply({"op": "srem", "key": "s",
                            "members": ["x"]})
        self.assertEqual(resp.get("status"), "srem_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("s"), "v")
        for read in (lambda: store.scard("s"),
                     lambda: store.sismember("s", "x")):
            with self.assertRaises(TypeError):
                read()
        for bad in ([], ["a", 1], "a", None):
            with self.assertRaises(ValueError):
                store.apply({"op": "srem", "key": "s",
                             "members": bad})
        # Deadline kept while members remain; gone with the key.
        store.apply({"op": "sadd", "key": "k",
                     "members": ["a", "b"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        store.apply({"op": "srem", "key": "k",
                     "members": ["a"]}, index=3)
        self.assertEqual(store.smembers("k"), ["b"])
        store.expire_up_to(7)
        self.assertEqual(store.scard("k"), 0)
        store.apply({"op": "sadd", "key": "k",
                     "members": ["a"]}, index=8)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=9)
        store.apply({"op": "srem", "key": "k",
                     "members": ["a"]}, index=10)
        store.apply({"op": "sadd", "key": "k",
                     "members": ["b"]}, index=11)
        store.expire_up_to(14)
        self.assertEqual(store.smembers("k"), ["b"])


class TestSetRemoveCluster(unittest.TestCase):
    def test_remove_watch_dedup_bad_args_and_stale(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            write(addr, "sadd", key="k", members=["a", "b", "c"])
            resp = write(addr, "scard", key="k")
            self.assertEqual(resp.get("scard"), 3, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = write(addr, "sismember", key="k", member="a")
            self.assertEqual(resp.get("sismember"), 1, resp)
            resp = write(addr, "sismember", key="k", member="z")
            self.assertEqual(resp.get("sismember"), 0, resp)
            resp = write(addr, "sismember", key="k", member=1)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = write(addr, "srem", key="k",
                         members=["a", "a", "z"])
            self.assertEqual(resp.get("srem"), 1, resp)
            # No-op and missing-key removes answer 0.
            resp = write(addr, "srem", key="k", members=["z"])
            self.assertEqual(resp.get("srem"), 0, resp)
            resp = write(addr, "srem", key="nope", members=["z"])
            self.assertEqual(resp.get("srem"), 0, resp)
            # Wrongtype both ways.
            write(addr, "set", key="s", value="v")
            resp = write(addr, "srem", key="s", members=["x"])
            self.assertEqual(resp.get("status"), "srem_failed",
                             resp)
            for op, fields in (("scard", {}),
                               ("sismember", {"member": "x"})):
                resp = write(addr, op, key="s", **fields)
                self.assertEqual(resp.get("status"), "error", resp)
            # Bad args are client errors, nothing logged.
            for bad in ([], ["a"] * 1001, [1], "a", None):
                resp = write(addr, "srem", key="k", members=bad)
                self.assertEqual(resp.get("status"), "error", resp)
            # Dedup: a retry returns the first count.
            first = write(addr, "srem", key="k", members=["b"],
                          client_id="remover", request_id="1")
            retry = write(addr, "srem", key="k", members=["b"],
                          client_id="remover", request_id="1")
            self.assertEqual(first.get("srem"), 1, first)
            self.assertEqual(retry.get("srem"), 1, retry)
            # Removing the last member deletes the key.
            resp = write(addr, "srem", key="k", members=["c"])
            self.assertEqual(resp.get("srem"), 1, resp)
            resp = write(addr, "type", key="k")
            self.assertEqual(resp.get("key_type"), "none", resp)
            resp = write(addr, "scard", key="k")
            self.assertEqual(resp.get("scard"), 0, resp)
            # Events: sadd set, srem set, deduped srem set,
            # final srem del; no-op/failed/bad/retry fired none.
            deadline = time.monotonic() + 5.0
            while len(events) < 4 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual([e["op"] for e in events],
                             ["set", "set", "set", "del"], events)
            # Stale scard from a follower lease.
            write(addr, "sadd", key="k", members=["x", "y"])
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id],
                             "scard", key="k", stale_ok=True)
                if (resp.get("scard") == 2
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("scard"), 2, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.sadd("k", ["a", "b", "c"])
                self.assertEqual(session.scard("k").get("scard"), 3)
                self.assertEqual(
                    session.sismember("k", "a").get("sismember"), 1)
                self.assertEqual(
                    session.srem("k", ["a", "z"]).get("srem"), 1)
                # Read-your-writes through the session.
                self.assertEqual(session.scard("k").get("scard"), 2)
                self.assertEqual(
                    session.sismember("k", "a").get("sismember"), 0)
                replies = session.pipeline(
                    [{"op": "srem", "key": "k", "members": ["b"]}])
                self.assertEqual(replies[0].get("srem"), 1,
                                 replies[0])
                replies = session.pipeline(
                    [{"op": "srem", "key": "k", "members": []},
                     {"op": "scard", "key": "k"},
                     {"op": "sismember", "key": "k",
                      "member": "c"}])
                for reply in replies:
                    self.assertEqual(reply.get("status"), "error",
                                     reply)
            self.assertEqual(client_scard(addr, "k").get("scard"), 1)
            self.assertEqual(
                client_sismember(addr, "k", "c").get("sismember"), 1)
            self.assertEqual(
                client_srem(addr, "k", ["c", "z"]).get("srem"), 1)
            self.assertEqual(client_scard(addr, "k").get("scard"), 0)
            host, port = addr
            for argv, expected in (
                    (["sadd", "k", "a", "b"], "2"),
                    (["scard", "k"], "2"),
                    (["sismember", "k", "a"], "1"),
                    (["sismember", "k", "z"], "0"),
                    (["srem", "k", "a", "z"], "1"),
                    (["scard", "nope"], "0")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
            # Dedup flags wire through the CLI.
            for _ in range(2):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", "srem", "k",
                     "b", "--client-id", "cli-remover",
                     "--request-id", "1"],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), "1")
        finally:
            cluster.stop_all()


class TestSetAlgebraStore(unittest.TestCase):
    def test_intersection_union_difference(self):
        store = KVStore()
        store.apply({"op": "sadd", "key": "a",
                     "members": ["x", "y", ""]})
        store.apply({"op": "sadd", "key": "b",
                     "members": ["y", "z"]})
        store.apply({"op": "sadd", "key": "c",
                     "members": ["y", "w"]})
        self.assertEqual(store.sinter(["a", "b"]), ["y"])
        self.assertEqual(store.sinter(["a", "b", "c"]), ["y"])
        self.assertEqual(store.sunion(["a", "b"]),
                         ["", "x", "y", "z"])
        self.assertEqual(store.sdiff(["a", "b"]), ["", "x"])
        self.assertEqual(store.sdiff(["b", "a"]), ["z"])
        self.assertEqual(store.sdiff(["a", "b", "c"]), ["", "x"])
        # One source alone is the set itself for all three.
        for read in (store.sinter, store.sunion, store.sdiff):
            self.assertEqual(read(["a"]), ["", "x", "y"])
        # A missing source counts as an empty set; a repeated
        # source changes nothing.
        self.assertEqual(store.sinter(["a", "nope"]), [])
        self.assertEqual(store.sunion(["a", "nope"]),
                         ["", "x", "y"])
        self.assertEqual(store.sdiff(["a", "nope"]),
                         ["", "x", "y"])
        self.assertEqual(store.sdiff(["nope", "a"]), [])
        self.assertEqual(store.sunion(["nope"]), [])
        self.assertEqual(store.sinter(["a", "a"]), ["", "x", "y"])
        self.assertEqual(store.sdiff(["a", "a"]), [])
        # Pure reads: sources unchanged.
        self.assertEqual(store.smembers("a"), ["", "x", "y"])

    def test_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "sadd", "key": "a",
                     "members": ["x"]})
        for read in (store.sinter, store.sunion, store.sdiff):
            # A non-set source is wrongtype wherever it sits.
            for keys in (["s"], ["a", "s"], ["s", "a"]):
                with self.assertRaises(TypeError):
                    read(keys)
            for bad in ([], ["a"] * 1001, ["a", 1], "a", None):
                with self.assertRaises(ValueError):
                    read(bad)


class TestSetAlgebraCluster(unittest.TestCase):
    def test_algebra_bad_args_wrongtype_and_stale(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            write(addr, "sadd", key="a", members=["x", "y"])
            write(addr, "sadd", key="b", members=["y", "z"])
            for op, keys, expected in (
                    ("sinter", ["a", "b"], ["y"]),
                    ("sunion", ["a", "b"], ["x", "y", "z"]),
                    ("sdiff", ["a", "b"], ["x"]),
                    ("sdiff", ["b", "a"], ["z"]),
                    ("sinter", ["a", "nope"], []),
                    ("sunion", ["nope"], [])):
                resp = write(addr, op, keys=keys)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("members"), expected,
                                 resp)
                self.assertIsNotNone(resp.get("read_index"), resp)
            # Wrongtype and bad args are client errors.
            write(addr, "set", key="s", value="v")
            for op in ("sinter", "sunion", "sdiff"):
                resp = write(addr, op, keys=["a", "s"])
                self.assertEqual(resp.get("status"), "error", resp)
                for bad in ([], ["a"] * 1001, [1], "a", None):
                    resp = write(addr, op, keys=bad)
                    self.assertEqual(resp.get("status"), "error",
                                     resp)
            # Stale sunion from a follower lease.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id],
                             "sunion", keys=["a", "b"],
                             stale_ok=True)
                if (resp.get("members") == ["x", "y", "z"]
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("members"),
                             ["x", "y", "z"], resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.sadd("a", ["x", "y"])
                session.sadd("b", ["y", "z"])
                # Read-your-writes through the session.
                self.assertEqual(
                    session.sinter(["a", "b"]).get("members"),
                    ["y"])
                self.assertEqual(
                    session.sunion(["a", "b"]).get("members"),
                    ["x", "y", "z"])
                self.assertEqual(
                    session.sdiff(["a", "b"]).get("members"),
                    ["x"])
                for read in (session.sinter, session.sunion,
                             session.sdiff):
                    self.assertEqual(
                        read([]).get("status"), "error")
                # Reads are not pipeline ops.
                replies = session.pipeline(
                    [{"op": "sinter", "keys": ["a", "b"]},
                     {"op": "sunion", "keys": ["a", "b"]},
                     {"op": "sdiff", "keys": ["a", "b"]}])
                for reply in replies:
                    self.assertEqual(reply.get("status"), "error",
                                     reply)
            self.assertEqual(
                client_sinter(addr, ["a", "b"]).get("members"),
                ["y"])
            self.assertEqual(
                client_sunion(addr, ["a", "nope"]).get("members"),
                ["x", "y"])
            self.assertEqual(
                client_sdiff(addr, ["b", "a"]).get("members"),
                ["z"])
            for fn in (client_sinter, client_sunion, client_sdiff):
                self.assertEqual(fn(addr, []).get("status"),
                                 "error")
            host, port = addr
            for argv, expected in (
                    (["sinter", "a", "b"], '["y"]'),
                    (["sunion", "a", "b"], '["x", "y", "z"]'),
                    (["sdiff", "a", "b"], '["x"]'),
                    (["sdiff", "b", "a"], '["z"]'),
                    (["sinter", "a", "nope"], "[]")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()


class TestSetAlgebraStoreWrite(unittest.TestCase):
    def test_store_forms(self):
        store = KVStore()
        store.apply({"op": "sadd", "key": "a",
                     "members": ["x", "y", ""]})
        store.apply({"op": "sadd", "key": "b",
                     "members": ["y", "z"]})
        for op, keys, expected in (
                ("sinterstore", ["a", "b"], ["y"]),
                ("sunionstore", ["a", "b"], ["", "x", "y", "z"]),
                ("sdiffstore", ["a", "b"], ["", "x"]),
                ("sdiffstore", ["b", "a"], ["z"]),
                ("sunionstore", ["a", "nope"], ["", "x", "y"]),
                ("sdiffstore", ["a", "nope"], ["", "x", "y"]),
                ("sinterstore", ["a"], ["", "x", "y"])):
            resp = store.apply({"op": op, "key": "dest",
                                "keys": keys})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get(op), len(expected), resp)
            self.assertNotIn("deleted", resp)
            self.assertEqual(store.smembers("dest"), expected)
            self.assertEqual(store.key_type("dest"), "set")
        # Sources unchanged; destination may be its own source.
        self.assertEqual(store.smembers("a"), ["", "x", "y"])
        resp = store.apply({"op": "sinterstore", "key": "a",
                            "keys": ["a", "b"]})
        self.assertEqual(resp.get("sinterstore"), 1, resp)
        self.assertEqual(store.smembers("a"), ["y"])
        # Whatever kind the destination held is replaced.
        store.apply({"op": "set", "key": "dest", "value": "v"})
        resp = store.apply({"op": "sunionstore", "key": "dest",
                            "keys": ["b"]})
        self.assertEqual(resp.get("sunionstore"), 2, resp)
        self.assertEqual(store.smembers("dest"), ["y", "z"])

    def test_empty_result_wrongtype_bad_args_and_deadline(self):
        store = KVStore()
        store.apply({"op": "sadd", "key": "a",
                     "members": ["x"]}, index=1)
        store.apply({"op": "set", "key": "s", "value": "v"},
                    index=2)
        # Empty result deletes an existing destination...
        resp = store.apply({"op": "sinterstore", "key": "s",
                            "keys": ["a", "nope"]}, index=3)
        self.assertEqual(resp.get("sinterstore"), 0, resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertEqual(store.key_type("s"), "none")
        # ...and changes nothing when there is none to delete.
        resp = store.apply({"op": "sdiffstore", "key": "gone",
                            "keys": ["nope", "a"]}, index=4)
        self.assertEqual(resp.get("sdiffstore"), 0, resp)
        self.assertFalse(resp.get("deleted"), resp)
        self.assertEqual(store.key_type("gone"), "none")
        # Wrongtype source wherever it sits writes nothing,
        # destination untouched even when it is also a source.
        store.apply({"op": "set", "key": "s", "value": "v"},
                    index=5)
        for op in ("sinterstore", "sunionstore", "sdiffstore"):
            for keys in (["s"], ["a", "s"], ["s", "a"]):
                resp = store.apply({"op": op, "key": "dest",
                                    "keys": keys}, index=6)
                self.assertEqual(resp.get("status"),
                                 f"{op}_failed", resp)
                self.assertEqual(resp.get("reason"),
                                 "wrongtype", resp)
            resp = store.apply({"op": op, "key": "s",
                                "keys": ["a", "s"]}, index=6)
            self.assertEqual(resp.get("status"),
                             f"{op}_failed", resp)
            self.assertEqual(store.get("s"), "v")
            for bad in ([], ["a"] * 1001, ["a", 1], "a", None):
                with self.assertRaises(ValueError):
                    store.apply({"op": op, "key": "dest",
                                 "keys": bad}, index=6)
        self.assertEqual(store.key_type("dest"), "none")
        # A stored result clears the destination's deadline.
        store.apply({"op": "sadd", "key": "dest",
                     "members": ["old"]}, index=7)
        store.apply({"op": "expire", "key": "dest",
                     "ttl_entries": 5}, index=8)
        resp = store.apply({"op": "sunionstore", "key": "dest",
                            "keys": ["a"]}, index=9)
        self.assertEqual(resp.get("sunionstore"), 1, resp)
        store.expire_up_to(13)
        self.assertEqual(store.smembers("dest"), ["x"])


class TestSetAlgebraStoreCluster(unittest.TestCase):
    def test_store_watch_dedup_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("dest", events.append)
            write(addr, "sadd", key="a", members=["x", "y"])
            write(addr, "sadd", key="b", members=["y", "z"])
            for op, keys, expected in (
                    ("sinterstore", ["a", "b"], ["y"]),
                    ("sunionstore", ["a", "b"], ["x", "y", "z"]),
                    ("sdiffstore", ["a", "b"], ["x"])):
                resp = write(addr, op, key="dest", keys=keys)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get(op), len(expected),
                                 resp)
                resp = write(addr, "smembers", key="dest")
                self.assertEqual(resp.get("members"), expected,
                                 resp)
            # Empty result deletes the destination.
            resp = write(addr, "sinterstore", key="dest",
                         keys=["a", "nope"])
            self.assertEqual(resp.get("sinterstore"), 0, resp)
            self.assertTrue(resp.get("deleted"), resp)
            resp = write(addr, "type", key="dest")
            self.assertEqual(resp.get("key_type"), "none", resp)
            # Empty with nothing to delete fires nothing (below).
            resp = write(addr, "sdiffstore", key="dest",
                         keys=["nope", "a"])
            self.assertEqual(resp.get("sdiffstore"), 0, resp)
            self.assertFalse(resp.get("deleted"), resp)
            # Wrongtype and bad args: failed entry / client
            # error, destination untouched.
            write(addr, "set", key="s", value="v")
            for op in ("sinterstore", "sunionstore",
                       "sdiffstore"):
                resp = write(addr, op, key="dest",
                             keys=["a", "s"])
                self.assertEqual(resp.get("status"),
                                 f"{op}_failed", resp)
                self.assertEqual(resp.get("reason"),
                                 "wrongtype", resp)
                for bad in ([], ["a"] * 1001, [1], "a", None):
                    resp = write(addr, op, key="dest", keys=bad)
                    self.assertEqual(resp.get("status"), "error",
                                     resp)
            resp = write(addr, "type", key="dest")
            self.assertEqual(resp.get("key_type"), "none", resp)
            # Dedup: retry returns the first count even after a
            # source changes underneath it.
            first = write(addr, "sunionstore", key="dest",
                          keys=["a", "b"], client_id="storer",
                          request_id="1")
            write(addr, "sadd", key="a", members=["w"])
            retry = write(addr, "sunionstore", key="dest",
                          keys=["a", "b"], client_id="storer",
                          request_id="1")
            self.assertEqual(first.get("sunionstore"), 3, first)
            self.assertEqual(retry.get("sunionstore"), 3, retry)
            resp = write(addr, "smembers", key="dest")
            self.assertEqual(resp.get("members"),
                             ["x", "y", "z"], resp)
            # Events: 3 stores + 1 del + 1 deduped store; the
            # empty-no-dest, failed, bad-arg, and retry writes
            # fired nothing.
            deadline = time.monotonic() + 5.0
            while len(events) < 5 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual([e["op"] for e in events],
                             ["set", "set", "set", "del", "set"],
                             events)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.sadd("a", ["x", "y"])
                session.sadd("b", ["y", "z"])
                self.assertEqual(
                    session.sinterstore("dest", ["a", "b"])
                    .get("sinterstore"), 1)
                # Read-your-writes through the session.
                self.assertEqual(
                    session.smembers("dest").get("members"),
                    ["y"])
                self.assertEqual(
                    session.sunionstore("dest", ["a", "b"])
                    .get("sunionstore"), 3)
                self.assertEqual(
                    session.sdiffstore("dest", ["b", "a"])
                    .get("sdiffstore"), 1)
                self.assertEqual(
                    session.smembers("dest").get("members"),
                    ["z"])
                replies = session.pipeline(
                    [{"op": "sinterstore", "key": "p",
                      "keys": ["a", "b"]},
                     {"op": "sunionstore", "key": "p",
                      "keys": ["a", "nope"]},
                     {"op": "sdiffstore", "key": "p",
                      "keys": ["a", "b"]},
                     {"op": "sinterstore", "key": "p",
                      "keys": []}])
                self.assertEqual(
                    [r.get(op) for r, op in zip(
                        replies,
                        ("sinterstore", "sunionstore",
                         "sdiffstore"))],
                    [1, 2, 1], replies)
                self.assertEqual(replies[3].get("status"),
                                 "error", replies[3])
            self.assertEqual(
                client_sinterstore(addr, "m", ["a", "b"])
                .get("sinterstore"), 1)
            self.assertEqual(
                client_sunionstore(addr, "m", ["a", "nope"])
                .get("sunionstore"), 2)
            self.assertEqual(
                client_sdiffstore(addr, "m", ["b", "a"])
                .get("sdiffstore"), 1)
            self.assertEqual(
                client_smembers(addr, "m").get("members"), ["z"])
            host, port = addr
            for argv, expected in (
                    (["sinterstore", "c", "a", "b"], "1"),
                    (["sunionstore", "c", "a", "b"], "3"),
                    (["sdiffstore", "c", "a", "b"], "1"),
                    (["smembers", "c"], '["x"]'),
                    (["sinterstore", "c", "a", "nope"], "0"),
                    (["type", "c"], "none")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
            # Dedup flags wire through the CLI.
            for _ in range(2):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", "sunionstore",
                     "c", "a", "b", "--client-id", "cli-storer",
                     "--request-id", "1"],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), "3")
        finally:
            cluster.stop_all()


class TestSetPopStore(unittest.TestCase):
    def test_spop_deterministic_draw(self):
        # The same seed over the same members pops the same
        # members on every replica: the draw is a pure function
        # of (state before, command), seed included.
        outcomes = []
        for _ in range(2):
            store = KVStore()
            store.apply({"op": "sadd", "key": "k",
                         "members": ["a", "b", "c", "d", ""]})
            resp = store.apply({"op": "spop", "key": "k",
                                "seed": 42})
            self.assertEqual(resp.get("status"), "ok", resp)
            popped = resp.get("spop")
            self.assertIn(popped, ["a", "b", "c", "d", ""])
            self.assertNotIn(popped, store.smembers("k"))
            resp = store.apply({"op": "spop", "key": "k",
                                "count": 2, "seed": 7})
            pair = resp.get("spop")
            self.assertEqual(len(pair), 2, resp)
            self.assertEqual(len(set(pair)), 2, resp)
            for member in pair:
                self.assertNotIn(member, store.smembers("k"))
            outcomes.append((popped, pair, store.smembers("k")))
        self.assertEqual(outcomes[0], outcomes[1])
        # Count 0 pops nothing; a count past the size pops the
        # whole set and deletes the key; a missing key answers
        # None / [].
        store = KVStore()
        store.apply({"op": "sadd", "key": "k",
                     "members": ["x", "y"]})
        resp = store.apply({"op": "spop", "key": "k",
                            "count": 0, "seed": 1})
        self.assertEqual(resp.get("spop"), [], resp)
        self.assertEqual(store.smembers("k"), ["x", "y"])
        resp = store.apply({"op": "spop", "key": "k",
                            "count": 10, "seed": 1})
        self.assertEqual(sorted(resp.get("spop")), ["x", "y"],
                         resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertEqual(store.key_type("k"), "none")
        resp = store.apply({"op": "spop", "key": "k", "seed": 1})
        self.assertIsNone(resp.get("spop"), resp)
        resp = store.apply({"op": "spop", "key": "k",
                            "count": 3, "seed": 1})
        self.assertEqual(resp.get("spop"), [], resp)

    def test_spop_wrongtype_bad_args_and_deadline(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"},
                    index=1)
        resp = store.apply({"op": "spop", "key": "s",
                            "seed": 1}, index=2)
        self.assertEqual(resp.get("status"), "spop_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("s"), "v")
        for bad in ({"count": -1, "seed": 1},
                    {"count": 1.5, "seed": 1},
                    {"count": True, "seed": 1},
                    {"seed": "x"}, {"seed": True}, {}):
            with self.assertRaises(ValueError):
                store.apply({"op": "spop", "key": "s", **bad},
                            index=2)
        # A pop that leaves members keeps the deadline; popping
        # the last member takes it with the key.
        store.apply({"op": "sadd", "key": "k",
                     "members": ["a", "b"]}, index=3)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=4)
        resp = store.apply({"op": "spop", "key": "k",
                            "seed": 3}, index=5)
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(len(store.smembers("k")), 1)
        store.expire_up_to(9)
        self.assertEqual(store.key_type("k"), "none")

    def test_srandmember_draws_without_removing(self):
        store = KVStore()
        self.assertIsNone(store.srandmember("nope"))
        self.assertEqual(store.srandmember("nope", 3), [])
        self.assertEqual(store.srandmember("nope", -3), [])
        store.apply({"op": "sadd", "key": "k",
                     "members": ["a", "b", "c"]})
        seen = {store.srandmember("k") for _ in range(100)}
        self.assertTrue(seen <= {"a", "b", "c"}, seen)
        self.assertGreater(len(seen), 1, seen)
        drawn = store.srandmember("k", 2)
        self.assertEqual(len(set(drawn)), 2, drawn)
        self.assertEqual(sorted(store.srandmember("k", 10)),
                         ["a", "b", "c"])
        self.assertEqual(store.srandmember("k", 0), [])
        drawn = store.srandmember("k", -10)
        self.assertEqual(len(drawn), 10, drawn)
        self.assertTrue(set(drawn) <= {"a", "b", "c"}, drawn)
        # Nothing was removed.
        self.assertEqual(store.smembers("k"), ["a", "b", "c"])
        store.apply({"op": "set", "key": "s", "value": "v"})
        with self.assertRaises(TypeError):
            store.srandmember("s")
        with self.assertRaises(TypeError):
            store.srandmember("s", 2)
        for bad in (1.5, "two", True):
            with self.assertRaises(ValueError):
                store.srandmember("k", bad)
            with self.assertRaises(ValueError):
                store.srandmember("nope", bad)


class TestSetPopCluster(unittest.TestCase):
    def test_spop_watch_dedup_wrongtype_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            write(addr, "sadd", key="k",
                  members=["a", "b", "c", "d"])
            resp = write(addr, "spop", key="k", count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            popped = resp.get("spop")
            self.assertEqual(len(set(popped)), 2, resp)
            resp = write(addr, "smembers", key="k")
            self.assertEqual(
                sorted(popped + resp.get("members")),
                ["a", "b", "c", "d"], resp)
            # Missing key and count 0 pop nothing.
            resp = write(addr, "spop", key="nope")
            self.assertIsNone(resp.get("spop"), resp)
            resp = write(addr, "spop", key="k", count=0)
            self.assertEqual(resp.get("spop"), [], resp)
            # Wrongtype fails its entry; bad counts log nothing.
            write(addr, "set", key="s", value="v")
            resp = write(addr, "spop", key="s")
            self.assertEqual(resp.get("status"), "spop_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            for bad in (-1, "x", 1.5, True):
                resp = write(addr, "spop", key="k", count=bad)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            # Popping the rest deletes the key.
            resp = write(addr, "spop", key="k", count=10)
            self.assertEqual(len(resp.get("spop")), 2, resp)
            self.assertTrue(resp.get("deleted"), resp)
            resp = write(addr, "type", key="k")
            self.assertEqual(resp.get("key_type"), "none", resp)
            # Dedup: a retry returns the first attempt's member
            # and pops nothing more.
            write(addr, "sadd", key="k", members=["x", "y", "z"])
            first = write(addr, "spop", key="k",
                          client_id="popper", request_id="1")
            retry = write(addr, "spop", key="k",
                          client_id="popper", request_id="1")
            self.assertEqual(first.get("spop"),
                             retry.get("spop"), retry)
            resp = write(addr, "scard", key="k")
            self.assertEqual(resp.get("scard"), 2, resp)
            # Events: sadd, partial pop, pop-the-rest del, sadd,
            # deduped pop; the missing/count-0/wrongtype/
            # bad-arg/retry writes fired nothing.
            deadline = time.monotonic() + 5.0
            while len(events) < 5 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual([e["op"] for e in events],
                             ["set", "set", "del", "set", "set"],
                             events)
        finally:
            cluster.stop_all()

    def test_srandmember_bad_args_wrongtype_and_stale(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            write(addr, "sadd", key="k",
                  members=["a", "b", "c"])
            resp = write(addr, "srandmember", key="k")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIn(resp.get("member"), ["a", "b", "c"],
                          resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = write(addr, "srandmember", key="k", count=10)
            self.assertEqual(sorted(resp.get("members")),
                             ["a", "b", "c"], resp)
            resp = write(addr, "srandmember", key="k", count=-5)
            self.assertEqual(len(resp.get("members")), 5, resp)
            resp = write(addr, "srandmember", key="k", count=0)
            self.assertEqual(resp.get("members"), [], resp)
            resp = write(addr, "srandmember", key="nope")
            self.assertIsNone(resp.get("member"), resp)
            resp = write(addr, "srandmember", key="nope",
                         count=3)
            self.assertEqual(resp.get("members"), [], resp)
            # Draws remove nothing.
            resp = write(addr, "scard", key="k")
            self.assertEqual(resp.get("scard"), 3, resp)
            write(addr, "set", key="s", value="v")
            for fields in ({"key": "s"}, {"key": "s", "count": 2},
                           {"key": "k", "count": "x"},
                           {"key": "k", "count": 1.5},
                           {"key": "k", "count": True}):
                resp = write(addr, "srandmember", **fields)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            # Stale srandmember from a follower lease.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id],
                             "srandmember", key="k", count=10,
                             stale_ok=True)
                if (sorted(resp.get("members") or [])
                        == ["a", "b", "c"]
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(sorted(resp.get("members") or []),
                             ["a", "b", "c"], resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.sadd("k", ["a", "b", "c", "d"])
                # Read-your-writes draw through the session.
                resp = session.srandmember("k", count=10)
                self.assertEqual(sorted(resp.get("members")),
                                 ["a", "b", "c", "d"], resp)
                resp = session.spop("k", count=2)
                popped = resp.get("spop")
                self.assertEqual(len(set(popped)), 2, resp)
                resp = session.smembers("k")
                self.assertEqual(
                    sorted(popped + resp.get("members")),
                    ["a", "b", "c", "d"], resp)
                replies = session.pipeline(
                    [{"op": "spop", "key": "k"},
                     {"op": "spop", "key": "k", "count": 0},
                     {"op": "spop", "key": "k", "count": -1},
                     {"op": "srandmember", "key": "k"}])
                self.assertIn(replies[0].get("spop"),
                              ["a", "b", "c", "d"], replies)
                self.assertEqual(replies[1].get("spop"), [],
                                 replies)
                # A bad count never goes on the wire, and a
                # read is not a pipeline op.
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("status"),
                                 "error", replies)
                resp = session.scard("k")
                self.assertEqual(resp.get("scard"), 1, resp)
            resp = client_srandmember(addr, "k", count=10)
            self.assertEqual(len(resp.get("members")), 1, resp)
            resp = client_spop(addr, "k", count=10)
            self.assertEqual(len(resp.get("spop")), 1, resp)
            self.assertTrue(resp.get("deleted"), resp)
            resp = client_spop(addr, "k")
            self.assertIsNone(resp.get("spop"), resp)
            resp = client_srandmember(addr, "k")
            self.assertIsNone(resp.get("member"), resp)
            host, port = addr
            write(addr, "sadd", key="c", members=["only"])
            for argv, expected in (
                    (["srandmember", "c"], "only"),
                    (["srandmember", "c", "5"], '["only"]'),
                    (["srandmember", "gone"], "(nil)"),
                    (["srandmember", "gone", "3"], "[]"),
                    (["spop", "c"], "only"),
                    (["spop", "c"], "(nil)"),
                    (["spop", "c", "3"], "[]")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
            # Dedup flags wire through the CLI: the same
            # client/request id pops once and prints the same
            # member twice.
            write(addr, "sadd", key="c", members=["m", "n"])
            outputs = []
            for _ in range(2):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", "spop", "c",
                     "--client-id", "cli-popper",
                     "--request-id", "1"],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                outputs.append(out.stdout.strip())
            self.assertEqual(outputs[0], outputs[1])
            self.assertIn(outputs[0], ("m", "n"))
            resp = write(addr, "scard", key="c")
            self.assertEqual(resp.get("scard"), 1, resp)
        finally:
            cluster.stop_all()


class TestSetMoveStore(unittest.TestCase):
    def test_move_forms(self):
        store = KVStore()
        store.apply({"op": "sadd", "key": "src",
                     "members": ["a", "b", ""]})
        # A move creates the destination; "" is a real member.
        resp = store.apply({"op": "smove", "key": "src",
                            "destination": "dst", "member": ""})
        self.assertEqual(resp.get("smove"), 1, resp)
        self.assertTrue(resp.get("added"), resp)
        self.assertFalse(resp.get("deleted"), resp)
        self.assertEqual(store.smembers("src"), ["a", "b"])
        self.assertEqual(store.smembers("dst"), [""])
        # Member already in the destination: still 1, the
        # destination gains nothing, the source still loses it.
        store.apply({"op": "sadd", "key": "dst",
                     "members": ["a"]})
        resp = store.apply({"op": "smove", "key": "src",
                            "destination": "dst", "member": "a"})
        self.assertEqual(resp.get("smove"), 1, resp)
        self.assertFalse(resp.get("added"), resp)
        self.assertEqual(store.smembers("src"), ["b"])
        self.assertEqual(store.smembers("dst"), ["", "a"])
        # Absent member and missing source answer 0 and create
        # nothing.
        resp = store.apply({"op": "smove", "key": "src",
                            "destination": "new", "member": "zz"})
        self.assertEqual(resp.get("smove"), 0, resp)
        self.assertEqual(store.key_type("new"), "none")
        resp = store.apply({"op": "smove", "key": "nope",
                            "destination": "new", "member": "b"})
        self.assertEqual(resp.get("smove"), 0, resp)
        self.assertEqual(store.key_type("new"), "none")
        # Moving the last member deletes the source.
        resp = store.apply({"op": "smove", "key": "src",
                            "destination": "dst", "member": "b"})
        self.assertEqual(resp.get("smove"), 1, resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertEqual(store.key_type("src"), "none")
        self.assertEqual(store.smembers("dst"), ["", "a", "b"])
        # Within one key: 1 when present, 0 when absent, and
        # the set is untouched either way.
        before = store.get("dst")
        resp = store.apply({"op": "smove", "key": "dst",
                            "destination": "dst", "member": "a"})
        self.assertEqual(resp.get("smove"), 1, resp)
        resp = store.apply({"op": "smove", "key": "dst",
                            "destination": "dst", "member": "zz"})
        self.assertEqual(resp.get("smove"), 0, resp)
        self.assertEqual(store.get("dst"), before)

    def test_wrongtype_bad_args_and_deadline(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"},
                    index=1)
        store.apply({"op": "sadd", "key": "src",
                     "members": ["a", "b"]}, index=2)
        # Non-set source fails; non-set destination fails only
        # when the member is there to move (Redis's order) —
        # an absent member answers 0 without checking it.
        resp = store.apply({"op": "smove", "key": "s",
                            "destination": "dst", "member": "a"},
                           index=3)
        self.assertEqual(resp.get("status"), "smove_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        resp = store.apply({"op": "smove", "key": "src",
                            "destination": "s", "member": "a"},
                           index=4)
        self.assertEqual(resp.get("status"), "smove_failed",
                         resp)
        self.assertEqual(store.smembers("src"), ["a", "b"])
        self.assertEqual(store.get("s"), "v")
        resp = store.apply({"op": "smove", "key": "src",
                            "destination": "s", "member": "zz"},
                           index=5)
        self.assertEqual(resp.get("smove"), 0, resp)
        resp = store.apply({"op": "smove", "key": "nope",
                            "destination": "s", "member": "a"},
                           index=6)
        self.assertEqual(resp.get("smove"), 0, resp)
        for bad in ({"destination": 1, "member": "a"},
                    {"member": "a"},
                    {"destination": "dst", "member": 1},
                    {"destination": "dst"}):
            with self.assertRaises(ValueError):
                store.apply({"op": "smove", "key": "src", **bad},
                            index=7)
        # Both deadlines survive a move that leaves members in
        # the source and adds to an existing destination.
        store.apply({"op": "sadd", "key": "dst",
                     "members": ["z"]}, index=8)
        store.apply({"op": "expire", "key": "src",
                     "ttl_entries": 5}, index=9)
        store.apply({"op": "expire", "key": "dst",
                     "ttl_entries": 5}, index=10)
        resp = store.apply({"op": "smove", "key": "src",
                            "destination": "dst", "member": "a"},
                           index=11)
        self.assertEqual(resp.get("smove"), 1, resp)
        # Deadlines are index 14 (src) and 15 (dst): both
        # survived the move at index 11 unchanged.
        store.expire_up_to(13)
        self.assertEqual(store.smembers("src"), ["b"])
        self.assertEqual(store.smembers("dst"), ["a", "z"])
        store.expire_up_to(14)
        self.assertEqual(store.key_type("src"), "none")
        self.assertEqual(store.key_type("dst"), "set")
        store.expire_up_to(15)
        self.assertEqual(store.key_type("dst"), "none")


class TestSetMoveCluster(unittest.TestCase):
    def test_move_watch_dedup_wrongtype_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("s:", events.append, prefix=True)
            write(addr, "sadd", key="s:src",
                  members=["a", "b", "c"])
            resp = write(addr, "smove", key="s:src",
                         destination="s:dst", member="a")
            self.assertEqual(resp.get("smove"), 1, resp)
            resp = write(addr, "smembers", key="s:dst")
            self.assertEqual(resp.get("members"), ["a"], resp)
            # Absent member / missing source / same key.
            resp = write(addr, "smove", key="s:src",
                         destination="s:dst", member="zz")
            self.assertEqual(resp.get("smove"), 0, resp)
            resp = write(addr, "smove", key="s:nope",
                         destination="s:dst", member="b")
            self.assertEqual(resp.get("smove"), 0, resp)
            resp = write(addr, "smove", key="s:src",
                         destination="s:src", member="b")
            self.assertEqual(resp.get("smove"), 1, resp)
            # Wrongtype both ways; bad args log nothing.
            write(addr, "set", key="s:str", value="v")
            for fields in ({"key": "s:str",
                            "destination": "s:dst",
                            "member": "a"},
                           {"key": "s:src",
                            "destination": "s:str",
                            "member": "b"}):
                resp = write(addr, "smove", **fields)
                self.assertEqual(resp.get("status"),
                                 "smove_failed", resp)
                self.assertEqual(resp.get("reason"),
                                 "wrongtype", resp)
            for fields in ({"key": "s:src", "member": "b"},
                           {"key": "s:src",
                            "destination": "s:dst"},
                           {"key": "s:src",
                            "destination": 1, "member": "b"},
                           {"key": "s:src",
                            "destination": "s:dst",
                            "member": 1}):
                resp = write(addr, "smove", **fields)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            resp = write(addr, "smembers", key="s:src")
            self.assertEqual(resp.get("members"), ["b", "c"],
                             resp)
            # Dedup: a retry returns the first attempt's 1 and
            # moves nothing more, even after the member is put
            # back in the source.
            first = write(addr, "smove", key="s:src",
                          destination="s:dst", member="b",
                          client_id="mover", request_id="1")
            self.assertEqual(first.get("smove"), 1, first)
            write(addr, "sadd", key="s:src", members=["b"])
            retry = write(addr, "smove", key="s:src",
                          destination="s:dst", member="b",
                          client_id="mover", request_id="1")
            self.assertEqual(retry.get("smove"), 1, retry)
            resp = write(addr, "smembers", key="s:src")
            self.assertEqual(resp.get("members"), ["b", "c"],
                             resp)
            # Moving the rest out deletes the source.
            write(addr, "smove", key="s:src",
                  destination="s:dst", member="b")
            resp = write(addr, "smove", key="s:src",
                         destination="s:dst", member="c")
            self.assertTrue(resp.get("deleted"), resp)
            resp = write(addr, "type", key="s:src")
            self.assertEqual(resp.get("key_type"), "none", resp)
            resp = write(addr, "smembers", key="s:dst")
            self.assertEqual(resp.get("members"),
                             ["a", "b", "c"], resp)
            # Events, destination before source per move: sadd
            # src; move a (dst set, src set); set s:str; move b
            # (dst set, src set); sadd b back; move b again
            # (src set only — dst already held it); move c
            # (dst set, src del). The 0/same-key/wrongtype/
            # bad-arg/retry writes fired nothing.
            deadline = time.monotonic() + 5.0
            while len(events) < 10 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual(
                [(e["key"], e["op"]) for e in events],
                [("s:src", "set"),
                 ("s:dst", "set"), ("s:src", "set"),
                 ("s:str", "set"),
                 ("s:dst", "set"), ("s:src", "set"),
                 ("s:src", "set"),
                 ("s:src", "set"),
                 ("s:dst", "set"), ("s:src", "del")],
                events)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.sadd("src", ["a", "b", "c"])
                resp = session.smove("src", "dst", "a")
                self.assertEqual(resp.get("smove"), 1, resp)
                # Read-your-writes through the session.
                resp = session.smembers("dst")
                self.assertEqual(resp.get("members"), ["a"],
                                 resp)
                resp = session.smove("src", "dst", "zz")
                self.assertEqual(resp.get("smove"), 0, resp)
                replies = session.pipeline(
                    [{"op": "smove", "key": "src",
                      "destination": "dst", "member": "b"},
                     {"op": "smove", "key": "src",
                      "destination": "src", "member": "c"},
                     {"op": "smove", "key": "src",
                      "destination": "dst"},
                     {"op": "smove", "key": "src",
                      "member": "c"}])
                self.assertEqual(replies[0].get("smove"), 1,
                                 replies)
                self.assertEqual(replies[1].get("smove"), 1,
                                 replies)
                # Malformed ops never go on the wire.
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(replies[3].get("status"),
                                 "error", replies)
                resp = session.smembers("src")
                self.assertEqual(resp.get("members"), ["c"],
                                 resp)
            resp = client_smove(addr, "src", "dst", "c")
            self.assertEqual(resp.get("smove"), 1, resp)
            self.assertTrue(resp.get("deleted"), resp)
            resp = client_smove(addr, "src", "dst", "c")
            self.assertEqual(resp.get("smove"), 0, resp)
            host, port = addr
            write(addr, "sadd", key="c", members=["only"])
            for argv, expected in (
                    (["smove", "c", "d", "only"], "1"),
                    (["smove", "c", "d", "only"], "0"),
                    (["smove", "d", "d", "only"], "1")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
            # Dedup flags wire through the CLI: the same
            # client/request id moves once and prints 1 twice.
            write(addr, "sadd", key="c", members=["m", "n"])
            outputs = []
            for _ in range(2):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", "smove", "c",
                     "d", "m",
                     "--client-id", "cli-mover",
                     "--request-id", "1"],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                outputs.append(out.stdout.strip())
            self.assertEqual(outputs, ["1", "1"])
            resp = write(addr, "smembers", key="c")
            self.assertEqual(resp.get("members"), ["n"], resp)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
