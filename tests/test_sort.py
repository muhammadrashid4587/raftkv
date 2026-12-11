"""Tests for raftkv SORT (v0.119.0).

``sort key [BY pattern] [LIMIT offset count] [GET pattern ...]
[ASC|DESC] [ALPHA]`` orders the members of the sorted set at a
key, Redis SORT in its read-only form: no STORE (this store has
no list type to store into, and no list or set type to sort —
a geo set sorts by its members, as TYPE calls it a zset).
Numeric by member value by default, lexicographic under ALPHA,
weighted by a BY pattern's external keys (``key->field`` reads a
hash field, ``nosort`` keeps score order), windowed by LIMIT,
expanded through GET patterns (``#`` is the member itself).
It rides the ReadIndex/lease path like a get, so it is not a
pipeline op.
"""

import json
import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import sort as client_sort
from raftkv.store import KVStore


def sort_req(addr, key="people", **extra):
    msg = {"type": "client", "op": "sort", "key": key}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def seed_people(store):
    store.apply({"op": "zadd", "key": "people",
                 "pairs": [["amy", 3], ["bob", 1], ["cy", 2]]})
    store.apply({"op": "set", "key": "age:amy", "value": "30"})
    store.apply({"op": "set", "key": "age:bob", "value": "25"})
    store.apply({"op": "hset", "key": "obj:amy",
                 "pairs": [["name", "Amy"], ["age", "30"]]})
    store.apply({"op": "hset", "key": "obj:bob",
                 "pairs": [["name", "Bob"], ["age", "25"]]})
    return store


class TestSortStore(unittest.TestCase):
    def test_numeric_alpha_desc_nosort_and_missing(self):
        store = KVStore()
        self.assertEqual(store.sort("nope"), [])
        store.apply({"op": "zadd", "key": "nums",
                     "pairs": [["10", 1], ["2", 2], ["-3", 3],
                               ["2.5", 4]]})
        self.assertEqual(store.sort("nums"),
                         ["-3", "2", "2.5", "10"])
        self.assertEqual(store.sort("nums", desc=True),
                         ["10", "2.5", "2", "-3"])
        self.assertEqual(store.sort("nums", alpha=True),
                         ["-3", "10", "2", "2.5"])
        # nosort answers in score order, desc/alpha ignored.
        self.assertEqual(store.sort("nums", by="nosort"),
                         ["10", "2", "-3", "2.5"])
        self.assertEqual(
            store.sort("nums", by="NOSORT", desc=True),
            ["10", "2", "-3", "2.5"])
        # Equal weights tie-break by member name.
        store.apply({"op": "zadd", "key": "ties",
                     "pairs": [["1.0", 0], ["1", 0], ["01", 0]]})
        self.assertEqual(store.sort("ties"), ["01", "1", "1.0"])

    def test_by_get_limit_and_hash_patterns(self):
        store = seed_people(KVStore())
        # cy has no age key: a miss weighs 0, so cy sorts first.
        self.assertEqual(store.sort("people", by="age:*"),
                         ["cy", "bob", "amy"])
        self.assertEqual(
            store.sort("people", by="age:*", desc=True),
            ["amy", "bob", "cy"])
        # ALPHA compares the BY values as strings; a miss is "".
        self.assertEqual(
            store.sort("people", by="age:*", alpha=True),
            ["cy", "bob", "amy"])
        # Hash-field weights and GET expansion, flat, None on
        # a miss, # the member itself.
        self.assertEqual(
            store.sort("people", by="obj:*->age",
                       get=["#", "obj:*->name", "age:*",
                            "missing:*"]),
            ["cy", None, None, None,
             "bob", "Bob", "25", None,
             "amy", "Amy", "30", None])
        # LIMIT windows after ordering, before GET; a negative
        # count means all from the offset.
        self.assertEqual(
            store.sort("people", alpha=True, limit_offset=1,
                       limit_count=1), ["bob"])
        self.assertEqual(
            store.sort("people", alpha=True, limit_offset=1,
                       limit_count=-1), ["bob", "cy"])
        self.assertEqual(
            store.sort("people", alpha=True, limit_offset=9,
                       limit_count=5), [])
        self.assertEqual(
            store.sort("people", alpha=True, limit_offset=0,
                       limit_count=0), [])
        # A non-numeric BY weight weighs 0, like a miss.
        store.apply({"op": "set", "key": "age:cy",
                     "value": "old"})
        self.assertEqual(store.sort("people", by="age:*"),
                         ["cy", "bob", "amy"])

    def test_wrongtype_non_numeric_geo_and_bad_args(self):
        store = seed_people(KVStore())
        # Non-numeric members under a numeric sort error.
        with self.assertRaises(ValueError):
            store.sort("people")
        for op, fields in (
                ("set", {"key": "s", "value": "x"}),
                ("hset", {"key": "h", "pairs": [["f", "v"]]})):
            store.apply({"op": op, **fields})
            with self.assertRaises(TypeError):
                store.sort(fields["key"], alpha=True)
        # A geo set sorts by its members (TYPE calls it zset);
        # nosort is member-name order, it stores no scores.
        store.apply({"op": "geoadd", "key": "cities",
                     "members": [[13.36, 38.11, "Palermo"],
                                 [15.08, 37.5, "Catania"]]})
        self.assertEqual(store.sort("cities", alpha=True),
                         ["Catania", "Palermo"])
        self.assertEqual(store.sort("cities", by="nosort"),
                         ["Catania", "Palermo"])
        for kwargs in ({"by": ""}, {"by": 1},
                       {"get": "age:*"}, {"get": [""]},
                       {"get": [1]}, {"get": ["x"] * 1001},
                       {"desc": "yes"}, {"alpha": 1},
                       {"limit_offset": 0},
                       {"limit_count": 1},
                       {"limit_offset": -1, "limit_count": 1},
                       {"limit_offset": True, "limit_count": 1},
                       {"limit_offset": 0, "limit_count": "1"}):
            with self.assertRaises(ValueError, msg=kwargs):
                store.sort("people", **{"alpha": True, **kwargs})


class TestSortCluster(unittest.TestCase):
    def test_sort_bad_args_wrongtype_and_follower(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            write(addr, "zadd", key="people",
                  pairs=[["amy", 3], ["bob", 1], ["cy", 2]])
            write(addr, "set", key="age:amy", value="30")
            write(addr, "set", key="age:bob", value="25")
            write(addr, "set", key="plain", value="x")
            resp = sort_req(addr, by="age:*")
            self.assertEqual(resp.get("members"),
                             ["cy", "bob", "amy"], resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            self.assertEqual(
                sort_req(addr, alpha=True, desc=True)
                .get("members"), ["cy", "bob", "amy"])
            self.assertEqual(sort_req(addr, "nope")
                             .get("members"), [])
            # Wrong type and non-numeric members are errors,
            # and a read appends no log entry either way.
            before = len(leader.log)
            for key, extra in (("plain", {"alpha": True}),
                               ("people", {})):
                resp = sort_req(addr, key, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            # Bad options are client errors before anything
            # is served.
            for extra in ({"by": ""}, {"by": 1},
                          {"get": "age:*"}, {"get": [""]},
                          {"get": ["x"] * 1001},
                          {"desc": "yes"}, {"alpha": 1},
                          {"limit_offset": 0},
                          {"limit_offset": -1,
                           "limit_count": 1},
                          {"limit_offset": True,
                           "limit_count": 1},
                          {"limit_offset": 0,
                           "limit_count": "1"}):
                resp = sort_req(addr, **{"alpha": True, **extra})
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(len(leader.log), before)
            # A follower redirects (client_request follows).
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = sort_req(cluster.addrs[follower],
                            alpha=True)
            self.assertEqual(resp.get("members"),
                             ["amy", "bob", "cy"], resp)
        finally:
            cluster.stop_all()

    def test_stale_sort_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            write(cluster.addrs[leader.id], "zadd", key="nums",
                  pairs=[["10", 0], ["2", 0]])
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = sort_req(cluster.addrs[follower.id],
                                "nums", stale_ok=True)
                if (resp.get("members")
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"), ["2", "10"],
                             resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_pipeline_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.zadd("people",
                             {"amy": 3, "bob": 1, "cy": 2})
                session.set("age:amy", "30")
                session.set("age:bob", "25")
                # Read-your-writes through the session.
                self.assertEqual(
                    session.sort("people", by="age:*")
                    .get("members"), ["cy", "bob", "amy"])
                self.assertEqual(
                    session.sort("people", alpha=True,
                                 limit=(1, -1),
                                 get=["#", "age:*"])
                    .get("members"),
                    ["bob", "25", "cy", None])
                self.assertEqual(
                    session.sort("people").get("status"),
                    "error")
                # Reads are not pipeline ops.
                replies = session.pipeline([
                    {"op": "sort", "key": "people",
                     "alpha": True},
                    {"op": "set", "key": "x", "value": "1"},
                ])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies)
                self.assertEqual(replies[1].get("status"),
                                 "ok", replies)
            self.assertEqual(
                client_sort(addr, "people", by="age:*",
                            desc=True).get("members"),
                ["amy", "bob", "cy"])
            host, port = addr
            for argv, expected, code in (
                    (["sort", "people", "--by", "age:*"],
                     ["cy", "bob", "amy"], 0),
                    (["sort", "people", "--alpha", "--desc",
                      "--limit", "0", "2",
                      "--get", "#", "--get", "age:*"],
                     ["cy", None, "bob", "25"], 0),
                    (["sort", "nope"], [], 0),
                    (["sort", "people"], None, 1)):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, code,
                                 (argv, out.stdout, out.stderr))
                if expected is not None:
                    self.assertEqual(
                        json.loads(out.stdout), expected, argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
