"""Tests for raftkv SORT (v0.119.0, STORE in v0.128.0, list
source in v0.129.0, SORT_RO in v0.141.0).

``sort key [BY pattern] [LIMIT offset count] [GET pattern ...]
[ASC|DESC] [ALPHA] [STORE destination]`` orders the elements
of the list / members of the sorted set at a key, Redis SORT
(a geo set sorts by its members, as TYPE calls it a zset; a
list keeps its duplicates). Numeric by member value by
default, lexicographic under ALPHA, weighted by a BY
pattern's external keys (``key->field`` reads a hash field,
``nosort`` keeps the source's own order), windowed by
LIMIT, expanded through GET patterns (``#`` is the member
itself). Without STORE it rides the ReadIndex/lease path like
a get and is not a pipeline op; with STORE it is a log write
that lands the ordered result at the destination as a list —
a GET miss stored as an empty string, an empty result deleting
the destination — and answers how many elements were stored.
SORT_RO is the read-only form: the same ordering and options
with no STORE — the wire op refuses a destination outright,
Session/module/store forms take no store parameter, the CLI
has no --store flag, and it is never a pipeline op.
"""

import json
import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import sort as client_sort
from raftkv.client import sort_ro as client_sort_ro
from raftkv.store import KVStore


def sort_req(addr, key="people", **extra):
    msg = {"type": "client", "op": "sort", "key": key}
    msg.update(extra)
    return client_request(addr, msg)


def sort_ro_req(addr, key="people", **extra):
    msg = {"type": "client", "op": "sort_ro", "key": key}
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


    def test_sort_ro_store_level(self):
        store = seed_people(KVStore())
        # Same ordering/options as the sort read form,
        # accessed collection included.
        accessed = set()
        self.assertEqual(
            store.sort_ro("people", by="age:*",
                          get=["#", "age:*"],
                          accessed=accessed),
            ["cy", None, "bob", "25", "amy", "30"])
        self.assertEqual(accessed,
                         {"age:amy", "age:bob", "age:cy"})
        self.assertEqual(store.sort_ro("nope"), [])
        self.assertEqual(
            store.sort_ro("people", alpha=True, desc=True,
                          limit_offset=0, limit_count=2),
            ["cy", "bob"])
        # No store parameter exists to pass, and a
        # hand-built log command naming sort_ro is unknown:
        # the read form never logs and never writes.
        with self.assertRaises(TypeError):
            store.sort_ro("people", alpha=True, store="out")
        with self.assertRaises(ValueError):
            store.apply({"op": "sort_ro", "key": "people",
                         "alpha": True, "store": "out"})
        self.assertNotIn("out", store.items())
        # Wrongtype / non-numeric / bad args error exactly
        # like sort.
        with self.assertRaises(ValueError):
            store.sort_ro("people")
        store.apply({"op": "set", "key": "plain",
                     "value": "x"})
        with self.assertRaises(TypeError):
            store.sort_ro("plain", alpha=True)
        with self.assertRaises(ValueError):
            store.sort_ro("people", by="")

    def test_store_into_list(self):
        store = seed_people(KVStore())
        # BY ordering lands as a list; the count is the reply.
        result = store.apply({"op": "sort", "key": "people",
                              "by": "age:*", "store": "out"})
        self.assertEqual(result.get("status"), "ok", result)
        self.assertEqual(result.get("sort"), 3, result)
        self.assertEqual(store.key_type("out"), "list")
        self.assertEqual(store.lrange("out", 0, -1),
                         ["cy", "bob", "amy"])
        # The source is untouched, and the destination joins
        # the sorted key index.
        self.assertEqual(store.sort("people", alpha=True),
                         ["amy", "bob", "cy"])
        self.assertIn("out", store.keys()[0])
        # GET expansion stores flat, a miss as an empty string,
        # and the count is the expanded count.
        result = store.apply(
            {"op": "sort", "key": "people", "alpha": True,
             "get": ["#", "age:*"], "store": "out"})
        self.assertEqual(result.get("sort"), 6, result)
        self.assertEqual(store.lrange("out", 0, -1),
                         ["amy", "30", "bob", "25", "cy", ""])
        # LIMIT windows what is stored; DESC reverses it.
        result = store.apply(
            {"op": "sort", "key": "people", "alpha": True,
             "desc": True, "limit_offset": 1, "limit_count": 1,
             "store": "out"})
        self.assertEqual(result.get("sort"), 1, result)
        self.assertEqual(store.lrange("out", 0, -1), ["bob"])
        # Overwriting any kind clears the destination's
        # deadline, like a fresh set.
        store.apply({"op": "set", "key": "out", "value": "old"})
        store.apply({"op": "expire", "key": "out",
                     "ttl_entries": 5}, index=2)
        store.apply({"op": "sort", "key": "people",
                     "alpha": True, "store": "out"})
        self.assertEqual(store.ttl("out", 3), (-1, None))
        store.expire_up_to(100)
        self.assertEqual(store.lrange("out", 0, -1),
                         ["amy", "bob", "cy"])
        # An empty result deletes the destination outright,
        # deadline and all; with no destination to delete it
        # changes nothing and says so.
        result = store.apply({"op": "sort", "key": "nope",
                              "store": "out"})
        self.assertEqual(result.get("sort"), 0, result)
        self.assertTrue(result.get("deleted"), result)
        self.assertIsNone(store.get("out"))
        self.assertNotIn("out", store.keys()[0])
        result = store.apply({"op": "sort", "key": "nope",
                              "store": "out"})
        self.assertEqual(result.get("sort"), 0, result)
        self.assertFalse(result.get("deleted"), result)
        # A LIMIT window past the end is empty the same way.
        store.apply({"op": "set", "key": "out", "value": "old"})
        result = store.apply(
            {"op": "sort", "key": "people", "alpha": True,
             "limit_offset": 9, "limit_count": 5,
             "store": "out"})
        self.assertEqual(result.get("sort"), 0, result)
        self.assertIsNone(store.get("out"))
        # The destination may be the source itself: the
        # ordering is computed before anything is written.
        result = store.apply({"op": "sort", "key": "people",
                              "by": "age:*", "store": "people"})
        self.assertEqual(result.get("sort"), 3, result)
        self.assertEqual(store.key_type("people"), "list")
        self.assertEqual(store.lrange("people", 0, -1),
                         ["cy", "bob", "amy"])
        # Wrong type and non-numeric members fail at apply
        # time, writing nothing.
        store = seed_people(KVStore())
        store.apply({"op": "set", "key": "plain", "value": "x"})
        store.apply({"op": "set", "key": "out", "value": "old"})
        result = store.apply({"op": "sort", "key": "plain",
                              "alpha": True, "store": "out"})
        self.assertEqual(result.get("status"), "sort_failed",
                         result)
        self.assertEqual(result.get("reason"), "wrongtype",
                         result)
        self.assertEqual(store.get("out"), "old")
        result = store.apply({"op": "sort", "key": "people",
                              "store": "out"})
        self.assertEqual(result.get("status"), "sort_failed",
                         result)
        self.assertEqual(result.get("reason"), "not_a_number",
                         result)
        self.assertEqual(store.get("out"), "old")
        # A BY/GET pattern naming a list misses instead of
        # reading its blob (sorting the list itself is
        # test_list_source below).
        store.apply({"op": "rpush", "key": "lst",
                     "elements": ["b", "a"]})
        self.assertEqual(
            store.sort("people", alpha=True, get=["lst"]),
            [None, None, None])
        # Bad options in a hand-built entry raise, and so
        # does a sort entry with no store at all.
        for command in ({"op": "sort", "key": "people",
                         "alpha": True},
                        {"op": "sort", "key": "people",
                         "store": 1},
                        {"op": "sort", "key": "people",
                         "store": "out", "by": ""},
                        {"op": "sort", "key": "people",
                         "store": "out", "limit_offset": 0}):
            with self.assertRaises(ValueError, msg=command):
                store.apply(command)


    def test_list_source(self):
        store = seed_people(KVStore())
        store.apply({"op": "rpush", "key": "nums",
                     "elements": ["10", "2", "-3", "2", "2.5"]})
        # Numeric by element value; duplicates are kept.
        self.assertEqual(store.sort("nums"),
                         ["-3", "2", "2", "2.5", "10"])
        self.assertEqual(store.sort("nums", desc=True),
                         ["10", "2.5", "2", "2", "-3"])
        self.assertEqual(store.sort("nums", alpha=True),
                         ["-3", "10", "2", "2", "2.5"])
        # nosort answers in list order, desc/alpha ignored.
        self.assertEqual(store.sort("nums", by="nosort"),
                         ["10", "2", "-3", "2", "2.5"])
        self.assertEqual(
            store.sort("nums", by="NOSORT", desc=True,
                       alpha=True),
            ["10", "2", "-3", "2", "2.5"])
        # BY / GET / LIMIT work over list elements exactly as
        # over sorted-set members.
        store.apply({"op": "rpush", "key": "names",
                     "elements": ["cy", "amy", "bob", "amy"]})
        self.assertEqual(store.sort("names", by="age:*"),
                         ["cy", "bob", "amy", "amy"])
        self.assertEqual(
            store.sort("names", alpha=True, limit_offset=1,
                       limit_count=2, get=["#", "age:*"]),
            ["amy", "30", "bob", "25"])
        # A non-numeric element under a numeric sort errors,
        # writing nothing through STORE either.
        with self.assertRaises(ValueError):
            store.sort("names")
        store.apply({"op": "set", "key": "out", "value": "old"})
        result = store.apply({"op": "sort", "key": "names",
                              "store": "out"})
        self.assertEqual(result.get("status"), "sort_failed",
                         result)
        self.assertEqual(result.get("reason"),
                         "not_a_number", result)
        self.assertEqual(store.get("out"), "old")
        # STORE from a list lands a list; the destination may
        # be the source itself, re-sorting it in place — so
        # the list SORT STORE produces can be sorted again.
        result = store.apply({"op": "sort", "key": "names",
                              "by": "age:*", "store": "names"})
        self.assertEqual(result.get("sort"), 4, result)
        self.assertEqual(store.key_type("names"), "list")
        self.assertEqual(store.lrange("names", 0, -1),
                         ["cy", "bob", "amy", "amy"])
        result = store.apply(
            {"op": "sort", "key": "names", "alpha": True,
             "desc": True, "store": "out"})
        self.assertEqual(result.get("sort"), 4, result)
        self.assertEqual(store.lrange("out", 0, -1),
                         ["cy", "bob", "amy", "amy"])
        # A LIMIT window past the end of a list is empty and
        # deletes the destination, as for a sorted set.
        result = store.apply(
            {"op": "sort", "key": "names", "alpha": True,
             "limit_offset": 9, "limit_count": 5,
             "store": "out"})
        self.assertEqual(result.get("sort"), 0, result)
        self.assertTrue(result.get("deleted"), result)
        self.assertIsNone(store.get("out"))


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

    def test_store_write_dedup_watch_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("out", events.append)
            write(addr, "zadd", key="people",
                  pairs=[["amy", 3], ["bob", 1], ["cy", 2]])
            write(addr, "set", key="age:amy", value="30")
            write(addr, "set", key="age:bob", value="25")
            # STORE is a log write answering the stored count;
            # the result reads back as a list.
            resp = sort_req(addr, by="age:*", store="out",
                            client_id="s1", request_id="r1")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("sort"), 3, resp)
            self.assertIsNotNone(resp.get("index"), resp)
            with Session(addr) as session:
                self.assertEqual(
                    session.lrange("out", 0, -1)
                    .get("elements"), ["cy", "bob", "amy"])
                self.assertEqual(
                    session.sort("people", alpha=True,
                                 store="out").get("sort"), 3)
                self.assertEqual(
                    session.lrange("out", 0, -1)
                    .get("elements"), ["amy", "bob", "cy"])
            # A dedup retry returns the first count and does
            # not store again over a changed source.
            write(addr, "zadd", key="people",
                  pairs=[["dan", 4]])
            retry = sort_req(addr, by="age:*", store="out",
                             client_id="s1", request_id="r1")
            self.assertEqual(retry.get("sort"), 3, retry)
            self.assertEqual(retry.get("index"),
                             resp.get("index"))
            entries = [e for e in leader.log
                       if e["command"].get("request_id") == "r1"]
            self.assertEqual(len(entries), 1)
            with Session(addr) as session:
                self.assertEqual(
                    session.lrange("out", 0, -1)
                    .get("elements"), ["amy", "bob", "cy"])
            # Wrong type / non-numeric fail as committed
            # entries, writing nothing; bad options are client
            # errors logging nothing.
            write(addr, "set", key="plain", value="x")
            resp = sort_req(addr, "plain", alpha=True,
                            store="out")
            self.assertEqual(resp.get("status"), "sort_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            resp = sort_req(addr, store="out")
            self.assertEqual(resp.get("status"), "sort_failed",
                             resp)
            self.assertEqual(resp.get("reason"),
                             "not_a_number", resp)
            before = len(leader.log)
            for extra in ({"store": 1}, {"store": "out",
                                         "by": ""},
                          {"store": "out", "desc": "yes"},
                          {"store": "out",
                           "limit_offset": 0}):
                resp = sort_req(addr, **{"alpha": True,
                                         **extra})
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(len(leader.log), before)
            # An empty result deletes the destination; a
            # second empty store changes and fires nothing.
            resp = sort_req(addr, "nope", store="out")
            self.assertEqual(resp.get("sort"), 0, resp)
            self.assertTrue(resp.get("deleted"), resp)
            resp = sort_req(addr, "nope", store="out")
            self.assertEqual(resp.get("sort"), 0, resp)
            self.assertFalse(resp.get("deleted"), resp)
            # Watch: set, set, then one del — the failed and
            # no-change stores fired nothing.
            self.assertEqual(
                [e["op"] for e in events
                 if e.get("index") is not None],
                ["set", "set", "del"], events)
            # Module, pipeline (store required), and CLI.
            self.assertEqual(
                client_sort(addr, "people", alpha=True,
                            store="out").get("sort"), 4)
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "sort", "key": "people",
                     "alpha": True, "store": "pipeout"},
                    {"op": "sort", "key": "people",
                     "alpha": True},
                    {"op": "sort", "key": "people",
                     "store": 1},
                ])
                self.assertEqual(replies[0].get("sort"), 4,
                                 replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "error", replies)
                self.assertEqual(
                    session.lrange("pipeout", 0, -1)
                    .get("elements"),
                    ["amy", "bob", "cy", "dan"])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "sort", "people",
                 "--alpha", "--store", "cliout",
                 "--client-id", "cli1", "--request-id", "c1"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(out.stdout.strip(), "4")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "lrange",
                 "cliout", "0", "-1"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(json.loads(out.stdout),
                             ["amy", "bob", "cy", "dan"])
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


    def test_list_source_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            write(addr, "rpush", key="nums",
                  elements=["10", "2", "-3", "2"])
            write(addr, "rpush", key="names",
                  elements=["cy", "amy", "bob"])
            write(addr, "set", key="age:amy", value="30")
            write(addr, "set", key="age:bob", value="25")
            # Read form over a list, duplicates kept, no log
            # entry appended; non-numeric elements error.
            before = len(leader.log)
            resp = sort_req(addr, "nums")
            self.assertEqual(resp.get("members"),
                             ["-3", "2", "2", "10"], resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            self.assertEqual(
                sort_req(addr, "names", by="nosort")
                .get("members"), ["cy", "amy", "bob"])
            self.assertEqual(sort_req(addr, "names")
                             .get("status"), "error")
            self.assertEqual(len(leader.log), before)
            # Session read-your-writes, STORE from a list, and
            # re-sorting the stored list in place.
            with Session(addr) as session:
                self.assertEqual(
                    session.sort("names", by="age:*")
                    .get("members"), ["cy", "bob", "amy"])
                self.assertEqual(
                    session.sort("names", by="age:*",
                                 store="out").get("sort"), 3)
                self.assertEqual(
                    session.sort("out", alpha=True,
                                 store="out").get("sort"), 3)
                self.assertEqual(
                    session.lrange("out", 0, -1)
                    .get("elements"), ["amy", "bob", "cy"])
                replies = session.pipeline([
                    {"op": "sort", "key": "nums",
                     "store": "pipeout"}])
                self.assertEqual(replies[0].get("sort"), 4,
                                 replies)
                self.assertEqual(
                    session.lrange("pipeout", 0, -1)
                    .get("elements"), ["-3", "2", "2", "10"])
            self.assertEqual(
                client_sort(addr, "nums", desc=True)
                .get("members"), ["10", "2", "2", "-3"])
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "sort", "names",
                 "--by", "age:*"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(json.loads(out.stdout),
                             ["cy", "bob", "amy"])
        finally:
            cluster.stop_all()


    def test_sort_ro_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("out", events.append)
            write(addr, "zadd", key="people",
                  pairs=[["amy", 3], ["bob", 1], ["cy", 2]])
            write(addr, "set", key="age:amy", value="30")
            write(addr, "set", key="age:bob", value="25")
            write(addr, "set", key="plain", value="x")
            write(addr, "set", key="out", value="keep")
            events.clear()
            # Read form: same ordering/options as sort, a
            # read_index, and no log entry appended.
            before = len(leader.log)
            resp = sort_ro_req(addr, by="age:*",
                               get=["#", "age:*"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             ["cy", None, "bob", "25",
                              "amy", "30"], resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            self.assertEqual(
                sort_ro_req(addr, alpha=True, desc=True,
                            limit_offset=0, limit_count=2)
                .get("members"), ["cy", "bob"])
            self.assertEqual(sort_ro_req(addr, "nope")
                             .get("members"), [])
            # STORE is refused honestly — string destination
            # or not — before anything is served or logged:
            # the destination keeps its value, no watch event
            # fires, and the log does not grow.
            for extra in ({"store": "out"}, {"store": 1},
                          {"store": "people"}):
                resp = sort_ro_req(addr, **{"alpha": True,
                                            **extra})
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                self.assertIn("read-only",
                              resp.get("error", ""), resp)
            # Wrongtype, non-numeric, and bad options error
            # like sort, still logging nothing.
            for key, extra in (("plain", {"alpha": True}),
                               ("people", {}),
                               ("people", {"by": ""}),
                               ("people", {"desc": "yes"}),
                               ("people",
                                {"limit_offset": 0})):
                resp = sort_ro_req(addr, key, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (key, extra, resp))
            self.assertEqual(len(leader.log), before)
            self.assertEqual(
                [e for e in events
                 if e.get("index") is not None], [], events)
            with Session(addr) as session:
                self.assertEqual(session.get("out")
                                 .get("value"), "keep")
                # Session form: read-your-writes, and no
                # store parameter to pass.
                session.zadd("crew", {"amy": 1, "bob": 2})
                self.assertEqual(
                    session.sort_ro("crew", alpha=True)
                    .get("members"), ["amy", "bob"])
                with self.assertRaises(TypeError):
                    session.sort_ro("people", alpha=True,
                                    store="out")
                # Never a pipeline op, STORE or not; the
                # ops around it still run.
                replies = session.pipeline([
                    {"op": "sort_ro", "key": "people",
                     "alpha": True},
                    {"op": "sort_ro", "key": "people",
                     "alpha": True, "store": "out"},
                    {"op": "set", "key": "x", "value": "1"},
                ])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies)
                self.assertIn("read-only",
                              replies[0].get("error", ""),
                              replies)
                self.assertEqual(replies[1].get("status"),
                                 "error", replies)
                self.assertEqual(replies[2].get("status"),
                                 "ok", replies)
            self.assertEqual(
                client_sort_ro(addr, "people", by="age:*",
                               desc=True).get("members"),
                ["amy", "bob", "cy"])
            # Access noting like sort: a fresh source and its
            # BY target each rise 5 to 6 on the leader.
            write(addr, "rpush", key="fresh",
                  elements=["amy", "bob"])
            write(addr, "set", key="w:amy", value="2")
            write(addr, "set", key="w:bob", value="1")
            self.assertEqual(
                sort_ro_req(addr, "fresh", by="w:*")
                .get("members"), ["bob", "amy"])
            for key in ("fresh", "w:amy", "w:bob"):
                resp = write(addr, "object", key=key,
                             sub="FREQ")
                self.assertEqual(resp.get("freq"), 6,
                                 (key, resp))
            # A follower redirects (client_request follows),
            # and a stale read is served from its lease.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = sort_ro_req(cluster.addrs[follower.id],
                               alpha=True)
            self.assertEqual(resp.get("members"),
                             ["amy", "bob", "cy"], resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = sort_ro_req(
                    cluster.addrs[follower.id], "people",
                    alpha=True, stale_ok=True)
                if (resp.get("members")
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("members"),
                             ["amy", "bob", "cy"], resp)
            self.assertEqual(resp.get("lease"), "follower",
                             resp)
            # CLI: sort-ro prints the JSON list; --store is
            # not an argument it takes.
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "sort-ro",
                 "people", "--by", "age:*", "--get", "#",
                 "--get", "age:*"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0,
                             (out.stdout, out.stderr))
            self.assertEqual(json.loads(out.stdout),
                             ["cy", None, "bob", "25",
                              "amy", "30"])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "sort-ro",
                 "people", "--alpha", "--store", "out"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 2,
                             (out.stdout, out.stderr))
            self.assertIn("--store", out.stderr)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
