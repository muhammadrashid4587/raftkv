"""Tests for raftkv OBJECT IDLETIME/FREQ (v0.136.0),
OBJECT ENCODING (v0.137.0), typed-read access noting
(v0.138.0), OBJECT REFCOUNT (v0.139.0), and SORT BY/GET
target access noting (v0.140.0).

``object idletime key`` answers whole seconds since the
serving node last noted an access to the key and ``object
freq key`` its LFU logarithmic counter — Redis OBJECT
IDLETIME / FREQ, None (Redis's nil) for a missing key. The
tracking underneath is local access metadata, never
replicated and never in a snapshot, like Redis's LRU/LFU
clock: writes a node applies note access, reads it serves
note access (GET/MGET, TOUCH, and every typed read), the
OBJECT query itself does not, and a snapshot install restamps every key. Both
halves are tracked at once and both queries always answer,
where Redis gates each on the eviction policy — this store
has no maxmemory policy. The counter starts at 5, grows
with Redis's logarithmic probability, and decays one per
idle minute. ``object encoding key`` answers the value's
internal encoding name — ``raw`` for a plain string (no
int/embstr split), the marker-JSON blob name for a typed
kind, ``hll-registers`` for a HyperLogLog — None for a
missing key, so it tells apart the kinds TYPE merges
(geo from zset, HLL from string) without claiming Redis
listpack/skiplist encodings this store does not have.
``object refcount key`` answers 1 for a present key and
None for a missing one: each key owns its value outright,
there is no shared-object pool, and a COPY duplicates the
entry so each copy answers 1 for itself. A SORT also notes
the BY/GET pattern target keys it actually looked up —
BY for every member, GET only for members surviving
LIMIT, each distinct target once per request or STORE
entry, nothing for ``#``, ``BY nosort``, a miss, or an
errored sort. OBJECT rides the ReadIndex/lease path like a ``get`` and
is not a pipeline op: the pipeline carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import object_encoding as client_object_encoding
from raftkv.client import object_freq as client_object_freq
from raftkv.client import object_idletime as client_object_idletime
from raftkv.client import object_refcount as client_object_refcount
from raftkv.store import KVStore


def object_query(addr, sub, key, **extra):
    msg = {"type": "client", "op": "object", "sub": sub,
           "key": key}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestObjectStore(unittest.TestCase):
    def test_missing_and_creation(self):
        store = KVStore()
        self.assertIsNone(store.object_idletime("nope"))
        self.assertIsNone(store.object_freq("nope"))
        self.assertFalse(store.note_access("nope"))
        self.assertIsNone(store.object_freq("nope"))
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        # A just-written key: idle 0, counter at the LFU
        # initial value, like Redis.
        self.assertEqual(store.object_idletime("k", now=base), 0)
        self.assertEqual(store.object_freq("k", now=base), 5)
        # The query is not an access: idle time keeps
        # growing across queries.
        self.assertEqual(
            store.object_idletime("k", now=base + 10), 10)
        self.assertEqual(
            store.object_idletime("k", now=base + 11), 11)
        self.assertEqual(store.object_freq("k", now=base + 11), 5)

    def test_every_value_kind(self):
        store = KVStore()
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "mset",
                     "pairs": [["a", "1"], ["b", "2"]]})
        for key in ("h", "z", "x", "a", "b"):
            self.assertEqual(store.object_freq(key), 5, key)
            self.assertEqual(store.object_idletime(key), 0, key)

    def test_encoding_every_value_kind(self):
        store = KVStore()
        self.assertIsNone(store.object_encoding("nope"))
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "set", "key": "empty", "value": ""})
        # No int/embstr split: a numeric-looking string and
        # a long one are the same plain string underneath.
        store.apply({"op": "set", "key": "num", "value": "42"})
        store.apply({"op": "set", "key": "long",
                     "value": "x" * 500})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "lpush", "key": "l",
                     "elements": ["a"]})
        store.apply({"op": "sadd", "key": "set",
                     "members": ["a"]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        for key, encoding in (
                ("s", "raw"), ("empty", "raw"),
                ("num", "raw"), ("long", "raw"),
                ("h", "hash-json"), ("l", "list-json"),
                ("set", "set-json"), ("z", "zset-json"),
                # The kinds TYPE merges, ENCODING separates:
                # geo is not a plain zset blob, an HLL is not
                # a plain string.
                ("g", "geo-json"), ("x", "stream-json"),
                ("pf", "hll-registers")):
            self.assertEqual(store.object_encoding(key),
                             encoding, key)
        # The query is not an access, like the other OBJECT
        # queries: the counter and idle clock do not move.
        base = store._access["s"][0]
        self.assertEqual(store.object_encoding("s"), "raw")
        self.assertEqual(store.object_freq("s", now=base), 5)
        self.assertEqual(
            store.object_idletime("s", now=base + 10), 10)
        # An overwrite re-encodes: the name follows the new
        # value, and deleting the key returns to nil.
        store.apply({"op": "set", "key": "h", "value": "plain"})
        self.assertEqual(store.object_encoding("h"), "raw")
        store.apply({"op": "del", "key": "h"})
        self.assertIsNone(store.object_encoding("h"))
        # A hand-built non-string value has no encoding,
        # like key_type.
        store.load({"n": 42})
        with self.assertRaises(TypeError):
            store.object_encoding("n")

    def test_refcount_every_value_kind(self):
        store = KVStore()
        self.assertIsNone(store.object_refcount("nope"))
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "set", "key": "empty", "value": ""})
        # A numeric-looking string gets no shared-integer
        # treatment: still one owner, still 1.
        store.apply({"op": "set", "key": "num", "value": "42"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "lpush", "key": "l",
                     "elements": ["a"]})
        store.apply({"op": "sadd", "key": "set",
                     "members": ["a"]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        for key in ("s", "empty", "num", "h", "l", "set",
                    "z", "g", "x", "pf"):
            self.assertEqual(store.object_refcount(key), 1,
                             key)
        # Two keys holding equal strings are two objects,
        # not one object with two references.
        store.apply({"op": "set", "key": "twin",
                     "value": "v"})
        self.assertEqual(store.object_refcount("s"), 1)
        self.assertEqual(store.object_refcount("twin"), 1)
        # A COPY duplicates the entry: each copy answers 1
        # for itself, and deleting the source leaves the
        # copy's count where it was.
        store.apply({"op": "copy", "key": "h",
                     "newkey": "h2"})
        self.assertEqual(store.object_refcount("h"), 1)
        self.assertEqual(store.object_refcount("h2"), 1)
        store.apply({"op": "del", "key": "h"})
        self.assertIsNone(store.object_refcount("h"))
        self.assertEqual(store.object_refcount("h2"), 1)
        # The query is not an access, like the other
        # OBJECT queries.
        base = store._access["s"][0]
        self.assertEqual(store.object_refcount("s"), 1)
        self.assertEqual(store.object_freq("s", now=base), 5)
        self.assertEqual(
            store.object_idletime("s", now=base + 10), 10)
        # A hand-built non-string value has no refcount,
        # like object_encoding.
        store.load({"n": 42})
        with self.assertRaises(TypeError):
            store.object_refcount("n")

    def test_freq_growth_is_logarithmic(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        # A zero draw always raises the counter; the first
        # access after creation raises it with probability 1
        # whatever the draw, as in Redis.
        store.note_access("k", now=base + 1, rand=0.999)
        self.assertEqual(store.object_freq("k", now=base + 1), 6)
        for i in range(9):
            store.note_access("k", now=base + 2 + i, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 11),
                         15)
        # At 15 the raise probability is 1/101: a high draw
        # leaves the counter, a zero draw raises it.
        store.note_access("k", now=base + 12, rand=0.99)
        self.assertEqual(store.object_freq("k", now=base + 12),
                         15)
        store.note_access("k", now=base + 13, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 13),
                         16)
        # The counter caps at 255.
        for i in range(300):
            store.note_access("k", now=base + 14, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 14),
                         255)

    def test_freq_decays_per_idle_minute(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        for i in range(5):
            store.note_access("k", now=base + 1, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 1),
                         10)
        # Reading the counter applies decay due: one per
        # whole idle minute, floored at 0.
        self.assertEqual(store.object_freq("k", now=base + 61),
                         9)
        self.assertEqual(store.object_freq("k", now=base + 121),
                         8)
        self.assertEqual(
            store.object_freq("k", now=base + 100000), 0)
        # Decay does not move the last-access stamp.
        self.assertEqual(
            store.object_idletime("k", now=base + 100000),
            99999)

    def test_touch_and_write_note_access(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        # TOUCH feeds the clock now: idle restarts from the
        # touch and the counter rises (probability 1 from 5).
        self.assertEqual(store.touch(["k", "nope"],
                                     now=base + 50), 1)
        self.assertEqual(
            store.object_idletime("k", now=base + 53), 3)
        self.assertEqual(store.object_freq("k", now=base + 53),
                         6)
        # A later write notes access too, on the real clock.
        store.apply({"op": "append", "key": "k", "value": "x"})
        self.assertEqual(store.object_idletime("k"), 0)
        self.assertGreaterEqual(store.object_freq("k"), 6)

    def test_delete_rename_expiry_and_load(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        store.note_access("k", now=base + 1, rand=0.0)
        store.note_access("k", now=base + 2, rand=0.0)
        # A rename carries the metadata to the new name
        # (the rename itself is one more noted access, which
        # may or may not raise the counter past 7).
        store.apply({"op": "rename", "key": "k",
                     "newkey": "k2"})
        self.assertIsNone(store.object_freq("k"))
        self.assertIn(store.object_freq("k2"), (7, 8))
        self.assertEqual(store.object_idletime("k2"), 0)
        # A delete drops the metadata with the key.
        store.apply({"op": "del", "key": "k2"})
        self.assertIsNone(store.object_idletime("k2"))
        self.assertIsNone(store.object_freq("k2"))
        self.assertNotIn("k2", store._access)
        # Log-TTL expiry drops it too.
        store.apply({"op": "set", "key": "t", "value": "v",
                     "ttl_entries": 2}, index=1)
        self.assertEqual(store.object_freq("t"), 5)
        store.expire_up_to(3)
        self.assertIsNone(store.object_freq("t"))
        # A snapshot install restamps: fresh counter, idle
        # from the install, stale keys gone.
        store.load({"a": "1"})
        self.assertEqual(store.object_freq("a"), 5)
        self.assertEqual(store.object_idletime("a"), 0)
        self.assertIsNone(store.object_freq("t"))


    def test_sort_store_notes_by_get_targets(self):
        # v0.140.0: SORT ... STORE notes the BY/GET pattern
        # target keys it actually looked up, each distinct
        # target once per entry. A direct store.sort stays
        # pure — it only collects the consulted keys.
        store = KVStore()
        store.apply({"op": "lpush", "key": "names",
                     "elements": ["amy", "amy", "bob"]})
        store.apply({"op": "set", "key": "age:amy",
                     "value": "30"})
        store.apply({"op": "set", "key": "age:bob",
                     "value": "25"})
        accessed = set()
        self.assertEqual(
            store.sort("names", by="age:*",
                       get=["age:*", "age:*", "#"],
                       accessed=accessed),
            ["25", "25", "bob", "30", "30", "amy",
             "30", "30", "amy"])
        self.assertEqual(accessed, {"age:amy", "age:bob"})
        self.assertEqual(store.object_freq("age:amy"), 5)
        noted = []
        real_note = store.note_access
        store.note_access = lambda key, **kw: (
            noted.append(key), real_note(key, **kw))[1]
        result = store.apply(
            {"op": "sort", "key": "names", "by": "age:*",
             "get": ["age:*", "age:*", "#"], "store": "out"})
        self.assertEqual(result.get("status"), "ok", result)
        # Duplicate members and duplicate GET patterns
        # still note each target once; the source and the
        # fresh destination note once each as before.
        self.assertEqual(sorted(noted),
                         ["age:amy", "age:bob", "names",
                          "out"])
        self.assertEqual(store.object_freq("age:amy"), 6)
        self.assertEqual(store.object_freq("age:bob"), 6)
        self.assertEqual(store.object_freq("out"), 5)

    def test_sort_target_noting_edges(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "people",
                     "pairs": [["amy", 3], ["bob", 1],
                               ["cy", 2]]})
        for key, value in (("age:amy", "30"),
                           ("age:bob", "25"),
                           ("name:amy", "Amy"),
                           ("name:bob", "Bob"),
                           ("name:cy", "Cy")):
            store.apply({"op": "set", "key": key,
                         "value": value})
        # BY consults every member, so its targets note
        # even outside the LIMIT window; GET expands only
        # the survivors, so name:bob / name:amy (ordered
        # after cy) do not note.
        result = store.apply(
            {"op": "sort", "key": "people", "by": "age:*",
             "limit_offset": 0, "limit_count": 1,
             "get": ["name:*"], "store": "out"})
        self.assertEqual(result.get("sort"), 1, result)
        self.assertEqual(store.object_freq("age:amy"), 6)
        self.assertEqual(store.object_freq("age:bob"), 6)
        self.assertEqual(store.object_freq("name:cy"), 6)
        self.assertEqual(store.object_freq("name:bob"), 5)
        self.assertEqual(store.object_freq("name:amy"), 5)
        # A missing target creates no metadata.
        self.assertNotIn("age:cy", store._access)
        # Hash-field targets note whether the field is
        # there or not, and a wrong-kind plain target
        # notes too: the key was consulted and exists,
        # its value just weighs as a miss.
        store.apply({"op": "hset", "key": "obj:amy",
                     "pairs": [["age", "30"]]})
        store.apply({"op": "hset", "key": "obj:bob",
                     "pairs": [["name", "Bob"]]})
        result = store.apply(
            {"op": "sort", "key": "people",
             "by": "obj:*->age", "get": ["obj:*"],
             "store": "out"})
        self.assertEqual(result.get("status"), "ok", result)
        self.assertEqual(store.object_freq("obj:amy"), 6)
        self.assertEqual(store.object_freq("obj:bob"), 6)
        # BY nosort consults no BY target and GET # no key
        # at all, even when a member names an existing key.
        store.apply({"op": "set", "key": "amy",
                     "value": "member-named"})
        result = store.apply(
            {"op": "sort", "key": "people", "by": "nosort",
             "get": ["#"], "store": "out"})
        self.assertEqual(result.get("status"), "ok", result)
        self.assertEqual(store.object_freq("amy"), 5)
        # A failed sort notes no target; a missing source
        # consults none and deletes the destination.
        store.apply({"op": "set", "key": "plain",
                     "value": "x"})
        store.apply({"op": "set", "key": "target",
                     "value": "1"})
        result = store.apply(
            {"op": "sort", "key": "plain", "alpha": True,
             "get": ["target"], "store": "out"})
        self.assertEqual(result.get("status"),
                         "sort_failed", result)
        self.assertEqual(store.object_freq("target"), 5)
        result = store.apply(
            {"op": "sort", "key": "ghost",
             "get": ["target"], "store": "out"})
        self.assertEqual(result.get("sort"), 0, result)
        self.assertEqual(store.object_freq("target"), 5)
        self.assertIsNone(store.object_freq("out"))

    def test_sort_destination_also_a_target(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "people",
                     "pairs": [["amy", 3], ["bob", 1]]})
        store.apply({"op": "set", "key": "out",
                     "value": "5"})
        noted = []
        real_note = store.note_access
        store.note_access = lambda key, **kw: (
            noted.append(key), real_note(key, **kw))[1]
        # The destination is the (constant) BY target and
        # is overwritten by the result: one access for the
        # entry, not one as target plus one as destination.
        result = store.apply(
            {"op": "sort", "key": "people", "by": "out",
             "store": "out"})
        self.assertEqual(result.get("status"), "ok", result)
        self.assertEqual(noted.count("out"), 1)
        self.assertEqual(store.object_freq("out"), 6)
        # An empty result deletes the destination even
        # though a BY lookup read it first: the metadata
        # goes with the key.
        result = store.apply(
            {"op": "sort", "key": "people", "by": "out",
             "limit_offset": 0, "limit_count": 0,
             "store": "out"})
        self.assertEqual(result.get("sort"), 0, result)
        self.assertIsNone(store.object_freq("out"))
        self.assertNotIn("out", store._access)


class TestObjectCluster(unittest.TestCase):
    def test_reads_get_touch_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = object_query(addr, "IDLETIME", "a")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("idletime"), resp)
            resp = object_query(addr, "FREQ", "a")
            self.assertIsNone(resp.get("freq"), resp)
            resp = object_query(addr, "ENCODING", "a")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("encoding"), resp)
            resp = object_query(addr, "REFCOUNT", "a")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("refcount"), resp)
            write(addr, "set", key="a", value="1")
            resp = object_query(addr, "encoding", "a")
            self.assertEqual(resp.get("encoding"), "raw", resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "hset", key="h", pairs=[["f", "v"]])
            resp = object_query(addr, "ENCODING", "h")
            self.assertEqual(resp.get("encoding"), "hash-json",
                             resp)
            resp = object_query(addr, "refcount", "a")
            self.assertEqual(resp.get("refcount"), 1, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = object_query(addr, "REFCOUNT", "h")
            self.assertEqual(resp.get("refcount"), 1, resp)
            # The encoding and refcount queries noted no
            # access on "a".
            resp = object_query(addr, "FREQ", "a")
            self.assertEqual(resp.get("freq"), 5, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = object_query(addr, "idletime", "a")
            self.assertGreaterEqual(resp.get("idletime"), 0, resp)
            self.assertLess(resp.get("idletime"), 5, resp)
            # A served GET notes access: the counter rises
            # from 5 with probability 1.
            resp = write(addr, "get", key="a")
            self.assertEqual(resp.get("value"), "1", resp)
            resp = object_query(addr, "FREQ", "a")
            self.assertEqual(resp.get("freq"), 6, resp)
            # TOUCH restarts the idle clock on the leader.
            resp = client_request(
                addr, {"type": "client", "op": "touch",
                       "keys": ["a"]})
            self.assertEqual(resp.get("touch"), 1, resp)
            resp = object_query(addr, "IDLETIME", "a")
            self.assertEqual(resp.get("idletime"), 0, resp)
            # Bad subcommands are client errors; a follower
            # redirects (client_request follows it).
            for bad in ("HELP", "", None, 3):
                resp = object_query(addr, bad, "a")
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = object_query(cluster.addrs[follower],
                                "FREQ", "a")
            self.assertGreaterEqual(resp.get("freq"), 6, resp)
        finally:
            cluster.stop_all()

    def test_typed_reads_note_access(self):
        # v0.138.0: a served typed read notes access on the
        # serving node, like GET/MGET already did — the
        # first access after creation raises the counter
        # 5 -> 6 with probability 1, so each read below
        # gets a fresh key and a deterministic answer.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]

            def freq(key, at=None, **extra):
                resp = object_query(at or addr, "FREQ", key,
                                    **extra)
                return resp.get("freq")

            cases = [
                # (setup write, read op, key)
                (("hset", {"key": "h",
                           "pairs": [["f", "v"]]}),
                 ("hget", {"key": "h", "field": "f"}), "h"),
                (("lpush", {"key": "l", "elements": ["a"]}),
                 ("lrange", {"key": "l", "start": 0,
                             "stop": -1}), "l"),
                (("sadd", {"key": "s", "members": ["a"]}),
                 ("smembers", {"key": "s"}), "s"),
                (("zadd", {"key": "z",
                           "pairs": [["m", 1.0]]}),
                 ("zrange", {"key": "z", "start": 0,
                             "stop": -1}), "z"),
                (("xadd", {"key": "x", "id": "1-0",
                           "pairs": [["f", "v"]]}),
                 ("xlen", {"key": "x"}), "x"),
                (("set", {"key": "str", "value": "hello"}),
                 ("strlen", {"key": "str"}), "str"),
            ]
            for (wop, wfields), (rop, rfields), key in cases:
                resp = write(addr, wop, **wfields)
                self.assertEqual(resp.get("status"), "ok",
                                 resp)
                self.assertEqual(freq(key), 5, key)
                resp = write(addr, rop, **rfields)
                self.assertEqual(resp.get("status"), "ok",
                                 resp)
                self.assertEqual(freq(key), 6, key)
                resp = object_query(addr, "IDLETIME", key)
                self.assertEqual(resp.get("idletime"), 0,
                                 resp)
            # A multi-key typed read notes every named key:
            # SINTER over two fresh sets raises both.
            write(addr, "sadd", key="s1", members=["a"])
            write(addr, "sadd", key="s2", members=["a"])
            resp = write(addr, "sinter", keys=["s1", "s2"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(freq("s1"), 6)
            self.assertEqual(freq("s2"), 6)
            # A wrongtype read answers an error and notes
            # nothing; a miss notes nothing either.
            write(addr, "set", key="plain", value="v")
            resp = write(addr, "hget", key="plain",
                         field="f")
            self.assertEqual(resp.get("status"), "error",
                             resp)
            self.assertEqual(freq("plain"), 5)
            resp = write(addr, "hget", key="ghost",
                         field="f")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(freq("ghost"))
            # The notouch queries note nothing: TYPE,
            # EXISTS, TTL, and a keyspace scan leave the
            # counter at its creation value.
            write(addr, "set", key="meta", value="v")
            for op, fields in (
                    ("type", {"key": "meta"}),
                    ("exists", {"keys": ["meta"]}),
                    ("ttl", {"key": "meta"}),
                    ("keys", {})):
                resp = write(addr, op, **fields)
                self.assertEqual(resp.get("status"), "ok",
                                 resp)
            self.assertEqual(freq("meta"), 5)
            # A stale typed read notes on the follower that
            # served it, not the leader: the follower's
            # counter rises while the leader's stays put.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            write(addr, "hset", key="fh",
                  pairs=[["f", "v"]])
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = object_query(cluster.addrs[follower.id],
                                    "FREQ", "fh",
                                    stale_ok=True)
                if (resp.get("freq") is not None
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("freq"), 5, resp)
            resp = client_request(
                cluster.addrs[follower.id],
                {"type": "client", "op": "hget", "key": "fh",
                 "field": "f", "stale_ok": True})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lease"), "follower",
                             resp)
            self.assertEqual(
                freq("fh", at=cluster.addrs[follower.id],
                     stale_ok=True), 6)
            self.assertEqual(freq("fh"), 5)
        finally:
            cluster.stop_all()

    def test_sort_by_get_targets_note_access(self):
        # v0.140.0: a served SORT read notes the BY/GET
        # pattern targets it looked up on the serving node,
        # and SORT ... STORE notes them on every node that
        # applies the entry. Fresh keys throughout: the
        # first noted access raises the counter 5 -> 6 with
        # probability 1, so the answers are deterministic.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]

            def freq(key, at=None, **extra):
                resp = object_query(at or addr, "FREQ", key,
                                    **extra)
                return resp.get("freq")

            def sort_req(key, at=None, **extra):
                msg = {"type": "client", "op": "sort",
                       "key": key}
                msg.update(extra)
                return client_request(at or addr, msg)

            write(addr, "zadd", key="people",
                  pairs=[["amy", 3], ["bob", 1], ["cy", 2]])
            write(addr, "set", key="age:amy", value="30")
            write(addr, "set", key="age:bob", value="25")
            self.assertEqual(freq("age:amy"), 5)
            resp = sort_req("people", by="age:*",
                            get=["age:*", "#"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             [None, "cy", "25", "bob",
                              "30", "amy"], resp)
            self.assertEqual(freq("people"), 6)
            self.assertEqual(freq("age:amy"), 6)
            self.assertEqual(freq("age:bob"), 6)
            resp = object_query(addr, "IDLETIME", "age:amy")
            self.assertEqual(resp.get("idletime"), 0, resp)
            # BY targets note for every member; GET targets
            # only for members surviving LIMIT.
            write(addr, "zadd", key="p2",
                  pairs=[["x", 1], ["y", 2]])
            write(addr, "set", key="w:x", value="1")
            write(addr, "set", key="w:y", value="2")
            write(addr, "set", key="name:x", value="X")
            write(addr, "set", key="name:y", value="Y")
            resp = sort_req("p2", by="w:*", limit_offset=0,
                            limit_count=1, get=["name:*"])
            self.assertEqual(resp.get("members"), ["X"],
                             resp)
            self.assertEqual(freq("w:y"), 6)
            self.assertEqual(freq("name:x"), 6)
            self.assertEqual(freq("name:y"), 5)
            # An errored sort and a missing-source sort note
            # no target.
            write(addr, "set", key="plain", value="x")
            write(addr, "set", key="target", value="1")
            resp = sort_req("plain", alpha=True,
                            get=["target"])
            self.assertEqual(resp.get("status"), "error",
                             resp)
            resp = sort_req("ghost", get=["target"])
            self.assertEqual(resp.get("members"), [], resp)
            self.assertEqual(freq("target"), 5)
            self.assertEqual(freq("plain"), 5)
            # STORE is a log write: its targets note on the
            # applying nodes, the leader included; the same
            # holds through the pipeline write form.
            write(addr, "zadd", key="p3",
                  pairs=[["x", 1], ["y", 2]])
            write(addr, "set", key="w3:x", value="1")
            write(addr, "set", key="w3:y", value="2")
            resp = sort_req("p3", by="w3:*", store="out3")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(freq("w3:x"), 6)
            self.assertEqual(freq("w3:y"), 6)
            write(addr, "set", key="w4:x", value="1")
            with Session(addr) as session:
                replies = session.pipeline(
                    [{"op": "sort", "key": "p3",
                      "by": "w4:*", "store": "out4"}])
                self.assertEqual(
                    replies[0].get("status"), "ok",
                    replies[0])
            self.assertEqual(freq("w4:x"), 6)
            # A stale SORT read notes its targets on the
            # follower that served it, not the leader.
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            faddr = cluster.addrs[follower.id]
            write(addr, "zadd", key="fp",
                  pairs=[["x", 1], ["y", 2]])
            write(addr, "set", key="fw:x", value="1")
            write(addr, "set", key="fw:y", value="2")
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = object_query(faddr, "FREQ", "fw:y",
                                    stale_ok=True)
                if (resp.get("freq") is not None
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("freq"), 5, resp)
            resp = sort_req("fp", at=faddr, by="fw:*",
                            stale_ok=True)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lease"), "follower",
                             resp)
            # Poll for a follower-lease answer: a momentarily
            # lapsed lease redirects to the leader, whose
            # counter is the creation value asserted below.
            for key in ("fw:x", "fw:y"):
                deadline = time.monotonic() + 5.0
                resp = {}
                while time.monotonic() < deadline:
                    resp = object_query(faddr, "FREQ", key,
                                        stale_ok=True)
                    if resp.get("lease") == "follower":
                        break
                    time.sleep(0.05)
                self.assertEqual(resp.get("lease"),
                                 "follower", resp)
                self.assertEqual(resp.get("freq"), 6, resp)
            self.assertEqual(freq("fw:x"), 5)
            self.assertEqual(freq("fw:y"), 5)
        finally:
            cluster.stop_all()

    def test_stale_served_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = write(cluster.addrs[leader.id], "set",
                         key="a", value="1")
            self.assertEqual(resp.get("status"), "ok", resp)
            # Bounded-stale by design: wait until the follower
            # has applied the write. Its clock is its own:
            # the counter is the creation value on that node,
            # whatever the leader has noted since.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = object_query(cluster.addrs[follower.id],
                                    "FREQ", "a", stale_ok=True)
                if (resp.get("freq") is not None
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("freq"), 5, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
            # Encoding is a pure function of the applied
            # value, so the follower lease answers it too.
            resp = object_query(cluster.addrs[follower.id],
                                "ENCODING", "a", stale_ok=True)
            self.assertEqual(resp.get("encoding"), "raw", resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
            # Refcount is likewise a pure function of the
            # applied state, so the follower lease answers
            # it too.
            resp = object_query(cluster.addrs[follower.id],
                                "REFCOUNT", "a", stale_ok=True)
            self.assertEqual(resp.get("refcount"), 1, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.set("a", "1")
                # Read-your-writes: the counter sees the
                # session's own write, at its creation value.
                self.assertEqual(
                    session.object_freq("a").get("freq"), 5)
                self.assertIsNone(
                    session.object_idletime("b").get("idletime"))
                self.assertEqual(
                    session.object_encoding("a").get("encoding"),
                    "raw")
                self.assertIsNone(
                    session.object_encoding("b").get("encoding"))
                self.assertEqual(
                    session.object_refcount("a").get("refcount"),
                    1)
                self.assertIsNone(
                    session.object_refcount("b").get("refcount"))
                session.get("a")
                self.assertEqual(
                    session.object_freq("a").get("freq"), 6)
                replies = session.pipeline(
                    [{"op": "object", "sub": "FREQ",
                      "key": "a"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            self.assertGreaterEqual(
                client_object_freq(addr, "a").get("freq"), 6)
            self.assertIsNone(
                client_object_idletime(addr, "b").get("idletime"))
            self.assertEqual(
                client_object_encoding(addr, "a").get("encoding"),
                "raw")
            self.assertEqual(
                client_object_refcount(addr, "a").get("refcount"),
                1)
            self.assertIsNone(
                client_object_refcount(addr, "b").get("refcount"))
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "freq", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertGreaterEqual(int(out.stdout.strip()), 6)
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "idletime", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "encoding", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "raw")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "encoding", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "refcount", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "1")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "refcount", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
