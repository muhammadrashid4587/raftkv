"""Tests for raftkv lists: LPUSH / LRANGE (v0.121.0),
RPUSH / LPOP / LLEN (v0.122.0), RPOP / LINDEX (v0.123.0),
LREM / LSET (v0.124.0), LTRIM (v0.125.0),
LINSERT (v0.126.0), LPOS (v0.127.0).

``lpush key element [element ...]`` prepends each element to
the head in argument order (LPUSH k a b c leaves c, b, a) and
answers the new length; ``lrange key start stop`` reads the
inclusive slice, negative indexes counting back from the tail.
``rpush`` appends to the tail in argument order (RPUSH k a b c
leaves a, b, c) and answers the new length; ``lpop key
[count]`` removes and returns the head element (or, with a
count, up to that many head elements as a list), deleting the
key when the last element pops; ``llen key`` counts the
elements. A list rides in the keyspace as a marker-prefixed
JSON blob, like a hash, so snapshots, TTL expiry, copy/rename,
and DUMP/RESTORE treat it like any other key, and TYPE answers
"list". The pushes and the pop are log writes decided at apply
time (dedup, watch event, deadline kept); LRANGE and LLEN ride
the ReadIndex/lease path like a get. ``rpop key [count]`` is
LPOP mirrored at the tail (a count answers tail first, the
order elements pop); ``lindex key index`` reads one element
(0 the head, -1 the tail, None out of range) on the same
ReadIndex/lease path. ``lrem key count element`` removes
occurrences (count > 0 from the head, < 0 from the tail, 0
all) and answers how many went; ``lset key index element``
replaces one element, failing on a missing key or an
out-of-range index. ``ltrim key start stop`` keeps only the
inclusive slice (negatives from the tail, out-of-range
clamps, as LRANGE), answering the length left; a missing key
is a no-op answering 0, and keeping nothing deletes the key.
``linsert key BEFORE|AFTER pivot element`` inserts next to the
first occurrence of the pivot and answers the length after
inserting, 0 for a missing key, -1 when the pivot is absent.
``lpos key element [--rank N] [--count N] [--maxlen N]``
answers the index of the rank-th match (a negative rank
searches from the tail), or with a count a list of indexes
in search order, on the ReadIndex/lease path like LINDEX.
There is no SORT STORE into a list yet.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import lindex as client_lindex
from raftkv.client import lrem as client_lrem
from raftkv.client import lset as client_lset
from raftkv.client import ltrim as client_ltrim
from raftkv.client import linsert as client_linsert
from raftkv.client import lpos as client_lpos
from raftkv.client import llen as client_llen
from raftkv.client import lpop as client_lpop
from raftkv.client import lpush as client_lpush
from raftkv.client import lrange as client_lrange
from raftkv.client import rpop as client_rpop
from raftkv.client import rpush as client_rpush
from raftkv.store import KVStore


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestListStore(unittest.TestCase):
    def test_push_order_and_ranges(self):
        store = KVStore()
        self.assertEqual(store.lrange("nope", 0, -1), [])
        resp = store.apply({"op": "lpush", "key": "k",
                            "elements": ["a", "b", "c"]})
        self.assertEqual(resp.get("lpush"), 3, resp)
        self.assertEqual(store.lrange("k", 0, -1), ["c", "b", "a"])
        resp = store.apply({"op": "lpush", "key": "k",
                            "elements": ["d", "e"]})
        self.assertEqual(resp.get("lpush"), 5, resp)
        self.assertEqual(store.lrange("k", 0, -1),
                         ["e", "d", "c", "b", "a"])
        # Inclusive bounds, negatives from the tail, clamping.
        self.assertEqual(store.lrange("k", 1, 3), ["d", "c", "b"])
        self.assertEqual(store.lrange("k", -2, -1), ["b", "a"])
        self.assertEqual(store.lrange("k", -100, 100),
                         ["e", "d", "c", "b", "a"])
        self.assertEqual(store.lrange("k", 0, 0), ["e"])
        # Empty ranges: past the tail, start after stop.
        self.assertEqual(store.lrange("k", 5, 9), [])
        self.assertEqual(store.lrange("k", 3, 1), [])
        self.assertEqual(store.lrange("k", 0, -6), [])
        self.assertEqual(store.key_type("k"), "list")
        self.assertEqual(store.touch(["k"]), 1)
        self.assertEqual(store.exists(["k", "k"]), 2)

    def test_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        for key in ("s", "h"):
            resp = store.apply({"op": "lpush", "key": key,
                                "elements": ["x"]})
            self.assertEqual(resp.get("status"), "lpush_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            with self.assertRaises(TypeError):
                store.lrange(key, 0, -1)
        # A failed push wrote nothing.
        self.assertEqual(store.get("s"), "v")
        for bad in ([], ["a", 1], "a", None):
            with self.assertRaises(ValueError):
                store.apply({"op": "lpush", "key": "k",
                             "elements": bad})
        for start, stop in ((True, -1), (0, "x"), (None, -1)):
            with self.assertRaises(ValueError):
                store.lrange("s", start, stop)

    def test_deadline_kept_and_expiry(self):
        store = KVStore()
        store.apply({"op": "lpush", "key": "k",
                     "elements": ["a"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        # A push is an update, not a fresh set: deadline stays.
        store.apply({"op": "lpush", "key": "k",
                     "elements": ["b"]}, index=3)
        self.assertEqual(store.lrange("k", 0, -1), ["b", "a"])
        store.expire_up_to(7)
        self.assertEqual(store.lrange("k", 0, -1), [])
        self.assertEqual(store.key_type("k"), "none")

    def test_rpush_lpop_llen(self):
        store = KVStore()
        self.assertEqual(store.llen("nope"), 0)
        self.assertIsNone(
            store.apply({"op": "lpop", "key": "nope"}).get("lpop"))
        self.assertEqual(
            store.apply({"op": "lpop", "key": "nope",
                         "count": 3}).get("lpop"), [])
        resp = store.apply({"op": "rpush", "key": "k",
                            "elements": ["a", "b", "c"]})
        self.assertEqual(resp.get("rpush"), 3, resp)
        self.assertEqual(store.lrange("k", 0, -1), ["a", "b", "c"])
        resp = store.apply({"op": "rpush", "key": "k",
                            "elements": ["d", "e"]})
        self.assertEqual(resp.get("rpush"), 5, resp)
        self.assertEqual(store.llen("k"), 5)
        # LPUSH and RPUSH meet in the middle.
        store.apply({"op": "lpush", "key": "k", "elements": ["z"]})
        self.assertEqual(store.lrange("k", 0, -1),
                         ["z", "a", "b", "c", "d", "e"])
        # Single pop, count pop, count 0, over-count.
        self.assertEqual(
            store.apply({"op": "lpop", "key": "k"}).get("lpop"), "z")
        self.assertEqual(
            store.apply({"op": "lpop", "key": "k",
                         "count": 0}).get("lpop"), [])
        self.assertEqual(store.llen("k"), 5)
        self.assertEqual(
            store.apply({"op": "lpop", "key": "k",
                         "count": 2}).get("lpop"), ["a", "b"])
        resp = store.apply({"op": "lpop", "key": "k", "count": 99})
        self.assertEqual(resp.get("lpop"), ["c", "d", "e"], resp)
        self.assertTrue(resp.get("deleted"), resp)
        # Popping the last element deletes the key outright.
        self.assertEqual(store.key_type("k"), "none")
        self.assertEqual(store.llen("k"), 0)
        self.assertEqual(store.exists(["k"]), 0)
        # An empty-string element is a real element.
        store.apply({"op": "rpush", "key": "k", "elements": [""]})
        resp = store.apply({"op": "lpop", "key": "k"})
        self.assertEqual(resp.get("lpop"), "", resp)
        self.assertTrue(resp.get("deleted"), resp)

    def test_rpush_lpop_llen_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        for key in ("s", "h"):
            resp = store.apply({"op": "rpush", "key": key,
                                "elements": ["x"]})
            self.assertEqual(resp.get("status"), "rpush_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            resp = store.apply({"op": "lpop", "key": key})
            self.assertEqual(resp.get("status"), "lpop_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            with self.assertRaises(TypeError):
                store.llen(key)
        self.assertEqual(store.get("s"), "v")
        for bad in ([], ["a", 1], "a", None):
            with self.assertRaises(ValueError):
                store.apply({"op": "rpush", "key": "k",
                             "elements": bad})
        for bad in (-1, True, "2", 1.5):
            with self.assertRaises(ValueError):
                store.apply({"op": "lpop", "key": "k",
                             "count": bad})

    def test_rpush_lpop_deadline_kept_and_expiry(self):
        store = KVStore()
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        # Push and pop are updates, not fresh sets: the
        # deadline stays, so the key still purges at index 7.
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["c"]}, index=3)
        store.apply({"op": "lpop", "key": "k"}, index=4)
        self.assertEqual(store.lrange("k", 0, -1), ["b", "c"])
        store.expire_up_to(7)
        self.assertEqual(store.llen("k"), 0)
        self.assertEqual(store.key_type("k"), "none")
        # Popping the last element takes the deadline with it:
        # a later push at the same name starts with no deadline.
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a"]}, index=8)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 2}, index=9)
        store.apply({"op": "lpop", "key": "k"}, index=10)
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["b"]}, index=11)
        store.expire_up_to(11)
        self.assertEqual(store.lrange("k", 0, -1), ["b"])

    def test_rpop_lindex(self):
        store = KVStore()
        self.assertIsNone(store.lindex("nope", 0))
        self.assertIsNone(
            store.apply({"op": "rpop", "key": "nope"}).get("rpop"))
        self.assertEqual(
            store.apply({"op": "rpop", "key": "nope",
                         "count": 3}).get("rpop"), [])
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "c", "d", "e"]})
        # LINDEX: head, tail, negatives, out of range both ways.
        self.assertEqual(store.lindex("k", 0), "a")
        self.assertEqual(store.lindex("k", 2), "c")
        self.assertEqual(store.lindex("k", -1), "e")
        self.assertEqual(store.lindex("k", -5), "a")
        self.assertIsNone(store.lindex("k", 5))
        self.assertIsNone(store.lindex("k", -6))
        # Single pop, count 0, count pop tail-first, over-count.
        self.assertEqual(
            store.apply({"op": "rpop", "key": "k"}).get("rpop"), "e")
        self.assertEqual(
            store.apply({"op": "rpop", "key": "k",
                         "count": 0}).get("rpop"), [])
        self.assertEqual(store.llen("k"), 4)
        self.assertEqual(
            store.apply({"op": "rpop", "key": "k",
                         "count": 2}).get("rpop"), ["d", "c"])
        resp = store.apply({"op": "rpop", "key": "k", "count": 99})
        self.assertEqual(resp.get("rpop"), ["b", "a"], resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertEqual(store.key_type("k"), "none")
        self.assertIsNone(store.lindex("k", 0))
        # An empty-string element is a real element, both ways.
        store.apply({"op": "rpush", "key": "k", "elements": [""]})
        self.assertEqual(store.lindex("k", -1), "")
        resp = store.apply({"op": "rpop", "key": "k"})
        self.assertEqual(resp.get("rpop"), "", resp)
        self.assertTrue(resp.get("deleted"), resp)

    def test_rpop_lindex_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        for key in ("s", "h"):
            resp = store.apply({"op": "rpop", "key": key})
            self.assertEqual(resp.get("status"), "rpop_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            with self.assertRaises(TypeError):
                store.lindex(key, 0)
        self.assertEqual(store.get("s"), "v")
        for bad in (-1, True, "2", 1.5):
            with self.assertRaises(ValueError):
                store.apply({"op": "rpop", "key": "k",
                             "count": bad})
        for bad in (True, "0", None, 1.5):
            with self.assertRaises(ValueError):
                store.lindex("k", bad)

    def test_rpop_deadline_kept_and_expiry(self):
        store = KVStore()
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        store.apply({"op": "rpop", "key": "k"}, index=3)
        self.assertEqual(store.lrange("k", 0, -1), ["a"])
        store.expire_up_to(7)
        self.assertEqual(store.llen("k"), 0)
        # Popping the last element takes the deadline with it.
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a"]}, index=8)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 2}, index=9)
        store.apply({"op": "rpop", "key": "k"}, index=10)
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["b"]}, index=11)
        store.expire_up_to(11)
        self.assertEqual(store.lrange("k", 0, -1), ["b"])

    def test_lrem_lset(self):
        store = KVStore()
        # Missing key: lrem answers 0, lset fails no_such_key.
        self.assertEqual(
            store.apply({"op": "lrem", "key": "nope", "count": 0,
                         "element": "x"}).get("lrem"), 0)
        resp = store.apply({"op": "lset", "key": "nope",
                            "index": 0, "element": "x"})
        self.assertEqual(resp.get("status"), "lset_failed", resp)
        self.assertEqual(resp.get("reason"), "no_such_key", resp)
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "a", "c", "a", "b"]})
        # Positive count scans from the head.
        resp = store.apply({"op": "lrem", "key": "k", "count": 2,
                            "element": "a"})
        self.assertEqual(resp.get("lrem"), 2, resp)
        self.assertEqual(store.lrange("k", 0, -1),
                         ["b", "c", "a", "b"])
        # Negative count scans from the tail.
        resp = store.apply({"op": "lrem", "key": "k", "count": -1,
                            "element": "b"})
        self.assertEqual(resp.get("lrem"), 1, resp)
        self.assertEqual(store.lrange("k", 0, -1), ["b", "c", "a"])
        # No match removes nothing; count 0 removes all.
        resp = store.apply({"op": "lrem", "key": "k", "count": 0,
                            "element": "zzz"})
        self.assertEqual(resp.get("lrem"), 0, resp)
        self.assertEqual(store.lrange("k", 0, -1), ["b", "c", "a"])
        # LSET head, tail, and out of range both ways.
        resp = store.apply({"op": "lset", "key": "k", "index": 0,
                            "element": "z"})
        self.assertEqual(resp.get("lset"), 1, resp)
        store.apply({"op": "lset", "key": "k", "index": -1,
                     "element": "y"})
        self.assertEqual(store.lrange("k", 0, -1), ["z", "c", "y"])
        for bad_index in (3, -4):
            resp = store.apply({"op": "lset", "key": "k",
                                "index": bad_index,
                                "element": "q"})
            self.assertEqual(resp.get("status"), "lset_failed",
                             resp)
            self.assertEqual(resp.get("reason"),
                             "index_out_of_range", resp)
        self.assertEqual(store.lrange("k", 0, -1), ["z", "c", "y"])
        # Removing every element deletes the key.
        store.apply({"op": "rpush", "key": "k2",
                     "elements": ["x", "x"]})
        resp = store.apply({"op": "lrem", "key": "k2", "count": 0,
                            "element": "x"})
        self.assertEqual(resp.get("lrem"), 2, resp)
        self.assertTrue(resp.get("deleted"), resp)
        self.assertEqual(store.key_type("k2"), "none")
        # Empty-string element is a real element both ways.
        store.apply({"op": "rpush", "key": "k3",
                     "elements": ["", "a", ""]})
        store.apply({"op": "lset", "key": "k3", "index": 1,
                     "element": ""})
        resp = store.apply({"op": "lrem", "key": "k3", "count": 0,
                            "element": ""})
        self.assertEqual(resp.get("lrem"), 3, resp)
        self.assertTrue(resp.get("deleted"), resp)

    def test_lrem_lset_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        for key in ("s", "h"):
            for op, fields in (
                    ("lrem", {"count": 1, "element": "x"}),
                    ("lset", {"index": 0, "element": "x"})):
                resp = store.apply({"op": op, "key": key,
                                    **fields})
                self.assertEqual(resp.get("status"),
                                 f"{op}_failed", resp)
                self.assertEqual(resp.get("reason"), "wrongtype",
                                 resp)
        self.assertEqual(store.get("s"), "v")
        for bad in (True, "1", None, 1.5):
            with self.assertRaises(ValueError):
                store.apply({"op": "lrem", "key": "k",
                             "count": bad, "element": "x"})
            with self.assertRaises(ValueError):
                store.apply({"op": "lset", "key": "k",
                             "index": bad, "element": "x"})
        for bad in (1, None, ["x"]):
            with self.assertRaises(ValueError):
                store.apply({"op": "lrem", "key": "k",
                             "count": 1, "element": bad})
            with self.assertRaises(ValueError):
                store.apply({"op": "lset", "key": "k",
                             "index": 0, "element": bad})

    def test_lrem_lset_deadline_kept_and_expiry(self):
        store = KVStore()
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "a"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        store.apply({"op": "lrem", "key": "k", "count": 1,
                     "element": "a"}, index=3)
        store.apply({"op": "lset", "key": "k", "index": 0,
                     "element": "z"}, index=4)
        self.assertEqual(store.lrange("k", 0, -1), ["z", "a"])
        store.expire_up_to(7)
        self.assertEqual(store.llen("k"), 0)
        # Removing the last element takes the deadline with it.
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a"]}, index=8)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 2}, index=9)
        store.apply({"op": "lrem", "key": "k", "count": 0,
                     "element": "a"}, index=10)
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["b"]}, index=11)
        store.expire_up_to(11)
        self.assertEqual(store.lrange("k", 0, -1), ["b"])


    def test_ltrim(self):
        store = KVStore()
        # Missing key: no-op answering 0, creates nothing.
        resp = store.apply({"op": "ltrim", "key": "nope",
                            "start": 0, "stop": -1})
        self.assertEqual(resp.get("ltrim"), 0, resp)
        self.assertEqual(resp.get("removed"), 0, resp)
        self.assertEqual(store.key_type("nope"), "none")
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "c", "d", "e"]})
        # Inclusive slice, then negatives from the tail.
        resp = store.apply({"op": "ltrim", "key": "k",
                            "start": 1, "stop": 3})
        self.assertEqual(resp.get("ltrim"), 3, resp)
        self.assertEqual(resp.get("removed"), 2, resp)
        self.assertEqual(store.lrange("k", 0, -1), ["b", "c", "d"])
        resp = store.apply({"op": "ltrim", "key": "k",
                            "start": -2, "stop": -1})
        self.assertEqual(resp.get("ltrim"), 2, resp)
        self.assertEqual(store.lrange("k", 0, -1), ["c", "d"])
        # Keeping the whole list (clamped) removes nothing.
        resp = store.apply({"op": "ltrim", "key": "k",
                            "start": -100, "stop": 100})
        self.assertEqual(resp.get("ltrim"), 2, resp)
        self.assertEqual(resp.get("removed"), 0, resp)
        self.assertNotIn("deleted", resp)
        # Empty ranges keep nothing and delete the key:
        # start after stop, past the tail, stop before head.
        for start, stop in ((1, 0), (5, 9), (0, -3)):
            store.apply({"op": "rpush", "key": "k2",
                         "elements": ["x", "y"]})
            resp = store.apply({"op": "ltrim", "key": "k2",
                                "start": start, "stop": stop})
            self.assertEqual(resp.get("ltrim"), 0, resp)
            self.assertEqual(resp.get("removed"), 2, resp)
            self.assertTrue(resp.get("deleted"), resp)
            self.assertEqual(store.key_type("k2"), "none")
        # Empty-string elements survive a trim like any other.
        store.apply({"op": "rpush", "key": "k3",
                     "elements": ["a", "", "b"]})
        store.apply({"op": "ltrim", "key": "k3",
                     "start": 1, "stop": 1})
        self.assertEqual(store.lrange("k3", 0, -1), [""])

    def test_ltrim_wrongtype_bad_args_deadline(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        for key in ("s", "h"):
            resp = store.apply({"op": "ltrim", "key": key,
                                "start": 0, "stop": -1})
            self.assertEqual(resp.get("status"), "ltrim_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("s"), "v")
        for bad in (True, "0", None, 1.5):
            with self.assertRaises(ValueError):
                store.apply({"op": "ltrim", "key": "k",
                             "start": bad, "stop": -1})
            with self.assertRaises(ValueError):
                store.apply({"op": "ltrim", "key": "k",
                             "start": 0, "stop": bad})
        # A trim leaving elements keeps the deadline.
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "c"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        store.apply({"op": "ltrim", "key": "k",
                     "start": 1, "stop": -1}, index=3)
        self.assertEqual(store.lrange("k", 0, -1), ["b", "c"])
        store.expire_up_to(7)
        self.assertEqual(store.llen("k"), 0)
        # Trimming everything takes the deadline with it.
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a"]}, index=8)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 2}, index=9)
        store.apply({"op": "ltrim", "key": "k",
                     "start": 1, "stop": 1}, index=10)
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["b"]}, index=11)
        store.expire_up_to(11)
        self.assertEqual(store.lrange("k", 0, -1), ["b"])


    def test_linsert(self):
        store = KVStore()
        # Missing key: no-op answering 0, creates nothing.
        resp = store.apply({"op": "linsert", "key": "nope",
                            "position": "BEFORE", "pivot": "a",
                            "element": "x"})
        self.assertEqual(resp.get("linsert"), 0, resp)
        self.assertEqual(store.key_type("nope"), "none")
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "a", "c"]})
        # AFTER the first pivot only; position case-insensitive.
        resp = store.apply({"op": "linsert", "key": "k",
                            "position": "after", "pivot": "a",
                            "element": "x"})
        self.assertEqual(resp.get("linsert"), 5, resp)
        self.assertEqual(store.lrange("k", 0, -1),
                         ["a", "x", "b", "a", "c"])
        # BEFORE the first pivot (head insert).
        resp = store.apply({"op": "linsert", "key": "k",
                            "position": "Before", "pivot": "a",
                            "element": "y"})
        self.assertEqual(resp.get("linsert"), 6, resp)
        self.assertEqual(store.lrange("k", 0, -1),
                         ["y", "a", "x", "b", "a", "c"])
        # Pivot absent: -1, list untouched.
        resp = store.apply({"op": "linsert", "key": "k",
                            "position": "AFTER", "pivot": "zz",
                            "element": "q"})
        self.assertEqual(resp.get("linsert"), -1, resp)
        self.assertEqual(store.llen("k"), 6)
        # Empty-string pivot and element are real values.
        store.apply({"op": "rpush", "key": "k2",
                     "elements": ["", "b"]})
        resp = store.apply({"op": "linsert", "key": "k2",
                            "position": "AFTER", "pivot": "",
                            "element": ""})
        self.assertEqual(resp.get("linsert"), 3, resp)
        self.assertEqual(store.lrange("k2", 0, -1), ["", "", "b"])

    def test_linsert_wrongtype_bad_args_deadline(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        for key in ("s", "h"):
            resp = store.apply({"op": "linsert", "key": key,
                                "position": "BEFORE",
                                "pivot": "v", "element": "x"})
            self.assertEqual(resp.get("status"),
                             "linsert_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("s"), "v")
        for fields in ({"position": "MIDDLE", "pivot": "a",
                        "element": "x"},
                       {"position": None, "pivot": "a",
                        "element": "x"},
                       {"position": "BEFORE", "pivot": 1,
                        "element": "x"},
                       {"position": "BEFORE", "pivot": "a",
                        "element": None},
                       {"pivot": "a", "element": "x"}):
            with self.assertRaises(ValueError):
                store.apply({"op": "linsert", "key": "k",
                             **fields})
        # A successful insert keeps the deadline.
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "c"]}, index=1)
        store.apply({"op": "expire", "key": "k",
                     "ttl_entries": 5}, index=2)
        store.apply({"op": "linsert", "key": "k",
                     "position": "BEFORE", "pivot": "c",
                     "element": "b"}, index=3)
        self.assertEqual(store.lrange("k", 0, -1),
                         ["a", "b", "c"])
        store.expire_up_to(7)
        self.assertEqual(store.llen("k"), 0)

    def test_lpos(self):
        store = KVStore()
        # Missing key / no match: nil single, [] count form.
        self.assertIsNone(store.lpos("nope", "c"))
        self.assertEqual(store.lpos("nope", "c", count=0), [])
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a", "b", "c", "1", "2", "3",
                                  "c", "c"]})
        # The Redis documentation example, exactly.
        self.assertEqual(store.lpos("k", "c"), 2)
        self.assertEqual(store.lpos("k", "c", rank=2), 6)
        self.assertEqual(store.lpos("k", "c", rank=3), 7)
        self.assertIsNone(store.lpos("k", "c", rank=4))
        self.assertEqual(store.lpos("k", "c", rank=-1), 7)
        self.assertEqual(store.lpos("k", "c", rank=-2), 6)
        self.assertEqual(store.lpos("k", "c", rank=-3), 2)
        self.assertIsNone(store.lpos("k", "c", rank=-4))
        self.assertEqual(store.lpos("k", "c", count=2), [2, 6])
        self.assertEqual(store.lpos("k", "c", count=1), [2])
        self.assertEqual(store.lpos("k", "c", count=99),
                         [2, 6, 7])
        self.assertEqual(store.lpos("k", "c", count=0),
                         [2, 6, 7])
        self.assertEqual(
            store.lpos("k", "c", rank=2, count=0), [6, 7])
        # Negative rank + count: search order, descending.
        self.assertEqual(
            store.lpos("k", "c", rank=-1, count=2), [7, 6])
        self.assertEqual(
            store.lpos("k", "c", rank=-2, count=0), [6, 2])
        self.assertIsNone(store.lpos("k", "zz"))
        self.assertEqual(store.lpos("k", "zz", count=3), [])
        # MAXLEN caps comparisons from the search end.
        self.assertIsNone(store.lpos("k", "c", maxlen=2))
        self.assertEqual(store.lpos("k", "c", maxlen=3), 2)
        self.assertEqual(store.lpos("k", "c", maxlen=0), 2)
        self.assertEqual(
            store.lpos("k", "c", count=0, maxlen=7), [2, 6])
        self.assertEqual(
            store.lpos("k", "c", rank=-1, maxlen=1), 7)
        self.assertEqual(
            store.lpos("k", "c", rank=-1, count=0, maxlen=2),
            [7, 6])
        self.assertIsNone(
            store.lpos("k", "b", rank=-1, maxlen=6))
        # An empty-string element is a real element.
        store.apply({"op": "rpush", "key": "k2",
                     "elements": ["", "b", ""]})
        self.assertEqual(store.lpos("k2", ""), 0)
        self.assertEqual(store.lpos("k2", "", count=0), [0, 2])
        # A pure read: the list is untouched.
        self.assertEqual(store.llen("k"), 8)

    def test_lpos_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "rpush", "key": "k",
                     "elements": ["a"]})
        for key in ("s", "h"):
            with self.assertRaises(TypeError):
                store.lpos(key, "v")
            with self.assertRaises(TypeError):
                store.lpos(key, "v", count=0)
        self.assertEqual(store.get("s"), "v")
        for kwargs in ({"rank": 0}, {"rank": True},
                       {"rank": "1"}, {"rank": 1.5},
                       {"count": -1}, {"count": True},
                       {"count": "2"}, {"maxlen": -1},
                       {"maxlen": False}, {"maxlen": "3"}):
            with self.assertRaises(ValueError):
                store.lpos("k", "a", **kwargs)
        for bad in (1, None, ["a"]):
            with self.assertRaises(ValueError):
                store.lpos("k", bad)


class TestListCluster(unittest.TestCase):
    def test_push_range_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = write(addr, "lpush", key="k",
                         elements=["a", "b", "c"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lpush"), 3, resp)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"), ["c", "b", "a"],
                             resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = write(addr, "type", key="k")
            self.assertEqual(resp.get("key_type"), "list", resp)
            # Wrongtype both ways, decided at apply / serve time.
            write(addr, "set", key="s", value="v")
            resp = write(addr, "lpush", key="s", elements=["x"])
            self.assertEqual(resp.get("status"), "lpush_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            resp = write(addr, "lrange", key="s", start=0, stop=-1)
            self.assertEqual(resp.get("status"), "error", resp)
            # Bad args are client errors, nothing logged.
            for bad in ([], ["a"] * 1001, [1], "a", None):
                resp = write(addr, "lpush", key="k", elements=bad)
                self.assertEqual(resp.get("status"), "error", resp)
            for start, stop in ((True, -1), (0, "x"), (None, None)):
                resp = write(addr, "lrange", key="k",
                             start=start, stop=stop)
                self.assertEqual(resp.get("status"), "error", resp)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"), ["c", "b", "a"],
                             resp)
            # A follower redirects (client_request follows it).
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = write(cluster.addrs[follower], "lrange",
                         key="k", start=-1, stop=-1)
            self.assertEqual(resp.get("elements"), ["a"], resp)
        finally:
            cluster.stop_all()

    def test_stale_served_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = write(cluster.addrs[leader.id], "lpush",
                         key="k", elements=["a", "b"])
            self.assertEqual(resp.get("status"), "ok", resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id], "lrange",
                             key="k", start=0, stop=-1,
                             stale_ok=True)
                if (resp.get("elements") == ["b", "a"]
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("elements"), ["b", "a"], resp)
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
                self.assertEqual(
                    session.lpush("k", ["a", "b"]).get("lpush"), 2)
                # Read-your-writes: the slice sees the push.
                self.assertEqual(
                    session.lrange("k").get("elements"), ["b", "a"])
                self.assertEqual(
                    session.lrange("k", 0, 0).get("elements"),
                    ["b"])
                replies = session.pipeline(
                    [{"op": "lpush", "key": "k",
                      "elements": ["c"]}])
                self.assertEqual(replies[0].get("lpush"), 3,
                                 replies[0])
                replies = session.pipeline(
                    [{"op": "lrange", "key": "k",
                      "start": 0, "stop": -1}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            self.assertEqual(
                client_lpush(addr, "k", ["d"]).get("lpush"), 4)
            self.assertEqual(
                client_lrange(addr, "k", 0, 1).get("elements"),
                ["d", "c"])
            host, port = addr
            for argv, expected in (
                    (["lpush", "k", "e"], "5"),
                    (["lrange", "k", "0", "1"], '["e", "d"]'),
                    (["type", "k"], "list")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()

    def test_rpush_lpop_llen_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(cluster.nodes[n] for n in cluster.live
                            if n != leader.id)
            events = []
            leader.watch.watch("k", events.append)
            follower.watch.watch("k", events.append)
            resp = write(addr, "rpush", key="k",
                         elements=["a", "b", "c"])
            self.assertEqual(resp.get("rpush"), 3, resp)
            resp = write(addr, "llen", key="k")
            self.assertEqual(resp.get("llen"), 3, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = write(addr, "lpop", key="k")
            self.assertEqual(resp.get("lpop"), "a", resp)
            resp = write(addr, "lpop", key="k", count=5)
            self.assertEqual(resp.get("lpop"), ["b", "c"], resp)
            self.assertTrue(resp.get("deleted"), resp)
            resp = write(addr, "llen", key="k")
            self.assertEqual(resp.get("llen"), 0, resp)
            # A missing-key pop answers nil / [] and fires
            # nothing; the pushes and pops above fired set/set/
            # del on both watched nodes (6 events).
            resp = write(addr, "lpop", key="k")
            self.assertIsNone(resp.get("lpop"), resp)
            resp = write(addr, "lpop", key="k", count=2)
            self.assertEqual(resp.get("lpop"), [], resp)
            deadline = time.monotonic() + 5.0
            while len(events) < 6 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual(len(events), 6, events)
            self.assertEqual(
                sorted(e["op"] for e in events),
                ["del", "del", "set", "set", "set", "set"], events)
            # Wrongtype and bad args.
            write(addr, "set", key="s", value="v")
            for op, fields in (("rpush", {"elements": ["x"]}),
                               ("lpop", {})):
                resp = write(addr, op, key="s", **fields)
                self.assertEqual(resp.get("status"),
                                 f"{op}_failed", resp)
                self.assertEqual(resp.get("reason"), "wrongtype",
                                 resp)
            resp = write(addr, "llen", key="s")
            self.assertEqual(resp.get("status"), "error", resp)
            for bad in ([], ["a"] * 1001, [1], "a", None):
                resp = write(addr, "rpush", key="k", elements=bad)
                self.assertEqual(resp.get("status"), "error", resp)
            for bad in (-1, True, "2"):
                resp = write(addr, "lpop", key="k", count=bad)
                self.assertEqual(resp.get("status"), "error", resp)
            # Dedup: a retried pop with the same session id
            # returns the first element, not the next one.
            write(addr, "rpush", key="k", elements=["x", "y"])
            first = write(addr, "lpop", key="k",
                          client_id="popper", request_id="1")
            retry = write(addr, "lpop", key="k",
                          client_id="popper", request_id="1")
            self.assertEqual(first.get("lpop"), "x", first)
            self.assertEqual(retry.get("lpop"), "x", retry)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"), ["y"], resp)
            # Stale llen from a follower lease.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id], "llen",
                             key="k", stale_ok=True)
                if (resp.get("llen") == 1
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("llen"), 1, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_rpush_lpop_llen_session_module_cli_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.rpush("k", ["a", "b"]).get("rpush"), 2)
                self.assertEqual(session.llen("k").get("llen"), 2)
                self.assertEqual(
                    session.lpop("k").get("lpop"), "a")
                replies = session.pipeline(
                    [{"op": "rpush", "key": "k",
                      "elements": ["c", "d"]},
                     {"op": "lpop", "key": "k", "count": 2},
                     {"op": "lpop", "key": "k", "count": -1},
                     {"op": "llen", "key": "k"}])
                self.assertEqual(replies[0].get("rpush"), 3,
                                 replies[0])
                self.assertEqual(replies[1].get("lpop"),
                                 ["b", "c"], replies[1])
                self.assertEqual(replies[2].get("status"),
                                 "error", replies[2])
                self.assertEqual(replies[3].get("status"),
                                 "error", replies[3])
                self.assertEqual(session.llen("k").get("llen"), 1)
            self.assertEqual(
                client_rpush(addr, "k", ["e"]).get("rpush"), 2)
            self.assertEqual(client_llen(addr, "k").get("llen"), 2)
            self.assertEqual(
                client_lpop(addr, "k", count=2).get("lpop"),
                ["d", "e"])
            self.assertIsNone(client_lpop(addr, "k").get("lpop"))
            host, port = addr
            for argv, expected in (
                    (["rpush", "k", "f", "g"], "2"),
                    (["llen", "k"], "2"),
                    (["lpop", "k"], "f"),
                    (["lpop", "k", "5"], '["g"]'),
                    (["lpop", "k"], "(nil)"),
                    (["llen", "k"], "0")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()

    def test_rpop_lindex_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(cluster.nodes[n] for n in cluster.live
                            if n != leader.id)
            events = []
            leader.watch.watch("k", events.append)
            follower.watch.watch("k", events.append)
            write(addr, "rpush", key="k", elements=["a", "b", "c"])
            resp = write(addr, "lindex", key="k", index=-1)
            self.assertEqual(resp.get("lindex"), "c", resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = write(addr, "lindex", key="k", index=9)
            self.assertIsNone(resp.get("lindex"), resp)
            resp = write(addr, "rpop", key="k")
            self.assertEqual(resp.get("rpop"), "c", resp)
            resp = write(addr, "rpop", key="k", count=5)
            self.assertEqual(resp.get("rpop"), ["b", "a"], resp)
            self.assertTrue(resp.get("deleted"), resp)
            # Missing-key pop/index answer nil and fire nothing;
            # push + pops fired set/set/del on both nodes.
            resp = write(addr, "rpop", key="k")
            self.assertIsNone(resp.get("rpop"), resp)
            resp = write(addr, "rpop", key="k", count=2)
            self.assertEqual(resp.get("rpop"), [], resp)
            deadline = time.monotonic() + 5.0
            while len(events) < 6 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual(len(events), 6, events)
            self.assertEqual(
                sorted(e["op"] for e in events),
                ["del", "del", "set", "set", "set", "set"], events)
            # Wrongtype and bad args.
            write(addr, "set", key="s", value="v")
            resp = write(addr, "rpop", key="s")
            self.assertEqual(resp.get("status"), "rpop_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            resp = write(addr, "lindex", key="s", index=0)
            self.assertEqual(resp.get("status"), "error", resp)
            for bad in (-1, True, "2"):
                resp = write(addr, "rpop", key="k", count=bad)
                self.assertEqual(resp.get("status"), "error", resp)
            for bad in (True, "0", None):
                resp = write(addr, "lindex", key="k", index=bad)
                self.assertEqual(resp.get("status"), "error", resp)
            # Dedup: a retried pop returns the first element.
            write(addr, "rpush", key="k", elements=["x", "y"])
            first = write(addr, "rpop", key="k",
                          client_id="popper", request_id="1")
            retry = write(addr, "rpop", key="k",
                          client_id="popper", request_id="1")
            self.assertEqual(first.get("rpop"), "y", first)
            self.assertEqual(retry.get("rpop"), "y", retry)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"), ["x"], resp)
            # Stale lindex from a follower lease.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id], "lindex",
                             key="k", index=0, stale_ok=True)
                if (resp.get("lindex") == "x"
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("lindex"), "x", resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_rpop_lindex_session_module_cli_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.rpush("k", ["a", "b"]).get("rpush"), 2)
                self.assertEqual(
                    session.lindex("k", -1).get("lindex"), "b")
                self.assertIsNone(
                    session.lindex("k", 5).get("lindex"))
                self.assertEqual(
                    session.rpop("k").get("rpop"), "b")
                replies = session.pipeline(
                    [{"op": "rpush", "key": "k",
                      "elements": ["c", "d"]},
                     {"op": "rpop", "key": "k", "count": 2},
                     {"op": "rpop", "key": "k", "count": -1},
                     {"op": "lindex", "key": "k", "index": 0}])
                self.assertEqual(replies[0].get("rpush"), 3,
                                 replies[0])
                self.assertEqual(replies[1].get("rpop"),
                                 ["d", "c"], replies[1])
                self.assertEqual(replies[2].get("status"),
                                 "error", replies[2])
                self.assertEqual(replies[3].get("status"),
                                 "error", replies[3])
                self.assertEqual(
                    session.lindex("k", 0).get("lindex"), "a")
            self.assertEqual(
                client_rpush(addr, "k", ["e"]).get("rpush"), 2)
            self.assertEqual(
                client_lindex(addr, "k", 1).get("lindex"), "e")
            self.assertEqual(
                client_rpop(addr, "k", count=2).get("rpop"),
                ["e", "a"])
            self.assertIsNone(client_rpop(addr, "k").get("rpop"))
            host, port = addr
            for argv, expected in (
                    (["rpush", "k", "f", "g"], "2"),
                    (["lindex", "k", "-1"], "g"),
                    (["lindex", "k", "9"], "(nil)"),
                    (["rpop", "k"], "g"),
                    (["rpop", "k", "5"], '["f"]'),
                    (["rpop", "k"], "(nil)")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()

    def test_lrem_lset_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            write(addr, "rpush", key="k",
                  elements=["a", "b", "a", "c"])
            resp = write(addr, "lrem", key="k", count=1,
                         element="a")
            self.assertEqual(resp.get("lrem"), 1, resp)
            resp = write(addr, "lset", key="k", index=-1,
                         element="z")
            self.assertEqual(resp.get("lset"), 1, resp)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"),
                             ["b", "a", "z"], resp)
            # No-match lrem answers 0 and fires nothing; the
            # push + lrem + lset fired three sets so far.
            resp = write(addr, "lrem", key="k", count=0,
                         element="zzz")
            self.assertEqual(resp.get("lrem"), 0, resp)
            resp = write(addr, "lrem", key="nope", count=0,
                         element="x")
            self.assertEqual(resp.get("lrem"), 0, resp)
            # LSET failures: missing key, out of range.
            resp = write(addr, "lset", key="nope", index=0,
                         element="x")
            self.assertEqual(resp.get("status"), "lset_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "no_such_key",
                             resp)
            resp = write(addr, "lset", key="k", index=9,
                         element="x")
            self.assertEqual(resp.get("reason"),
                             "index_out_of_range", resp)
            # Wrongtype and bad args (bad args log nothing).
            write(addr, "set", key="s", value="v")
            for op, fields in (
                    ("lrem", {"count": 1, "element": "x"}),
                    ("lset", {"index": 0, "element": "x"})):
                resp = write(addr, op, key="s", **fields)
                self.assertEqual(resp.get("status"),
                                 f"{op}_failed", resp)
                self.assertEqual(resp.get("reason"), "wrongtype",
                                 resp)
            for op, fields in (
                    ("lrem", {"count": True, "element": "x"}),
                    ("lrem", {"count": 1, "element": 3}),
                    ("lrem", {"element": "x"}),
                    ("lset", {"index": "0", "element": "x"}),
                    ("lset", {"index": 0}),
                    ("lset", {"element": "x"})):
                resp = write(addr, op, key="k", **fields)
                self.assertEqual(resp.get("status"), "error", resp)
            # Dedup: a retried lrem returns the first count
            # and removes nothing more.
            write(addr, "rpush", key="k", elements=["a", "a"])
            first = write(addr, "lrem", key="k", count=1,
                          element="a", client_id="remover",
                          request_id="1")
            retry = write(addr, "lrem", key="k", count=1,
                          element="a", client_id="remover",
                          request_id="1")
            self.assertEqual(first.get("lrem"), 1, first)
            self.assertEqual(retry.get("lrem"), 1, retry)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"),
                             ["b", "z", "a", "a"], resp)
            # Removing everything deletes the key and fires
            # del; total events: rpush/lrem/lset/rpush sets,
            # lrem set, final lrem del = 5 set + 1 del.
            resp = write(addr, "lrem", key="k", count=0,
                         element="a")
            self.assertEqual(resp.get("lrem"), 2, resp)
            resp = write(addr, "lrem", key="k", count=0,
                         element="b")
            resp = write(addr, "lrem", key="k", count=0,
                         element="z")
            self.assertTrue(resp.get("deleted"), resp)
            deadline = time.monotonic() + 5.0
            while len(events) < 8 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual(len(events), 8, events)
            self.assertEqual(
                sorted(e["op"] for e in events),
                ["del"] + ["set"] * 7, events)
        finally:
            cluster.stop_all()

    def test_lrem_lset_session_module_cli_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.rpush("k", ["a", "b", "a"]).get("rpush"),
                    3)
                self.assertEqual(
                    session.lset("k", 1, "z").get("lset"), 1)
                self.assertEqual(
                    session.lrem("k", -1, "a").get("lrem"), 1)
                replies = session.pipeline(
                    [{"op": "rpush", "key": "k",
                      "elements": ["a", "a"]},
                     {"op": "lrem", "key": "k", "count": 1,
                      "element": "a"},
                     {"op": "lset", "key": "k", "index": 0,
                      "element": "q"},
                     {"op": "lrem", "key": "k", "count": "x",
                      "element": "a"},
                     {"op": "lset", "key": "k", "index": True,
                      "element": "a"}])
                self.assertEqual(replies[1].get("lrem"), 1,
                                 replies[1])
                self.assertEqual(replies[2].get("lset"), 1,
                                 replies[2])
                self.assertEqual(replies[3].get("status"),
                                 "error", replies[3])
                self.assertEqual(replies[4].get("status"),
                                 "error", replies[4])
                self.assertEqual(
                    session.lrange("k", 0, -1).get("elements"),
                    ["q", "a", "a"])
            self.assertEqual(
                client_lset(addr, "k", -1, "w").get("lset"), 1)
            self.assertEqual(
                client_lrem(addr, "k", 0, "w").get("lrem"), 1)
            host, port = addr
            for argv, expected in (
                    (["lset", "k", "0", "m"], "OK"),
                    (["lrem", "k", "0", "m"], "1"),
                    (["lrem", "k", "0", "m"], "0"),
                    (["lrange", "k", "0", "-1"], '["a"]')):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()


    def test_ltrim_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            write(addr, "rpush", key="k",
                  elements=["a", "b", "c", "d"])
            resp = write(addr, "ltrim", key="k", start=1, stop=-2)
            self.assertEqual(resp.get("ltrim"), 2, resp)
            self.assertEqual(resp.get("removed"), 2, resp)
            # Keeping the whole list and trimming a missing
            # key change and fire nothing.
            resp = write(addr, "ltrim", key="k",
                         start=-100, stop=100)
            self.assertEqual(resp.get("removed"), 0, resp)
            resp = write(addr, "ltrim", key="nope",
                         start=0, stop=-1)
            self.assertEqual(resp.get("ltrim"), 0, resp)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"), ["b", "c"], resp)
            # Wrongtype and bad args (bad args log nothing).
            write(addr, "set", key="s", value="v")
            resp = write(addr, "ltrim", key="s", start=0, stop=-1)
            self.assertEqual(resp.get("status"), "ltrim_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            for fields in ({"start": True, "stop": -1},
                           {"start": 0, "stop": "x"},
                           {"start": 0}, {"stop": -1}):
                resp = write(addr, "ltrim", key="k", **fields)
                self.assertEqual(resp.get("status"), "error", resp)
            # Dedup: a retried trim returns the first length
            # and trims nothing more (a second 1..-1 would
            # otherwise drop "b" as well).
            write(addr, "rpush", key="k", elements=["d", "e"])
            first = write(addr, "ltrim", key="k", start=1, stop=-1,
                          client_id="trimmer", request_id="1")
            retry = write(addr, "ltrim", key="k", start=1, stop=-1,
                          client_id="trimmer", request_id="1")
            self.assertEqual(first.get("ltrim"), 3, first)
            self.assertEqual(retry.get("ltrim"), 3, retry)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"),
                             ["c", "d", "e"], resp)
            # Trimming everything deletes the key, fires del.
            # Events: rpush set, ltrim set, rpush set, ltrim
            # set, final ltrim del = 4 set + 1 del; the
            # no-change trims fired nothing.
            resp = write(addr, "ltrim", key="k", start=3, stop=3)
            self.assertEqual(resp.get("ltrim"), 0, resp)
            self.assertTrue(resp.get("deleted"), resp)
            deadline = time.monotonic() + 5.0
            while len(events) < 5 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual(len(events), 5, events)
            self.assertEqual(
                sorted(e["op"] for e in events),
                ["del"] + ["set"] * 4, events)
        finally:
            cluster.stop_all()

    def test_ltrim_session_module_cli_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.rpush("k", ["a", "b", "c"]).get("rpush"),
                    3)
                self.assertEqual(
                    session.ltrim("k", 1, -1).get("ltrim"), 2)
                replies = session.pipeline(
                    [{"op": "rpush", "key": "k",
                      "elements": ["d", "e"]},
                     {"op": "ltrim", "key": "k",
                      "start": -2, "stop": -1},
                     {"op": "ltrim", "key": "k",
                      "start": "x", "stop": -1},
                     {"op": "ltrim", "key": "k", "start": 0}])
                self.assertEqual(replies[1].get("ltrim"), 2,
                                 replies[1])
                self.assertEqual(replies[2].get("status"),
                                 "error", replies[2])
                self.assertEqual(replies[3].get("status"),
                                 "error", replies[3])
                self.assertEqual(
                    session.lrange("k", 0, -1).get("elements"),
                    ["d", "e"])
            self.assertEqual(
                client_ltrim(addr, "k", 0, 0).get("ltrim"), 1)
            host, port = addr
            for argv, expected in (
                    (["rpush", "k", "f", "g"], "3"),
                    (["ltrim", "k", "1", "-1"], "OK"),
                    (["lrange", "k", "0", "-1"], '["f", "g"]'),
                    (["ltrim", "k", "5", "9"], "OK"),
                    (["lrange", "k", "0", "-1"], "[]")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()


    def test_linsert_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k", events.append)
            write(addr, "rpush", key="k",
                  elements=["a", "b", "a"])
            resp = write(addr, "linsert", key="k",
                         position="after", pivot="a",
                         element="x")
            self.assertEqual(resp.get("linsert"), 4, resp)
            resp = write(addr, "linsert", key="k",
                         position="BEFORE", pivot="b",
                         element="y")
            self.assertEqual(resp.get("linsert"), 5, resp)
            # Missing key 0 / pivot absent -1: no change.
            resp = write(addr, "linsert", key="nope",
                         position="BEFORE", pivot="a",
                         element="x")
            self.assertEqual(resp.get("linsert"), 0, resp)
            resp = write(addr, "linsert", key="k",
                         position="AFTER", pivot="zz",
                         element="x")
            self.assertEqual(resp.get("linsert"), -1, resp)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"),
                             ["a", "x", "y", "b", "a"], resp)
            # Wrongtype and bad args (bad args log nothing).
            write(addr, "set", key="s", value="v")
            resp = write(addr, "linsert", key="s",
                         position="BEFORE", pivot="v",
                         element="x")
            self.assertEqual(resp.get("status"),
                             "linsert_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            for fields in ({"position": "MIDDLE", "pivot": "a",
                            "element": "x"},
                           {"position": "BEFORE", "pivot": 1,
                            "element": "x"},
                           {"position": "BEFORE", "pivot": "a"},
                           {"pivot": "a", "element": "x"}):
                resp = write(addr, "linsert", key="k", **fields)
                self.assertEqual(resp.get("status"), "error", resp)
            # Dedup: a retried insert returns the first length
            # and inserts no second copy.
            first = write(addr, "linsert", key="k",
                          position="AFTER", pivot="b",
                          element="z", client_id="inserter",
                          request_id="1")
            retry = write(addr, "linsert", key="k",
                          position="AFTER", pivot="b",
                          element="z", client_id="inserter",
                          request_id="1")
            self.assertEqual(first.get("linsert"), 6, first)
            self.assertEqual(retry.get("linsert"), 6, retry)
            resp = write(addr, "lrange", key="k", start=0, stop=-1)
            self.assertEqual(resp.get("elements"),
                             ["a", "x", "y", "b", "z", "a"], resp)
            # Events: rpush + 3 successful inserts = 4 set; the
            # missing-key / absent-pivot / failed inserts and
            # the dedup retry fired nothing.
            deadline = time.monotonic() + 5.0
            while len(events) < 4 and time.monotonic() < deadline:
                time.sleep(0.05)
            time.sleep(0.3)
            self.assertEqual(len(events), 4, events)
            self.assertEqual([e["op"] for e in events],
                             ["set"] * 4, events)
        finally:
            cluster.stop_all()

    def test_linsert_session_module_cli_pipeline(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.rpush("k", ["a", "c"]).get("rpush"), 2)
                self.assertEqual(
                    session.linsert("k", "BEFORE", "c", "b")
                    .get("linsert"), 3)
                replies = session.pipeline(
                    [{"op": "linsert", "key": "k",
                      "position": "after", "pivot": "c",
                      "element": "d"},
                     {"op": "linsert", "key": "k",
                      "position": "MIDDLE", "pivot": "c",
                      "element": "x"},
                     {"op": "linsert", "key": "k",
                      "position": "AFTER", "pivot": "c"},
                     {"op": "linsert", "key": "nope",
                      "position": "AFTER", "pivot": "c",
                      "element": "x"}])
                self.assertEqual(replies[0].get("linsert"), 4,
                                 replies[0])
                self.assertEqual(replies[1].get("status"),
                                 "error", replies[1])
                self.assertEqual(replies[2].get("status"),
                                 "error", replies[2])
                self.assertEqual(replies[3].get("linsert"), 0,
                                 replies[3])
                self.assertEqual(
                    session.lrange("k", 0, -1).get("elements"),
                    ["a", "b", "c", "d"])
            self.assertEqual(
                client_linsert(addr, "k", "before", "a", "z")
                .get("linsert"), 5)
            host, port = addr
            for argv, expected in (
                    (["linsert", "k", "after", "d", "e"], "6"),
                    (["linsert", "k", "AFTER", "zz", "e"], "-1"),
                    (["linsert", "nope", "BEFORE", "a", "e"], "0"),
                    (["lrange", "k", "0", "-1"],
                     '["z", "a", "b", "c", "d", "e"]')):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
        finally:
            cluster.stop_all()

    def test_lpos_cluster(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(cluster.nodes[n] for n in cluster.live
                            if n != leader.id)
            events = []
            leader.watch.watch("k", events.append)
            write(addr, "rpush", key="k",
                  elements=["a", "b", "c", "1", "2", "3",
                            "c", "c"])
            resp = write(addr, "lpos", key="k", element="c")
            self.assertEqual(resp.get("lpos"), 2, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            for fields, expected in (
                    ({"rank": 2}, 6),
                    ({"rank": -1}, 7),
                    ({"count": 2}, [2, 6]),
                    ({"count": 0}, [2, 6, 7]),
                    ({"rank": -1, "count": 2}, [7, 6]),
                    ({"maxlen": 2}, None),
                    ({"maxlen": 3}, 2)):
                resp = write(addr, "lpos", key="k", element="c",
                             **fields)
                self.assertEqual(resp.get("lpos"), expected, resp)
            # Missing key / no match: nil single, [] count.
            resp = write(addr, "lpos", key="nope", element="c")
            self.assertIsNone(resp.get("lpos"), resp)
            resp = write(addr, "lpos", key="nope", element="c",
                         count=0)
            self.assertEqual(resp.get("lpos"), [], resp)
            resp = write(addr, "lpos", key="k", element="zz",
                         count=3)
            self.assertEqual(resp.get("lpos"), [], resp)
            # Wrongtype and bad options are client errors.
            write(addr, "set", key="s", value="v")
            resp = write(addr, "lpos", key="s", element="v")
            self.assertEqual(resp.get("status"), "error", resp)
            for fields in ({"element": 1}, {"element": "c",
                                            "rank": 0},
                           {"element": "c", "rank": True},
                           {"element": "c", "count": -1},
                           {"element": "c", "count": None},
                           {"element": "c", "maxlen": -1},
                           {"element": "c", "maxlen": "3"},
                           {}):
                resp = write(addr, "lpos", key="k", **fields)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            # A read fires no watch event: only the rpush set.
            time.sleep(0.3)
            self.assertEqual([e["op"] for e in events], ["set"],
                             events)
            # Stale lpos from a follower lease.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = write(cluster.addrs[follower.id], "lpos",
                             key="k", element="c", rank=-1,
                             stale_ok=True)
                if (resp.get("lpos") == 7
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("lpos"), 7, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_lpos_session_module_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.rpush("k", ["a", "c", "b", "c"])
                    .get("rpush"), 4)
                # Read-your-writes through the session.
                self.assertEqual(
                    session.lpos("k", "c").get("lpos"), 1)
                self.assertEqual(
                    session.lpos("k", "c", rank=-1).get("lpos"),
                    3)
                self.assertEqual(
                    session.lpos("k", "c", count=0).get("lpos"),
                    [1, 3])
                self.assertIsNone(
                    session.lpos("k", "zz").get("lpos"))
                self.assertEqual(
                    session.lpos("k", "zz", count=2)
                    .get("lpos"), [])
                self.assertEqual(
                    session.lpos("k", "c", rank=0)
                    .get("status"), "error")
                # Not a pipeline op: the pipeline is writes.
                replies = session.pipeline(
                    [{"op": "lpos", "key": "k", "element": "c"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            self.assertEqual(
                client_lpos(addr, "k", "c", rank=2).get("lpos"),
                3)
            self.assertEqual(
                client_lpos(addr, "k", "c", rank=-1, count=2)
                .get("lpos"), [3, 1])
            self.assertEqual(
                client_lpos(addr, "k", "c", maxlen=1)
                .get("lpos"), None)
            host, port = addr
            for argv, expected in (
                    (["lpos", "k", "c"], "1"),
                    (["lpos", "k", "c", "--rank", "-1"], "3"),
                    (["lpos", "k", "c", "--count", "0"],
                     "[1, 3]"),
                    (["lpos", "k", "c", "--rank", "-1",
                      "--count", "2"], "[3, 1]"),
                    (["lpos", "k", "c", "--maxlen", "1"],
                     "(nil)"),
                    (["lpos", "k", "zz"], "(nil)"),
                    (["lpos", "k", "zz", "--count", "2"], "[]"),
                    (["lpos", "nope", "c"], "(nil)")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected)
            # A bad option is a CLI error, not a position.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "lpos", "k", "c", "--rank", "0"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 1, out.stdout)
            self.assertIn("rank", out.stderr)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
