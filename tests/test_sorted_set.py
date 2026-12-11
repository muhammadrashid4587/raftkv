"""Tests for raftkv sorted sets (zadd / zrange / zscore / zcard /
zrem / zrevrange / zrank / zrevrank / zrangebyscore /
zrevrangebyscore /
zcount / zmscore / zrangebylex).

A zadd is a write replicated through the Raft log like any
other: {"op": "zadd", "key": k, "pairs": [[m, s], ...]} adds
members with scores to the sorted set at k and returns the
number of members that did not exist before. A missing key is
created as an empty sorted set; the outcome is decided when the
entry applies — at its exact position in the log — so every node
computes the same count, a plain string value fails distinctly
with wrongtype, and a retry with the same session id returns the
first attempt's count instead of adding twice. A zrange reads
members back through the same ReadIndex path as a get, in score
order — score first, member name second, so ties break
lexicographically — with negative indexes counting back from the
end and out-of-range bounds clamped, like a getrange. A zscore
reads one member's score back the same way: None when the key or
the member is missing. A zcard reads the member count: 0 when
the key does not exist. A zrem deletes members the same way a
zadd adds them — through the log, decided at apply time — and
answers how many it actually removed; removing the last member
deletes the key outright, like an hdel. A zrevrange reads members
back highest-scored first, with the same index rules as a
zrange, and a zrank answers one member's 0-based position in
score order: None when the key or the member is missing. A
zrevrank answers the same position in reverse score order,
highest first, and either rank carries the member's score
beside it under WITHSCORE. A
zrangebyscore reads the members whose scores fall in [min, max]
— "-inf" / "+inf" for the ends, "(N" for an exclusive bound —
with a LIMIT riding as offset / count; a zrevrangebyscore reads
the same members highest-scored first, with the bounds riding
max first; a zcount counts them. A zmscore reads several
members' scores in one call — one score per requested member,
None where a member is not in the set. A zrangebylex reads the
members whose names fall in [min, max] — "-" / "+" for the ends,
"[name" for an inclusive bound, "(name" for an exclusive one —
in lexicographic order, with a LIMIT riding as offset / count.
A unified zrange reads the same set by rank, by score
(BYSCORE), or by lex (BYLEX), reversed under REV and capped by
LIMIT, with WITHSCORES by rank or score. A zremrangebyscore deletes the
members whose scores fall in [min, max] and answers how many it
removed; a zremrangebyrank deletes the members from start to
stop inclusive, in score order, with the same negative-index and
clamping rules as a zrange — and removing the last member deletes
the key outright, like a zrem. A zremrangebylex deletes the
members whose names fall in [min, max] — "-" / "+" for the ends,
"[name" for an inclusive bound, "(name" for an exclusive one —
and answers how many it removed, with the same
last-member-deletes-the-key rule. A zrandmember draws random
member(s) of the set — one member with no count, or a list with
one: a positive count draws distinct members, at most the size
of the set, a negative count draws with replacement, and 0
draws [] — with withscores riding each drawn member with its
score as a [member, score] pair. A zscan reads one page of the
set — the [member, score] pairs from a cursor on, in score
order, at most COUNT members examined and filtered by a MATCH
glob on member names — and the next cursor to pass back, 0 when
the scan is done. A zincrby adds to one member's
score and answers the member's new score — a missing key is
created as an empty sorted set and a missing member starts at 0.
A zpopmin / zpopmax removes and returns the lowest- /
highest-scored members as [member, score] pairs, at most count
of them — and popping the last member deletes the key outright,
like a zrem. A zmpop pops the same way from the first
non-empty sorted set among several keys — MIN or MAX, at most
count members — answering [key, pairs], or None when every key
is missing. A zunionstore / zinterstore stores the union /
intersection of several sorted sets at a destination key and
answers how many members the stored set holds — every source
contributing its members with their scores multiplied by its
weight and combined by an aggregate (SUM by default, or MIN /
MAX) — a missing source counting as an empty set, an empty
result deleting the destination outright, and a plain-string
source failing with wrongtype instead of writing.
"""

import threading
import time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session, zscan_all as client_zscan_all
from raftkv.store import KVStore, ZSET_PREFIX
from raftkv.transport import send_rpc


def zadd(addr, key="board", pairs=None, client_id=None,
         request_id=None):
    msg = {"type": "client", "op": "zadd", "key": key,
           "pairs": pairs if pairs is not None
           else [["alice", 1.5], ["bob", 2.0]]}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zrange(addr, key="board", start=0, stop=-1, withscores=False,
           by=None, rev=None, offset=None, count=None):
    msg = {"type": "client", "op": "zrange", "key": key,
           "start": start, "stop": stop, "withscores": withscores}
    if by is not None:
        msg["by"] = by
    if rev is not None:
        msg["rev"] = rev
    if offset is not None:
        msg["offset"] = offset
    if count is not None:
        msg["count"] = count
    return client_request(addr, msg)


def zscore(addr, key="board", member="alice"):
    return client_request(addr, {"type": "client", "op": "zscore",
                                 "key": key, "member": member})


def zcard(addr, key="board"):
    return client_request(addr, {"type": "client", "op": "zcard",
                                 "key": key})


def zrem(addr, key="board", members=None, client_id=None,
         request_id=None):
    msg = {"type": "client", "op": "zrem", "key": key,
           "members": members if members is not None else ["alice"]}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zrevrange(addr, key="board", start=0, stop=-1, withscores=False):
    return client_request(addr, {"type": "client", "op": "zrevrange",
                                 "key": key, "start": start,
                                 "stop": stop,
                                 "withscores": withscores})


def zrank(addr, key="board", member="alice", withscore=None):
    msg = {"type": "client", "op": "zrank",
           "key": key, "member": member}
    if withscore is not None:
        msg["withscore"] = withscore
    return client_request(addr, msg)


def zrevrank(addr, key="board", member="alice", withscore=None):
    msg = {"type": "client", "op": "zrevrank",
           "key": key, "member": member}
    if withscore is not None:
        msg["withscore"] = withscore
    return client_request(addr, msg)


def zrangebyscore(addr, key="board", min_score="-inf",
                  max_score="+inf", withscores=False, offset=None,
                  count=None):
    msg = {"type": "client", "op": "zrangebyscore", "key": key,
           "min": min_score, "max": max_score,
           "withscores": withscores}
    if offset is not None:
        msg["offset"] = offset
    if count is not None:
        msg["count"] = count
    return client_request(addr, msg)


def zrevrangebyscore(addr, key="board", max_score="+inf",
                     min_score="-inf", withscores=False, offset=None,
                     count=None):
    msg = {"type": "client", "op": "zrevrangebyscore", "key": key,
           "max": max_score, "min": min_score,
           "withscores": withscores}
    if offset is not None:
        msg["offset"] = offset
    if count is not None:
        msg["count"] = count
    return client_request(addr, msg)


def zcount(addr, key="board", min_score="-inf", max_score="+inf"):
    return client_request(addr, {"type": "client", "op": "zcount",
                                 "key": key, "min": min_score,
                                 "max": max_score})


def zmscore(addr, key="board", members=None):
    return client_request(addr, {"type": "client", "op": "zmscore",
                                 "key": key,
                                 "members": members if members
                                 is not None else ["alice"]})


def zrangebylex(addr, key="board", min_name="-", max_name="+",
                offset=None, count=None):
    msg = {"type": "client", "op": "zrangebylex", "key": key,
           "min": min_name, "max": max_name}
    if offset is not None:
        msg["offset"] = offset
    if count is not None:
        msg["count"] = count
    return client_request(addr, msg)


def zrevrangebylex(addr, key="board", max_name="+", min_name="-",
                   offset=None, count=None):
    msg = {"type": "client", "op": "zrevrangebylex", "key": key,
           "max": max_name, "min": min_name}
    if offset is not None:
        msg["offset"] = offset
    if count is not None:
        msg["count"] = count
    return client_request(addr, msg)


def zlexcount(addr, key="board", min_name="-", max_name="+"):
    return client_request(addr, {"type": "client",
                                 "op": "zlexcount", "key": key,
                                 "min": min_name,
                                 "max": max_name})


def zrandmember(addr, key="board", count=None, withscores=False):
    msg = {"type": "client", "op": "zrandmember", "key": key}
    if count is not None:
        msg["count"] = count
    if withscores:
        msg["withscores"] = True
    return client_request(addr, msg)


def zscan(addr, key="board", cursor=0, match=None, count=10):
    msg = {"type": "client", "op": "zscan", "key": key,
           "cursor": cursor, "count": count}
    if match is not None:
        msg["match"] = match
    return client_request(addr, msg)


def zunionstore(addr, dest="union", keys=None, weights=None,
                aggregate=None, client_id=None, request_id=None):
    msg = {"type": "client", "op": "zunionstore", "key": dest,
           "keys": keys if keys is not None else ["a", "b"]}
    if weights is not None:
        msg["weights"] = weights
    if aggregate is not None:
        msg["aggregate"] = aggregate
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zinterstore(addr, dest="inter", keys=None, weights=None,
                aggregate=None, client_id=None, request_id=None):
    msg = {"type": "client", "op": "zinterstore", "key": dest,
           "keys": keys if keys is not None else ["a", "b"]}
    if weights is not None:
        msg["weights"] = weights
    if aggregate is not None:
        msg["aggregate"] = aggregate
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zrangestore(addr, dest="stored", src="a", min_value=None,
                max_value=None, by=None, rev=None, offset=None,
                count=None, client_id=None, request_id=None):
    msg = {"type": "client", "op": "zrangestore", "key": dest,
           "src": src}
    if min_value is not None:
        msg["min"] = min_value
    if max_value is not None:
        msg["max"] = max_value
    if by is not None:
        msg["by"] = by
    if rev is not None:
        msg["rev"] = rev
    if offset is not None:
        msg["offset"] = offset
    if count is not None:
        msg["count"] = count
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zdiffstore(addr, dest="diff", keys=None, client_id=None,
               request_id=None):
    msg = {"type": "client", "op": "zdiffstore", "key": dest,
           "keys": keys if keys is not None else ["a", "b"]}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zdiff(addr, keys=None, withscores=False):
    return client_request(addr, {"type": "client", "op": "zdiff",
                                 "keys": keys if keys is not None
                                 else ["a", "b"],
                                 "withscores": withscores})


def zcombine(addr, op, keys=None, weights=None, aggregate=None,
             withscores=False):
    msg = {"type": "client", "op": op,
           "keys": keys if keys is not None else ["a", "b"],
           "withscores": withscores}
    if weights is not None:
        msg["weights"] = weights
    if aggregate is not None:
        msg["aggregate"] = aggregate
    return client_request(addr, msg)


def zintercard(addr, keys=None, limit=None):
    msg = {"type": "client", "op": "zintercard",
           "keys": keys if keys is not None else ["a", "b"]}
    if limit is not None:
        msg["limit"] = limit
    return client_request(addr, msg)


def zremrangebyscore(addr, key="board", min_score="-inf",
                     max_score="+inf", client_id=None,
                     request_id=None):
    msg = {"type": "client", "op": "zremrangebyscore", "key": key,
           "min": min_score, "max": max_score}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zremrangebyrank(addr, key="board", start=0, stop=-1,
                    client_id=None, request_id=None):
    msg = {"type": "client", "op": "zremrangebyrank", "key": key,
           "start": start, "stop": stop}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zremrangebylex(addr, key="board", min_name="-", max_name="+",
                   client_id=None, request_id=None):
    msg = {"type": "client", "op": "zremrangebylex", "key": key,
           "min": min_name, "max": max_name}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zincrby(addr, key="board", member="alice", increment=1.0,
            client_id=None, request_id=None):
    msg = {"type": "client", "op": "zincrby", "key": key,
           "member": member, "increment": increment}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zpopmin(addr, key="board", count=1, client_id=None,
            request_id=None):
    msg = {"type": "client", "op": "zpopmin", "key": key,
           "count": count}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zpopmax(addr, key="board", count=1, client_id=None,
            request_id=None):
    msg = {"type": "client", "op": "zpopmax", "key": key,
           "count": count}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def zmpop(addr, keys=None, where="MIN", count=1, client_id=None,
          request_id=None):
    msg = {"type": "client", "op": "zmpop",
           "keys": keys if keys is not None else ["a", "b"],
           "where": where, "count": count}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def watch_in_thread(addr, key, timeout=5.0):
    """Issue a watch RPC on a thread (it blocks until an event or
    the timeout) and return the thread plus a slot for the reply."""
    slot: dict = {}

    def _run():
        host, port = addr
        slot["resp"] = send_rpc(
            host, port, {"type": "watch", "key": key,
                         "timeout": timeout}, timeout=timeout + 5.0)

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return t, slot


def write(addr, key="board", value="plain"):
    return client_request(addr, {"type": "client", "op": "set",
                                 "key": key, "value": value})


def wait_for_members(node, key, members, timeout=5.0):
    """Poll a node's local state machine until the sorted set at
    key holds exactly ``members`` in score order."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if node.sm.zrange(key, 0, -1) == members:
            return True
        time.sleep(0.02)
    return False


class TestSortedSetStore(unittest.TestCase):
    def test_zadd_missing_key_creates_set_and_counts_new_members(self):
        store = KVStore()
        resp = store.apply({"op": "zadd", "key": "b",
                            "pairs": [["alice", 1.5], ["bob", 2.0]]})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zadd"), 2, resp)
        self.assertEqual(store.zcard("b"), 2)

    def test_zadd_score_update_is_not_counted(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.5]]})
        resp = store.apply({"op": "zadd", "key": "b",
                            "pairs": [["alice", 3.0], ["carol", 1.0]]})
        self.assertEqual(resp.get("zadd"), 1, resp)
        self.assertEqual(store.zscore("b", "alice"), 3.0)

    def test_zadd_repeated_member_in_one_call_counts_once(self):
        store = KVStore()
        resp = store.apply({"op": "zadd", "key": "b",
                            "pairs": [["alice", 1.0], ["alice", 2.0]]})
        self.assertEqual(resp.get("zadd"), 1, resp)
        self.assertEqual(store.zscore("b", "alice"), 2.0)

    def test_zrange_orders_by_score_then_member(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        self.assertEqual(store.zrange("b", 0, -1),
                         ["dan", "alice", "bob", "carol"])
        self.assertEqual(store.zrange("b", 0, -1, withscores=True),
                         [["dan", 0.5], ["alice", 1.0], ["bob", 2.0],
                          ["carol", 2.0]])

    def test_zrange_negative_indexes_and_clamping(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["a", 1.0], ["b", 2.0], ["c", 3.0]]})
        self.assertEqual(store.zrange("b", -2, -1), ["b", "c"])
        self.assertEqual(store.zrange("b", 0, 99), ["a", "b", "c"])
        self.assertEqual(store.zrange("b", 2, 1), [])
        self.assertEqual(store.zrange("b", 5, 9), [])
        self.assertEqual(store.zrange("b", -99, 1), ["a", "b"])

    def test_zscore_zcard_missing_key_and_member(self):
        store = KVStore()
        self.assertIsNone(store.zscore("nope", "alice"))
        self.assertEqual(store.zcard("nope"), 0)
        self.assertEqual(store.zrange("nope", 0, -1), [])
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        self.assertIsNone(store.zscore("b", "nope"))
        self.assertEqual(store.zcard("b"), 1)

    def test_zadd_on_plain_string_fails_wrongtype(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        resp = store.apply({"op": "zadd", "key": "b",
                            "pairs": [["alice", 1.0]]})
        self.assertEqual(resp.get("status"), "zadd_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("b"), "plain")

    def test_zrange_zscore_zcard_on_plain_string_raise(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zrange("b", 0, -1)
        with self.assertRaises(TypeError):
            store.zscore("b", "alice")
        with self.assertRaises(TypeError):
            store.zcard("b")

    def test_zadd_rejects_malformed_pairs(self):
        store = KVStore()
        for bad in ([], [["alice"]], [["alice", "high"]],
                    [["alice", True]], [["alice", float("inf")]],
                    [[1, 2.0]], "not-a-list"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.apply({"op": "zadd", "key": "b", "pairs": bad})

    def test_zrange_rejects_bad_bounds(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for start, stop in ((0.5, -1), (0, "x"), (True, -1)):
            with self.assertRaises(ValueError):
                store.zrange("b", start, stop)

    def test_zrange_unified_byscore_bylex_rev_limit(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 2.0], ["dan", 3.0]]})
        # REV by rank indexes into the reversed order.
        self.assertEqual(store.zrange("b", 0, 1, rev=True),
                         ["dan", "carol"])
        self.assertEqual(
            store.zrange("b", 0, -1, rev=True, withscores=True),
            [["dan", 3.0], ["carol", 2.0], ["bob", 2.0],
             ["alice", 1.0]])
        # BYSCORE: (min, max) ascending, exclusive bound, LIMIT,
        # WITHSCORES; the Redis spelling and case are accepted.
        self.assertEqual(
            store.zrange("b", "(1", "2", by="BYSCORE",
                         withscores=True),
            [["bob", 2.0], ["carol", 2.0]])
        self.assertEqual(
            store.zrange("b", "-inf", "+inf", by="score",
                         offset=1, count=2),
            ["bob", "carol"])
        # REV swaps the bound order, like Redis: (max, min),
        # and LIMIT counts into the reversed order.
        self.assertEqual(
            store.zrange("b", "+inf", "(1", by="SCORE", rev=True),
            ["dan", "carol", "bob"])
        self.assertEqual(
            store.zrange("b", "2", "-inf", by="SCORE", rev=True,
                         offset=1, count=1),
            ["bob"])
        # A score range whose low sits past its high is empty.
        self.assertEqual(
            store.zrange("b", "3", "1", by="SCORE"), [])
        # BYLEX: (min, max) by name, REV rides ("+", "-") ends
        # first with LIMIT into the reversed order.
        self.assertEqual(
            store.zrange("b", "[bob", "+", by="BYLEX"),
            ["bob", "carol", "dan"])
        self.assertEqual(
            store.zrange("b", "+", "(bob", by="lex", rev=True,
                         offset=0, count=2),
            ["dan", "carol"])
        self.assertEqual(
            store.zrange("b", "-", "[bob", by="LEX"),
            ["alice", "bob"])
        # Missing key: every mode answers [].
        self.assertEqual(
            store.zrange("nope", "-inf", "+inf", by="SCORE"), [])
        self.assertEqual(
            store.zrange("nope", "-", "+", by="LEX"), [])
        self.assertEqual(store.zrange("nope", 0, -1, rev=True), [])

    def test_zrange_unified_rejects_bad_options(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        store.apply({"op": "set", "key": "s", "value": "plain"})
        for args, kwargs in (
                (("b", 0, -1), {"by": "nope"}),
                (("b", 0, -1), {"by": 1}),
                (("b", 0, -1), {"rev": "yes"}),
                (("b", 0, -1), {"withscores": "yes"}),
                # LIMIT is BYSCORE / BYLEX only, like Redis.
                (("b", 0, -1), {"offset": 0, "count": 1}),
                (("b", 0, -1), {"count": 1}),
                # WITHSCORES never rides BYLEX.
                (("b", "-", "+"), {"by": "LEX",
                                   "withscores": True}),
                (("b", "-inf", "+inf"), {"by": "SCORE",
                                         "offset": True}),
                (("b", "-inf", "+inf"), {"by": "SCORE",
                                         "count": 1.5}),
                (("b", "x", "2"), {"by": "SCORE"}),
                (("b", "alice", "+"), {"by": "LEX"}),
                # Bad options are errors even on a missing key:
                # validation runs before the lookup.
                (("nope", "x", "2"), {"by": "SCORE"}),
                (("nope", 0, -1), {"offset": 0})):
            with self.assertRaises(ValueError,
                                   msg=f"{args} {kwargs}"):
                store.zrange(*args, **kwargs)
        for kwargs in ({"by": "SCORE"}, {"by": "LEX"},
                       {"rev": True}):
            start, stop = (("-inf", "+inf") if kwargs.get("by")
                           == "SCORE" else
                           ("-", "+") if kwargs.get("by") == "LEX"
                           else (0, -1))
            with self.assertRaises(TypeError, msg=str(kwargs)):
                store.zrange("s", start, stop, **kwargs)

    def test_zrandmember_draws_from_the_set(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]})
        # One draw is a member of the set; enough draws cover
        # every member — (2/3)^100 is ~1e-18, so a member missing
        # after 100 draws would mean the draw is broken, not
        # unlucky.
        seen = {store.zrandmember("b") for _ in range(100)}
        self.assertEqual(seen, {"alice", "bob", "carol"})
        # A positive count draws distinct members, at most the
        # size of the set.
        drawn = store.zrandmember("b", 2)
        self.assertEqual(len(drawn), 2)
        self.assertEqual(len(set(drawn)), 2)
        self.assertTrue(all(m in ("alice", "bob", "carol")
                            for m in drawn))
        self.assertEqual(sorted(store.zrandmember("b", 10)),
                         ["alice", "bob", "carol"])
        self.assertEqual(store.zrandmember("b", 0), [])
        # A negative count draws with replacement: 10 draws from
        # a 3-member set must repeat a member (pigeonhole).
        drawn = store.zrandmember("b", -10)
        self.assertEqual(len(drawn), 10)
        self.assertLess(len(set(drawn)), 10)
        self.assertTrue(all(m in ("alice", "bob", "carol")
                            for m in drawn))
        # Withscores rides each drawn member with its score.
        pairs = store.zrandmember("b", 3, withscores=True)
        self.assertEqual(sorted(pairs),
                         [["alice", 1.0], ["bob", 2.0],
                          ["carol", 3.0]])

    def test_zrandmember_missing_key_and_wrongtype(self):
        store = KVStore()
        self.assertIsNone(store.zrandmember("nope"))
        self.assertEqual(store.zrandmember("nope", 3), [])
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zrandmember("b")
        with self.assertRaises(TypeError):
            store.zrandmember("b", 2)

    def test_zrandmember_rejects_bad_args(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for bad in (0.5, "two", True):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.zrandmember("b", bad)
        with self.assertRaises(ValueError):
            store.zrandmember("b", withscores=True)

    def test_zscan_pages_in_score_order(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["dave", 3.0], ["carol", 2.0]]})
        # Pages come back in score order — score first, member
        # name second — and the cursor resumes exactly where
        # the last page left off.
        cursor, pairs = store.zscan("b", 0, count=2)
        self.assertEqual(pairs, [["alice", 1.0], ["bob", 2.0]])
        self.assertEqual(cursor, 2)
        cursor, pairs = store.zscan("b", cursor, count=2)
        self.assertEqual(pairs, [["carol", 2.0], ["dave", 3.0]])
        self.assertEqual(cursor, 0)
        # One page holds the whole set when the count covers it.
        self.assertEqual(store.zscan("b", 0, count=10),
                         (0, [["alice", 1.0], ["bob", 2.0],
                              ["carol", 2.0], ["dave", 3.0]]))
        # MATCH filters member names: a selective pattern can
        # answer a page with no pairs at all and a cursor still
        # to go, since COUNT bounds the members examined, not
        # the pairs returned.
        cursor, pairs = store.zscan("b", 0, match="c*", count=1)
        self.assertEqual(pairs, [])
        self.assertEqual(cursor, 1)
        cursor, pairs = store.zscan("b", cursor, match="c*",
                                    count=1)
        self.assertEqual(pairs, [])
        self.assertEqual(cursor, 2)
        cursor, pairs = store.zscan("b", cursor, match="c*",
                                    count=1)
        self.assertEqual(pairs, [["carol", 2.0]])
        self.assertEqual(cursor, 3)
        cursor, pairs = store.zscan("b", cursor, match="c*",
                                    count=1)
        self.assertEqual(pairs, [])
        self.assertEqual(cursor, 0)
        # A glob with ? and a character class matches too.
        self.assertEqual(store.zscan("b", 0, match="b?b", count=10),
                         (0, [["bob", 2.0]]))
        self.assertEqual(store.zscan("b", 0, match="[ad]*",
                                     count=10),
                         (0, [["alice", 1.0], ["dave", 3.0]]))

    def test_zscan_missing_key_and_wrongtype(self):
        store = KVStore()
        self.assertEqual(store.zscan("nope"), (0, []))
        self.assertEqual(store.zscan("nope", 5), (0, []))
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        # A cursor past the end finishes the scan.
        self.assertEqual(store.zscan("b", 1), (0, []))
        self.assertEqual(store.zscan("b", 100), (0, []))
        store.apply({"op": "set", "key": "s", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zscan("s")

    def test_zscan_rejects_bad_args(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for bad in (-1, 1.5, "0", True):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.zscan("b", bad)
        for bad in (0, 1001, "ten", True):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.zscan("b", 0, count=bad)
        with self.assertRaises(ValueError):
            store.zscan("b", 0, match=123)

    def test_zunionstore_sums_scores(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["carol", 3.0]]})
        # SUM by default: a member in both sets adds its scores,
        # a member in one keeps its score there.
        resp = store.apply({"op": "zunionstore", "key": "u",
                            "keys": ["a", "b"]})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zunionstore"), 3, resp)
        self.assertEqual(store.zrange("u", 0, -1, True),
                         [["alice", 1.0], ["carol", 3.0],
                          ["bob", 12.0]])
        # A missing source counts as an empty set.
        resp = store.apply({"op": "zunionstore", "key": "u2",
                            "keys": ["a", "nope"]})
        self.assertEqual(resp.get("zunionstore"), 2, resp)
        self.assertEqual(store.zrange("u2", 0, -1, True),
                         [["alice", 1.0], ["bob", 2.0]])
        # The union of nothing but missing keys is empty — and
        # with no destination key to delete, nothing changes.
        resp = store.apply({"op": "zunionstore", "key": "u3",
                            "keys": ["nope", "alsono"]})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zunionstore"), 0, resp)
        self.assertFalse(resp.get("deleted"))
        self.assertEqual(store.zcard("u3"), 0)

    def test_zunionstore_weights_and_aggregate(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["carol", 3.0]]})
        # WEIGHTS multiply each source's scores before combining.
        resp = store.apply({"op": "zunionstore", "key": "u",
                            "keys": ["a", "b"],
                            "weights": [2.0, 0.5]})
        self.assertEqual(resp.get("zunionstore"), 3, resp)
        self.assertEqual(store.zrange("u", 0, -1, True),
                         [["carol", 1.5], ["alice", 2.0],
                          ["bob", 9.0]])
        # MIN takes the smallest weighted score per member — a
        # member in one set keeps its (weighted) score there.
        resp = store.apply({"op": "zunionstore", "key": "u",
                            "keys": ["a", "b"],
                            "weights": [2.0, 0.5],
                            "aggregate": "MIN"})
        self.assertEqual(store.zrange("u", 0, -1, True),
                         [["carol", 1.5], ["alice", 2.0],
                          ["bob", 4.0]])
        # MAX takes the largest, and the aggregate spelling is
        # case-insensitive.
        resp = store.apply({"op": "zunionstore", "key": "u",
                            "keys": ["a", "b"],
                            "weights": [2.0, 0.5],
                            "aggregate": "max"})
        self.assertEqual(store.zrange("u", 0, -1, True),
                         [["carol", 1.5], ["alice", 2.0],
                          ["bob", 5.0]])

    def test_zinterstore_keeps_only_shared_members(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["carol", 3.0]]})
        # Only bob is in both sets.
        resp = store.apply({"op": "zinterstore", "key": "i",
                            "keys": ["a", "b"]})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zinterstore"), 1, resp)
        self.assertEqual(store.zrange("i", 0, -1, True),
                         [["bob", 12.0]])
        # With weights and MIN the shared member takes the
        # smallest weighted score.
        resp = store.apply({"op": "zinterstore", "key": "i",
                            "keys": ["a", "b"],
                            "weights": [2.0, 0.5],
                            "aggregate": "MIN"})
        self.assertEqual(store.zrange("i", 0, -1, True),
                         [["bob", 4.0]])
        # An intersection with a missing source is empty.
        resp = store.apply({"op": "zinterstore", "key": "i",
                            "keys": ["a", "nope"]})
        self.assertEqual(resp.get("zinterstore"), 0, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("i"), 0)

    def test_zunionstore_empty_result_deletes_destination(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "u",
                     "pairs": [["old", 1.0]]}, index=5)
        store.apply({"op": "expire", "key": "u",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["u"], 15)
        # Every source missing: the destination goes, deadline
        # and all, like a zrem of the last member.
        resp = store.apply({"op": "zunionstore", "key": "u",
                            "keys": ["nope"]})
        self.assertEqual(resp.get("zunionstore"), 0, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("u"), 0)
        self.assertNotIn("u", store._expiry)
        keys, _ = store.keys("")
        self.assertNotIn("u", keys)

    def test_zunionstore_destination_may_be_a_source(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["carol", 3.0]]})
        # The union is computed from the sources as they stood,
        # not from a destination already overwritten.
        resp = store.apply({"op": "zunionstore", "key": "a",
                            "keys": ["a", "b"]})
        self.assertEqual(resp.get("zunionstore"), 3, resp)
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0], ["carol", 3.0],
                          ["bob", 12.0]])

    def test_zunionstore_wrongtype_and_overflow(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # A plain-string source fails distinctly and writes
        # nothing — the destination is untouched even when it
        # is also a source.
        resp = store.apply({"op": "zunionstore", "key": "a",
                            "keys": ["a", "s"]})
        self.assertEqual(resp.get("status"), "zunionstore_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(resp.get("current"), "plain", resp)
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0]])
        resp = store.apply({"op": "zinterstore", "key": "i",
                            "keys": ["s", "a"]})
        self.assertEqual(resp.get("status"), "zinterstore_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.zcard("i"), 0)
        # A combined score that would not be finite fails with
        # overflow instead of storing an infinity — and writes
        # nothing either.
        store.apply({"op": "zadd", "key": "big",
                     "pairs": [["x", 1.7976931348623157e308]]})
        store.apply({"op": "zadd", "key": "big2",
                     "pairs": [["x", 1.7976931348623157e308]]})
        resp = store.apply({"op": "zunionstore", "key": "u",
                            "keys": ["big", "big2"]})
        self.assertEqual(resp.get("status"), "zunionstore_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "overflow", resp)
        self.assertEqual(store.zcard("u"), 0)

    def test_zunionstore_clears_ttl_deadline(self):
        # A zunionstore is a fresh set of its destination, not an
        # update: the deadline is cleared, like a bitop.
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]}, index=5)
        store.apply({"op": "zadd", "key": "u",
                     "pairs": [["old", 9.0]]}, index=5)
        store.apply({"op": "expire", "key": "u",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["u"], 15)
        store.apply({"op": "zunionstore", "key": "u",
                     "keys": ["a"]}, index=6)
        self.assertEqual(store.zrange("u", 0, -1, True),
                         [["alice", 1.0]])
        self.assertNotIn("u", store._expiry)
        self.assertEqual(store.ttl("u", 6), (-1, None))

    def test_zunionstore_rejects_bad_args(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        for bad_keys in ([], "a", [1], ["a"] * 1001):
            with self.assertRaises(ValueError, msg=repr(bad_keys)):
                store.apply({"op": "zunionstore", "key": "u",
                             "keys": bad_keys})
        for bad_weights in ([1.0, 2.0], ["x"],
                            [float("inf")], [True]):
            with self.assertRaises(ValueError,
                                   msg=repr(bad_weights)):
                store.apply({"op": "zunionstore", "key": "u",
                             "keys": ["a"],
                             "weights": bad_weights})
        for bad_agg in ("SUMX", 5, None):
            with self.assertRaises(ValueError, msg=repr(bad_agg)):
                store.apply({"op": "zunionstore", "key": "u",
                             "keys": ["a"],
                             "aggregate": bad_agg})

    def test_zrangestore_rank_range(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0], ["dan", 4.0]]})
        # Rank indexes, inclusive, in score order — the stored
        # members keep their scores.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "min": 1, "max": 2})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zrangestore"), 2, resp)
        self.assertEqual(store.zrange("r", 0, -1, True),
                         [["bob", 2.0], ["carol", 3.0]])
        # Negative indexes count back from the end, and indexes
        # past either end are clamped, like a zrange.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "min": -2, "max": 99})
        self.assertEqual(resp.get("zrangestore"), 2, resp)
        self.assertEqual(store.zrange("r", 0, -1, True),
                         [["carol", 3.0], ["dan", 4.0]])
        # A range with start past stop stores nothing — and
        # deletes the destination it had.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "min": 3, "max": 1})
        self.assertEqual(resp.get("zrangestore"), 0, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("r"), 0)
        # Bounds left out mean the whole set.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a"})
        self.assertEqual(resp.get("zrangestore"), 4, resp)
        # A missing source stores nothing — and with no
        # destination key to delete, nothing changes.
        resp = store.apply({"op": "zrangestore", "key": "r2",
                            "src": "nope"})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zrangestore"), 0, resp)
        self.assertFalse(resp.get("deleted"))
        self.assertEqual(store.zcard("r2"), 0)

    def test_zrangestore_score_and_lex_ranges(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0], ["dan", 4.0]]})
        # By score: the bounds parse like a zrangebyscore's,
        # "(N" excluding N.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "by": "SCORE",
                            "min": "(1", "max": 3})
        self.assertEqual(resp.get("zrangestore"), 2, resp)
        self.assertEqual(store.zrange("r", 0, -1, True),
                         [["bob", 2.0], ["carol", 3.0]])
        # By lex: the bounds parse like a zrangebylex's, and
        # the mode spelling is case-insensitive.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "by": "lex",
                            "min": "[bob", "max": "(dan"})
        self.assertEqual(resp.get("zrangestore"), 2, resp)
        self.assertEqual(store.zrange("r", 0, -1, True),
                         [["bob", 2.0], ["carol", 3.0]])
        # A score range that matches nothing stores nothing.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "by": "score",
                            "min": 10, "max": 20})
        self.assertEqual(resp.get("zrangestore"), 0, resp)
        self.assertTrue(resp.get("deleted"))

    def test_zrangestore_rev_and_limit(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0], ["dan", 4.0]]})
        # REV with a LIMIT takes the highest-scored members
        # first — the bounds keep their low / high meaning.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "by": "score",
                            "min": "-inf", "max": "+inf",
                            "rev": True, "offset": 0, "count": 2})
        self.assertEqual(resp.get("zrangestore"), 2, resp)
        self.assertEqual(store.zrange("r", 0, -1, True),
                         [["carol", 3.0], ["dan", 4.0]])
        # An offset counts into the reversed order too.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "rev": True,
                            "offset": 1, "count": 2})
        self.assertEqual(store.zrange("r", 0, -1, True),
                         [["bob", 2.0], ["carol", 3.0]])
        # A negative offset counts as 0 and a negative count
        # means no cap, like a zrangebyscore LIMIT.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "offset": -5, "count": -1})
        self.assertEqual(resp.get("zrangestore"), 4, resp)
        # An offset past the end stores nothing.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "a", "offset": 99, "count": 2})
        self.assertEqual(resp.get("zrangestore"), 0, resp)
        self.assertTrue(resp.get("deleted"))

    def test_zrangestore_empty_result_deletes_destination(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "r",
                     "pairs": [["old", 1.0]]}, index=5)
        store.apply({"op": "expire", "key": "r",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["r"], 15)
        # An empty range deletes the destination, deadline and
        # all, like a zunionstore of nothing.
        resp = store.apply({"op": "zrangestore", "key": "r",
                            "src": "nope"})
        self.assertEqual(resp.get("zrangestore"), 0, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("r"), 0)
        self.assertNotIn("r", store._expiry)
        keys, _ = store.keys("")
        self.assertNotIn("r", keys)

    def test_zrangestore_destination_may_be_source(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]})
        # The range is computed from the source as it stood,
        # not from a destination already overwritten.
        resp = store.apply({"op": "zrangestore", "key": "a",
                            "src": "a", "min": 0, "max": 1})
        self.assertEqual(resp.get("zrangestore"), 2, resp)
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0], ["bob", 2.0]])

    def test_zrangestore_wrongtype(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # A plain-string source fails distinctly and writes
        # nothing — the destination is untouched even when it
        # is also the source.
        resp = store.apply({"op": "zrangestore", "key": "a",
                            "src": "s"})
        self.assertEqual(resp.get("status"), "zrangestore_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(resp.get("current"), "plain", resp)
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0]])

    def test_zrangestore_clears_ttl_deadline(self):
        # A zrangestore is a fresh set of its destination, not an
        # update: the deadline is cleared, like a zunionstore.
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]}, index=5)
        store.apply({"op": "zadd", "key": "r",
                     "pairs": [["old", 9.0]]}, index=5)
        store.apply({"op": "expire", "key": "r",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["r"], 15)
        store.apply({"op": "zrangestore", "key": "r",
                     "src": "a"}, index=6)
        self.assertEqual(store.zrange("r", 0, -1, True),
                         [["alice", 1.0]])
        self.assertNotIn("r", store._expiry)
        self.assertEqual(store.ttl("r", 6), (-1, None))

    def test_zrangestore_rejects_bad_args(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        for bad_src in (None, 5, ["a"]):
            with self.assertRaises(ValueError, msg=repr(bad_src)):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": bad_src})
        for bad_by in ("RANKX", 5, None):
            with self.assertRaises(ValueError, msg=repr(bad_by)):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": "a", "by": bad_by})
        for bad_rev in ("yes", 1):
            with self.assertRaises(ValueError, msg=repr(bad_rev)):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": "a", "rev": bad_rev})
        for bad_min, bad_max in (("x", 1), (0, "x"), (1.5, 2),
                                 (0, True)):
            with self.assertRaises(
                    ValueError, msg=repr((bad_min, bad_max))):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": "a", "min": bad_min,
                             "max": bad_max})
        for bad_min, bad_max in (("nope", 3), (1, float("nan"))):
            with self.assertRaises(
                    ValueError, msg=repr((bad_min, bad_max))):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": "a", "by": "score",
                             "min": bad_min, "max": bad_max})
        for bad_min, bad_max in (("x", "+"), (5, "+")):
            with self.assertRaises(
                    ValueError, msg=repr((bad_min, bad_max))):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": "a", "by": "lex",
                             "min": bad_min, "max": bad_max})
        for bad_offset in ("x", True):
            with self.assertRaises(ValueError, msg=repr(bad_offset)):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": "a", "offset": bad_offset})
        for bad_count in ("x", True):
            with self.assertRaises(ValueError, msg=repr(bad_count)):
                store.apply({"op": "zrangestore", "key": "r",
                             "src": "a", "count": bad_count})

    def test_zdiffstore_keeps_only_first_set_members(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["dan", 4.0]]})
        store.apply({"op": "zadd", "key": "c",
                     "pairs": [["carol", 9.0]]})
        # Only alice is in a and in neither b nor c — and the
        # kept scores come from the first source as they stood.
        resp = store.apply({"op": "zdiffstore", "key": "d",
                            "keys": ["a", "b", "c"]})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zdiffstore"), 1, resp)
        self.assertEqual(store.zrange("d", 0, -1, True),
                         [["alice", 1.0]])
        # A difference against a missing source keeps the first
        # set whole.
        resp = store.apply({"op": "zdiffstore", "key": "d",
                            "keys": ["a", "nope"]})
        self.assertEqual(resp.get("zdiffstore"), 3, resp)
        self.assertEqual(store.zrange("d", 0, -1, True),
                         [["alice", 1.0], ["bob", 2.0],
                          ["carol", 3.0]])
        # One source alone is the set itself.
        resp = store.apply({"op": "zdiffstore", "key": "d",
                            "keys": ["b"]})
        self.assertEqual(resp.get("zdiffstore"), 2, resp)
        self.assertEqual(store.zrange("d", 0, -1, True),
                         [["dan", 4.0], ["bob", 10.0]])
        # A difference that keeps nothing deletes the
        # destination.
        resp = store.apply({"op": "zdiffstore", "key": "d",
                            "keys": ["a", "a"]})
        self.assertEqual(resp.get("zdiffstore"), 0, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("d"), 0)

    def test_zdiffstore_destination_may_be_a_source(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["carol", 3.0]]})
        # The difference is computed from the sources as they
        # stood, not from a destination already overwritten.
        resp = store.apply({"op": "zdiffstore", "key": "a",
                            "keys": ["a", "b"]})
        self.assertEqual(resp.get("zdiffstore"), 1, resp)
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0]])

    def test_zdiffstore_wrongtype(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # A plain-string source fails distinctly and writes
        # nothing — the destination is untouched even when it
        # is also a source.
        resp = store.apply({"op": "zdiffstore", "key": "a",
                            "keys": ["a", "s"]})
        self.assertEqual(resp.get("status"), "zdiffstore_failed",
                         resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(resp.get("current"), "plain", resp)
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0]])
        self.assertEqual(store.zcard("d"), 0)

    def test_zdiffstore_rejects_bad_args(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        for bad_keys in ([], "a", [1], ["a"] * 1001):
            with self.assertRaises(ValueError, msg=repr(bad_keys)):
                store.apply({"op": "zdiffstore", "key": "d",
                             "keys": bad_keys})

    def test_zdiff_keeps_only_first_set_members(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["dan", 4.0]]})
        store.apply({"op": "zadd", "key": "c",
                     "pairs": [["carol", 9.0]]})
        # Only alice is in a and in neither b nor c — the kept
        # members come back in score order, like a zrange.
        self.assertEqual(store.zdiff(["a", "b", "c"]),
                         ["alice"])
        # With scores the kept members ride with the scores
        # from the first source exactly as they stood.
        self.assertEqual(store.zdiff(["a", "b", "c"], True),
                         [["alice", 1.0]])
        # A difference against a missing source keeps the first
        # set whole, in score order.
        self.assertEqual(store.zdiff(["a", "nope"]),
                         ["alice", "bob", "carol"])
        self.assertEqual(store.zdiff(["a", "nope"], True),
                         [["alice", 1.0], ["bob", 2.0],
                          ["carol", 3.0]])
        # One source alone is the set itself.
        self.assertEqual(store.zdiff(["b"], True),
                         [["dan", 4.0], ["bob", 10.0]])
        # A difference that keeps nothing is an empty list, not
        # an error — a read deletes nothing.
        self.assertEqual(store.zdiff(["a", "a"]), [])
        self.assertEqual(store.zdiff(["nope", "a"]), [])
        # The first source is untouched: a read writes nothing.
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0], ["bob", 2.0],
                          ["carol", 3.0]])

    def test_zdiff_wrongtype(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # A plain-string source fails distinctly — whether it
        # is the first source or a later one — and writes
        # nothing.
        with self.assertRaises(TypeError):
            store.zdiff(["s", "a"])
        with self.assertRaises(TypeError):
            store.zdiff(["a", "s"])
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0]])

    def test_zdiff_rejects_bad_args(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        for bad_keys in ([], "a", [1], ["a"] * 1001):
            with self.assertRaises(ValueError, msg=repr(bad_keys)):
                store.zdiff(bad_keys)

    def test_zunion_and_zinter_combine_scores(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["dan", 4.0]]})
        # Union SUM (the default): bob combines 2 + 10, members
        # in score order, ties lexicographic.
        self.assertEqual(store.zunion(["a", "b"]),
                         ["alice", "carol", "dan", "bob"])
        self.assertEqual(
            store.zunion(["a", "b"], withscores=True),
            [["alice", 1.0], ["carol", 3.0], ["dan", 4.0],
             ["bob", 12.0]])
        # Weights multiply each source first; MIN / MAX then
        # combine over the sources holding the member (aggregate
        # is case-insensitive, like the store forms).
        self.assertEqual(
            store.zunion(["a", "b"], weights=[2.0, 0.5],
                         aggregate="min", withscores=True),
            [["alice", 2.0], ["dan", 2.0], ["bob", 4.0],
             ["carol", 6.0]])
        self.assertEqual(
            store.zunion(["a", "b"], aggregate="MAX",
                         withscores=True),
            [["alice", 1.0], ["carol", 3.0], ["dan", 4.0],
             ["bob", 10.0]])
        # Intersection keeps only members in every source.
        self.assertEqual(store.zinter(["a", "b"]), ["bob"])
        self.assertEqual(
            store.zinter(["a", "b"], weights=[2.0, 0.5],
                         withscores=True),
            [["bob", 9.0]])
        self.assertEqual(
            store.zinter(["a", "b"], aggregate="MIN",
                         withscores=True),
            [["bob", 2.0]])
        # A missing source is an empty set: union keeps the
        # rest whole, intersection is empty, one source alone
        # is itself weighted, all-missing is [].
        self.assertEqual(store.zunion(["a", "nope"]),
                         ["alice", "bob", "carol"])
        self.assertEqual(store.zinter(["a", "nope"]), [])
        self.assertEqual(
            store.zunion(["b"], weights=[0.5], withscores=True),
            [["dan", 2.0], ["bob", 5.0]])
        self.assertEqual(store.zunion(["nope"]), [])
        self.assertEqual(store.zinter(["nope"]), [])
        # Pure reads: sources untouched, nothing stored.
        self.assertEqual(store.zrange("a", 0, -1, True),
                         [["alice", 1.0], ["bob", 2.0],
                          ["carol", 3.0]])
        self.assertEqual(store.zcard("union"), 0)

    def test_zunion_zinter_wrongtype_and_overflow(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1e308]]})
        store.apply({"op": "set", "key": "s", "value": "plain"})
        for combine in (store.zunion, store.zinter):
            with self.assertRaises(TypeError):
                combine(["s", "a"])
            with self.assertRaises(TypeError):
                combine(["a", "s"])
            # A combined score that would not be finite is an
            # error, like a zunionstore overflow — never an
            # infinity in the reply.
            with self.assertRaises(ValueError):
                combine(["a"], weights=[10.0])

    def test_zunion_zinter_reject_bad_args(self):
        store = KVStore()
        # Bad arguments error before any lookup, so they error
        # on missing keys too.
        for combine in (store.zunion, store.zinter):
            for bad_keys in ([], "a", [1], ["a"] * 1001):
                with self.assertRaises(ValueError,
                                       msg=repr(bad_keys)):
                    combine(bad_keys)
            for bad_weights in ([1.0], [1.0, 1.0, 1.0],
                                [True, 1.0], [float("inf"), 1.0],
                                [float("nan"), 1.0], ["1", 1.0],
                                "weights"):
                with self.assertRaises(ValueError,
                                       msg=repr(bad_weights)):
                    combine(["nope", "alsono"],
                            weights=bad_weights)
            for bad_agg in ("MEDIAN", "", 1, None):
                with self.assertRaises(ValueError,
                                       msg=repr(bad_agg)):
                    combine(["nope"], aggregate=bad_agg)
            with self.assertRaises(ValueError):
                combine(["nope"], withscores="yes")

    def test_zintercard_counts_intersection_with_limit(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0], ["dan", 4.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["carol", 20.0],
                               ["dan", 30.0], ["eve", 40.0]]})
        # Only bob / carol / dan are in both; scores never
        # combine, so this is a count, not a zinter.
        self.assertEqual(store.zintercard(["a", "b"]), 3)
        self.assertEqual(store.zintercard(["b", "a"]), 3)
        # A positive limit stops counting there: an answer at
        # the limit means "at least limit", below it is exact,
        # and 0 means no limit, like Redis.
        self.assertEqual(store.zintercard(["a", "b"], limit=1), 1)
        self.assertEqual(store.zintercard(["a", "b"], limit=2), 2)
        self.assertEqual(store.zintercard(["a", "b"], limit=3), 3)
        self.assertEqual(store.zintercard(["a", "b"], limit=99), 3)
        self.assertEqual(store.zintercard(["a", "b"], limit=0), 3)
        # One source alone is its own cardinality, capped; a
        # missing source is an empty set, so the count is 0.
        self.assertEqual(store.zintercard(["a"]), 4)
        self.assertEqual(store.zintercard(["a"], limit=2), 2)
        self.assertEqual(store.zintercard(["a", "nope"]), 0)
        self.assertEqual(store.zintercard(["nope"]), 0)
        self.assertEqual(store.zintercard(["a", "a"]), 4)
        # Pure read: sources untouched.
        self.assertEqual(store.zcard("a"), 4)
        self.assertEqual(store.zcard("b"), 4)

    def test_zintercard_wrongtype_and_bad_args(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0]]})
        store.apply({"op": "set", "key": "s", "value": "plain"})
        # A plain-string source fails whichever position it is
        # in — even after a missing (empty) source, since every
        # source is checked before counting.
        for keys in (["s", "a"], ["a", "s"], ["nope", "s"]):
            with self.assertRaises(TypeError, msg=repr(keys)):
                store.zintercard(keys)
        # Bad keys / limit error before any lookup, so they
        # error on missing keys too.
        for bad_keys in ([], "a", [1], ["a"] * 1001):
            with self.assertRaises(ValueError, msg=repr(bad_keys)):
                store.zintercard(bad_keys)
        for bad_limit in (-1, True, 1.5, "2", None):
            with self.assertRaises(ValueError, msg=repr(bad_limit)):
                store.zintercard(["nope"], limit=bad_limit)

    def test_zadd_keeps_ttl_deadline(self):
        # A successful zadd is an update, not a fresh set: the
        # deadline survives it, like an hset. The sorted set gets
        # its deadline from expire, since a plain set would leave
        # a string, not a sorted set.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]}, index=5)
        self.assertEqual(
            store.apply({"op": "expire", "key": "b",
                         "ttl_entries": 10}, index=5),
            {"type": "client_response", "status": "ok",
             "expire": 1, "deadline": 15})
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0]]}, index=6)
        self.assertEqual(store.zscore("b", "bob"), 2.0)
        self.assertEqual(store._expiry["b"], 15)
        # And the key still expires at its deadline.
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "alice"))

    def test_zrange_zscore_zcard_survive_snapshot_load(self):
        # The blob is a plain string in _data, so a snapshot
        # carries it exactly like any other value — and the
        # range, the score, and the count read back off the
        # loaded blob.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0]]})
        state = store.items()
        store2 = KVStore()
        store2.load(state)
        self.assertEqual(store2.zrange("b", 0, -1),
                         ["alice", "bob"])
        self.assertEqual(store2.zscore("b", "bob"), 2.0)
        self.assertEqual(store2.zcard("b"), 2)

    def test_zadd_new_key_joins_sorted_index(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        keys, _ = store.keys("")
        self.assertIn("b", keys)

    def test_zrem_removes_members_and_counts_removed(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]})
        resp = store.apply({"op": "zrem", "key": "b",
                            "members": ["bob", "dan"]})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zrem"), 1, resp)
        self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1), ["alice", "carol"])
        self.assertEqual(store.zcard("b"), 2)

    def test_zrem_repeated_member_in_one_call_counts_once(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        resp = store.apply({"op": "zrem", "key": "b",
                            "members": ["alice", "alice", "bob"]})
        self.assertEqual(resp.get("zrem"), 2, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("b"), 0)

    def test_zrem_last_member_deletes_key(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]}, index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        resp = store.apply({"op": "zrem", "key": "b",
                            "members": ["alice"]}, index=6)
        self.assertEqual(resp.get("zrem"), 1, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertIsNone(store.get("b"))
        keys, _ = store.keys("")
        self.assertNotIn("b", keys)
        # The deadline went with the key: nothing left to expire.
        self.assertNotIn("b", store._expiry)
        self.assertEqual(store.expire_up_to(15), [])

    def test_zrem_missing_key_is_noop(self):
        store = KVStore()
        resp = store.apply({"op": "zrem", "key": "nope",
                            "members": ["alice"]})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zrem"), 0, resp)
        self.assertNotIn("deleted", resp)
        keys, _ = store.keys("")
        self.assertNotIn("nope", keys)

    def test_zrem_on_plain_string_fails_wrongtype(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        resp = store.apply({"op": "zrem", "key": "b",
                            "members": ["alice"]})
        self.assertEqual(resp.get("status"), "zrem_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("b"), "plain")

    def test_zrem_rejects_malformed_members(self):
        store = KVStore()
        for bad in ([], [1], ["alice", 2], "alice",
                    ["a"] * 1001):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.apply({"op": "zrem", "key": "b",
                             "members": bad})

    def test_zrem_keeps_ttl_deadline(self):
        # A zrem that leaves members behind is an update, not a
        # fresh set: the deadline survives it, like a zadd.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zrem", "key": "b",
                     "members": ["bob"]}, index=6)
        self.assertEqual(store.zscore("b", "alice"), 1.0)
        self.assertEqual(store._expiry["b"], 15)
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "alice"))

    def test_zrank_orders_by_score_then_member(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Score order is dan 0.5, alice 1.0, bob 2.0, carol 2.0:
        # the tie at 2.0 breaks lexicographically, bob before
        # carol.
        self.assertEqual(store.zrank("b", "dan"), 0)
        self.assertEqual(store.zrank("b", "alice"), 1)
        self.assertEqual(store.zrank("b", "bob"), 2)
        self.assertEqual(store.zrank("b", "carol"), 3)

    def test_zrank_missing_key_and_member(self):
        store = KVStore()
        self.assertIsNone(store.zrank("nope", "alice"))
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        self.assertIsNone(store.zrank("b", "nope"))
        self.assertEqual(store.zrank("b", "alice"), 0)

    def test_zrank_on_plain_string_raises(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zrank("b", "alice")

    def test_zrevrank_orders_highest_first(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Reverse score order is carol 2.0, bob 2.0, alice 1.0,
        # dan 0.5: the tie at 2.0 breaks by member name in
        # reverse lexicographic order, carol before bob — the
        # mirror of zrank, so the two ranks sum to size - 1.
        self.assertEqual(store.zrevrank("b", "carol"), 0)
        self.assertEqual(store.zrevrank("b", "bob"), 1)
        self.assertEqual(store.zrevrank("b", "alice"), 2)
        self.assertEqual(store.zrevrank("b", "dan"), 3)
        for member in ("alice", "bob", "carol", "dan"):
            self.assertEqual(
                store.zrank("b", member)
                + store.zrevrank("b", member), 3)

    def test_zrank_zrevrank_withscore(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 2.0], ["dan", 3.0]]})
        # WITHSCORE answers the [rank, score] pair, in either
        # direction; without it the bare rank, as before.
        self.assertEqual(store.zrank("b", "bob", withscore=True),
                         [1, 2.0])
        self.assertEqual(store.zrank("b", "bob"), 1)
        self.assertEqual(
            store.zrevrank("b", "bob", withscore=True), [2, 2.0])
        self.assertEqual(store.zrevrank("b", "dan", True),
                         [0, 3.0])
        # A missing key or member is None even WITHSCORE, never
        # a pair with a hole in it, like Redis answering nil.
        self.assertIsNone(store.zrank("nope", "alice", True))
        self.assertIsNone(store.zrank("b", "nope", True))
        self.assertIsNone(store.zrevrank("nope", "alice", True))
        self.assertIsNone(store.zrevrank("b", "nope", True))
        self.assertIsNone(store.zrevrank("b", "nope"))

    def test_zrevrank_missing_and_wrongtype_and_bad_option(self):
        store = KVStore()
        self.assertIsNone(store.zrevrank("nope", "alice"))
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zrevrank("b", "alice")
        with self.assertRaises(TypeError):
            store.zrevrank("b", "alice", withscore=True)
        with self.assertRaises(TypeError):
            store.zrank("b", "alice", withscore=True)
        # A non-bool withscore is a ValueError even on a missing
        # key: validation runs before the lookup, like a zrange.
        for bad in ("yes", 1, None):
            with self.assertRaises(ValueError):
                store.zrank("nope", "alice", withscore=bad)
            with self.assertRaises(ValueError):
                store.zrevrank("nope", "alice", withscore=bad)

    def test_zrevrange_orders_highest_first(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Reverse score order: carol 2.0, bob 2.0, alice 1.0,
        # dan 0.5 — the tie at 2.0 breaks by member name in
        # reverse lexicographic order, carol before bob.
        self.assertEqual(store.zrevrange("b", 0, -1),
                         ["carol", "bob", "alice", "dan"])
        self.assertEqual(store.zrevrange("b", 0, -1, withscores=True),
                         [["carol", 2.0], ["bob", 2.0],
                          ["alice", 1.0], ["dan", 0.5]])

    def test_zrevrange_negative_indexes_and_clamping(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["a", 1.0], ["b", 2.0], ["c", 3.0]]})
        # Reversed: c, b, a.
        self.assertEqual(store.zrevrange("b", -2, -1), ["b", "a"])
        self.assertEqual(store.zrevrange("b", 0, 99), ["c", "b", "a"])
        self.assertEqual(store.zrevrange("b", 2, 1), [])
        self.assertEqual(store.zrevrange("b", 5, 9), [])
        self.assertEqual(store.zrevrange("b", -99, 1), ["c", "b"])
        self.assertEqual(store.zrevrange("nope", 0, -1), [])

    def test_zrevrange_zrank_on_plain_string_raise(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zrevrange("b", 0, -1)
        with self.assertRaises(TypeError):
            store.zrank("b", "alice")

    def test_zrevrange_rejects_bad_bounds(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for start, stop in ((0.5, -1), (0, "x"), (True, -1)):
            with self.assertRaises(ValueError):
                store.zrevrange("b", start, stop)

    def test_zrangebyscore_filters_by_score_range(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Score order is dan 0.5, alice 1.0, bob 2.0, carol 2.0.
        self.assertEqual(store.zrangebyscore("b", 1.0, 2.0),
                         ["alice", "bob", "carol"])
        self.assertEqual(store.zrangebyscore("b", "(1.0", 2.0),
                         ["bob", "carol"])
        self.assertEqual(store.zrangebyscore("b", 1.0, "(2.0"),
                         ["alice"])
        self.assertEqual(store.zrangebyscore("b", "(1.0", "(2.0"),
                         [])
        self.assertEqual(store.zrangebyscore("b", "-inf", "+inf"),
                         ["dan", "alice", "bob", "carol"])
        self.assertEqual(
            store.zrangebyscore("b", 0, 10, withscores=True),
            [["dan", 0.5], ["alice", 1.0], ["bob", 2.0],
             ["carol", 2.0]])
        # A range past the end, or with min past max, is []
        # rather than an error.
        self.assertEqual(store.zrangebyscore("b", 5.0, 1.0), [])
        self.assertEqual(store.zrangebyscore("b", 5.0, 10.0), [])
        self.assertEqual(store.zrangebyscore("nope", "-inf", "+inf"),
                         [])

    def test_zrangebyscore_limit(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        self.assertEqual(store.zrangebyscore("b", "-inf", "+inf",
                                             offset=1, count=2),
                         ["alice", "bob"])
        self.assertEqual(store.zrangebyscore("b", "-inf", "+inf",
                                             offset=3, count=10),
                         ["carol"])
        self.assertEqual(store.zrangebyscore("b", "-inf", "+inf",
                                             offset=10), [])
        self.assertEqual(store.zrangebyscore("b", "-inf", "+inf",
                                             count=0), [])
        # A negative offset counts as 0, a negative count as no
        # cap, like Redis.
        self.assertEqual(store.zrangebyscore("b", "-inf", "+inf",
                                             offset=-1, count=-1),
                         ["dan", "alice", "bob", "carol"])

    def test_zrevrangebyscore_orders_highest_first(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Reverse score order: carol 2.0, bob 2.0, alice 1.0,
        # dan 0.5 — the bounds ride max first, and the LIMIT
        # counts into the reversed order.
        self.assertEqual(store.zrevrangebyscore("b", 2.0, 1.0),
                         ["carol", "bob", "alice"])
        self.assertEqual(store.zrevrangebyscore("b", "+inf", "-inf"),
                         ["carol", "bob", "alice", "dan"])
        self.assertEqual(store.zrevrangebyscore("b", "(2.0", 1.0),
                         ["alice"])
        self.assertEqual(store.zrevrangebyscore("b", 2.0, "(1.0"),
                         ["carol", "bob"])
        self.assertEqual(
            store.zrevrangebyscore("b", "+inf", "-inf",
                                   withscores=True),
            [["carol", 2.0], ["bob", 2.0], ["alice", 1.0],
             ["dan", 0.5]])
        self.assertEqual(store.zrevrangebyscore("b", "+inf", "-inf",
                                                offset=1, count=2),
                         ["bob", "alice"])
        self.assertEqual(store.zrevrangebyscore("b", 1.0, 5.0), [])
        self.assertEqual(store.zrevrangebyscore("nope", "+inf",
                                                "-inf"), [])

    def test_zcount_counts_members_in_range(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        self.assertEqual(store.zcount("b", 1.0, 2.0), 3)
        self.assertEqual(store.zcount("b", "(1.0", 2.0), 2)
        self.assertEqual(store.zcount("b", 1.0, "(2.0"), 1)
        self.assertEqual(store.zcount("b", "-inf", "+inf"), 4)
        self.assertEqual(store.zcount("b", 5.0, 10.0), 0)
        self.assertEqual(store.zcount("b", 2.0, 1.0), 0)
        self.assertEqual(store.zcount("nope", "-inf", "+inf"), 0)

    def test_zrangebyscore_zcount_on_plain_string_raise(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zrangebyscore("b", "-inf", "+inf")
        with self.assertRaises(TypeError):
            store.zrevrangebyscore("b", "+inf", "-inf")
        with self.assertRaises(TypeError):
            store.zcount("b", "-inf", "+inf")

    def test_zrangebyscore_rejects_bad_bounds_and_limit(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for low, high in (("high", "+inf"), ("-inf", "nan"),
                          (True, "+inf"), ("-inf", None)):
            with self.assertRaises(ValueError):
                store.zrangebyscore("b", low, high)
        with self.assertRaises(ValueError):
            store.zrevrangebyscore("b", "+inf", "(abc")
        with self.assertRaises(ValueError):
            store.zcount("b", "-inf", "1.5.2")
        with self.assertRaises(ValueError):
            store.zrangebyscore("b", "-inf", "+inf", offset=0.5)
        with self.assertRaises(ValueError):
            store.zrangebyscore("b", "-inf", "+inf", count=True)
        with self.assertRaises(ValueError):
            store.zrangebyscore("b", "-inf", "+inf", withscores=1)
        # A bad bound is an error even on a missing key.
        with self.assertRaises(ValueError):
            store.zcount("nope", "nope", "+inf")

    def test_zmscore_reads_several_scores_in_request_order(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        self.assertEqual(store.zmscore("b", ["alice", "bob"]),
                         [1.0, 2.0])
        # A missing member is None in its own position, and a
        # repeat is answered once per occurrence.
        self.assertEqual(
            store.zmscore("b", ["bob", "nope", "alice", "bob"]),
            [2.0, None, 1.0, 2.0])
        self.assertEqual(store.zmscore("b", ["nope"]), [None])
        # A missing key is None in every position.
        self.assertEqual(store.zmscore("nope", ["alice", "bob"]),
                         [None, None])

    def test_zmscore_rejects_bad_member_lists(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for members in ([], "alice", [1], ["alice", None],
                        ["alice"] * 1001):
            with self.assertRaises(ValueError):
                store.zmscore("b", members)
        # A bad list is an error even on a missing key.
        with self.assertRaises(ValueError):
            store.zmscore("nope", [])

    def test_zrangebylex_reads_members_by_name_range(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Lexicographic order, not score order: alice, bob,
        # carol, dan.
        self.assertEqual(store.zrangebylex("b", "-", "+"),
                         ["alice", "bob", "carol", "dan"])
        self.assertEqual(store.zrangebylex("b", "[bob", "[carol"),
                         ["bob", "carol"])
        self.assertEqual(store.zrangebylex("b", "(bob", "[carol"),
                         ["carol"])
        self.assertEqual(store.zrangebylex("b", "[bob", "(carol"),
                         ["bob"])
        self.assertEqual(store.zrangebylex("b", "(bob", "(carol"),
                         [])
        self.assertEqual(store.zrangebylex("b", "[dan", "+"),
                         ["dan"])
        self.assertEqual(store.zrangebylex("b", "-", "[alice"),
                         ["alice"])
        # The LIMIT counts into the matching members, like
        # zrangebyscore's.
        self.assertEqual(store.zrangebylex("b", "-", "+",
                                          offset=1, count=2),
                         ["bob", "carol"])
        self.assertEqual(store.zrangebylex("b", "-", "+",
                                          offset=-1, count=-1),
                         ["alice", "bob", "carol", "dan"])
        self.assertEqual(store.zrangebylex("b", "-", "+",
                                          count=0), [])
        # A range past the end, or with min past max, is []
        # rather than an error — including the ends crossed.
        self.assertEqual(store.zrangebylex("b", "[carol", "[bob"),
                         [])
        self.assertEqual(store.zrangebylex("b", "+", "-"), [])
        self.assertEqual(store.zrangebylex("b", "[zzz", "+"), [])
        self.assertEqual(store.zrangebylex("nope", "-", "+"), [])

    def test_zmscore_zrangebylex_on_plain_string_raise(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zmscore("b", ["alice"])
        with self.assertRaises(TypeError):
            store.zrangebylex("b", "-", "+")

    def test_zrangebylex_rejects_bad_bounds_and_limit(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for low, high in (("alice", "+"), ("-", 1.0),
                          (True, "+"), ("-", None),
                          ("", "+"), ("[", "]")):
            with self.assertRaises(ValueError):
                store.zrangebylex("b", low, high)
        with self.assertRaises(ValueError):
            store.zrangebylex("b", "-", "+", offset=0.5)
        with self.assertRaises(ValueError):
            store.zrangebylex("b", "-", "+", count=True)
        # A bad bound is an error even on a missing key.
        with self.assertRaises(ValueError):
            store.zrangebylex("nope", "nope", "+")

    def test_zrevrangebylex_reads_members_highest_first(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Reverse lexicographic order, not reverse score order:
        # dan, carol, bob, alice.
        self.assertEqual(store.zrevrangebylex("b", "+", "-"),
                         ["dan", "carol", "bob", "alice"])
        self.assertEqual(store.zrevrangebylex("b", "[carol",
                                              "[bob"),
                         ["carol", "bob"])
        self.assertEqual(store.zrevrangebylex("b", "[carol",
                                              "(bob"),
                         ["carol"])
        self.assertEqual(store.zrevrangebylex("b", "(carol",
                                              "[bob"),
                         ["bob"])
        self.assertEqual(store.zrevrangebylex("b", "(carol",
                                              "(bob"),
                         [])
        self.assertEqual(store.zrevrangebylex("b", "[alice", "-"),
                         ["alice"])
        self.assertEqual(store.zrevrangebylex("b", "+", "[dan"),
                         ["dan"])
        # The LIMIT counts into the matching members from the
        # highest end, like zrangebyscore's reverse.
        self.assertEqual(store.zrevrangebylex("b", "+", "-",
                                             offset=1, count=2),
                         ["carol", "bob"])
        self.assertEqual(store.zrevrangebylex("b", "+", "-",
                                             offset=-1, count=-1),
                         ["dan", "carol", "bob", "alice"])
        self.assertEqual(store.zrevrangebylex("b", "+", "-",
                                             count=0), [])
        # A range past the end, or with max below min, is []
        # rather than an error — including the ends crossed.
        self.assertEqual(store.zrevrangebylex("b", "[bob",
                                              "[carol"),
                         [])
        self.assertEqual(store.zrevrangebylex("b", "-", "+"), [])
        self.assertEqual(store.zrevrangebylex("b", "[aaa", "-"),
                         [])
        self.assertEqual(store.zrevrangebylex("nope", "+", "-"),
                         [])

    def test_zlexcount_counts_members_in_name_range(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        self.assertEqual(store.zlexcount("b", "-", "+"), 4)
        self.assertEqual(store.zlexcount("b", "[bob", "[carol"),
                         2)
        self.assertEqual(store.zlexcount("b", "(bob", "[carol"),
                         1)
        self.assertEqual(store.zlexcount("b", "[bob", "(carol"),
                         1)
        self.assertEqual(store.zlexcount("b", "(bob", "(carol"),
                         0)
        self.assertEqual(store.zlexcount("b", "[dan", "+"), 1)
        self.assertEqual(store.zlexcount("b", "-", "[alice"), 1)
        self.assertEqual(store.zlexcount("b", "[carol", "[bob"),
                         0)
        self.assertEqual(store.zlexcount("b", "+", "-"), 0)
        self.assertEqual(store.zlexcount("nope", "-", "+"), 0)

    def test_zrevrangebylex_zlexcount_on_plain_string_raise(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        with self.assertRaises(TypeError):
            store.zrevrangebylex("b", "+", "-")
        with self.assertRaises(TypeError):
            store.zlexcount("b", "-", "+")

    def test_zrevrangebylex_zlexcount_reject_bad_bounds_and_limit(
            self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        for high, low in (("+", "alice"), (1.0, "-"),
                          ("+", True), (None, "-"),
                          ("+", ""), ("]", "[")):
            with self.assertRaises(ValueError):
                store.zrevrangebylex("b", high, low)
        with self.assertRaises(ValueError):
            store.zrevrangebylex("b", "+", "-", offset=0.5)
        with self.assertRaises(ValueError):
            store.zrevrangebylex("b", "+", "-", count=True)
        for low, high in (("alice", "+"), ("-", 1.0),
                          (True, "+"), ("-", None),
                          ("", "+"), ("[", "]")):
            with self.assertRaises(ValueError):
                store.zlexcount("b", low, high)
        # A bad bound is an error even on a missing key.
        with self.assertRaises(ValueError):
            store.zrevrangebylex("nope", "+", "nope")
        with self.assertRaises(ValueError):
            store.zlexcount("nope", "nope", "+")

    def test_zremrangebyscore_removes_members_in_score_range(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Score order is dan 0.5, alice 1.0, bob 2.0, carol 2.0.
        resp = store.apply({"op": "zremrangebyscore", "key": "b",
                            "min": 1.0, "max": 2.0})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zremrangebyscore"), 3, resp)
        self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan"])
        self.assertEqual(store.zcard("b"), 1)

    def test_zremrangebyscore_exclusive_bounds_and_inf(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        resp = store.apply({"op": "zremrangebyscore", "key": "b",
                            "min": "(1.0", "max": 2.0})
        self.assertEqual(resp.get("zremrangebyscore"), 2, resp)
        self.assertEqual(store.zrange("b", 0, -1),
                         ["dan", "alice"])
        resp = store.apply({"op": "zremrangebyscore", "key": "b",
                            "min": 1.0, "max": "(2.0"})
        self.assertEqual(resp.get("zremrangebyscore"), 1, resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan"])
        # -inf / +inf takes everything that is left.
        resp = store.apply({"op": "zremrangebyscore", "key": "b",
                            "min": "-inf", "max": "+inf"})
        self.assertEqual(resp.get("zremrangebyscore"), 1, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("b"), 0)

    def test_zremrangebyscore_empty_range_and_missing_key_is_noop(
            self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        # A range past the end, or with min past max, removes
        # nothing rather than erroring.
        for low, high in ((5.0, 10.0), (2.0, 1.0)):
            resp = store.apply({"op": "zremrangebyscore", "key": "b",
                                "min": low, "max": high})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zremrangebyscore"), 0, resp)
            self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1),
                         ["alice", "bob"])
        resp = store.apply({"op": "zremrangebyscore", "key": "nope",
                            "min": "-inf", "max": "+inf"})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zremrangebyscore"), 0, resp)
        self.assertNotIn("deleted", resp)
        keys, _ = store.keys("")
        self.assertNotIn("nope", keys)

    def test_zremrangebyscore_last_member_deletes_key(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]}, index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        resp = store.apply({"op": "zremrangebyscore", "key": "b",
                            "min": "-inf", "max": "+inf"}, index=6)
        self.assertEqual(resp.get("zremrangebyscore"), 1, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertIsNone(store.get("b"))
        keys, _ = store.keys("")
        self.assertNotIn("b", keys)
        # The deadline went with the key: nothing left to expire.
        self.assertNotIn("b", store._expiry)
        self.assertEqual(store.expire_up_to(15), [])

    def test_zremrangebyscore_on_plain_string_fails_wrongtype(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        resp = store.apply({"op": "zremrangebyscore", "key": "b",
                            "min": "-inf", "max": "+inf"})
        self.assertEqual(resp.get("status"),
                         "zremrangebyscore_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("b"), "plain")

    def test_zremrangebyscore_rejects_bad_bounds(self):
        store = KVStore()
        for low, high in (("high", "+inf"), ("-inf", "nan"),
                          (True, "+inf"), ("-inf", None)):
            with self.assertRaises(ValueError, msg=repr((low, high))):
                store.apply({"op": "zremrangebyscore", "key": "b",
                             "min": low, "max": high})
        # A bad bound is an error even on a missing key.
        with self.assertRaises(ValueError):
            store.apply({"op": "zremrangebyscore", "key": "nope",
                         "min": "nope", "max": "+inf"})

    def test_zremrangebyscore_keeps_ttl_deadline(self):
        # A removal that leaves members behind is an update, not
        # a fresh set: the deadline survives it, like a zrem.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zremrangebyscore", "key": "b",
                     "min": 2.0, "max": 2.0}, index=6)
        self.assertEqual(store.zscore("b", "alice"), 1.0)
        self.assertEqual(store._expiry["b"], 15)
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "alice"))

    def test_zremrangebyrank_removes_members_by_rank(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Score order is dan 0.5, alice 1.0, bob 2.0, carol 2.0:
        # ranks 1..2 are alice and bob.
        resp = store.apply({"op": "zremrangebyrank", "key": "b",
                            "start": 1, "stop": 2})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zremrangebyrank"), 2, resp)
        self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan", "carol"])
        # Negative indexes count back from the end, like zrange.
        resp = store.apply({"op": "zremrangebyrank", "key": "b",
                            "start": -1, "stop": -1})
        self.assertEqual(resp.get("zremrangebyrank"), 1, resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan"])
        # An index past the end is clamped to the set.
        resp = store.apply({"op": "zremrangebyrank", "key": "b",
                            "start": 0, "stop": 99})
        self.assertEqual(resp.get("zremrangebyrank"), 1, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("b"), 0)

    def test_zremrangebyrank_empty_range_and_missing_key_is_noop(
            self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        # Start past stop, or a range past the end, removes
        # nothing rather than erroring.
        for start, stop in ((2, 1), (5, 9)):
            resp = store.apply({"op": "zremrangebyrank", "key": "b",
                                "start": start, "stop": stop})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zremrangebyrank"), 0, resp)
            self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1),
                         ["alice", "bob"])
        resp = store.apply({"op": "zremrangebyrank", "key": "nope",
                            "start": 0, "stop": -1})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zremrangebyrank"), 0, resp)
        self.assertNotIn("deleted", resp)
        keys, _ = store.keys("")
        self.assertNotIn("nope", keys)

    def test_zremrangebyrank_last_member_deletes_key(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]}, index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        resp = store.apply({"op": "zremrangebyrank", "key": "b",
                            "start": 0, "stop": 0}, index=6)
        self.assertEqual(resp.get("zremrangebyrank"), 1, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertIsNone(store.get("b"))
        keys, _ = store.keys("")
        self.assertNotIn("b", keys)
        # The deadline went with the key: nothing left to expire.
        self.assertNotIn("b", store._expiry)
        self.assertEqual(store.expire_up_to(15), [])

    def test_zremrangebyrank_on_plain_string_fails_wrongtype(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        resp = store.apply({"op": "zremrangebyrank", "key": "b",
                            "start": 0, "stop": -1})
        self.assertEqual(resp.get("status"),
                         "zremrangebyrank_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("b"), "plain")

    def test_zremrangebyrank_rejects_bad_bounds(self):
        store = KVStore()
        for start, stop in ((0.5, -1), (0, "x"), (True, -1)):
            with self.assertRaises(ValueError):
                store.apply({"op": "zremrangebyrank", "key": "b",
                             "start": start, "stop": stop})
        # A bad bound is an error even on a missing key.
        with self.assertRaises(ValueError):
            store.apply({"op": "zremrangebyrank", "key": "nope",
                         "start": "x", "stop": -1})

    def test_zremrangebyrank_keeps_ttl_deadline(self):
        # A removal that leaves members behind is an update, not
        # a fresh set: the deadline survives it, like a zrem.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zremrangebyrank", "key": "b",
                     "start": 1, "stop": 1}, index=6)
        self.assertEqual(store.zscore("b", "alice"), 1.0)
        self.assertEqual(store._expiry["b"], 15)
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "alice"))

    def test_zremrangebylex_removes_members_in_name_range(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Lex order is alice, bob, carol, dan — scores do not
        # matter here, only the names.
        resp = store.apply({"op": "zremrangebylex", "key": "b",
                            "min": "[bob", "max": "[carol"})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zremrangebylex"), 2, resp)
        self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan", "alice"])
        self.assertEqual(store.zcard("b"), 2)

    def test_zremrangebylex_exclusive_bounds_and_ends(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        resp = store.apply({"op": "zremrangebylex", "key": "b",
                            "min": "(alice", "max": "[carol"})
        self.assertEqual(resp.get("zremrangebylex"), 2, resp)
        self.assertEqual(store.zrange("b", 0, -1),
                         ["dan", "alice"])
        resp = store.apply({"op": "zremrangebylex", "key": "b",
                            "min": "[alice", "max": "(dan"})
        self.assertEqual(resp.get("zremrangebylex"), 1, resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan"])
        # - / + takes everything that is left.
        resp = store.apply({"op": "zremrangebylex", "key": "b",
                            "min": "-", "max": "+"})
        self.assertEqual(resp.get("zremrangebylex"), 1, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("b"), 0)

    def test_zremrangebylex_empty_range_and_missing_key_is_noop(
            self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        # A range past the end, or with min past max — including
        # the ends crossed, "+" to "-" — removes nothing rather
        # than erroring.
        for low, high in (("[carol", "[dan"), ("[bob", "[alice"),
                          ("+", "-")):
            resp = store.apply({"op": "zremrangebylex", "key": "b",
                                "min": low, "max": high})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zremrangebylex"), 0, resp)
            self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1),
                         ["alice", "bob"])
        resp = store.apply({"op": "zremrangebylex", "key": "nope",
                            "min": "-", "max": "+"})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zremrangebylex"), 0, resp)
        self.assertNotIn("deleted", resp)
        keys, _ = store.keys("")
        self.assertNotIn("nope", keys)

    def test_zremrangebylex_last_member_deletes_key(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]}, index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        resp = store.apply({"op": "zremrangebylex", "key": "b",
                            "min": "-", "max": "+"}, index=6)
        self.assertEqual(resp.get("zremrangebylex"), 1, resp)
        self.assertTrue(resp.get("deleted"))
        self.assertIsNone(store.get("b"))
        keys, _ = store.keys("")
        self.assertNotIn("b", keys)
        # The deadline went with the key: nothing left to expire.
        self.assertNotIn("b", store._expiry)
        self.assertEqual(store.expire_up_to(15), [])

    def test_zremrangebylex_on_plain_string_fails_wrongtype(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        resp = store.apply({"op": "zremrangebylex", "key": "b",
                            "min": "-", "max": "+"})
        self.assertEqual(resp.get("status"),
                         "zremrangebylex_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("b"), "plain")

    def test_zremrangebylex_rejects_bad_bounds(self):
        store = KVStore()
        for low, high in (("alice", "+"), ("-", "bob"),
                          (True, "+"), ("-", None)):
            with self.assertRaises(ValueError, msg=repr((low, high))):
                store.apply({"op": "zremrangebylex", "key": "b",
                             "min": low, "max": high})
        # A bad bound is an error even on a missing key.
        with self.assertRaises(ValueError):
            store.apply({"op": "zremrangebylex", "key": "nope",
                         "min": "nope", "max": "+"})

    def test_zremrangebylex_keeps_ttl_deadline(self):
        # A removal that leaves members behind is an update, not
        # a fresh set: the deadline survives it, like a zrem.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zremrangebylex", "key": "b",
                     "min": "[bob", "max": "[bob"}, index=6)
        self.assertEqual(store.zscore("b", "alice"), 1.0)
        self.assertEqual(store._expiry["b"], 15)
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "alice"))

    def test_zincrby_adds_to_score_and_creates_member(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]})
        resp = store.apply({"op": "zincrby", "key": "b",
                            "member": "alice", "increment": 2.5})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zincrby"), 3.5, resp)
        self.assertEqual(store.zscore("b", "alice"), 3.5)
        # A missing member starts at 0, so the first zincrby
        # creates it at the increment — and a negative increment
        # moves the score down, like Redis.
        resp = store.apply({"op": "zincrby", "key": "b",
                            "member": "carol", "increment": -1.0})
        self.assertEqual(resp.get("zincrby"), -1.0, resp)
        self.assertEqual(store.zscore("b", "carol"), -1.0)
        # A missing key is created as an empty sorted set.
        resp = store.apply({"op": "zincrby", "key": "new",
                            "member": "alice", "increment": 4.0})
        self.assertEqual(resp.get("zincrby"), 4.0, resp)
        self.assertEqual(store.zscore("new", "alice"), 4.0)
        # Scores round-trip with full repr precision, like a
        # zadd score: 0.1 + 0.2 is not 0.3.
        store.apply({"op": "zincrby", "key": "b",
                     "member": "bob", "increment": 0.1})
        resp = store.apply({"op": "zincrby", "key": "b",
                            "member": "bob", "increment": 0.2})
        self.assertEqual(resp.get("zincrby"), 2.0 + 0.1 + 0.2, resp)

    def test_zincrby_overflow_fails_and_writes_nothing(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1e308]]})
        resp = store.apply({"op": "zincrby", "key": "b",
                            "member": "alice", "increment": 1e308})
        self.assertEqual(resp.get("status"), "zincrby_failed", resp)
        self.assertEqual(resp.get("reason"), "overflow", resp)
        self.assertEqual(store.zscore("b", "alice"), 1e308)
        self.assertEqual(store.zcard("b"), 1)

    def test_zincrby_on_plain_string_fails_wrongtype(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        resp = store.apply({"op": "zincrby", "key": "b",
                            "member": "alice", "increment": 1.0})
        self.assertEqual(resp.get("status"), "zincrby_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("b"), "plain")

    def test_zincrby_rejects_bad_increment(self):
        store = KVStore()
        for member, increment in ((42, 1.0), ("alice", "x"),
                                  ("alice", True), ("alice", float("inf")),
                                  ("alice", float("nan"))):
            with self.assertRaises(ValueError,
                                   msg=repr((member, increment))):
                store.apply({"op": "zincrby", "key": "b",
                             "member": member,
                             "increment": increment})

    def test_zincrby_keeps_ttl_deadline(self):
        # A zincrby is an update, not a fresh set: the deadline
        # survives it, like a zadd.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zincrby", "key": "b",
                     "member": "alice", "increment": 1.0}, index=6)
        self.assertEqual(store.zscore("b", "alice"), 2.0)
        self.assertEqual(store._expiry["b"], 15)
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "alice"))

    def test_zpopmin_removes_lowest_members(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Score order is dan 0.5, alice 1.0, bob 2.0, carol 2.0.
        resp = store.apply({"op": "zpopmin", "key": "b", "count": 2})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zpopmin"),
                         [["dan", 0.5], ["alice", 1.0]], resp)
        self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1), ["bob", "carol"])
        # A count larger than the set pops everything that is
        # left, and the last member deletes the key.
        resp = store.apply({"op": "zpopmin", "key": "b", "count": 99})
        self.assertEqual(resp.get("zpopmin"),
                         [["bob", 2.0], ["carol", 2.0]], resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("b"), 0)

    def test_zpopmax_removes_highest_members(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 2.0], ["dan", 0.5]]})
        # Highest first, and within the 2.0 tie the member name
        # runs in reverse lexicographic order — carol before bob.
        resp = store.apply({"op": "zpopmax", "key": "b", "count": 2})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(resp.get("zpopmax"),
                         [["carol", 2.0], ["bob", 2.0]], resp)
        self.assertNotIn("deleted", resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan", "alice"])
        resp = store.apply({"op": "zpopmax", "key": "b"})
        self.assertEqual(resp.get("zpopmax"), [["alice", 1.0]],
                         resp)
        self.assertEqual(store.zrange("b", 0, -1), ["dan"])

    def test_zpopmin_zpopmax_missing_key_is_noop(self):
        store = KVStore()
        for op in ("zpopmin", "zpopmax"):
            resp = store.apply({"op": op, "key": "nope", "count": 3})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get(op), [], resp)
            self.assertNotIn("deleted", resp)
        keys, _ = store.keys("")
        self.assertNotIn("nope", keys)

    def test_zpopmin_last_member_deletes_key(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]}, index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        resp = store.apply({"op": "zpopmin", "key": "b", "count": 1},
                           index=6)
        self.assertEqual(resp.get("zpopmin"), [["alice", 1.0]],
                         resp)
        self.assertTrue(resp.get("deleted"))
        self.assertIsNone(store.get("b"))
        keys, _ = store.keys("")
        self.assertNotIn("b", keys)
        # The deadline went with the key: nothing left to expire.
        self.assertNotIn("b", store._expiry)
        self.assertEqual(store.expire_up_to(15), [])

    def test_zpopmin_zpopmax_on_plain_string_fails_wrongtype(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "plain"})
        for op in ("zpopmin", "zpopmax"):
            resp = store.apply({"op": op, "key": "b", "count": 1})
            self.assertEqual(resp.get("status"), f"{op}_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("b"), "plain")

    def test_zpopmin_zpopmax_reject_bad_count(self):
        store = KVStore()
        for count in (0, -1, 1.5, "2", True, None):
            for op in ("zpopmin", "zpopmax"):
                with self.assertRaises(ValueError,
                                       msg=repr((op, count))):
                    store.apply({"op": op, "key": "b", "count": count})

    def test_zpopmin_keeps_ttl_deadline(self):
        # A pop that leaves members behind is an update, not a
        # fresh set: the deadline survives it, like a zrem.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zpopmin", "key": "b", "count": 1},
                    index=6)
        self.assertEqual(store.zscore("b", "bob"), 2.0)
        self.assertEqual(store._expiry["b"], 15)
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "bob"))

    def test_zmpop_pops_first_nonempty_key(self):
        store = KVStore()
        store.apply({"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 2.0]]})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["dan", 0.5]]})
        # Missing keys are skipped; the first key holding
        # members pops, and the later key is left alone even
        # though count asks for more than the first key holds.
        resp = store.apply({"op": "zmpop",
                            "keys": ["nope", "a", "b"],
                            "where": "MAX", "count": 99})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertEqual(
            resp.get("zmpop"),
            ["a", [["carol", 2.0], ["bob", 2.0],
                   ["alice", 1.0]]], resp)
        self.assertTrue(resp.get("deleted"))
        self.assertEqual(store.zcard("a"), 0)
        self.assertEqual(store.zrange("b", 0, -1), ["dan"])
        # Now b is the first non-empty key; MIN is the default
        # where and 1 the default count, and "min" spelled
        # lower case pops the same way.
        resp = store.apply({"op": "zmpop", "keys": ["a", "b"]})
        self.assertEqual(resp.get("zmpop"),
                         ["b", [["dan", 0.5]]], resp)
        self.assertTrue(resp.get("deleted"))

    def test_zmpop_all_missing_is_nil_noop(self):
        store = KVStore()
        resp = store.apply({"op": "zmpop",
                            "keys": ["nope", "also-nope"],
                            "where": "MIN", "count": 3})
        self.assertEqual(resp.get("status"), "ok", resp)
        self.assertIsNone(resp.get("zmpop"), resp)
        self.assertNotIn("deleted", resp)
        keys, _ = store.keys("")
        self.assertEqual(keys, [])

    def test_zmpop_wrongtype_first_existing_key(self):
        store = KVStore()
        store.apply({"op": "set", "key": "s", "value": "plain"})
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0]]})
        # The first existing key decides the type: a plain
        # string there fails even though a later key holds a
        # sorted set, and nothing is popped.
        resp = store.apply({"op": "zmpop",
                            "keys": ["nope", "s", "b"],
                            "where": "MIN", "count": 1})
        self.assertEqual(resp.get("status"), "zmpop_failed", resp)
        self.assertEqual(resp.get("reason"), "wrongtype", resp)
        self.assertEqual(store.get("s"), "plain")
        self.assertEqual(store.zrange("b", 0, -1), ["alice"])
        # A plain string after the key popped from is never
        # looked at.
        resp = store.apply({"op": "zmpop", "keys": ["b", "s"],
                            "where": "MIN", "count": 1})
        self.assertEqual(resp.get("zmpop"),
                         ["b", [["alice", 1.0]]], resp)

    def test_zmpop_reject_bad_args(self):
        store = KVStore()
        for command in (
                {"op": "zmpop", "keys": []},
                {"op": "zmpop", "keys": ["a"] * 1001},
                {"op": "zmpop", "keys": [1]},
                {"op": "zmpop", "keys": "a"},
                {"op": "zmpop"},
                {"op": "zmpop", "keys": ["a"], "where": "MIDDLE"},
                {"op": "zmpop", "keys": ["a"], "where": None},
                {"op": "zmpop", "keys": ["a"], "count": 0},
                {"op": "zmpop", "keys": ["a"], "count": -1},
                {"op": "zmpop", "keys": ["a"], "count": 1.5},
                {"op": "zmpop", "keys": ["a"], "count": "2"},
                {"op": "zmpop", "keys": ["a"], "count": True},
                {"op": "zmpop", "keys": ["a"], "count": None}):
            with self.assertRaises(ValueError, msg=repr(command)):
                store.apply(command)

    def test_zmpop_keeps_ttl_deadline(self):
        # A pop that leaves members behind is an update, not a
        # fresh set: the popped key's deadline survives it,
        # like a zpopmin.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    index=5)
        store.apply({"op": "expire", "key": "b",
                     "ttl_entries": 10}, index=5)
        self.assertEqual(store._expiry["b"], 15)
        store.apply({"op": "zmpop", "keys": ["nope", "b"],
                     "where": "MIN", "count": 1}, index=6)
        self.assertEqual(store.zscore("b", "bob"), 2.0)
        self.assertEqual(store._expiry["b"], 15)
        self.assertEqual(store.expire_up_to(15), ["b"])
        self.assertIsNone(store.zscore("b", "bob"))

    def test_zrem_zrank_zrevrange_survive_snapshot_load(self):
        # The blob is a plain string in _data, so a snapshot
        # carries it exactly like any other value — and the
        # removal, the rank, and the reverse range read back off
        # the loaded blob.
        store = KVStore()
        store.apply({"op": "zadd", "key": "b",
                     "pairs": [["bob", 2.0], ["alice", 1.0],
                               ["carol", 3.0]]})
        store.apply({"op": "zrem", "key": "b",
                     "members": ["carol"]})
        state = store.items()
        store2 = KVStore()
        store2.load(state)
        self.assertEqual(store2.zrange("b", 0, -1),
                         ["alice", "bob"])
        self.assertEqual(store2.zrank("b", "bob"), 1)
        self.assertEqual(store2.zrevrange("b", 0, -1),
                         ["bob", "alice"])


class TestSortedSetCluster(unittest.TestCase):
    def test_zadd_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                     ["carol", 2.0]])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zadd"), 3, resp)
            resp = zadd(addr, pairs=[["alice", 5.0], ["dan", 0.5]])
            self.assertEqual(resp.get("zadd"), 1, resp)
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["dan", "bob", "carol", "alice"]))
                self.assertEqual(node.sm.zscore("board", "alice"), 5.0)
            self.assertEqual(
                zrange(addr).get("members"),
                ["dan", "bob", "carol", "alice"])
            self.assertEqual(
                zrange(addr, withscores=True).get("members"),
                [["dan", 0.5], ["bob", 2.0], ["carol", 2.0],
                 ["alice", 5.0]])
            self.assertEqual(zscore(addr, member="bob").get("score"), 2.0)
            self.assertEqual(zcard(addr).get("zcard"), 4)
        finally:
            cluster.stop_all()

    def test_zrange_zscore_zcard_missing_key(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(zrange(addr).get("members"), [])
            self.assertIsNone(zscore(addr).get("score"))
            self.assertEqual(zcard(addr).get("zcard"), 0)
        finally:
            cluster.stop_all()

    def test_zadd_on_plain_string_fails_and_writes_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            resp = zadd(addr)
            self.assertEqual(resp.get("status"), "zadd_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "board",
                                 "plain"))
        finally:
            cluster.stop_all()

    def test_zrange_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            resp = zrange(addr)
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertIn("not a sorted set", resp.get("error", ""), resp)
            resp = zscore(addr)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zcard(addr)
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_zadd_rejects_bad_pairs_and_bad_range(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = zadd(addr, pairs=[])
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zadd(addr, pairs=[["alice", "high"]])
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrange(addr, start=0.5)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zscore(addr, member=42)
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_zadd_retry_returns_first_count(self):
        # A retry with the same session id + request id returns
        # the first attempt's count instead of adding twice.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            first = zadd(addr, client_id="s1", request_id="r1")
            self.assertEqual(first.get("zadd"), 2, first)
            retry = zadd(addr, client_id="s1", request_id="r1")
            self.assertEqual(retry.get("zadd"), 2, retry)
            self.assertEqual(zcard(addr).get("zcard"), 2)
        finally:
            cluster.stop_all()

    def test_session_zadd_then_reads_see_it(self):
        # A Session read after its own write sees the members
        # that write added — read-your-writes through the same
        # watermark a get uses.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0})
                self.assertEqual(resp.get("zadd"), 2, resp)
                self.assertEqual(
                    session.zrange("board").get("members"),
                    ["alice", "bob"])
                self.assertEqual(
                    session.zscore("board", "bob").get("score"), 2.0)
                self.assertEqual(
                    session.zcard("board").get("zcard"), 2)
        finally:
            cluster.stop_all()

    def test_sorted_set_survives_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(zadd(addr).get("zadd"), 2)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrange(addr).get("members"), ["alice", "bob"])
            self.assertEqual(zcard(addr).get("zcard"), 2)
        finally:
            cluster.stop_all()

    def test_zrem_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0]]).get("zadd"), 3)
            # A zrem that leaves members fires a ``set`` watch
            # event with the new blob value.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zrem(addr, members=["bob", "dan"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zrem"), 1, resp)
            self.assertNotIn("deleted", resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["alice", "carol"]))
            self.assertEqual(zcard(addr).get("zcard"), 2)
            # A zrem that takes the last member fires a ``del``
            # watch event and deletes the key outright.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)
            resp = zrem(addr, members=["alice", "carol"])
            self.assertEqual(resp.get("zrem"), 2, resp)
            self.assertTrue(resp.get("deleted"))
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "del")
            self.assertIsNone(events[0]["value"])
            self.assertEqual(zcard(addr).get("zcard"), 0)
            self.assertEqual(zrange(addr).get("members"), [])
            self.assertIsNone(zscore(addr, member="alice")
                              .get("score"))
        finally:
            cluster.stop_all()

    def test_zrevrange_and_zrank_reads(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            self.assertEqual(
                zrevrange(addr).get("members"),
                ["carol", "bob", "alice", "dan"])
            self.assertEqual(
                zrevrange(addr, withscores=True).get("members"),
                [["carol", 2.0], ["bob", 2.0], ["alice", 1.0],
                 ["dan", 0.5]])
            self.assertEqual(
                zrevrange(addr, start=0, stop=1).get("members"),
                ["carol", "bob"])
            self.assertEqual(
                zrevrange(addr, start=-2, stop=-1).get("members"),
                ["alice", "dan"])
            self.assertEqual(zrank(addr, member="dan").get("rank"), 0)
            self.assertEqual(zrank(addr, member="alice").get("rank"), 1)
            self.assertEqual(zrank(addr, member="bob").get("rank"), 2)
            self.assertEqual(zrank(addr, member="carol").get("rank"), 3)
            self.assertIsNone(zrank(addr, member="nope").get("rank"))
            self.assertEqual(
                zrevrange(addr, key="nope").get("members"), [])
            self.assertIsNone(zrank(addr, key="nope").get("rank"))
        finally:
            cluster.stop_all()

    def test_zrem_on_plain_string_fails_and_writes_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            resp = zrem(addr, members=["alice"])
            self.assertEqual(resp.get("status"), "zrem_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "board",
                                 "plain"))
        finally:
            cluster.stop_all()

    def test_zrevrange_zrank_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            resp = zrevrange(addr)
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertIn("not a sorted set", resp.get("error", ""), resp)
            resp = zrank(addr)
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertIn("not a sorted set", resp.get("error", ""), resp)
        finally:
            cluster.stop_all()

    def test_zrem_rejects_bad_members_and_bad_range(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = zrem(addr, members=[])
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrem(addr, members=[42])
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrem(addr, members=["a"] * 1001)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrevrange(addr, start=0.5)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrank(addr, member=42)
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_zrem_retry_returns_first_count(self):
        # A retry with the same session id + request id returns
        # the first attempt's count instead of deleting twice.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(zadd(addr).get("zadd"), 2)
            first = zrem(addr, members=["alice"], client_id="s1",
                         request_id="r1")
            self.assertEqual(first.get("zrem"), 1, first)
            retry = zrem(addr, members=["alice"], client_id="s1",
                         request_id="r1")
            self.assertEqual(retry.get("zrem"), 1, retry)
            self.assertEqual(zcard(addr).get("zcard"), 1)
        finally:
            cluster.stop_all()

    def test_session_zrem_zrank_zrevrange_read_your_writes(self):
        # A Session read after its own write sees the members
        # that write added — and a zrem through the same session
        # is visible to the rank and reverse-range reads that
        # follow it, through the same watermark a get uses.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0})
                self.assertEqual(resp.get("zadd"), 3, resp)
                self.assertEqual(
                    session.zrank("board", "carol").get("rank"), 2)
                self.assertEqual(
                    session.zrevrange("board").get("members"),
                    ["carol", "bob", "alice"])
                resp = session.zrem("board", "bob")
                self.assertEqual(resp.get("zrem"), 1, resp)
                self.assertEqual(
                    session.zrange("board").get("members"),
                    ["alice", "carol"])
                self.assertEqual(
                    session.zrevrange("board").get("members"),
                    ["carol", "alice"])
                self.assertEqual(
                    session.zrank("board", "carol").get("rank"), 1)
                self.assertIsNone(
                    session.zrank("board", "bob").get("rank"))
        finally:
            cluster.stop_all()

    def test_zrem_pipelined(self):
        # A pipelined zrem appends its own entry and returns its
        # own count, aligned with the ops around it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zadd", "key": "board",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]},
                    {"op": "zrem", "key": "board",
                     "members": ["bob", "dan"]},
                    {"op": "zadd", "key": "board",
                     "pairs": [["dan", 0.5]]},
                ])
            self.assertEqual(len(replies), 3)
            self.assertEqual(replies[0].get("zadd"), 3, replies[0])
            self.assertEqual(replies[1].get("zrem"), 1, replies[1])
            self.assertEqual(replies[2].get("zadd"), 1, replies[2])
            self.assertEqual(
                zrange(addr).get("members"), ["dan", "alice", "carol"])
            # A malformed pipelined zrem never goes on the wire:
            # its position comes back an error and the ops around
            # it still run.
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zrem", "key": "board", "members": []},
                    {"op": "zrem", "key": "board",
                     "members": ["alice"]},
                ])
            self.assertEqual(replies[0].get("status"), "error",
                             replies[0])
            self.assertEqual(replies[1].get("zrem"), 1, replies[1])
        finally:
            cluster.stop_all()

    def test_failed_zadd_and_zrem_advance_write_watermark(self):
        # A failed zadd / zrem still committed its entry, so the
        # session's write watermark advances past it — a later
        # read through the same session waits for that entry.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            with Session(addr) as session:
                before = session.last_write_index
                resp = session.zadd("board", {"alice": 1.0})
                self.assertEqual(resp.get("status"), "zadd_failed", resp)
                self.assertGreater(session.last_write_index, before)
                before = session.last_write_index
                resp = session.zrem("board", "alice")
                self.assertEqual(resp.get("status"), "zrem_failed", resp)
                self.assertGreater(session.last_write_index, before)
        finally:
            cluster.stop_all()

    def test_zrem_zrank_zrevrange_survive_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value — and the removal, the rank, and the
        # reverse range read back after it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0]]).get("zadd"), 3)
            self.assertEqual(zrem(addr, members=["carol"])
                             .get("zrem"), 1)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrange(addr).get("members"), ["alice", "bob"])
            self.assertEqual(
                zrevrange(addr).get("members"), ["bob", "alice"])
            self.assertEqual(zrank(addr, member="bob").get("rank"), 1)
        finally:
            cluster.stop_all()

    def test_zrangebyscore_zrevrangebyscore_zcount_reads(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            self.assertEqual(
                zrangebyscore(addr, min_score="1",
                              max_score="2").get("members"),
                ["alice", "bob", "carol"])
            self.assertEqual(
                zrangebyscore(addr, min_score="(1",
                              max_score="2").get("members"),
                ["bob", "carol"])
            self.assertEqual(
                zrangebyscore(addr, withscores=True).get("members"),
                [["dan", 0.5], ["alice", 1.0], ["bob", 2.0],
                 ["carol", 2.0]])
            self.assertEqual(
                zrangebyscore(addr, offset=1, count=2).get("members"),
                ["alice", "bob"])
            self.assertEqual(
                zrevrangebyscore(addr, max_score="2",
                                 min_score="1").get("members"),
                ["carol", "bob", "alice"])
            self.assertEqual(
                zrevrangebyscore(addr, withscores=True).get("members"),
                [["carol", 2.0], ["bob", 2.0], ["alice", 1.0],
                 ["dan", 0.5]])
            self.assertEqual(
                zrevrangebyscore(addr, offset=0, count=2)
                .get("members"),
                ["carol", "bob"])
            self.assertEqual(
                zcount(addr, min_score="1",
                       max_score="2").get("zcount"), 3)
            self.assertEqual(
                zcount(addr, min_score="(1",
                       max_score="2").get("zcount"), 2)
            self.assertEqual(zcount(addr).get("zcount"), 4)
            self.assertEqual(
                zrangebyscore(addr, min_score="5",
                              max_score="1").get("members"), [])
            self.assertEqual(
                zcount(addr, min_score="5",
                       max_score="1").get("zcount"), 0)
            self.assertEqual(
                zrangebyscore(addr, key="nope").get("members"), [])
            self.assertEqual(
                zrevrangebyscore(addr, key="nope").get("members"), [])
            self.assertEqual(zcount(addr, key="nope").get("zcount"),
                             0)
        finally:
            cluster.stop_all()

    def test_zrangebyscore_zcount_on_plain_string_is_client_error(
            self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            for resp in (zrangebyscore(addr),
                         zrevrangebyscore(addr), zcount(addr)):
                self.assertEqual(resp.get("status"), "error", resp)
                self.assertIn("not a sorted set",
                              resp.get("error", ""), resp)
        finally:
            cluster.stop_all()

    def test_zrangebyscore_rejects_bad_bounds_and_limit(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = zrangebyscore(addr, min_score="high")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrevrangebyscore(addr, min_score=True)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zcount(addr, min_score="nan")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrangebyscore(addr, offset=0.5)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zrangebyscore(addr, count="two")
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zrangebyscore_zcount_read_your_writes(self):
        # A Session read after its own write sees the members
        # that write added — and a zrem through the same session
        # is visible to the score-range reads that follow it,
        # through the same watermark a get uses.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0})
                self.assertEqual(resp.get("zadd"), 3, resp)
                self.assertEqual(
                    session.zrangebyscore("board", 1.0, 2.0)
                    .get("members"),
                    ["alice", "bob", "carol"])
                self.assertEqual(
                    session.zrevrangebyscore("board", 2.0, 1.0)
                    .get("members"),
                    ["carol", "bob", "alice"])
                self.assertEqual(
                    session.zcount("board", 1.0, 2.0).get("zcount"),
                    3)
                resp = session.zrem("board", "bob")
                self.assertEqual(resp.get("zrem"), 1, resp)
                self.assertEqual(
                    session.zrangebyscore("board", "-inf", "+inf")
                    .get("members"),
                    ["alice", "carol"])
                self.assertEqual(
                    session.zcount("board").get("zcount"), 2)
        finally:
            cluster.stop_all()

    def test_zrangebyscore_zcount_survive_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value — and the score-range reads come back
        # after it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0]]).get("zadd"), 3)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrangebyscore(addr, min_score="1",
                              max_score="2").get("members"),
                ["alice", "bob"])
            self.assertEqual(
                zrevrangebyscore(addr, max_score="3",
                                 min_score="1").get("members"),
                ["carol", "bob", "alice"])
            self.assertEqual(
                zcount(addr, min_score="1",
                       max_score="2").get("zcount"), 2)
        finally:
            cluster.stop_all()

    def test_zmscore_zrangebylex_reads(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            self.assertEqual(
                zmscore(addr, members=["alice", "bob"])
                .get("scores"),
                [1.0, 2.0])
            self.assertEqual(
                zmscore(addr, members=["bob", "nope", "alice"])
                .get("scores"),
                [2.0, None, 1.0])
            self.assertEqual(
                zmscore(addr, key="nope",
                        members=["alice", "bob"]).get("scores"),
                [None, None])
            self.assertEqual(
                zrangebylex(addr).get("members"),
                ["alice", "bob", "carol", "dan"])
            self.assertEqual(
                zrangebylex(addr, min_name="[bob",
                            max_name="[carol").get("members"),
                ["bob", "carol"])
            self.assertEqual(
                zrangebylex(addr, min_name="(bob",
                            max_name="[carol").get("members"),
                ["carol"])
            self.assertEqual(
                zrangebylex(addr, min_name="[bob",
                            max_name="(carol").get("members"),
                ["bob"])
            self.assertEqual(
                zrangebylex(addr, min_name="(bob",
                            max_name="(carol").get("members"),
                [])
            self.assertEqual(
                zrangebylex(addr, offset=1, count=2).get("members"),
                ["bob", "carol"])
            self.assertEqual(
                zrangebylex(addr, min_name="[carol",
                            max_name="[bob").get("members"), [])
            self.assertEqual(
                zrangebylex(addr, min_name="+",
                            max_name="-").get("members"), [])
            self.assertEqual(
                zrangebylex(addr, key="nope").get("members"), [])
        finally:
            cluster.stop_all()

    def test_zmscore_zrangebylex_on_plain_string_is_client_error(
            self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            for resp in (zmscore(addr, members=["alice"]),
                         zrangebylex(addr)):
                self.assertEqual(resp.get("status"), "error", resp)
                self.assertIn("not a sorted set",
                              resp.get("error", ""), resp)
        finally:
            cluster.stop_all()

    def test_zmscore_zrangebylex_reject_bad_members_bounds_and_limit(
            self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (zmscore(addr, members=[]),
                         zmscore(addr, members=["alice"] * 1001),
                         zmscore(addr, members=[1]),
                         zrangebylex(addr, min_name="alice"),
                         zrangebylex(addr, min_name="-",
                                     max_name=1.0),
                         zrangebylex(addr, offset=0.5),
                         zrangebylex(addr, count="two")):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zmscore_zrangebylex_read_your_writes(self):
        # A Session read after its own write sees the scores and
        # members that write added — and a zrem through the same
        # session is visible to the lex reads that follow it,
        # through the same watermark a get uses.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0})
                self.assertEqual(resp.get("zadd"), 3, resp)
                self.assertEqual(
                    session.zmscore("board", ["alice", "bob",
                                              "nope"])
                    .get("scores"),
                    [1.0, 2.0, None])
                self.assertEqual(
                    session.zrangebylex("board", "-", "+")
                    .get("members"),
                    ["alice", "bob", "carol"])
                self.assertEqual(
                    session.zrangebylex("board", "[bob", "[carol")
                    .get("members"),
                    ["bob", "carol"])
                resp = session.zrem("board", "bob")
                self.assertEqual(resp.get("zrem"), 1, resp)
                self.assertEqual(
                    session.zmscore("board", ["bob"]).get("scores"),
                    [None])
                self.assertEqual(
                    session.zrangebylex("board", "-", "+")
                    .get("members"),
                    ["alice", "carol"])
        finally:
            cluster.stop_all()

    def test_zmscore_zrangebylex_survive_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value — and the multi-score and lex reads come
        # back after it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0]]).get("zadd"), 3)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zmscore(addr, members=["alice", "bob", "nope"])
                .get("scores"),
                [1.0, 2.0, None])
            self.assertEqual(
                zrangebylex(addr, min_name="[bob",
                            max_name="+").get("members"),
                ["bob", "carol"])
        finally:
            cluster.stop_all()

    def test_zmscore_zrangebylex_cli(self):
        # The ``zmscore`` and ``zrangebylex`` CLI subcommands
        # print the scores and the members as JSON.
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0]]).get("zadd"), 3)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zmscore",
                 "board", "alice", "bob", "nope"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             [1.0, 2.0, None])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrangebylex",
                 "board", "[bob", "+"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             ["bob", "carol"])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrangebylex",
                 "board", "-", "+", "--limit", "1", "1"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout), ["bob"])
        finally:
            cluster.stop_all()

    def test_zrevrangebylex_zlexcount_reads(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            self.assertEqual(
                zrevrangebylex(addr).get("members"),
                ["dan", "carol", "bob", "alice"])
            self.assertEqual(
                zrevrangebylex(addr, max_name="[carol",
                               min_name="[bob").get("members"),
                ["carol", "bob"])
            self.assertEqual(
                zrevrangebylex(addr, max_name="[carol",
                               min_name="(bob").get("members"),
                ["carol"])
            self.assertEqual(
                zrevrangebylex(addr, max_name="(carol",
                               min_name="[bob").get("members"),
                ["bob"])
            self.assertEqual(
                zrevrangebylex(addr, offset=1,
                               count=2).get("members"),
                ["carol", "bob"])
            self.assertEqual(
                zrevrangebylex(addr, max_name="[bob",
                               min_name="[carol").get("members"),
                [])
            self.assertEqual(
                zrevrangebylex(addr, max_name="-",
                               min_name="+").get("members"), [])
            self.assertEqual(
                zrevrangebylex(addr, key="nope").get("members"), [])
            self.assertEqual(
                zlexcount(addr).get("zlexcount"), 4)
            self.assertEqual(
                zlexcount(addr, min_name="[bob",
                          max_name="[carol").get("zlexcount"), 2)
            self.assertEqual(
                zlexcount(addr, min_name="(bob",
                          max_name="[carol").get("zlexcount"), 1)
            self.assertEqual(
                zlexcount(addr, min_name="[carol",
                          max_name="[bob").get("zlexcount"), 0)
            self.assertEqual(
                zlexcount(addr, key="nope").get("zlexcount"), 0)
        finally:
            cluster.stop_all()

    def test_zrevrangebylex_zlexcount_on_plain_string_is_client_error(
            self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            for resp in (zrevrangebylex(addr),
                         zlexcount(addr)):
                self.assertEqual(resp.get("status"), "error", resp)
                self.assertIn("not a sorted set",
                              resp.get("error", ""), resp)
        finally:
            cluster.stop_all()

    def test_zrevrangebylex_zlexcount_reject_bad_bounds_and_limit(
            self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (zrevrangebylex(addr, max_name="+",
                                       min_name="alice"),
                         zrevrangebylex(addr, max_name=1.0),
                         zrevrangebylex(addr, offset=0.5),
                         zrevrangebylex(addr, count="two"),
                         zlexcount(addr, min_name="alice"),
                         zlexcount(addr, min_name="-",
                                   max_name=1.0)):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zrevrangebylex_zlexcount_read_your_writes(self):
        # A Session read after its own write sees the members
        # that write added — and a zrem through the same session
        # is visible to the reverse-lex reads and the lex count
        # that follow it, through the same watermark a get uses.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0})
                self.assertEqual(resp.get("zadd"), 3, resp)
                self.assertEqual(
                    session.zrevrangebylex("board", "+", "-")
                    .get("members"),
                    ["carol", "bob", "alice"])
                self.assertEqual(
                    session.zlexcount("board", "-", "+")
                    .get("zlexcount"),
                    3)
                self.assertEqual(
                    session.zlexcount("board", "[bob", "[carol")
                    .get("zlexcount"),
                    2)
                resp = session.zrem("board", "bob")
                self.assertEqual(resp.get("zrem"), 1, resp)
                self.assertEqual(
                    session.zrevrangebylex("board", "+", "-")
                    .get("members"),
                    ["carol", "alice"])
                self.assertEqual(
                    session.zlexcount("board", "-", "+")
                    .get("zlexcount"),
                    2)
        finally:
            cluster.stop_all()

    def test_zrevrangebylex_zlexcount_survive_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value — and the reverse-lex read and the lex
        # count come back after it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0]]).get("zadd"), 3)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrevrangebylex(addr, max_name="[carol",
                               min_name="-").get("members"),
                ["carol", "bob", "alice"])
            self.assertEqual(
                zlexcount(addr, min_name="[bob",
                          max_name="+").get("zlexcount"), 2)
        finally:
            cluster.stop_all()

    def test_zrevrangebylex_zlexcount_cli(self):
        # The ``zrevrangebylex`` and ``zlexcount`` CLI
        # subcommands print the members as JSON and the count.
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0]]).get("zadd"), 3)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrevrangebylex",
                 "board", "+", "[bob"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             ["carol", "bob"])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrevrangebylex",
                 "board", "+", "-", "--limit", "1", "1"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout), ["bob"])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zlexcount",
                 "board", "[bob", "+"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
        finally:
            cluster.stop_all()
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            # A removal that leaves members fires a ``set`` watch
            # event with the new blob value.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zremrangebyscore(addr, min_score="1",
                                    max_score="2")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zremrangebyscore"), 3, resp)
            self.assertNotIn("deleted", resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["dan"]))
            self.assertEqual(zcard(addr).get("zcard"), 1)
            # A removal that takes the last member fires a ``del``
            # watch event and deletes the key outright.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)
            resp = zremrangebyscore(addr, min_score="(0",
                                    max_score="1")
            self.assertEqual(resp.get("zremrangebyscore"), 1, resp)
            self.assertTrue(resp.get("deleted"))
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "del")
            self.assertIsNone(events[0]["value"])
            self.assertEqual(zcard(addr).get("zcard"), 0)
            self.assertEqual(zrange(addr).get("members"), [])
        finally:
            cluster.stop_all()

    def test_zremrangebyrank_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            # Ranks 1..2 in score order are alice and bob.
            resp = zremrangebyrank(addr, start=1, stop=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zremrangebyrank"), 2, resp)
            self.assertNotIn("deleted", resp)
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["dan", "carol"]))
            # A negative rank counts back from the end.
            resp = zremrangebyrank(addr, start=-1, stop=-1)
            self.assertEqual(resp.get("zremrangebyrank"), 1, resp)
            self.assertEqual(zrange(addr).get("members"), ["dan"])
            # A range past the end removes nothing.
            resp = zremrangebyrank(addr, start=5, stop=9)
            self.assertEqual(resp.get("zremrangebyrank"), 0, resp)
            self.assertEqual(zcard(addr).get("zcard"), 1)
            # Removing the last member deletes the key outright.
            resp = zremrangebyrank(addr, start=0, stop=-1)
            self.assertEqual(resp.get("zremrangebyrank"), 1, resp)
            self.assertTrue(resp.get("deleted"))
            self.assertEqual(zcard(addr).get("zcard"), 0)
        finally:
            cluster.stop_all()

    def test_zremrangebyscore_zremrangebyrank_on_plain_string_fails(
            self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            resp = zremrangebyscore(addr)
            self.assertEqual(resp.get("status"),
                             "zremrangebyscore_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            resp = zremrangebyrank(addr)
            self.assertEqual(resp.get("status"),
                             "zremrangebyrank_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "board",
                                 "plain"))
        finally:
            cluster.stop_all()

    def test_zremrangebyscore_zremrangebyrank_reject_bad_bounds(
            self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = zremrangebyscore(addr, min_score="high")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zremrangebyscore(addr, max_score="nan")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zremrangebyscore(addr, min_score=True)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zremrangebyrank(addr, start=0.5)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zremrangebyrank(addr, stop="x")
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_zremrangebyscore_zremrangebyrank_retry_returns_first(
            self):
        # A retry with the same session id + request id returns
        # the first attempt's count instead of deleting twice.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(zadd(addr).get("zadd"), 2)
            first = zremrangebyscore(addr, min_score="1",
                                     max_score="(2", client_id="s1",
                                     request_id="r1")
            self.assertEqual(first.get("zremrangebyscore"), 1, first)
            retry = zremrangebyscore(addr, min_score="1",
                                     max_score="(2", client_id="s1",
                                     request_id="r1")
            self.assertEqual(retry.get("zremrangebyscore"), 1, retry)
            self.assertEqual(zcard(addr).get("zcard"), 1)
            first = zremrangebyrank(addr, start=0, stop=0,
                                    client_id="s2", request_id="r1")
            self.assertEqual(first.get("zremrangebyrank"), 1, first)
            self.assertTrue(first.get("deleted"))
            retry = zremrangebyrank(addr, start=0, stop=0,
                                    client_id="s2", request_id="r1")
            self.assertEqual(retry.get("zremrangebyrank"), 1, retry)
            self.assertEqual(zcard(addr).get("zcard"), 0)
        finally:
            cluster.stop_all()

    def test_session_zremrangebyscore_zremrangebyrank(self):
        # A Session write through the same session is visible to
        # the reads that follow it, through the same watermark a
        # get uses — and a failed removal advances the write
        # watermark too, since it still committed its entry.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0,
                                              "dan": 0.5})
                self.assertEqual(resp.get("zadd"), 4, resp)
                resp = session.zremrangebyscore("board", 1.0, 2.0)
                self.assertEqual(resp.get("zremrangebyscore"), 3,
                                 resp)
                self.assertEqual(
                    session.zrange("board").get("members"), ["dan"])
                resp = session.zremrangebyrank("board", 0, -1)
                self.assertEqual(resp.get("zremrangebyrank"), 1,
                                 resp)
                self.assertTrue(resp.get("deleted"))
                self.assertEqual(
                    session.zrange("board").get("members"), [])
            self.assertEqual(write(addr).get("status"), "ok")
            with Session(addr) as session:
                before = session.last_write_index
                resp = session.zremrangebyscore("board")
                self.assertEqual(resp.get("status"),
                                 "zremrangebyscore_failed", resp)
                self.assertGreater(session.last_write_index, before)
                before = session.last_write_index
                resp = session.zremrangebyrank("board")
                self.assertEqual(resp.get("status"),
                                 "zremrangebyrank_failed", resp)
                self.assertGreater(session.last_write_index, before)
        finally:
            cluster.stop_all()

    def test_zremrangebyscore_zremrangebyrank_pipelined(self):
        # A pipelined removal appends its own entry and returns
        # its own count, aligned with the ops around it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zadd", "key": "board",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0], ["dan", 0.5]]},
                    {"op": "zremrangebyscore", "key": "board",
                     "min": 1.0, "max": 2.0},
                    {"op": "zremrangebyrank", "key": "board",
                     "start": 0, "stop": 0},
                ])
            self.assertEqual(len(replies), 3)
            self.assertEqual(replies[0].get("zadd"), 4, replies[0])
            self.assertEqual(replies[1].get("zremrangebyscore"), 2,
                             replies[1])
            self.assertEqual(replies[2].get("zremrangebyrank"), 1,
                             replies[2])
            self.assertEqual(
                zrange(addr).get("members"), ["carol"])
            # A malformed pipelined removal never goes on the
            # wire: its position comes back an error and the ops
            # around it still run.
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zremrangebyscore", "key": "board",
                     "min": "high", "max": "+inf"},
                    {"op": "zremrangebyrank", "key": "board",
                     "start": 0.5, "stop": -1},
                    {"op": "zremrangebyrank", "key": "board",
                     "start": 0, "stop": 0},
                ])
            self.assertEqual(replies[0].get("status"), "error",
                             replies[0])
            self.assertEqual(replies[1].get("status"), "error",
                             replies[1])
            self.assertEqual(replies[2].get("zremrangebyrank"), 1,
                             replies[2])
        finally:
            cluster.stop_all()

    def test_zremrangebyscore_zremrangebyrank_survive_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value — and the removals read back after it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            self.assertEqual(
                zremrangebyscore(addr, min_score="1",
                                 max_score="2")
                .get("zremrangebyscore"), 2)
            self.assertEqual(
                zremrangebyrank(addr, start=0, stop=0)
                .get("zremrangebyrank"), 1)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrange(addr).get("members"), ["carol"])
            self.assertEqual(
                zrevrange(addr).get("members"), ["carol"])
            self.assertEqual(zcard(addr).get("zcard"), 1)
        finally:
            cluster.stop_all()

    def test_zremrangebylex_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            # A removal that leaves members fires a ``set`` watch
            # event with the new blob value.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zremrangebylex(addr, min_name="[bob",
                                  max_name="[carol")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zremrangebylex"), 2, resp)
            self.assertNotIn("deleted", resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["dan", "alice"]))
            self.assertEqual(zcard(addr).get("zcard"), 2)
            # An exclusive bound takes only the members strictly
            # inside it.
            resp = zremrangebylex(addr, min_name="(alice",
                                  max_name="(dan")
            self.assertEqual(resp.get("zremrangebylex"), 0, resp)
            # A removal that takes the last member fires a ``del``
            # watch event and deletes the key outright.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)
            resp = zremrangebylex(addr, min_name="-", max_name="+")
            self.assertEqual(resp.get("zremrangebylex"), 2, resp)
            self.assertTrue(resp.get("deleted"))
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "del")
            self.assertIsNone(events[0]["value"])
            self.assertEqual(zcard(addr).get("zcard"), 0)
            self.assertEqual(zrange(addr).get("members"), [])
        finally:
            cluster.stop_all()

    def test_zremrangebylex_on_plain_string_fails(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                client_request(addr, {"type": "client", "op": "set",
                                      "key": "board",
                                      "value": "plain"})
                .get("status"), "ok")
            resp = zremrangebylex(addr)
            self.assertEqual(resp.get("status"),
                             "zremrangebylex_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(
                client_request(addr, {"type": "client", "op": "get",
                                      "key": "board"}).get("value"),
                "plain")
        finally:
            cluster.stop_all()

    def test_zremrangebylex_reject_bad_bounds(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["alice", 1.0],
                                  ["bob", 2.0]]).get("zadd"), 2)
            resp = zremrangebylex(addr, min_name="alice")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zremrangebylex(addr, max_name="bob")
            self.assertEqual(resp.get("status"), "error", resp)
            # Nothing was removed by the rejected calls.
            self.assertEqual(zcard(addr).get("zcard"), 2)
        finally:
            cluster.stop_all()

    def test_zremrangebylex_retry_returns_first(self):
        # A retry with the same session id returns the first
        # attempt's count instead of deleting twice.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0]]).get("zadd"), 3)
            first = zremrangebylex(addr, min_name="[alice",
                                   max_name="[bob",
                                   client_id="s1", request_id="r1")
            self.assertEqual(first.get("zremrangebylex"), 2, first)
            retry = zremrangebylex(addr, min_name="[alice",
                                   max_name="[bob",
                                   client_id="s1", request_id="r1")
            self.assertEqual(retry.get("zremrangebylex"), 2, retry)
            self.assertEqual(zcard(addr).get("zcard"), 1)
        finally:
            cluster.stop_all()

    def test_session_zremrangebylex(self):
        # A Session write through the same session is visible to
        # the reads that follow it, through the same watermark a
        # get uses — and a failed removal advances the write
        # watermark too, since it still committed its entry.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0,
                                              "dan": 0.5})
                self.assertEqual(resp.get("zadd"), 4, resp)
                resp = session.zremrangebylex("board", "[bob",
                                              "[carol")
                self.assertEqual(resp.get("zremrangebylex"), 2,
                                 resp)
                self.assertEqual(
                    session.zrange("board").get("members"),
                    ["dan", "alice"])
                resp = session.zremrangebylex("board", "-", "+")
                self.assertEqual(resp.get("zremrangebylex"), 2,
                                 resp)
                self.assertTrue(resp.get("deleted"))
                self.assertEqual(
                    session.zrange("board").get("members"), [])
            self.assertEqual(write(addr).get("status"), "ok")
            with Session(addr) as session:
                before = session.last_write_index
                resp = session.zremrangebylex("board")
                self.assertEqual(resp.get("status"),
                                 "zremrangebylex_failed", resp)
                self.assertGreater(session.last_write_index, before)
        finally:
            cluster.stop_all()

    def test_zremrangebylex_pipelined(self):
        # A pipelined removal appends its own entry and returns
        # its own count, aligned with the ops around it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zadd", "key": "board",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0], ["dan", 0.5]]},
                    {"op": "zremrangebylex", "key": "board",
                     "min": "[bob", "max": "[carol"},
                    {"op": "zremrangebylex", "key": "board",
                     "min": "-", "max": "+"},
                ])
            self.assertEqual(len(replies), 3)
            self.assertEqual(replies[0].get("zadd"), 4, replies[0])
            self.assertEqual(replies[1].get("zremrangebylex"), 2,
                             replies[1])
            self.assertEqual(replies[2].get("zremrangebylex"), 2,
                             replies[2])
            self.assertTrue(replies[2].get("deleted"))
            self.assertEqual(
                zrange(addr).get("members"), [])
            # A malformed pipelined removal never goes on the
            # wire: its position comes back an error and the ops
            # around it still run.
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zremrangebylex", "key": "board",
                     "min": "alice", "max": "+"},
                    {"op": "zremrangebylex", "key": "board",
                     "min": 5, "max": "+"},
                    {"op": "zadd", "key": "board",
                     "pairs": [["alice", 1.0]]},
                ])
            self.assertEqual(replies[0].get("status"), "error",
                             replies[0])
            self.assertEqual(replies[1].get("status"), "error",
                             replies[1])
            self.assertEqual(replies[2].get("zadd"), 1, replies[2])
        finally:
            cluster.stop_all()

    def test_zremrangebylex_survive_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value — and the removal reads back after it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            self.assertEqual(
                zremrangebylex(addr, min_name="[bob",
                               max_name="[carol")
                .get("zremrangebylex"), 2)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrange(addr).get("members"), ["dan", "alice"])
            self.assertEqual(zcard(addr).get("zcard"), 2)
        finally:
            cluster.stop_all()


    def test_zrandmember_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0]]).get("zadd"), 3)
            # One draw is a member of the set.
            resp = zrandmember(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIn(resp.get("member"),
                          ["alice", "bob", "carol"])
            # A positive count draws distinct members, at most
            # the size of the set.
            resp = zrandmember(addr, count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            drawn = resp.get("members")
            self.assertEqual(len(drawn), 2)
            self.assertEqual(len(set(drawn)), 2)
            self.assertTrue(all(m in ("alice", "bob", "carol")
                                for m in drawn))
            self.assertEqual(sorted(zrandmember(addr, count=10)
                                    .get("members")),
                             ["alice", "bob", "carol"])
            self.assertEqual(zrandmember(addr, count=0)
                             .get("members"), [])
            # A negative count draws with replacement: 10 draws
            # from a 3-member set must repeat a member.
            drawn = zrandmember(addr, count=-10).get("members")
            self.assertEqual(len(drawn), 10)
            self.assertLess(len(set(drawn)), 10)
            # Withscores rides each drawn member with its score.
            pairs = zrandmember(addr, count=3,
                                withscores=True).get("members")
            self.assertEqual(sorted(pairs),
                             [["alice", 1.0], ["bob", 2.0],
                              ["carol", 3.0]])
            # A missing key draws nothing.
            self.assertIsNone(zrandmember(addr, key="nope")
                              .get("member"))
            self.assertEqual(zrandmember(addr, key="nope", count=3)
                             .get("members"), [])
            # Every follower holds the same set: the draw comes
            # from the replicated blob, not the leader alone.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["alice", "bob", "carol"]))
        finally:
            cluster.stop_all()

    def test_zrandmember_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            for resp in (zrandmember(addr),
                         zrandmember(addr, count=2)):
                self.assertEqual(resp.get("status"), "error", resp)
                self.assertIn("not a sorted set",
                              resp.get("error", ""), resp)
        finally:
            cluster.stop_all()

    def test_zrandmember_reject_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (zrandmember(addr, count=0.5),
                         zrandmember(addr, count="two"),
                         zrandmember(addr, withscores=True)):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zrandmember_read_your_writes(self):
        # A Session draw after its own write draws from the
        # members that write added, through the same watermark a
        # get uses.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0})
                self.assertEqual(resp.get("zadd"), 3, resp)
                self.assertIn(session.zrandmember("board")
                              .get("member"),
                              ["alice", "bob", "carol"])
                self.assertEqual(
                    sorted(session.zrandmember("board", count=10)
                           .get("members")),
                    ["alice", "bob", "carol"])
                self.assertEqual(
                    sorted(session.zrandmember("board", count=3,
                                               withscores=True)
                           .get("members")),
                    [["alice", 1.0], ["bob", 2.0], ["carol", 2.0]])
        finally:
            cluster.stop_all()

    def test_zrandmember_cli(self):
        # The ``zrandmember`` CLI subcommand prints one member
        # bare, or the drawn members as JSON with a count, and
        # [member, score] pairs with --withscores.
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0]]).get("zadd"), 3)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrandmember",
                 "board"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn(out.stdout.strip(),
                          ["alice", "bob", "carol"])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrandmember",
                 "board", "10"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(sorted(json.loads(out.stdout)),
                             ["alice", "bob", "carol"])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrandmember",
                 "board", "3", "--withscores"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(sorted(json.loads(out.stdout)),
                             [["alice", 1.0], ["bob", 2.0],
                              ["carol", 2.0]])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrandmember",
                 "nope"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()

    def test_zincrby_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0]]).get("zadd"), 3)
            # A zincrby fires a ``set`` watch event with the new
            # blob value.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zincrby(addr, member="alice", increment=2.5)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zincrby"), 3.5, resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["bob", "carol", "alice"]))
                self.assertEqual(node.sm.zscore("board", "alice"), 3.5)
            # A missing member starts at 0.
            resp = zincrby(addr, member="dan", increment=-1.0)
            self.assertEqual(resp.get("zincrby"), -1.0, resp)
            self.assertEqual(zscore(addr, member="dan")
                             .get("score"), -1.0)
            self.assertEqual(zcard(addr).get("zcard"), 4)
        finally:
            cluster.stop_all()

    def test_zpopmin_zpopmax_succeed_and_replicate(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            # A pop that leaves members fires a ``set`` watch
            # event with the new blob value.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zpopmin(addr, count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zpopmin"),
                             [["dan", 0.5], ["alice", 1.0]], resp)
            self.assertNotIn("deleted", resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board", ["bob", "carol"]))
            # A pop that takes the last members fires a ``del``
            # watch event and deletes the key outright.
            t, slot = watch_in_thread(addr, "board", timeout=5.0)
            time.sleep(0.3)
            resp = zpopmax(addr, count=5)
            self.assertEqual(resp.get("zpopmax"),
                             [["carol", 2.0], ["bob", 2.0]], resp)
            self.assertTrue(resp.get("deleted"))
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "del")
            self.assertIsNone(events[0]["value"])
            self.assertEqual(zcard(addr).get("zcard"), 0)
            self.assertEqual(zrange(addr).get("members"), [])
            # A pop on a missing key is a no-op answering [].
            self.assertEqual(zpopmin(addr).get("zpopmin"), [])
            self.assertEqual(zpopmax(addr).get("zpopmax"), [])
        finally:
            cluster.stop_all()

    def test_zincrby_zpopmin_zpopmax_on_plain_string_fails(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            resp = zincrby(addr, member="alice", increment=1.0)
            self.assertEqual(resp.get("status"), "zincrby_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            resp = zpopmin(addr)
            self.assertEqual(resp.get("status"), "zpopmin_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            resp = zpopmax(addr)
            self.assertEqual(resp.get("status"), "zpopmax_failed", resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            # An overflow zincrby fails without writing anything.
            self.assertEqual(
                zadd(addr, key="big",
                     pairs=[["alice", 1e308]]).get("zadd"), 1)
            resp = zincrby(addr, key="big", member="alice",
                           increment=1e308)
            self.assertEqual(resp.get("status"), "zincrby_failed", resp)
            self.assertEqual(resp.get("reason"), "overflow", resp)
            self.assertEqual(zscore(addr, key="big")
                             .get("score"), 1e308)
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "board",
                                 "plain"))
        finally:
            cluster.stop_all()

    def test_zincrby_zpopmin_zpopmax_reject_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = zincrby(addr, member="alice", increment="x")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zincrby(addr, member="alice", increment=float("inf"))
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zincrby(addr, member=42, increment=1.0)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zpopmin(addr, count=0)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zpopmin(addr, count=1.5)
            self.assertEqual(resp.get("status"), "error", resp)
            resp = zpopmax(addr, count="2")
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_zincrby_zpopmin_zpopmax_retry_returns_first(self):
        # A retry with the same session id + request id returns
        # the first attempt's score and pairs instead of adding
        # or popping twice.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(zadd(addr).get("zadd"), 2)
            first = zincrby(addr, member="alice", increment=2.0,
                            client_id="s1", request_id="r1")
            self.assertEqual(first.get("zincrby"), 3.5, first)
            retry = zincrby(addr, member="alice", increment=2.0,
                            client_id="s1", request_id="r1")
            self.assertEqual(retry.get("zincrby"), 3.5, retry)
            self.assertEqual(zscore(addr).get("score"), 3.5)
            first = zpopmin(addr, count=1, client_id="s2",
                            request_id="r1")
            self.assertEqual(first.get("zpopmin"),
                             [["bob", 2.0]], first)
            retry = zpopmin(addr, count=1, client_id="s2",
                            request_id="r1")
            self.assertEqual(retry.get("zpopmin"),
                             [["bob", 2.0]], retry)
            self.assertEqual(zcard(addr).get("zcard"), 1)
            first = zpopmax(addr, count=1, client_id="s3",
                            request_id="r1")
            self.assertEqual(first.get("zpopmax"),
                             [["alice", 3.5]], first)
            self.assertTrue(first.get("deleted"))
            retry = zpopmax(addr, count=1, client_id="s3",
                            request_id="r1")
            self.assertEqual(retry.get("zpopmax"),
                             [["alice", 3.5]], retry)
            self.assertEqual(zcard(addr).get("zcard"), 0)
        finally:
            cluster.stop_all()

    def test_session_zincrby_zpopmin_zpopmax(self):
        # A Session write through the same session is visible to
        # the reads that follow it, through the same watermark a
        # get uses — and a failed zincrby / pop advances the write
        # watermark too, since it still committed its entry.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0,
                                              "dan": 0.5})
                self.assertEqual(resp.get("zadd"), 4, resp)
                resp = session.zincrby("board", "alice", 2.0)
                self.assertEqual(resp.get("zincrby"), 3.0, resp)
                self.assertEqual(
                    session.zscore("board", "alice").get("score"),
                    3.0)
                self.assertEqual(
                    session.zrange("board").get("members"),
                    ["dan", "bob", "carol", "alice"])
                resp = session.zpopmin("board")
                self.assertEqual(resp.get("zpopmin"),
                                 [["dan", 0.5]], resp)
                resp = session.zpopmax("board", 2)
                self.assertEqual(resp.get("zpopmax"),
                                 [["alice", 3.0], ["carol", 2.0]],
                                 resp)
                self.assertEqual(
                    session.zrange("board").get("members"), ["bob"])
            self.assertEqual(write(addr).get("status"), "ok")
            with Session(addr) as session:
                before = session.last_write_index
                resp = session.zincrby("board", "alice")
                self.assertEqual(resp.get("status"), "zincrby_failed",
                                 resp)
                self.assertGreater(session.last_write_index, before)
                before = session.last_write_index
                resp = session.zpopmin("board")
                self.assertEqual(resp.get("status"), "zpopmin_failed",
                                 resp)
                self.assertGreater(session.last_write_index, before)
                before = session.last_write_index
                resp = session.zpopmax("board")
                self.assertEqual(resp.get("status"), "zpopmax_failed",
                                 resp)
                self.assertGreater(session.last_write_index, before)
        finally:
            cluster.stop_all()

    def test_zincrby_zpopmin_zpopmax_pipelined(self):
        # A pipelined zincrby / pop appends its own entry and
        # returns its own result, aligned with the ops around it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zadd", "key": "board",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0], ["dan", 0.5]]},
                    {"op": "zincrby", "key": "board",
                     "member": "alice", "increment": 2.0},
                    {"op": "zpopmin", "key": "board", "count": 1},
                    {"op": "zpopmax", "key": "board", "count": 1},
                ])
            self.assertEqual(len(replies), 4)
            self.assertEqual(replies[0].get("zadd"), 4, replies[0])
            self.assertEqual(replies[1].get("zincrby"), 3.0,
                             replies[1])
            self.assertEqual(replies[2].get("zpopmin"),
                             [["dan", 0.5]], replies[2])
            self.assertEqual(replies[3].get("zpopmax"),
                             [["carol", 3.0]], replies[3])
            self.assertEqual(
                zrange(addr).get("members"), ["bob", "alice"])
            # A malformed pipelined zincrby / pop never goes on
            # the wire: its position comes back an error and the
            # ops around it still run.
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zincrby", "key": "board",
                     "member": "bob", "increment": "x"},
                    {"op": "zpopmin", "key": "board", "count": 0},
                    {"op": "zpopmax", "key": "board", "count": 1},
                ])
            self.assertEqual(replies[0].get("status"), "error",
                             replies[0])
            self.assertEqual(replies[1].get("status"), "error",
                             replies[1])
            self.assertEqual(replies[2].get("zpopmax"),
                             [["alice", 3.0]], replies[2])
        finally:
            cluster.stop_all()

    def test_zincrby_zpopmin_zpopmax_survive_restart(self):
        # The blob is a plain string in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value — and the zincrby and pops read back after
        # it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 3.0],
                                  ["dan", 0.5]]).get("zadd"), 4)
            self.assertEqual(
                zincrby(addr, member="alice", increment=1.0)
                .get("zincrby"), 2.0)
            self.assertEqual(
                zpopmin(addr, count=1).get("zpopmin"),
                [["dan", 0.5]])
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrange(addr).get("members"), ["alice", "bob", "carol"])
            self.assertEqual(
                zscore(addr, member="alice").get("score"), 2.0)
            self.assertEqual(zcard(addr).get("zcard"), 3)
        finally:
            cluster.stop_all()

    def test_zscan_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0],
                                  ["dave", 3.0]]).get("zadd"), 4)
            # Pages come back in score order, the cursor
            # resuming exactly where the last page left off.
            resp = zscan(addr, cursor=0, count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("pairs"),
                             [["alice", 1.0], ["bob", 2.0]])
            self.assertEqual(resp.get("cursor"), 2)
            resp = zscan(addr, cursor=resp["cursor"], count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("pairs"),
                             [["carol", 2.0], ["dave", 3.0]])
            self.assertEqual(resp.get("cursor"), 0)
            # A selective MATCH can answer an empty page with a
            # cursor still to go.
            resp = zscan(addr, cursor=0, match="c*", count=1)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("pairs"), [])
            self.assertEqual(resp.get("cursor"), 1)
            resp = zscan(addr, cursor=2, match="c*", count=1)
            self.assertEqual(resp.get("pairs"), [["carol", 2.0]])
            self.assertEqual(resp.get("cursor"), 3)
            # A missing key answers cursor 0 with an empty page.
            resp = zscan(addr, key="nope")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("cursor"), 0)
            self.assertEqual(resp.get("pairs"), [])
            # The full walk in one call, in score order.
            resp = client_zscan_all(addr, "board", count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("pairs"),
                             [["alice", 1.0], ["bob", 2.0],
                              ["carol", 2.0], ["dave", 3.0]])
            self.assertEqual(resp.get("cursor"), 0)
            self.assertEqual(resp.get("pages"), 2)
            # Every follower holds the same set: the page comes
            # from the replicated blob, not the leader alone.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "board",
                    ["alice", "bob", "carol", "dave"]))
        finally:
            cluster.stop_all()

    def test_zscan_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr).get("status"), "ok")
            resp = zscan(addr)
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertIn("not a sorted set",
                          resp.get("error", ""), resp)
        finally:
            cluster.stop_all()

    def test_zscan_rejects_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (zscan(addr, cursor=-1),
                         zscan(addr, cursor="0"),
                         zscan(addr, count=0),
                         zscan(addr, count=1001),
                         zscan(addr, match=123)):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zscan_read_your_writes(self):
        # A Session scan after its own write scans the members
        # that write added, through the same watermark a get
        # uses — and the full walk reads them in score order.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("board", {"alice": 1.0,
                                              "bob": 2.0,
                                              "carol": 2.0,
                                              "dave": 3.0})
                self.assertEqual(resp.get("zadd"), 4, resp)
                resp = session.zscan("board", cursor=0, count=2)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("pairs"),
                                 [["alice", 1.0], ["bob", 2.0]])
                self.assertEqual(resp.get("cursor"), 2)
                resp = session.zscan_all("board", count=3)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("pairs"),
                                 [["alice", 1.0], ["bob", 2.0],
                                  ["carol", 2.0], ["dave", 3.0]])
                self.assertEqual(resp.get("pages"), 2)
        finally:
            cluster.stop_all()

    def test_zscan_cli(self):
        # The ``zscan`` CLI subcommand prints the cursor and the
        # pairs as JSON.
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, pairs=[["bob", 2.0], ["alice", 1.0],
                                  ["carol", 2.0]]).get("zadd"), 3)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zscan",
                 "board", "0", "--count", "2"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             {"cursor": 2,
                              "pairs": [["alice", 1.0],
                                        ["bob", 2.0]]})
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zscan",
                 "board", "2"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             {"cursor": 0,
                              "pairs": [["carol", 2.0]]})
        finally:
            cluster.stop_all()

    def test_zunionstore_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["carol", 3.0]])
                .get("zadd"), 2)
            # A zunionstore that stores members fires a ``set``
            # watch event with the new blob value.
            t, slot = watch_in_thread(addr, "union", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zunionstore(addr, keys=["a", "b"],
                               weights=[2.0, 0.5],
                               aggregate="MIN")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zunionstore"), 3, resp)
            self.assertNotIn("deleted", resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            self.assertEqual(
                zrange(addr, key="union", withscores=True)
                .get("members"),
                [["carol", 1.5], ["alice", 2.0], ["bob", 4.0]])
            # Every follower holds the same stored set: the range
            # comes from the replicated blob, not the leader alone.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "union", ["carol", "alice", "bob"]))
        finally:
            cluster.stop_all()

    def test_zinterstore_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["carol", 3.0]])
                .get("zadd"), 2)
            resp = zinterstore(addr, keys=["a", "b"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zinterstore"), 1, resp)
            self.assertEqual(
                zrange(addr, key="inter", withscores=True)
                .get("members"), [["bob", 12.0]])
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "inter", ["bob"]))
        finally:
            cluster.stop_all()

    def test_zunionstore_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a", pairs=[["alice", 1.0]])
                .get("zadd"), 1)
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            resp = zunionstore(addr, keys=["a", "s"])
            self.assertEqual(resp.get("status"), "zunionstore_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            # The destination was never written, anywhere.
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "s",
                                 "plain"))
                self.assertEqual(
                    cluster.nodes[node_id].sm.zcard("union"), 0)
            resp = zinterstore(addr, keys=["s", "a"])
            self.assertEqual(resp.get("status"), "zinterstore_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
        finally:
            cluster.stop_all()

    def test_zunionstore_rejects_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (zunionstore(addr, keys=[]),
                         zunionstore(addr, keys=["a"] * 1001),
                         zunionstore(addr, keys=["a", "b"],
                                     weights=[1.0]),
                         zunionstore(addr, keys=["a"],
                                     weights=["x"]),
                         zunionstore(addr, keys=["a"],
                                     aggregate="SUMX"),
                         zinterstore(addr, keys=[]),
                         zinterstore(addr, keys=["a"],
                                     aggregate=5)):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_zunionstore_dedup(self):
        # A retry with the same session id returns the first
        # attempt's count instead of combining twice — the stored
        # scores prove it: a second combine would double them.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            self.assertEqual(
                zadd(addr, key="b", pairs=[["bob", 10.0]])
                .get("zadd"), 1)
            resp = zunionstore(addr, keys=["a", "b"],
                               client_id="c1", request_id="r1")
            self.assertEqual(resp.get("zunionstore"), 2, resp)
            resp = zunionstore(addr, keys=["a", "b"],
                               client_id="c1", request_id="r1")
            self.assertEqual(resp.get("zunionstore"), 2, resp)
            self.assertEqual(
                zrange(addr, key="union", withscores=True)
                .get("members"),
                [["alice", 1.0], ["bob", 12.0]])
        finally:
            cluster.stop_all()

    def test_zunionstore_empty_result_deletes_dest(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="union", pairs=[["old", 1.0]])
                .get("zadd"), 1)
            # An empty result fires a ``del`` watch event and
            # deletes the destination outright.
            t, slot = watch_in_thread(addr, "union", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zunionstore(addr, keys=["nope"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zunionstore"), 0, resp)
            self.assertTrue(resp.get("deleted"))
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "del")
            self.assertIsNone(events[0]["value"])
            self.assertEqual(zcard(addr, key="union").get("zcard"), 0)
            self.assertEqual(
                zrange(addr, key="union").get("members"), [])
        finally:
            cluster.stop_all()

    def test_session_zunionstore_read_your_writes(self):
        # A Session union after its own writes unions the members
        # those writes added, through the same watermark a get
        # uses — and a later read through the same session sees
        # the stored set.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("a", {"alice": 1.0,
                                          "bob": 2.0})
                self.assertEqual(resp.get("zadd"), 2, resp)
                resp = session.zadd("b", {"bob": 10.0,
                                          "carol": 3.0})
                self.assertEqual(resp.get("zadd"), 2, resp)
                resp = session.zunionstore("union", ["a", "b"])
                self.assertEqual(resp.get("zunionstore"), 3, resp)
                resp = session.zrange("union", withscores=True)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("members"),
                                 [["alice", 1.0], ["carol", 3.0],
                                  ["bob", 12.0]])
                resp = session.zinterstore("inter", ["a", "b"],
                                           weights=[2.0, 0.5],
                                           aggregate="MAX")
                self.assertEqual(resp.get("zinterstore"), 1, resp)
                resp = session.zrange("inter", withscores=True)
                self.assertEqual(resp.get("members"),
                                 [["bob", 5.0]])
        finally:
            cluster.stop_all()

    def test_zunionstore_pipelined(self):
        # A pipelined zunionstore / zinterstore appends its own
        # entry and returns its own count, aligned with the ops
        # around it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0]]},
                    {"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0], ["carol", 3.0]]},
                    {"op": "zunionstore", "key": "union",
                     "keys": ["a", "b"]},
                    {"op": "zinterstore", "key": "inter",
                     "keys": ["a", "b"],
                     "weights": [2.0, 1.0], "aggregate": "MIN"},
                ])
            self.assertEqual(len(replies), 4)
            self.assertEqual(replies[0].get("zadd"), 2, replies[0])
            self.assertEqual(replies[1].get("zadd"), 2, replies[1])
            self.assertEqual(replies[2].get("zunionstore"), 3,
                             replies[2])
            self.assertEqual(replies[3].get("zinterstore"), 1,
                             replies[3])
            self.assertEqual(
                zrange(addr, key="union", withscores=True)
                .get("members"),
                [["alice", 1.0], ["carol", 3.0], ["bob", 12.0]])
            self.assertEqual(
                zrange(addr, key="inter", withscores=True)
                .get("members"), [["bob", 4.0]])
            # A malformed pipelined zunionstore never goes on the
            # wire: its position comes back an error and the ops
            # around it still run.
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zunionstore", "key": "union2",
                     "keys": ["a", "b"], "weights": [1.0]},
                    {"op": "zunionstore", "key": "union2",
                     "keys": ["a", "b"]},
                ])
            self.assertEqual(replies[0].get("status"), "error",
                             replies[0])
            self.assertEqual(replies[1].get("zunionstore"), 3,
                             replies[1])
        finally:
            cluster.stop_all()

    def test_zunionstore_survives_restart(self):
        # The stored set is a plain blob in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            self.assertEqual(
                zadd(addr, key="b", pairs=[["bob", 10.0]])
                .get("zadd"), 1)
            self.assertEqual(
                zunionstore(addr, keys=["a", "b"])
                .get("zunionstore"), 2)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrange(addr, key="union", withscores=True)
                .get("members"),
                [["alice", 1.0], ["bob", 12.0]])
        finally:
            cluster.stop_all()

    def test_zunionstore_cli(self):
        # The ``zunionstore`` / ``zinterstore`` CLI subcommands
        # print the number of members in the stored set.
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["carol", 3.0]])
                .get("zadd"), 2)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zunionstore",
                 "union", "a", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "3")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zinterstore",
                 "inter", "a", "b", "--weights", "2", "0.5",
                 "--aggregate", "MIN"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "1")
            self.assertEqual(
                zrange(addr, key="inter", withscores=True)
                .get("members"), [["bob", 4.0]])
        finally:
            cluster.stop_all()

    def test_zrangestore_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0], ["dan", 4.0]])
                .get("zadd"), 4)
            # A zrangestore that stores members fires a ``set``
            # watch event with the new blob value.
            t, slot = watch_in_thread(addr, "stored", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zrangestore(addr, src="a", by="score",
                               min_value="(1", max_value=3)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zrangestore"), 2, resp)
            self.assertNotIn("deleted", resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            self.assertEqual(
                zrange(addr, key="stored", withscores=True)
                .get("members"), [["bob", 2.0], ["carol", 3.0]])
            # Every follower holds the same stored set: the range
            # comes from the replicated blob, not the leader alone.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "stored", ["bob", "carol"]))
        finally:
            cluster.stop_all()

    def test_zdiffstore_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]])
                .get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["dan", 4.0]])
                .get("zadd"), 2)
            resp = zdiffstore(addr, keys=["a", "b"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zdiffstore"), 2, resp)
            self.assertEqual(
                zrange(addr, key="diff", withscores=True)
                .get("members"), [["alice", 1.0], ["carol", 3.0]])
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "diff", ["alice", "carol"]))
        finally:
            cluster.stop_all()

    def test_zdiff_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]])
                .get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["dan", 4.0]])
                .get("zadd"), 2)
            resp = zdiff(addr, keys=["a", "b"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             ["alice", "carol"], resp)
            resp = zdiff(addr, keys=["a", "b"], withscores=True)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             [["alice", 1.0], ["carol", 3.0]], resp)
            # A missing source keeps the first set whole.
            resp = zdiff(addr, keys=["a", "nope"])
            self.assertEqual(resp.get("members"),
                             ["alice", "bob", "carol"], resp)
            # An empty difference is an empty list, not an error.
            resp = zdiff(addr, keys=["a", "a"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"), [], resp)
            # The underlying sets replicated: every node's own
            # state machine answers the same difference — after
            # waiting for the zadds to reach it, since the
            # direct state-machine read has no ReadIndex wait.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "b", ["dan", "bob"]))
                self.assertEqual(node.sm.zdiff(["a", "b"]),
                                 ["alice", "carol"])
        finally:
            cluster.stop_all()

    def test_zdiff_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a", pairs=[["alice", 1.0]])
                .get("zadd"), 1)
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            resp = zdiff(addr, keys=["s", "a"])
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertIn("not a sorted set",
                          resp.get("error", ""), resp)
            resp = zdiff(addr, keys=["a", "s"])
            self.assertEqual(resp.get("status"), "error", resp)
            # A read wrote nothing anywhere.
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "s",
                                 "plain"))
                self.assertEqual(
                    cluster.nodes[node_id].sm.zcard("diff"), 0)
        finally:
            cluster.stop_all()

    def test_zdiff_rejects_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (zdiff(addr, keys=[]),
                         zdiff(addr, keys=["a"] * 1001),
                         zdiff(addr, keys=[1])):
                self.assertEqual(resp.get("status"), "error", resp)
            resp = client_request(
                addr, {"type": "client", "op": "zdiff",
                       "keys": ["a"], "withscores": "yes"})
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zadd_then_zdiff_sees_it(self):
        # A Session read after its own write sees the members
        # that write added — read-your-writes through the same
        # watermark a get uses.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("a", {"alice": 1.0,
                                          "bob": 2.0,
                                          "carol": 3.0})
                self.assertEqual(resp.get("zadd"), 3, resp)
                resp = session.zadd("b", {"bob": 10.0})
                self.assertEqual(resp.get("zadd"), 1, resp)
                self.assertEqual(
                    session.zdiff(["a", "b"]).get("members"),
                    ["alice", "carol"])
                self.assertEqual(
                    session.zdiff(["a", "b"], True).get("members"),
                    [["alice", 1.0], ["carol", 3.0]])
        finally:
            cluster.stop_all()

    def test_zdiff_cli(self):
        # The ``zdiff`` CLI subcommand prints the members as
        # JSON, or the [member, score] pairs with --withscores.
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]])
                .get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b", pairs=[["bob", 10.0]])
                .get("zadd"), 1)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zdiff",
                 "a", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             ["alice", "carol"])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zdiff",
                 "a", "b", "--withscores"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(json.loads(out.stdout),
                             [["alice", 1.0], ["carol", 3.0]])
        finally:
            cluster.stop_all()

    def test_zrange_unified_reads_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 2.0], ["dan", 3.0]])
                .get("zadd"), 4)
            resp = zrange(addr, key="b", start=0, stop=1, rev=True)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             ["dan", "carol"], resp)
            resp = zrange(addr, key="b", start="(1", stop="2",
                          by="BYSCORE", withscores=True)
            self.assertEqual(resp.get("members"),
                             [["bob", 2.0], ["carol", 2.0]], resp)
            resp = zrange(addr, key="b", start="+inf", stop="(1",
                          by="SCORE", rev=True, offset=1, count=1)
            self.assertEqual(resp.get("members"), ["carol"], resp)
            resp = zrange(addr, key="b", start="[bob", stop="+",
                          by="BYLEX")
            self.assertEqual(resp.get("members"),
                             ["bob", "carol", "dan"], resp)
            resp = zrange(addr, key="b", start="+", stop="(bob",
                          by="LEX", rev=True, offset=0, count=2)
            self.assertEqual(resp.get("members"),
                             ["dan", "carol"], resp)
            # Bounds left out mean the whole range, even REV.
            resp = client_request(
                addr, {"type": "client", "op": "zrange",
                       "key": "b", "by": "SCORE", "rev": True})
            self.assertEqual(resp.get("members"),
                             ["dan", "carol", "bob", "alice"],
                             resp)
            # A missing key is an empty list in every mode.
            resp = zrange(addr, key="nope", start="-", stop="+",
                          by="LEX")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"), [], resp)
            # Every node's own state machine answers the same
            # unified range once the zadd has replicated.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "b",
                    ["alice", "bob", "carol", "dan"]))
                self.assertEqual(
                    node.sm.zrange("b", "+inf", "-inf",
                                   by="SCORE", rev=True,
                                   offset=0, count=2),
                    ["dan", "carol"])
        finally:
            cluster.stop_all()

    def test_zrange_unified_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            for resp in (
                    zrange(addr, key="s", start="-inf", stop="+inf",
                           by="SCORE"),
                    zrange(addr, key="s", start="-", stop="+",
                           by="LEX"),
                    zrange(addr, key="s", start=0, stop=-1,
                           rev=True)):
                self.assertEqual(resp.get("status"), "error", resp)
                self.assertIn("not a sorted set",
                              resp.get("error", ""), resp)
        finally:
            cluster.stop_all()

    def test_zrange_unified_rejects_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (
                    zrange(addr, key="b", by="nope"),
                    zrange(addr, key="b", rev="yes"),
                    # LIMIT by rank, WITHSCORES by lex.
                    zrange(addr, key="b", offset=0, count=1),
                    zrange(addr, key="b", start="-", stop="+",
                           by="LEX", withscores=True),
                    zrange(addr, key="b", start="x", stop="2",
                           by="SCORE"),
                    zrange(addr, key="b", start="alice", stop="+",
                           by="LEX"),
                    zrange(addr, key="b", start="-inf", stop="+inf",
                           by="SCORE", offset=True),
                    zrange(addr, key="b", start=1, stop="+",
                           by="LEX")):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zadd_then_zrange_unified_sees_it(self):
        # Session read-your-writes through the unified form,
        # and the module-level function with it.
        from raftkv.client import zrange as client_zrange
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd(
                    "b", {"alice": 1.0, "bob": 2.0,
                          "carol": 2.0, "dan": 3.0})
                self.assertEqual(resp.get("zadd"), 4, resp)
                self.assertEqual(
                    session.zrange("b", by="SCORE", rev=True,
                                   offset=0, count=2)
                    .get("members"),
                    ["dan", "carol"])
                self.assertEqual(
                    session.zrange("b", "[bob", "+", by="LEX")
                    .get("members"),
                    ["bob", "carol", "dan"])
                self.assertEqual(
                    session.zrange("b", 0, -1, withscores=True)
                    .get("members"),
                    [["alice", 1.0], ["bob", 2.0],
                     ["carol", 2.0], ["dan", 3.0]])
            resp = client_zrange(addr, "b", "+inf", "(1",
                                 by="BYSCORE", rev=True)
            self.assertEqual(resp.get("members"),
                             ["dan", "carol", "bob"], resp)
        finally:
            cluster.stop_all()

    def test_zrange_unified_stale_lease_read(self):
        # A stale unified zrange is served from a follower
        # lease, like a stale get — sent directly so a redirect
        # cannot hide who served it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["dan", 3.0]]).get("zadd"), 3)
            self.assertTrue(wait_for_members(
                follower, "b", ["alice", "bob", "dan"]))
            faddr = cluster.addrs[follower.id]
            resp = send_rpc(
                faddr[0], faddr[1],
                {"type": "client", "op": "zrange", "key": "b",
                 "start": "+inf", "stop": "-inf", "by": "SCORE",
                 "rev": True, "offset": 0, "count": 2,
                 "stale_ok": True}, timeout=5.0)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             ["dan", "bob"], resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_zrange_unified_cli(self):
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 2.0], ["dan", 3.0]])
                .get("zadd"), 4)
            host, port = addr

            def cli(*args):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", "zrange", *args],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                return json.loads(out.stdout)

            self.assertEqual(cli("b"), ["alice", "bob", "carol",
                                        "dan"])
            self.assertEqual(cli("b", "0", "1", "--rev"),
                             ["dan", "carol"])
            self.assertEqual(
                cli("b", "(1", "2", "--byscore", "--withscores"),
                [["bob", 2.0], ["carol", 2.0]])
            self.assertEqual(
                cli("b", "+inf", "-inf", "--byscore", "--rev",
                    "--limit", "1", "2"),
                ["carol", "bob"])
            self.assertEqual(cli("b", "[bob", "+", "--bylex"),
                             ["bob", "carol", "dan"])
            self.assertEqual(
                cli("b", "+", "(bob", "--bylex", "--rev",
                    "--limit", "0", "2"),
                ["dan", "carol"])
        finally:
            cluster.stop_all()

    def test_zrangestore_on_plain_string_is_client_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a", pairs=[["alice", 1.0]])
                .get("zadd"), 1)
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            resp = zrangestore(addr, src="s")
            self.assertEqual(resp.get("status"), "zrangestore_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            # The destination was never written, anywhere.
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "s",
                                 "plain"))
                self.assertEqual(
                    cluster.nodes[node_id].sm.zcard("stored"), 0)
            resp = zdiffstore(addr, keys=["s", "a"])
            self.assertEqual(resp.get("status"), "zdiffstore_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype", resp)
        finally:
            cluster.stop_all()

    def test_zrangestore_rejects_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for resp in (zrangestore(addr, src=5),
                         zrangestore(addr, by="RANKX"),
                         zrangestore(addr, by="rank",
                                     min_value=1.5),
                         zrangestore(addr, by="score",
                                     min_value="nope"),
                         zrangestore(addr, by="lex",
                                     min_value="x"),
                         zrangestore(addr, rev="yes"),
                         zrangestore(addr, offset="x"),
                         zrangestore(addr, count="x"),
                         zdiffstore(addr, keys=[]),
                         zdiffstore(addr, keys=["a"] * 1001)):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_zrangestore_dedup(self):
        # A retry with the same session id returns the first
        # attempt's count instead of storing twice — the stored
        # scores prove it: a second store of the same range
        # would not change them, so the dedup is proven by the
        # reply carrying the first attempt's index.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            resp = zrangestore(addr, src="a",
                               client_id="c1", request_id="r1")
            self.assertEqual(resp.get("zrangestore"), 2, resp)
            first_index = resp.get("index")
            resp = zrangestore(addr, src="a",
                               client_id="c1", request_id="r1")
            self.assertEqual(resp.get("zrangestore"), 2, resp)
            self.assertEqual(resp.get("index"), first_index, resp)
            self.assertEqual(
                zrange(addr, key="stored", withscores=True)
                .get("members"),
                [["alice", 1.0], ["bob", 2.0]])
            # The same shape holds for a zdiffstore retry.
            self.assertEqual(
                zadd(addr, key="b", pairs=[["bob", 10.0]])
                .get("zadd"), 1)
            resp = zdiffstore(addr, keys=["a", "b"],
                              client_id="c2", request_id="r1")
            self.assertEqual(resp.get("zdiffstore"), 1, resp)
            first_index = resp.get("index")
            resp = zdiffstore(addr, keys=["a", "b"],
                              client_id="c2", request_id="r1")
            self.assertEqual(resp.get("zdiffstore"), 1, resp)
            self.assertEqual(resp.get("index"), first_index, resp)
            self.assertEqual(
                zrange(addr, key="diff", withscores=True)
                .get("members"), [["alice", 1.0]])
        finally:
            cluster.stop_all()

    def test_zrangestore_empty_result_deletes_dest(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="stored", pairs=[["old", 1.0]])
                .get("zadd"), 1)
            # An empty result fires a ``del`` watch event and
            # deletes the destination outright.
            t, slot = watch_in_thread(addr, "stored", timeout=5.0)
            time.sleep(0.3)  # let the watch register before the write
            resp = zrangestore(addr, src="nope")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zrangestore"), 0, resp)
            self.assertTrue(resp.get("deleted"))
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(), "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "del")
            self.assertIsNone(events[0]["value"])
            self.assertEqual(zcard(addr, key="stored").get("zcard"), 0)
            self.assertEqual(
                zrange(addr, key="stored").get("members"), [])
        finally:
            cluster.stop_all()

    def test_session_zrangestore_read_your_writes(self):
        # A Session zrangestore after its own writes stores the
        # range of the members those writes added, through the
        # same watermark a get uses — and a later read through
        # the same session sees the stored set.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd("a", {"alice": 1.0,
                                          "bob": 2.0,
                                          "carol": 3.0})
                self.assertEqual(resp.get("zadd"), 3, resp)
                resp = session.zadd("b", {"bob": 10.0})
                self.assertEqual(resp.get("zadd"), 1, resp)
                resp = session.zrangestore("stored", "a",
                                           min_value=1, max_value=2)
                self.assertEqual(resp.get("zrangestore"), 2, resp)
                resp = session.zrange("stored", withscores=True)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("members"),
                                 [["bob", 2.0], ["carol", 3.0]])
                resp = session.zdiffstore("diff", ["a", "b"])
                self.assertEqual(resp.get("zdiffstore"), 2, resp)
                resp = session.zrange("diff", withscores=True)
                self.assertEqual(resp.get("members"),
                                 [["alice", 1.0], ["carol", 3.0]])
        finally:
            cluster.stop_all()

    def test_zrangestore_pipelined(self):
        # A pipelined zrangestore / zdiffstore appends its own
        # entry and returns its own count, aligned with the ops
        # around it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zadd", "key": "a",
                     "pairs": [["alice", 1.0], ["bob", 2.0],
                               ["carol", 3.0]]},
                    {"op": "zadd", "key": "b",
                     "pairs": [["bob", 10.0]]},
                    {"op": "zrangestore", "key": "stored",
                     "src": "a", "by": "score",
                     "min": 1, "max": 2},
                    {"op": "zdiffstore", "key": "diff",
                     "keys": ["a", "b"]},
                ])
            self.assertEqual(len(replies), 4)
            self.assertEqual(replies[0].get("zadd"), 3, replies[0])
            self.assertEqual(replies[1].get("zadd"), 1, replies[1])
            self.assertEqual(replies[2].get("zrangestore"), 2,
                             replies[2])
            self.assertEqual(replies[3].get("zdiffstore"), 2,
                             replies[3])
            self.assertEqual(
                zrange(addr, key="stored", withscores=True)
                .get("members"),
                [["alice", 1.0], ["bob", 2.0]])
            self.assertEqual(
                zrange(addr, key="diff", withscores=True)
                .get("members"),
                [["alice", 1.0], ["carol", 3.0]])
            # A malformed pipelined zrangestore never goes on the
            # wire: its position comes back an error and the ops
            # around it still run.
            with Session(addr) as session:
                replies = session.pipeline([
                    {"op": "zrangestore", "key": "stored2",
                     "src": "a", "by": "score", "min": "nope"},
                    {"op": "zrangestore", "key": "stored2",
                     "src": "a"},
                ])
            self.assertEqual(replies[0].get("status"), "error",
                             replies[0])
            self.assertEqual(replies[1].get("zrangestore"), 3,
                             replies[1])
        finally:
            cluster.stop_all()

    def test_zrangestore_survives_restart(self):
        # The stored set is a plain blob in _data, so a restart
        # reloads it from the snapshot / log exactly like any
        # other value.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            self.assertEqual(
                zadd(addr, key="b", pairs=[["bob", 10.0]])
                .get("zadd"), 1)
            self.assertEqual(
                zrangestore(addr, src="a")
                .get("zrangestore"), 2)
            self.assertEqual(
                zdiffstore(addr, keys=["a", "b"])
                .get("zdiffstore"), 1)
            node_id = leader.id
            cluster.stop_node(node_id)
            cluster.restart_node(node_id)
            cluster.wait_for_stable_leader()
            self.assertEqual(
                zrange(addr, key="stored", withscores=True)
                .get("members"),
                [["alice", 1.0], ["bob", 2.0]])
            self.assertEqual(
                zrange(addr, key="diff", withscores=True)
                .get("members"), [["alice", 1.0]])
        finally:
            cluster.stop_all()

    def test_zrangestore_cli(self):
        # The ``zrangestore`` / ``zdiffstore`` CLI subcommands
        # print the number of members in the stored set.
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0], ["dan", 4.0]])
                .get("zadd"), 4)
            self.assertEqual(
                zadd(addr, key="b", pairs=[["bob", 10.0]])
                .get("zadd"), 1)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrangestore",
                 "stored", "a", "1", "2"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zrangestore",
                 "stored2", "a", "--by", "SCORE", "--rev",
                 "--limit", "0", "2"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "2")
            self.assertEqual(
                zrange(addr, key="stored2", withscores=True)
                .get("members"),
                [["carol", 3.0], ["dan", 4.0]])
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "zdiffstore",
                 "diff", "a", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "3")
            self.assertEqual(
                zrange(addr, key="diff", withscores=True)
                .get("members"),
                [["alice", 1.0], ["carol", 3.0], ["dan", 4.0]])
        finally:
            cluster.stop_all()

    def test_zrevrank_and_zrank_withscore_reads(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 2.0], ["dan", 3.0]])
                .get("zadd"), 4)
            # Reverse ranks: dan, carol, bob, alice.
            for member, rank in (("dan", 0), ("carol", 1),
                                 ("bob", 2), ("alice", 3)):
                resp = zrevrank(addr, key="b", member=member)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("rank"), rank, resp)
                self.assertNotIn("score", resp)
            # WITHSCORE carries the score beside the rank, both
            # directions; a missing member answers both None.
            resp = zrank(addr, key="b", member="bob",
                         withscore=True)
            self.assertEqual(
                (resp.get("rank"), resp.get("score")), (1, 2.0),
                resp)
            resp = zrevrank(addr, key="b", member="bob",
                            withscore=True)
            self.assertEqual(
                (resp.get("rank"), resp.get("score")), (2, 2.0),
                resp)
            for resp in (zrank(addr, key="b", member="nope",
                               withscore=True),
                         zrevrank(addr, key="nope", member="alice",
                                  withscore=True),
                         zrevrank(addr, key="b", member="nope")):
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertIsNone(resp.get("rank"), resp)
            resp = zrevrank(addr, key="b", member="nope",
                            withscore=True)
            self.assertIsNone(resp.get("score"), resp)
            # Every node's own state machine answers the same
            # reverse rank once the zadd has replicated.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "b",
                    ["alice", "bob", "carol", "dan"]))
                self.assertEqual(
                    node.sm.zrevrank("b", "bob", withscore=True),
                    [2, 2.0])
                self.assertEqual(
                    node.sm.zrank("b", "bob", withscore=True),
                    [1, 2.0])
        finally:
            cluster.stop_all()

    def test_zrevrank_on_plain_string_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            for resp in (zrevrank(addr, key="s"),
                         zrevrank(addr, key="s", withscore=True),
                         zrank(addr, key="s", withscore=True)):
                self.assertEqual(resp.get("status"), "error", resp)
                self.assertIn("not a sorted set",
                              resp.get("error", ""), resp)
            for resp in (zrevrank(addr, key="b", member=42),
                         zrank(addr, key="b", member=42,
                               withscore=True),
                         zrevrank(addr, key="b", withscore="yes"),
                         zrank(addr, key="b", withscore=1)):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zrevrank_and_withscore_sees_own_write(self):
        # Session read-your-writes through both ranks, and the
        # module-level functions with them.
        from raftkv.client import zrank as client_zrank
        from raftkv.client import zrevrank as client_zrevrank
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                resp = session.zadd(
                    "b", {"alice": 1.0, "bob": 2.0,
                          "carol": 2.0, "dan": 3.0})
                self.assertEqual(resp.get("zadd"), 4, resp)
                resp = session.zrevrank("b", "bob",
                                        withscore=True)
                self.assertEqual(
                    (resp.get("rank"), resp.get("score")),
                    (2, 2.0), resp)
                resp = session.zrank("b", "bob", withscore=True)
                self.assertEqual(
                    (resp.get("rank"), resp.get("score")),
                    (1, 2.0), resp)
                self.assertEqual(
                    session.zrevrank("b", "dan").get("rank"), 0)
            resp = client_zrevrank(addr, "b", "alice",
                                   withscore=True)
            self.assertEqual(
                (resp.get("rank"), resp.get("score")), (3, 1.0),
                resp)
            resp = client_zrank(addr, "b", "dan", withscore=True)
            self.assertEqual(
                (resp.get("rank"), resp.get("score")), (3, 3.0),
                resp)
        finally:
            cluster.stop_all()

    def test_zrevrank_stale_lease_read(self):
        # A stale zrevrank WITHSCORE is served from a follower
        # lease, like a stale get — sent directly so a redirect
        # cannot hide who served it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["dan", 3.0]]).get("zadd"), 3)
            self.assertTrue(wait_for_members(
                follower, "b", ["alice", "bob", "dan"]))
            faddr = cluster.addrs[follower.id]
            resp = send_rpc(
                faddr[0], faddr[1],
                {"type": "client", "op": "zrevrank", "key": "b",
                 "member": "bob", "withscore": True,
                 "stale_ok": True}, timeout=5.0)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                (resp.get("rank"), resp.get("score")), (1, 2.0),
                resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_zrevrank_and_zrank_withscore_cli(self):
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 2.0], ["dan", 3.0]])
                .get("zadd"), 4)
            host, port = addr

            def cli(*args):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *args],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                return out.stdout.strip()

            self.assertEqual(cli("zrevrank", "b", "bob"), "2")
            self.assertEqual(cli("zrank", "b", "bob"), "1")
            self.assertEqual(
                json.loads(cli("zrevrank", "b", "bob",
                               "--withscore")), [2, 2.0])
            self.assertEqual(
                json.loads(cli("zrank", "b", "dan",
                               "--withscore")), [3, 3.0])
            self.assertEqual(cli("zrevrank", "b", "nope"), "(nil)")
            self.assertEqual(
                cli("zrank", "nope", "alice", "--withscore"),
                "(nil)")
        finally:
            cluster.stop_all()


    def test_zunion_zinter_succeed_and_replicate(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]]).get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["dan", 4.0]])
                .get("zadd"), 2)
            resp = zcombine(addr, "zunion", withscores=True)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             [["alice", 1.0], ["carol", 3.0],
                              ["dan", 4.0], ["bob", 12.0]], resp)
            resp = zcombine(addr, "zunion", weights=[2.0, 0.5],
                            aggregate="min", withscores=True)
            self.assertEqual(resp.get("members"),
                             [["alice", 2.0], ["dan", 2.0],
                              ["bob", 4.0], ["carol", 6.0]], resp)
            resp = zcombine(addr, "zinter")
            self.assertEqual(resp.get("members"), ["bob"], resp)
            resp = zcombine(addr, "zinter", keys=["a", "nope"])
            self.assertEqual(resp.get("members"), [], resp)
            resp = zcombine(addr, "zunion", keys=["a", "nope"])
            self.assertEqual(resp.get("members"),
                             ["alice", "bob", "carol"], resp)
            # Every node's state machine answers the same
            # combination once the zadds reach it.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "b", ["dan", "bob"]))
                self.assertEqual(node.sm.zunion(["a", "b"]),
                                 ["alice", "carol", "dan", "bob"])
                self.assertEqual(node.sm.zinter(["a", "b"]),
                                 ["bob"])
        finally:
            cluster.stop_all()

    def test_zunion_zinter_plain_string_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a", pairs=[["alice", 1.0]])
                .get("zadd"), 1)
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            for op in ("zunion", "zinter"):
                for keys in (["s", "a"], ["a", "s"]):
                    resp = zcombine(addr, op, keys=keys)
                    self.assertEqual(resp.get("status"), "error",
                                     resp)
                    self.assertIn("not a sorted set",
                                  resp.get("error", ""), resp)
                for resp in (
                        zcombine(addr, op, keys=[]),
                        zcombine(addr, op, keys=["a"] * 1001),
                        zcombine(addr, op, keys=[1]),
                        zcombine(addr, op, weights=[1.0]),
                        zcombine(addr, op, weights=[True, 1.0]),
                        zcombine(addr, op, aggregate="MEDIAN"),
                        zcombine(addr, op, withscores="yes")):
                    self.assertEqual(resp.get("status"), "error",
                                     resp)
        finally:
            cluster.stop_all()

    def test_session_zadd_then_zunion_zinter_see_it(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.zadd("a", {"alice": 1.0,
                                       "bob": 2.0}).get("zadd"),
                    2)
                self.assertEqual(
                    session.zadd("b", {"bob": 10.0,
                                       "dan": 4.0}).get("zadd"),
                    2)
                self.assertEqual(
                    session.zunion(["a", "b"]).get("members"),
                    ["alice", "dan", "bob"])
                self.assertEqual(
                    session.zinter(["a", "b"], withscores=True)
                    .get("members"),
                    [["bob", 12.0]])
                self.assertEqual(
                    session.zunion([], ).get("status"), "error")
        finally:
            cluster.stop_all()

    def test_zunion_stale_lease_read(self):
        # A stale zunion is served from a follower lease, like
        # a stale get — sent directly so a redirect cannot hide
        # who served it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            self.assertEqual(
                zadd(addr, key="b", pairs=[["bob", 10.0]])
                .get("zadd"), 1)
            self.assertTrue(wait_for_members(
                follower, "b", ["bob"]))
            faddr = cluster.addrs[follower.id]
            resp = send_rpc(
                faddr[0], faddr[1],
                {"type": "client", "op": "zunion",
                 "keys": ["a", "b"], "withscores": True,
                 "stale_ok": True}, timeout=5.0)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("members"),
                             [["alice", 1.0], ["bob", 12.0]], resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_zunion_zinter_cli(self):
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]]).get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["dan", 4.0]])
                .get("zadd"), 2)
            host, port = addr

            def cli(*args):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *args],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                return json.loads(out.stdout)

            self.assertEqual(cli("zunion", "a", "b"),
                             ["alice", "carol", "dan", "bob"])
            self.assertEqual(
                cli("zunion", "a", "b", "--weights", "2", "0.5",
                    "--aggregate", "MIN", "--withscores"),
                [["alice", 2.0], ["dan", 2.0], ["bob", 4.0],
                 ["carol", 6.0]])
            self.assertEqual(
                cli("zinter", "a", "b", "--withscores"),
                [["bob", 12.0]])
        finally:
            cluster.stop_all()


    def test_zintercard_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0], ["dan", 4.0]])
                .get("zadd"), 4)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["carol", 20.0],
                            ["dan", 30.0], ["eve", 40.0]])
                .get("zadd"), 4)
            resp = zintercard(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zintercard"), 3, resp)
            self.assertEqual(
                zintercard(addr, limit=1).get("zintercard"), 1)
            self.assertEqual(
                zintercard(addr, limit=0).get("zintercard"), 3)
            self.assertEqual(
                zintercard(addr, keys=["a", "nope"])
                .get("zintercard"), 0)
            self.assertEqual(
                zintercard(addr, keys=["a"]).get("zintercard"), 4)
            # Every node's state machine answers the same count
            # once the zadds reach it.
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "b", ["bob", "carol", "dan", "eve"]))
                self.assertEqual(node.sm.zintercard(["a", "b"]), 3)
                self.assertEqual(
                    node.sm.zintercard(["a", "b"], limit=2), 2)
        finally:
            cluster.stop_all()

    def test_zintercard_plain_string_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a", pairs=[["alice", 1.0]])
                .get("zadd"), 1)
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            for keys in (["s", "a"], ["a", "s"], ["nope", "s"]):
                resp = zintercard(addr, keys=keys)
                self.assertEqual(resp.get("status"), "error", resp)
                self.assertIn("not a sorted set",
                              resp.get("error", ""), resp)
            for resp in (
                    zintercard(addr, keys=[]),
                    zintercard(addr, keys=["a"] * 1001),
                    zintercard(addr, keys=[1]),
                    zintercard(addr, limit=-1),
                    zintercard(addr, limit=True),
                    zintercard(addr, limit=1.5),
                    zintercard(addr, limit="2")):
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_session_zadd_then_zintercard_sees_it(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.zadd("a", {"alice": 1.0, "bob": 2.0,
                                       "carol": 3.0})
                    .get("zadd"), 3)
                self.assertEqual(
                    session.zadd("b", {"bob": 10.0,
                                       "carol": 20.0})
                    .get("zadd"), 2)
                self.assertEqual(
                    session.zintercard(["a", "b"])
                    .get("zintercard"), 2)
                self.assertEqual(
                    session.zintercard(["a", "b"], limit=1)
                    .get("zintercard"), 1)
                self.assertEqual(
                    session.zintercard([]).get("status"), "error")
        finally:
            cluster.stop_all()

    def test_zintercard_stale_lease_read(self):
        # A stale zintercard is served from a follower lease,
        # like a stale get — sent directly so a redirect cannot
        # hide who served it.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]]).get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["carol", 20.0]])
                .get("zadd"), 2)
            self.assertTrue(wait_for_members(
                follower, "b", ["bob", "carol"]))
            faddr = cluster.addrs[follower.id]
            resp = send_rpc(
                faddr[0], faddr[1],
                {"type": "client", "op": "zintercard",
                 "keys": ["a", "b"], "limit": 1,
                 "stale_ok": True}, timeout=5.0)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("zintercard"), 1, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_zintercard_cli(self):
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]]).get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["bob", 10.0], ["carol", 20.0],
                            ["dan", 4.0]]).get("zadd"), 3)
            host, port = addr

            def cli(*args):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *args],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                return out.stdout.strip()

            self.assertEqual(cli("zintercard", "a", "b"), "2")
            self.assertEqual(
                cli("zintercard", "a", "b", "--limit", "1"), "1")
            self.assertEqual(
                cli("zintercard", "a", "b", "--limit", "0"), "2")
            self.assertEqual(cli("zintercard", "a", "nope"), "0")
        finally:
            cluster.stop_all()

    def test_zmpop_succeeds_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]]).get("zadd"), 3)
            self.assertEqual(
                zadd(addr, key="b",
                     pairs=[["dan", 0.5]]).get("zadd"), 1)
            # Missing keys are skipped and a is popped first,
            # even though b holds a lower score; a pop leaving
            # members fires a ``set`` watch event on a.
            t, slot = watch_in_thread(addr, "a", timeout=5.0)
            time.sleep(0.3)  # let the watch register first
            resp = zmpop(addr, keys=["nope", "a", "b"],
                         where="MIN", count=2)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                resp.get("zmpop"),
                ["a", [["alice", 1.0], ["bob", 2.0]]], resp)
            self.assertNotIn("deleted", resp)
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(),
                             "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "set")
            self.assertTrue(
                events[0]["value"].startswith(ZSET_PREFIX))
            for node_id in cluster.live:
                node = cluster.nodes[node_id]
                self.assertTrue(wait_for_members(
                    node, "a", ["carol"]))
                self.assertTrue(wait_for_members(
                    node, "b", ["dan"]))
            # MAX with a count past the set takes the last
            # member, deletes a, and fires a ``del`` event.
            t, slot = watch_in_thread(addr, "a", timeout=5.0)
            time.sleep(0.3)
            resp = zmpop(addr, keys=["a", "b"], where="max",
                         count=99)
            self.assertEqual(resp.get("zmpop"),
                             ["a", [["carol", 3.0]]], resp)
            self.assertTrue(resp.get("deleted"))
            t.join(timeout=6.0)
            self.assertFalse(t.is_alive(),
                             "watch RPC did not return")
            events = slot["resp"].get("events", [])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["op"], "del")
            self.assertIsNone(events[0]["value"])
            # With a gone, b pops next; then every key is
            # missing and the answer is nil, still ok.
            self.assertEqual(
                zmpop(addr, keys=["a", "b"]).get("zmpop"),
                ["b", [["dan", 0.5]]])
            resp = zmpop(addr, keys=["a", "b"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("zmpop"), resp)
        finally:
            cluster.stop_all()

    def test_zmpop_plain_string_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="b", pairs=[["alice", 1.0]])
                .get("zadd"), 1)
            self.assertEqual(write(addr, key="s").get("status"),
                             "ok")
            # The plain string is the first existing key, so
            # it fails wrongtype and b keeps its member.
            resp = zmpop(addr, keys=["nope", "s", "b"])
            self.assertEqual(resp.get("status"), "zmpop_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "wrongtype",
                             resp)
            self.assertEqual(resp.get("current"), "plain", resp)
            self.assertEqual(zcard(addr, key="b").get("zcard"), 1)
            for resp in (
                    zmpop(addr, keys=[]),
                    zmpop(addr, keys=["b"] * 1001),
                    zmpop(addr, keys=[1]),
                    zmpop(addr, keys="b"),
                    zmpop(addr, keys=["b"], where="MIDDLE"),
                    zmpop(addr, keys=["b"], where=None),
                    zmpop(addr, keys=["b"], count=0),
                    zmpop(addr, keys=["b"], count=-1),
                    zmpop(addr, keys=["b"], count=1.5),
                    zmpop(addr, keys=["b"], count="2"),
                    zmpop(addr, keys=["b"], count=True)):
                self.assertEqual(resp.get("status"), "error", resp)
            # None of the bad calls popped anything.
            self.assertEqual(zcard(addr, key="b").get("zcard"), 1)
        finally:
            cluster.stop_all()

    def test_zmpop_retry_returns_first(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0]])
                .get("zadd"), 2)
            first = zmpop(addr, keys=["a"], count=1,
                          client_id="s1", request_id="1")
            self.assertEqual(first.get("zmpop"),
                             ["a", [["alice", 1.0]]], first)
            retry = zmpop(addr, keys=["a"], count=1,
                          client_id="s1", request_id="1")
            self.assertEqual(retry.get("zmpop"),
                             ["a", [["alice", 1.0]]], retry)
            self.assertEqual(retry.get("index"),
                             first.get("index"))
            # The retry popped nothing: bob is still there.
            self.assertEqual(zcard(addr, key="a").get("zcard"), 1)
        finally:
            cluster.stop_all()

    def test_session_and_pipeline_zmpop(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.zadd("a", {"alice": 1.0, "bob": 2.0,
                                       "carol": 3.0})
                    .get("zadd"), 3)
                self.assertEqual(
                    session.zadd("b", {"dan": 0.5}).get("zadd"), 1)
                resp = session.zmpop(["nope", "a", "b"],
                                     where="MAX", count=1)
                self.assertEqual(resp.get("zmpop"),
                                 ["a", [["carol", 3.0]]], resp)
                # Read-your-writes: the pop is visible at once.
                self.assertEqual(
                    session.zcard("a").get("zcard"), 2)
                self.assertEqual(
                    session.zmpop([]).get("status"), "error")
                self.assertEqual(
                    session.zmpop(["a"], where="MIDDLE")
                    .get("status"), "error")
                self.assertEqual(
                    session.zmpop(["a"], count=0).get("status"),
                    "error")
                replies = session.pipeline([
                    {"op": "zmpop", "keys": ["a", "b"],
                     "where": "MIN", "count": 1},
                    {"op": "zmpop", "keys": [],
                     "where": "MIN", "count": 1},
                    {"op": "zmpop", "keys": ["b"],
                     "where": "MAX", "count": 5},
                ])
                self.assertEqual(replies[0].get("zmpop"),
                                 ["a", [["alice", 1.0]]],
                                 replies[0])
                self.assertEqual(replies[1].get("status"),
                                 "error", replies[1])
                self.assertEqual(replies[2].get("zmpop"),
                                 ["b", [["dan", 0.5]]],
                                 replies[2])
                self.assertTrue(replies[2].get("deleted"))
        finally:
            cluster.stop_all()

    def test_zmpop_cli(self):
        import json
        import subprocess
        import sys
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                zadd(addr, key="a",
                     pairs=[["alice", 1.0], ["bob", 2.0],
                            ["carol", 3.0]]).get("zadd"), 3)
            host, port = addr

            def cli(*args):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *args],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                return out.stdout.strip()

            self.assertEqual(
                json.loads(cli("zmpop", "nope", "a",
                               "--where", "MAX", "--count", "2")),
                ["a", [["carol", 3.0], ["bob", 2.0]]])
            self.assertEqual(
                json.loads(cli("zmpop", "a")),
                ["a", [["alice", 1.0]]])
            self.assertEqual(cli("zmpop", "a", "nope"), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
