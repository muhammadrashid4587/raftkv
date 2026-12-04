"""Tests for raftkv sorted sets (zadd / zrange / zscore / zcard).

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
the key does not exist.
"""

import time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.store import KVStore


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


def zrange(addr, key="board", start=0, stop=-1, withscores=False):
    return client_request(addr, {"type": "client", "op": "zrange",
                                 "key": key, "start": start,
                                 "stop": stop,
                                 "withscores": withscores})


def zscore(addr, key="board", member="alice"):
    return client_request(addr, {"type": "client", "op": "zscore",
                                 "key": key, "member": member})


def zcard(addr, key="board"):
    return client_request(addr, {"type": "client", "op": "zcard",
                                 "key": key})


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
            cluster.wait_for_leader()
            self.assertEqual(
                zrange(addr).get("members"), ["alice", "bob"])
            self.assertEqual(zcard(addr).get("zcard"), 2)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
