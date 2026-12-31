"""Tests for the retained span in LATENCY HISTORY
(v0.195.0).

The HISTORY reply carries ``latency_history_from_at`` /
``latency_history_to_at`` beside its entries — the
earliest and latest ``at`` stamps among the filtered
entries, both None on an empty ring. They agree with
GRAPH's top-level ``from_at`` / ``to_at`` for the same
filter (both span the same filtered ring through one
shared helper). Fast calls still never enter the ring,
so a fast call never stretches the span either.
"""

import json
import subprocess
import sys
import tempfile
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.raft import RaftNode
from raftkv.store import KVStore


class TestHistorySpanNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def history(self, node, events=None):
        msg = {"type": "client", "op": "latency",
               "sub": "HISTORY"}
        if events:
            msg["events"] = events
        return node._on_latency(msg)

    def assert_span(self, resp, from_at, to_at):
        self.assertEqual(
            resp["latency_history_from_at"], from_at, resp)
        self.assertEqual(
            resp["latency_history_to_at"], to_at, resp)

    def test_span_agrees_with_entries_and_graph(self):
        node = self.make_node()
        # Empty ring: the span is present, None/None.
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assert_span(resp, None, None)
        # Slow calls recorded out of stamp order; the
        # span is min/max, not first/last recorded.
        node._record_op_latency(
            "set", 20_000, failed=False, at=20.0,
            error_kind="not_leader")
        node._record_op_latency(
            "set", 22_000, failed=False, at=0.0,
            error_kind="timeout")
        node._record_op_latency(
            "get", 25_000, failed=False, at=1.0)
        node._record_op_latency(
            "info", 80_000, failed=True, at=31.0,
            error_kind="client_error")
        node._record_op_latency(
            "cas", 40_000, failed=True, at=32.0,
            error_kind="client_error")
        resp = self.history(node)
        entries = resp["latency_history"]
        self.assertEqual(len(entries), 5, resp)
        self.assert_span(resp, 0.0, 32.0)
        # The span is the entries' own min/max stamp,
        # and it agrees with GRAPH's headline for the
        # same ring.
        self.assertEqual(
            resp["latency_history_from_at"],
            min(e["at"] for e in entries), resp)
        self.assertEqual(
            resp["latency_history_to_at"],
            max(e["at"] for e in entries), resp)
        with node.lock:
            graph = node._op_latency_graph()
        self.assertEqual(
            resp["latency_history_from_at"],
            graph["from_at"], graph)
        self.assertEqual(
            resp["latency_history_to_at"],
            graph["to_at"], graph)
        # The events filter spans only what it keeps:
        # the kinded sets, the ok-only get (one stamp),
        # the two failures, an unknown name.
        resp = self.history(node, ["SET"])
        self.assertEqual(len(resp["latency_history"]), 2,
                         resp)
        self.assert_span(resp, 0.0, 20.0)
        resp = self.history(node, ["get"])
        self.assert_span(resp, 1.0, 1.0)
        resp = self.history(node, ["info", "cas"])
        self.assert_span(resp, 31.0, 32.0)
        resp = self.history(node, ["nosuchop"])
        self.assertEqual(resp["latency_history"], [], resp)
        self.assert_span(resp, None, None)

    def test_fast_excluded(self):
        node = self.make_node()
        # A fast call is not retained, so the span
        # never sees its stamp.
        node._record_op_latency(
            "set", 100, failed=True, at=1000.0,
            error_kind="client_error")
        resp = self.history(node)
        self.assertEqual(resp["latency_history"], [], resp)
        self.assert_span(resp, None, None)
        # One slow call spans its own stamp; a later
        # fast call does not stretch it.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "get", 100, failed=False, at=2000.0)
        resp = self.history(node)
        self.assertEqual(len(resp["latency_history"]), 1,
                         resp)
        self.assert_span(resp, 1000.0, 1000.0)


class TestHistorySpanCluster(unittest.TestCase):
    def test_span_over_the_wire_session_and_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            # Seed slow calls deterministically (a real
            # handler crossing 10ms is load-dependent).
            leader._record_op_latency(
                "set", 20_000, failed=False, at=4000.0,
                error_kind="not_leader")
            leader._record_op_latency(
                "incr", 21_000, failed=False, at=4015.0,
                error_kind="not_an_integer")
            leader._record_op_latency(
                "set", 80_000, failed=True, at=4031.0,
                error_kind="client_error")
            log_before = len(leader.log)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "HISTORY"})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(len(resp["latency_history"]), 3,
                             resp)
            self.assertEqual(
                resp["latency_history_from_at"], 4000.0, resp)
            self.assertEqual(
                resp["latency_history_to_at"], 4031.0, resp)
            # GRAPH's headline agrees for the same ring.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "GRAPH"})
            self.assertEqual(
                resp["latency_graph"]["from_at"], 4000.0, resp)
            self.assertEqual(
                resp["latency_graph"]["to_at"], 4031.0, resp)
            with Session(addr) as session:
                resp = session.latency_history("set")
                self.assertEqual(
                    len(resp["latency_history"]), 2, resp)
                self.assertEqual(
                    resp["latency_history_from_at"], 4000.0,
                    resp)
                self.assertEqual(
                    resp["latency_history_to_at"], 4031.0,
                    resp)
                resp = session.latency_history("incr")
                self.assertEqual(
                    len(resp["latency_history"]), 1, resp)
                self.assertEqual(
                    resp["latency_history_from_at"], 4015.0,
                    resp)
                self.assertEqual(
                    resp["latency_history_to_at"], 4015.0,
                    resp)
            # The CLI still prints the entries as JSON;
            # the span rides the wire reply, not a second
            # line that would break JSON consumers.
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "history", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(
                [e["at"] for e in printed],
                [4000.0, 4031.0], printed)
            # Named RESET drops that op's stamps from
            # the span with the rest of its history.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET", "events": ["set"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "HISTORY"})
            self.assertEqual(len(resp["latency_history"]), 1,
                             resp)
            self.assertEqual(
                resp["latency_history_from_at"], 4015.0, resp)
            self.assertEqual(
                resp["latency_history_to_at"], 4015.0, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
