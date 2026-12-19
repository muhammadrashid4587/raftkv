"""Tests for errorstats kinds in LATENCY HISTORY (v0.187.0).

Each retained slow call carries ``error_kind`` — that
call's own errorstats kind (v0.184.0), None for an ok slow
call — beside ``failed``, so a retained call says not only
that it failed but under which kind. Wider than ``failed``
exactly as the per-op ``errors`` counts are: a slow
redirect or apply-time failure names its kind without
being a failed call; a failed call with no kind reads
``error`` and an unshaped kind folds to ``other``, as in
the aggregate table. Fast non-ok calls still never enter
the ring.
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


class TestHistoryErrorstatsNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def history(self, node, events=None):
        with node.lock:
            return node._op_latency_history(events)

    def test_each_slow_call_carries_its_own_kind(self):
        node = self.make_node()
        # Ok, redirect, apply-time failure, client error,
        # kindless failure, unshaped kind — all slow.
        node._record_op_latency(
            "get", 20_000, failed=False, at=1000.0)
        node._record_op_latency(
            "set", 21_000, failed=False, at=1001.0,
            error_kind="not_leader")
        node._record_op_latency(
            "incr", 22_000, failed=False, at=1002.0,
            error_kind="not_an_integer")
        node._record_op_latency(
            "info", 23_000, failed=True, at=1003.0,
            error_kind="client_error")
        node._record_op_latency(
            "cas", 24_000, failed=True, at=1004.0)
        node._record_op_latency(
            "set", 25_000, failed=True, at=1005.0,
            error_kind="Bad Kind!")
        entries = self.history(node)
        self.assertEqual(
            [(e["op"], e["failed"], e["error_kind"])
             for e in entries],
            [("get", False, None),
             ("set", False, "not_leader"),
             ("incr", False, "not_an_integer"),
             ("info", True, "client_error"),
             ("cas", True, "error"),
             ("set", True, "other")], entries)
        # The events filter keeps the kinds on the entries
        # it keeps.
        self.assertEqual(
            [e["error_kind"]
             for e in self.history(node, ["SET"])],
            ["not_leader", "other"])

    def test_kinds_agree_with_latest_when_all_slow(self):
        node = self.make_node()
        for i in range(3):
            node._record_op_latency(
                "set", 20_000 + i, failed=False,
                at=2000.0 + i, error_kind="not_leader")
        node._record_op_latency(
            "set", 30_000, failed=True, at=2010.0,
            error_kind="client_error")
        node._record_op_latency(
            "get", 20_000, failed=False, at=2011.0)
        # Counted off the ring, the kinds match the per-op
        # aggregate LATEST reports for the same calls.
        counted = {}
        for entry in self.history(node):
            if entry["error_kind"] is not None:
                per_op = counted.setdefault(entry["op"], {})
                kind = entry["error_kind"]
                per_op[kind] = per_op.get(kind, 0) + 1
        with node.lock:
            latest = node._op_latency_latest()
        self.assertEqual(counted["set"],
                         latest["set"]["errors"], latest)
        self.assertEqual(latest["get"]["errors"], {}, latest)

    def test_fast_non_ok_never_enters_and_copy_isolated(self):
        node = self.make_node()
        # A fast redirect counts in the aggregate but is
        # not a retained slow call, kind or no kind.
        node._record_op_latency(
            "set", 100, failed=False, at=3000.0,
            error_kind="not_leader")
        self.assertEqual(self.history(node), [])
        node._record_op_latency(
            "set", 20_000, failed=False, at=3001.0,
            error_kind="timeout")
        entries = self.history(node)
        entries[0]["error_kind"] = "injected"
        self.assertEqual(self.history(node)[0]["error_kind"],
                         "timeout")


class TestHistoryErrorstatsCluster(unittest.TestCase):
    def test_kinds_over_the_wire_session_and_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            # Seed slow calls deterministically (a real
            # handler crossing 10ms is load-dependent);
            # seeding through the recorder also feeds the
            # aggregate kinds INFO reports.
            leader._record_op_latency(
                "set", 20_000, failed=False, at=4000.0,
                error_kind="not_leader")
            leader._record_op_latency(
                "incr", 21_000, failed=False, at=4001.0,
                error_kind="not_an_integer")
            leader._record_op_latency(
                "get", 22_000, failed=False, at=4002.0)
            log_before = len(leader.log)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "HISTORY"})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                [(e["op"], e["failed"], e["error_kind"])
                 for e in resp["latency_history"]],
                [("set", False, "not_leader"),
                 ("incr", False, "not_an_integer"),
                 ("get", False, None)], resp)
            # INFO errorstats on that node agrees.
            resp = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["errorstats"]})
            section = resp["sections"]["errorstats"]
            self.assertEqual(
                section.get("errorstat_set_not_leader"),
                "count=1", resp)
            self.assertEqual(
                section.get("errorstat_incr_not_an_integer"),
                "count=1", resp)
            with Session(addr) as session:
                resp = session.latency_history("incr")
                self.assertEqual(
                    [e["error_kind"]
                     for e in resp["latency_history"]],
                    ["not_an_integer"], resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "history", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(printed[0]["error_kind"],
                             "not_leader", printed)
            self.assertEqual(printed[0]["failed"], False,
                             printed)
            # Named RESET drops that op's kinded entries
            # with the rest of its history.
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "RESET", "events": ["set"]})
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = client_request(
                addr, {"type": "client", "op": "latency",
                       "sub": "HISTORY"})
            self.assertEqual(
                [e["op"] for e in resp["latency_history"]],
                ["incr", "get"], resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
