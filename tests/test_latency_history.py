"""Tests for raftkv LATENCY HISTORY (v0.179.0).

``latency`` HISTORY is Redis's timestamped slow-call
history over the node-local per-op samples (v0.176.0):
only calls at or above 10ms handler time enter a capped
ring (128 entries, oldest first), each stamped in Unix
seconds with its op, elapsed microseconds, and failed
flag; the named ``events`` filter it case-insensitively.
Fast calls never enter, older slow ones fall off, and
LATENCY RESET clears the ring with the table, so an
empty history means no slow call is retained, not that
none ever happened. Node-local like LATEST: a follower
reports its own slow calls, never redirects. A history
call is recorded after its reply, so a fresh node
answers empty. Nothing is appended, and it is not a
pipeline op: the pipeline carries writes only.
"""

import json
import subprocess
import sys
import tempfile
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import latency_history as client_history
from raftkv.raft import (LATENCY_HISTORY_MAX,
                         LATENCY_HISTORY_THRESHOLD_US,
                         RaftNode)
from raftkv.store import KVStore


def latency_req(addr, **extra):
    msg = {"type": "client", "op": "latency"}
    msg.update(extra)
    return client_request(addr, msg)


class TestLatencyHistoryNode(unittest.TestCase):
    def make_node(self):
        tmp = tempfile.TemporaryDirectory(prefix="raftkv-test-")
        self.addCleanup(tmp.cleanup)
        return RaftNode("node1", {}, tmp.name, KVStore())

    def history(self, node, events=None):
        with node.lock:
            return node._op_latency_history(events)

    def test_threshold_filter_and_copies(self):
        node = self.make_node()
        self.assertEqual(self.history(node), [])
        # Just under the floor never enters; at it does.
        node._record_op_latency(
            "get", LATENCY_HISTORY_THRESHOLD_US - 1,
            failed=False, at=1000.0)
        node._record_op_latency(
            "get", LATENCY_HISTORY_THRESHOLD_US,
            failed=False, at=1001.5)
        node._record_op_latency("set", 50_000, failed=True,
                                at=1002.0)
        # A malformed name folds to unknown, as in the table.
        node._record_op_latency(None, 20_000, failed=True,
                                at=1003.0)
        entries = self.history(node)
        self.assertEqual(entries, [
            {"op": "get", "at": 1001.5,
             "elapsed_us": LATENCY_HISTORY_THRESHOLD_US,
             "failed": False, "error_kind": None},
            {"op": "set", "at": 1002.0,
             "elapsed_us": 50_000, "failed": True,
             "error_kind": "error"},
            {"op": "unknown", "at": 1003.0,
             "elapsed_us": 20_000, "failed": True,
             "error_kind": "error"},
        ])
        # Filter: case-insensitive, duplicates once, an
        # unknown name matches nothing.
        self.assertEqual(
            [e["op"] for e in
             self.history(node, ["SET", "set", "nosuchop"])],
            ["set"])
        self.assertEqual(self.history(node, ["nosuchop"]), [])
        # Copies: mutating the reply cannot reach the ring.
        entries[0]["elapsed_us"] = 1
        self.assertEqual(
            self.history(node)[0]["elapsed_us"],
            LATENCY_HISTORY_THRESHOLD_US)

    def test_ring_is_capped_oldest_first(self):
        node = self.make_node()
        total = LATENCY_HISTORY_MAX + 5
        for i in range(total):
            node._record_op_latency(
                "get", LATENCY_HISTORY_THRESHOLD_US + i,
                failed=False, at=float(i))
        entries = self.history(node)
        self.assertEqual(len(entries), LATENCY_HISTORY_MAX)
        # The five oldest fell off; order is oldest first.
        self.assertEqual(entries[0]["at"], 5.0)
        self.assertEqual(entries[-1]["at"], float(total - 1))
        self.assertEqual(
            [e["at"] for e in entries],
            sorted(e["at"] for e in entries))

    def test_default_stamp_is_wall_clock(self):
        node = self.make_node()
        before = time.time()
        node._record_op_latency("get", 20_000, failed=False)
        after = time.time()
        entry = self.history(node)[0]
        self.assertGreaterEqual(entry["at"], before)
        self.assertLessEqual(entry["at"], after)


class TestLatencyHistoryCluster(unittest.TestCase):
    def test_history_node_local_reset_and_bad_arguments(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            follower_addr = cluster.addrs[follower.id]
            # A fresh follower answers empty: this HISTORY is
            # recorded only after its reply, and it is fast
            # enough not to enter its own ring anyway.
            resp = latency_req(follower_addr, sub="HISTORY")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["latency_history"], [], resp)
            self.assertEqual(
                resp["latency_history_threshold_us"],
                LATENCY_HISTORY_THRESHOLD_US, resp)
            self.assertEqual(resp["latency_history_max"],
                             LATENCY_HISTORY_MAX, resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"),
                             "follower", resp)
            # Seed the leader deterministically.
            leader._record_op_latency("set", 20_000,
                                      failed=False, at=2000.0)
            leader._record_op_latency("get", 30_000,
                                      failed=True, at=2001.0)
            leader._record_op_latency("get", 100,
                                      failed=False, at=2002.0)
            log_before = len(leader.log)
            resp = latency_req(addr, sub="history")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                [(e["op"], e["at"], e["elapsed_us"],
                  e["failed"])
                 for e in resp["latency_history"]],
                [("set", 2000.0, 20_000, False),
                 ("get", 2001.0, 30_000, True)], resp)
            # Named filter, case-insensitive.
            resp = latency_req(addr, sub="HISTORY",
                               events=["GET", "nosuchop"])
            self.assertEqual(
                [e["op"] for e in resp["latency_history"]],
                ["get"], resp)
            # The follower's ring is its own: still empty.
            resp = latency_req(follower_addr, sub="HISTORY")
            self.assertEqual(resp["latency_history"], [], resp)
            # Bad arguments are client errors and clear
            # nothing: an un-offered subcommand, a
            # malformed events field and an extra field
            # fail.
            for extra in ({"sub": "HELP"},
                          {"sub": "HISTORY", "events": "get"},
                          {"sub": "HISTORY", "events": [1]},
                          {"sub": "HISTORY", "seconds": 1}):
                resp = latency_req(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            resp = latency_req(addr, sub="HISTORY")
            self.assertEqual(len(resp["latency_history"]), 2,
                             resp)
            # Named RESET drops that op's history with its
            # table entry; the count still counts table
            # entries cleared.
            resp = latency_req(addr, sub="RESET",
                               events=["set"])
            self.assertEqual(resp["latency_reset"], 1, resp)
            resp = latency_req(addr, sub="HISTORY")
            self.assertEqual(
                [e["op"] for e in resp["latency_history"]],
                ["get"], resp)
            # Full RESET empties the ring too.
            resp = latency_req(addr, sub="RESET")
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = latency_req(addr, sub="HISTORY")
            self.assertEqual(resp["latency_history"], [], resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            follower_addr = cluster.addrs[follower.id]
            leader._record_op_latency("set", 20_000,
                                      failed=False, at=3000.0)
            with Session(addr) as session:
                session.set("a", "1")
                watermark = session.last_write_index
                resp = session.latency_history()
                self.assertEqual(resp.get("status"), "ok", resp)
                # The seeded entry leads; the real set
                # above may itself have crossed 10ms under
                # load and legitimately joined the ring.
                self.assertEqual(
                    (resp["latency_history"][0]["op"],
                     resp["latency_history"][0]["at"]),
                    ("set", 3000.0), resp)
                self.assertEqual(resp.get("node_id"),
                                 leader.id, resp)
                resp = session.latency_history("get")
                self.assertEqual(resp["latency_history"], [],
                                 resp)
                # Bad events are answered locally.
                resp = session.latency_history(events=123)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                # HISTORY moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline(
                    [{"op": "latency", "sub": "HISTORY"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower reports the
            # follower's own (empty) ring.
            resp = client_history(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp["latency_history"], [], resp)
            resp = client_history(follower_addr, events=123)
            self.assertEqual(resp.get("status"), "error", resp)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "latency", "history", "set"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(
                (printed[0]["op"], printed[0]["at"],
                 printed[0]["elapsed_us"]),
                ("set", 3000.0, 20_000), printed)
            # History with a filter is fine; latest/doctor
            # with events stays a CLI error.
            for argv in (["latency", "doctor", "set"],
                         ["latency", "latest", "set"]):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *argv],
                    capture_output=True, text=True,
                    timeout=15)
                self.assertNotEqual(out.returncode, 0, argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
