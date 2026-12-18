"""Tests for raftkv BGREWRITEAOF (v0.163.0), Redis's
background AOF rewrite.

``bgrewriteaof`` rewrites the answering node's log.jsonl
in a background thread from the in-memory log — only the
entries after ``snapshot_index`` — dropping entries a
snapshot already covers that still sit in the file (a
crash between writing snapshot.json and rewriting
log.jsonl leaves exactly that), and replies "Background
append only file rewriting started" before the write
lands. It is node-local, like INFO, ROLE, PING / ECHO,
TIME, LASTSAVE, BGSAVE, and SAVE: a follower rewrites its
own disk instead of redirecting, and even an unstarted /
candidate node answers. It is not a snapshot:
``snapshot_index`` and LASTSAVE do not move, entries no
snapshot covers stay in the file, and INFO's BGSAVE fields
do not move. Completion is observed through INFO's
``aof_rewrite_in_progress`` /
``aof_last_bgrewrite_status`` / ``aof_current_size``; a
second BGREWRITEAOF while one runs is an error, a failed
write leaves the previous log.jsonl standing, and nothing
is appended to the log. Not a pipeline op: the pipeline
carries writes only.
"""

import json
import subprocess
import sys
import time as wall_time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import bgrewriteaof as client_bgrewriteaof


def bgrewriteaof_req(addr, **extra):
    msg = {"type": "client", "op": "bgrewriteaof"}
    msg.update(extra)
    return client_request(addr, msg)


def persistence(addr):
    info = client_request(
        addr, {"type": "client", "op": "info",
               "sections": ["persistence"]})
    return info["sections"]["persistence"]


def wait_rewrite_done(addr, timeout=5.0):
    deadline = wall_time.monotonic() + timeout
    last = None
    while wall_time.monotonic() < deadline:
        last = persistence(addr)
        if (last["aof_rewrite_in_progress"] == 0
                and last["aof_last_bgrewrite_status"]
                != "never"):
            return last
        wall_time.sleep(0.02)
    raise AssertionError(f"bgrewriteaof never finished: {last}")


def log_lines(node):
    path = node.data_dir / "log.jsonl"
    if not path.exists():
        return []
    return [line for line in
            path.read_text(encoding="utf-8").splitlines()
            if line.strip()]


class TestBgrewriteaofCluster(unittest.TestCase):
    def test_rewrite_drops_snapshot_covered_entries(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for i in range(3):
                resp = client_request(
                    addr, {"type": "client", "op": "set",
                           "key": f"k{i}", "value": f"v{i}"})
                self.assertEqual(resp.get("status"), "ok", resp)
            covered_lines = log_lines(leader)
            self.assertTrue(covered_lines)
            before = persistence(addr)
            self.assertEqual(before["aof_rewrite_in_progress"], 0)
            self.assertEqual(
                before["aof_last_bgrewrite_status"], "never")
            self.assertEqual(
                before["aof_last_rewrite_time_sec"], -1)
            self.assertEqual(
                before["aof_current_rewrite_time_sec"], -1)
            self.assertEqual(
                before["aof_current_size"],
                (leader.data_dir / "log.jsonl").stat().st_size)
            # SAVE compacts: snapshot covers the writes and
            # the log file is rewritten without them.
            resp = client_request(
                addr, {"type": "client", "op": "save"})
            self.assertEqual(resp.get("status"), "ok", resp)
            snapshot_index = leader.snapshot_index
            self.assertGreater(snapshot_index, 0)
            lastsave = resp["lastsave"]
            suffix_lines = log_lines(leader)
            for line in suffix_lines:
                self.assertGreater(
                    json.loads(line)["index"], snapshot_index)
            # Simulate the crash window plus a later append:
            # covered entries back in front of the suffix.
            # Load would drop them in memory; only a rewrite
            # drops them from the file.
            with leader.lock:
                (leader.data_dir / "log.jsonl").write_text(
                    "\n".join(covered_lines + suffix_lines)
                    + "\n", encoding="utf-8")
            bloated_size = persistence(addr)["aof_current_size"]
            self.assertGreater(
                bloated_size,
                sum(len(line) + 1 for line in suffix_lines))
            last_log_before = leader._last_log_index()
            resp = bgrewriteaof_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                resp.get("bgrewriteaof"),
                "Background append only file rewriting started",
                resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            self.assertEqual(resp.get("raft_role"), "leader", resp)
            self.assertEqual(resp.get("snapshot_index"),
                             snapshot_index, resp)
            self.assertEqual(resp.get("aof_current_size"),
                             bloated_size, resp)
            done = wait_rewrite_done(addr)
            self.assertEqual(
                done["aof_last_bgrewrite_status"], "ok")
            self.assertGreaterEqual(
                done["aof_last_rewrite_time_sec"], 0)
            self.assertEqual(
                done["aof_current_rewrite_time_sec"], -1)
            # The covered prefix is gone from disk; exactly
            # the suffix remains, and INFO's size agrees.
            self.assertEqual(log_lines(leader), suffix_lines)
            self.assertEqual(
                done["aof_current_size"],
                (leader.data_dir / "log.jsonl").stat().st_size)
            self.assertLess(done["aof_current_size"],
                            bloated_size)
            # Not a snapshot: coverage, LASTSAVE, and the
            # BGSAVE fields did not move, and nothing was
            # appended.
            self.assertEqual(leader.snapshot_index,
                             snapshot_index)
            self.assertEqual(done["rdb_last_save_time"],
                             lastsave)
            self.assertEqual(done["rdb_bgsave_in_progress"], 0)
            self.assertEqual(done["rdb_last_bgsave_status"],
                             "never")
            self.assertEqual(leader._last_log_index(),
                             last_log_before)
            got = client_request(
                addr, {"type": "client", "op": "get",
                       "key": "k2"})
            self.assertEqual(got.get("value"), "v2", got)
            # A second rewrite with nothing covered left
            # still rewrites the file at the same content.
            resp = bgrewriteaof_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            done = wait_rewrite_done(addr)
            self.assertEqual(
                done["aof_last_bgrewrite_status"], "ok")
            self.assertEqual(log_lines(leader), suffix_lines)
        finally:
            cluster.stop_all()

    def test_rewrite_without_snapshot_keeps_every_entry(self):
        # The honest limit: with no snapshot covering them,
        # applied entries are the recovery record and a
        # rewrite must keep every one — and create no
        # snapshot.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            lines_before = log_lines(leader)
            self.assertTrue(lines_before)
            resp = bgrewriteaof_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("snapshot_index"), 0, resp)
            done = wait_rewrite_done(addr)
            self.assertEqual(
                done["aof_last_bgrewrite_status"], "ok")
            self.assertEqual(log_lines(leader), lines_before)
            self.assertEqual(leader.snapshot_index, 0)
            self.assertFalse(
                (leader.data_dir / "snapshot.json").exists())
            lastsave = client_request(
                addr, {"type": "client", "op": "lastsave"})
            self.assertIsNone(lastsave.get("lastsave"), lastsave)
        finally:
            cluster.stop_all()

    def test_follower_rewrite_is_node_local(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            self.assertTrue(wait_for_key(follower, "a", "1"))
            leader_lines = log_lines(leader)
            resp = bgrewriteaof_req(cluster.addrs[follower.id])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            done = wait_rewrite_done(
                cluster.addrs[follower.id])
            self.assertEqual(
                done["aof_last_bgrewrite_status"], "ok")
            # The leader's file and status were not touched.
            self.assertEqual(log_lines(leader), leader_lines)
            self.assertEqual(
                persistence(addr)["aof_last_bgrewrite_status"],
                "never")
        finally:
            cluster.stop_all()

    def test_already_in_progress_and_arguments_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            lines_before = log_lines(leader)
            # BGREWRITEAOF takes no arguments, as in Redis;
            # an extra field rewrites nothing.
            for resp in (bgrewriteaof_req(addr, schedule=True),
                         bgrewriteaof_req(addr, seconds=1)):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                self.assertIn("takes no arguments",
                              resp.get("error", ""), resp)
            self.assertEqual(
                persistence(addr)["aof_last_bgrewrite_status"],
                "never")
            with leader.lock:
                leader._aof_rewrite_in_progress = True
            try:
                resp = bgrewriteaof_req(addr)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                self.assertIn("already in progress",
                              resp.get("error", ""), resp)
                self.assertEqual(log_lines(leader), lines_before)
            finally:
                with leader.lock:
                    leader._aof_rewrite_in_progress = False
            # A BGSAVE in flight does not make BGREWRITEAOF
            # an error: the writes serialize on the node
            # lock and both land.
            with leader.lock:
                leader._bgsave_in_progress = True
            try:
                resp = bgrewriteaof_req(addr)
                self.assertEqual(resp.get("status"), "ok", resp)
                done = wait_rewrite_done(addr)
                self.assertEqual(
                    done["aof_last_bgrewrite_status"], "ok")
            finally:
                with leader.lock:
                    leader._bgsave_in_progress = False
        finally:
            cluster.stop_all()

    def test_unstarted_and_candidate_nodes_answer(self):
        cluster = Cluster(3)
        try:
            node = next(iter(cluster.nodes.values()))
            resp = node._on_bgrewriteaof({})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                resp.get("bgrewriteaof"),
                "Background append only file rewriting started",
                resp)
            node._aof_rewrite_thread.join(timeout=5)
            self.assertFalse(node._aof_rewrite_in_progress)
            self.assertEqual(node._aof_rewrite_last_status,
                             "ok")
            self.assertTrue(
                (node.data_dir / "log.jsonl").exists())
            with node.lock:
                node.role = "candidate"
            resp = node._on_bgrewriteaof(
                {"type": "client", "op": "bgrewriteaof"})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("raft_role"), "candidate",
                             resp)
            node._aof_rewrite_thread.join(timeout=5)
            self.assertEqual(node._aof_rewrite_last_status,
                             "ok")
        finally:
            cluster.stop_all()

    def test_failed_rewrite_leaves_log_standing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            lines_before = log_lines(leader)
            # Block the temp file with a directory so the
            # rewrite fails before any replace.
            blocker = leader.data_dir / "log.jsonl.tmp"
            blocker.mkdir()
            try:
                resp = bgrewriteaof_req(addr)
                self.assertEqual(resp.get("status"), "ok", resp)
                done = wait_rewrite_done(addr)
            finally:
                blocker.rmdir()
            self.assertEqual(
                done["aof_last_bgrewrite_status"], "err")
            self.assertEqual(log_lines(leader), lines_before)
            # A failed rewrite is not a failed BGSAVE either.
            self.assertEqual(done["rdb_last_bgsave_status"],
                             "never")
            # Unblocked, the next rewrite lands and the
            # write that was only in the log still reads.
            resp = bgrewriteaof_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            done = wait_rewrite_done(addr)
            self.assertEqual(
                done["aof_last_bgrewrite_status"], "ok")
            got = client_request(
                addr, {"type": "client", "op": "get",
                       "key": "a"})
            self.assertEqual(got.get("value"), "1", got)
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
            with Session(addr) as session:
                session.set("a", "1")
                watermark = session.last_write_index
                resp = session.bgrewriteaof()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(
                    resp.get("bgrewriteaof"),
                    "Background append only file rewriting "
                    "started", resp)
                self.assertEqual(resp.get("node_id"), leader.id,
                                 resp)
                # BGREWRITEAOF moves no watermark, spends
                # no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline(
                    [{"op": "bgrewriteaof"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            wait_rewrite_done(addr)
            # Module form against a follower rewrites the
            # follower, not the leader.
            self.assertTrue(wait_for_key(follower, "b", "2"))
            resp = client_bgrewriteaof(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            wait_rewrite_done(follower_addr)
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "bgrewriteaof"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(
                out.stdout.strip(),
                "Background append only file rewriting started")
            wait_rewrite_done(follower_addr)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
