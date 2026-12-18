"""Tests for raftkv BGSAVE (v0.161.0), Redis's background
snapshot.

``bgsave`` forces a snapshot compaction of the answering
node's applied state on demand, in a background thread, and
replies "Background saving started" before the write lands.
It is node-local, like INFO, ROLE, PING / ECHO, TIME, and
LASTSAVE: a follower snapshots its own disk instead of
redirecting, and even an unstarted / candidate node answers.
Completion is observed through LASTSAVE and INFO's
``rdb_bgsave_in_progress`` / ``rdb_last_bgsave_status``;
a second BGSAVE while one runs is an error, a failed write
leaves the previous snapshot and LASTSAVE standing, and
nothing is appended to the log. Not a pipeline op: the
pipeline carries writes only.
"""

import subprocess
import sys
import time as wall_time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import bgsave as client_bgsave


def bgsave_req(addr, **extra):
    msg = {"type": "client", "op": "bgsave"}
    msg.update(extra)
    return client_request(addr, msg)


def persistence(addr):
    info = client_request(
        addr, {"type": "client", "op": "info",
               "sections": ["persistence"]})
    return info["sections"]["persistence"]


def wait_bgsave_done(addr, timeout=5.0):
    deadline = wall_time.monotonic() + timeout
    last = None
    while wall_time.monotonic() < deadline:
        last = persistence(addr)
        if (last["rdb_bgsave_in_progress"] == 0
                and last["rdb_last_bgsave_status"] != "never"):
            return last
        wall_time.sleep(0.02)
    raise AssertionError(f"bgsave never finished: {last}")


class TestBgsaveCluster(unittest.TestCase):
    def test_leader_bgsave_compacts_below_threshold(self):
        # Default threshold is far above a few writes, so
        # only the explicit BGSAVE can snapshot here.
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
            before = persistence(addr)
            self.assertEqual(before["rdb_bgsave_in_progress"], 0)
            self.assertEqual(before["rdb_last_bgsave_status"],
                             "never")
            self.assertEqual(before["rdb_last_bgsave_time_sec"],
                             -1)
            self.assertEqual(
                before["rdb_current_bgsave_time_sec"], -1)
            last_log_before = leader._last_log_index()
            resp = bgsave_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("bgsave"),
                             "Background saving started", resp)
            self.assertEqual(resp.get("snapshot_index"), 0, resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            self.assertEqual(resp.get("raft_role"), "leader", resp)
            done = wait_bgsave_done(addr)
            self.assertEqual(done["rdb_last_bgsave_status"], "ok")
            self.assertGreaterEqual(
                done["rdb_last_bgsave_time_sec"], 0)
            self.assertEqual(done["rdb_current_bgsave_time_sec"],
                             -1)
            self.assertGreater(done["snapshot_index"], 0, done)
            self.assertEqual(done["rdb_changes_since_last_save"],
                             leader.last_applied
                             - leader.snapshot_index)
            self.assertTrue(
                (leader.data_dir / "snapshot.json").exists())
            # LASTSAVE now stamps the save that landed.
            lastsave = client_request(
                addr, {"type": "client", "op": "lastsave"})
            self.assertIsInstance(lastsave.get("lastsave"), int,
                                  lastsave)
            self.assertEqual(lastsave["lastsave"],
                             done["rdb_last_save_time"])
            # Nothing was appended and the data still reads.
            self.assertEqual(leader._last_log_index(),
                             last_log_before)
            got = client_request(
                addr, {"type": "client", "op": "get",
                       "key": "k2"})
            self.assertEqual(got.get("value"), "v2", got)
            # A second BGSAVE with nothing new still rewrites
            # the snapshot at the same index, like Redis.
            resp = bgsave_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("snapshot_index"),
                             leader.snapshot_index, resp)
            done = wait_bgsave_done(addr)
            self.assertEqual(done["rdb_last_bgsave_status"], "ok")
        finally:
            cluster.stop_all()

    def test_follower_bgsave_is_node_local(self):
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
            resp = bgsave_req(cluster.addrs[follower.id])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            done = wait_bgsave_done(cluster.addrs[follower.id])
            self.assertEqual(done["rdb_last_bgsave_status"], "ok")
            self.assertGreater(follower.snapshot_index, 0)
            # The leader's disk was not touched.
            self.assertEqual(leader.snapshot_index, 0)
            self.assertFalse(
                (leader.data_dir / "snapshot.json").exists())
        finally:
            cluster.stop_all()

    def test_already_in_progress_and_arguments_error(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with leader.lock:
                leader._bgsave_in_progress = True
            try:
                resp = bgsave_req(addr)
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                self.assertIn("already in progress",
                              resp.get("error", ""), resp)
            finally:
                with leader.lock:
                    leader._bgsave_in_progress = False
            # SCHEDULE is not supported and must not be
            # silently ignored; neither is any other field.
            for resp in (bgsave_req(addr, schedule=True),
                         bgsave_req(addr, seconds=1)):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            self.assertEqual(leader.snapshot_index, 0)
        finally:
            cluster.stop_all()

    def test_unstarted_and_candidate_nodes_answer(self):
        cluster = Cluster(3)
        try:
            node = next(iter(cluster.nodes.values()))
            resp = node._on_bgsave({})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("bgsave"),
                             "Background saving started", resp)
            deadline = wall_time.monotonic() + 5.0
            while node._bgsave_in_progress:
                self.assertLess(wall_time.monotonic(), deadline)
                wall_time.sleep(0.01)
            self.assertEqual(node._bgsave_last_status, "ok")
            self.assertTrue(
                (node.data_dir / "snapshot.json").exists())
            self.assertIsInstance(
                node._on_lastsave({})["lastsave"], int)
            with node.lock:
                node.role = "candidate"
            resp = node._on_bgsave(
                {"type": "client", "op": "bgsave"})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("raft_role"), "candidate",
                             resp)
            deadline = wall_time.monotonic() + 5.0
            while node._bgsave_in_progress:
                self.assertLess(wall_time.monotonic(), deadline)
                wall_time.sleep(0.01)
            self.assertEqual(node._bgsave_last_status, "ok")
        finally:
            cluster.stop_all()

    def test_failed_bgsave_leaves_snapshot_and_log_standing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            log_before = len(leader.log)
            # Block the temp file with a directory so the
            # snapshot write fails before any replace.
            blocker = leader.data_dir / "snapshot.json.tmp"
            blocker.mkdir()
            try:
                resp = bgsave_req(addr)
                self.assertEqual(resp.get("status"), "ok", resp)
                done = wait_bgsave_done(addr)
            finally:
                blocker.rmdir()
            self.assertEqual(done["rdb_last_bgsave_status"],
                             "err", done)
            self.assertEqual(leader.snapshot_index, 0)
            self.assertEqual(len(leader.log), log_before)
            self.assertFalse(
                (leader.data_dir / "snapshot.json").exists())
            lastsave = client_request(
                addr, {"type": "client", "op": "lastsave"})
            self.assertIsNone(lastsave.get("lastsave"), lastsave)
            # Unblocked, the next BGSAVE lands and the write
            # that was only in the log is in the snapshot.
            resp = bgsave_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            done = wait_bgsave_done(addr)
            self.assertEqual(done["rdb_last_bgsave_status"], "ok")
            self.assertGreater(leader.snapshot_index, 0)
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
                resp = session.bgsave()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("bgsave"),
                                 "Background saving started",
                                 resp)
                self.assertEqual(resp.get("node_id"), leader.id,
                                 resp)
                # BGSAVE moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline([{"op": "bgsave"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            wait_bgsave_done(addr)
            # Module form against a follower snapshots the
            # follower, not the leader.
            self.assertTrue(wait_for_key(follower, "b", "2"))
            resp = client_bgsave(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            wait_bgsave_done(follower_addr)
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "bgsave"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(),
                             "Background saving started")
            wait_bgsave_done(follower_addr)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
