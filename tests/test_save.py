"""Tests for raftkv SAVE (v0.162.0), Redis's blocking
snapshot.

``save`` forces a snapshot compaction of the answering
node's applied state on demand and replies "OK" only once
snapshot.json has landed — the synchronous counterpart of
BGSAVE, with no LASTSAVE / INFO polling to observe
completion. It is node-local, like INFO, ROLE, PING / ECHO,
TIME, LASTSAVE, and BGSAVE: a follower snapshots its own
disk instead of redirecting, and even an unstarted /
candidate node answers. A failed write is an error reply
leaving the previous snapshot and LASTSAVE standing, SAVE
does not move INFO's BGSAVE status fields, and nothing is
appended to the log. Not a pipeline op: the pipeline
carries writes only.
"""

import subprocess
import sys
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import save as client_save


def save_req(addr, **extra):
    msg = {"type": "client", "op": "save"}
    msg.update(extra)
    return client_request(addr, msg)


def persistence(addr):
    info = client_request(
        addr, {"type": "client", "op": "info",
               "sections": ["persistence"]})
    return info["sections"]["persistence"]


class TestSaveCluster(unittest.TestCase):
    def test_leader_save_compacts_synchronously(self):
        # Default threshold is far above a few writes, so
        # only the explicit SAVE can snapshot here.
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
            self.assertEqual(before["snapshot_index"], 0)
            self.assertEqual(before["rdb_last_save_time"], 0)
            last_log_before = leader._last_log_index()
            resp = save_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("save"), "OK", resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            self.assertEqual(resp.get("raft_role"), "leader", resp)
            # The reply is post-save: coverage already
            # includes everything applied when it ran, and
            # the file is already on disk — no waiting.
            self.assertGreater(resp.get("snapshot_index"), 0, resp)
            self.assertEqual(resp.get("snapshot_index"),
                             resp.get("last_applied"), resp)
            self.assertTrue(
                (leader.data_dir / "snapshot.json").exists())
            self.assertIsInstance(resp.get("lastsave"), int, resp)
            after = persistence(addr)
            self.assertEqual(after["rdb_last_save_time"],
                             resp["lastsave"])
            self.assertEqual(after["rdb_changes_since_last_save"],
                             leader.last_applied
                             - leader.snapshot_index)
            # SAVE is not a BGSAVE: INFO's BGSAVE fields do
            # not move for it.
            self.assertEqual(after["rdb_bgsave_in_progress"], 0)
            self.assertEqual(after["rdb_last_bgsave_status"],
                             "never")
            self.assertEqual(after["rdb_last_bgsave_time_sec"], -1)
            # LASTSAVE agrees with the stamp SAVE reported.
            lastsave = client_request(
                addr, {"type": "client", "op": "lastsave"})
            self.assertEqual(lastsave.get("lastsave"),
                             resp["lastsave"], lastsave)
            # Nothing was appended and the data still reads.
            self.assertEqual(leader._last_log_index(),
                             last_log_before)
            got = client_request(
                addr, {"type": "client", "op": "get",
                       "key": "k2"})
            self.assertEqual(got.get("value"), "v2", got)
            # A second SAVE with nothing new still rewrites
            # the snapshot at the same index, like Redis.
            resp = save_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("save"), "OK", resp)
            self.assertEqual(resp.get("snapshot_index"),
                             leader.snapshot_index, resp)
        finally:
            cluster.stop_all()

    def test_follower_save_is_node_local(self):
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
            resp = save_req(cluster.addrs[follower.id])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("save"), "OK", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            self.assertGreater(follower.snapshot_index, 0)
            self.assertTrue(
                (follower.data_dir / "snapshot.json").exists())
            # The leader's disk was not touched.
            self.assertEqual(leader.snapshot_index, 0)
            self.assertFalse(
                (leader.data_dir / "snapshot.json").exists())
        finally:
            cluster.stop_all()

    def test_arguments_error_and_bgsave_in_progress(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            # SAVE takes no arguments, as in Redis; an extra
            # field snapshots nothing.
            for resp in (save_req(addr, schedule=True),
                         save_req(addr, seconds=1)):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
                self.assertIn("takes no arguments",
                              resp.get("error", ""), resp)
            self.assertEqual(leader.snapshot_index, 0)
            self.assertFalse(
                (leader.data_dir / "snapshot.json").exists())
            # A BGSAVE in flight does not make SAVE an
            # error: the two serialize on the node lock and
            # both land.
            with leader.lock:
                leader._bgsave_in_progress = True
            try:
                resp = save_req(addr)
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("save"), "OK", resp)
                self.assertTrue(
                    (leader.data_dir / "snapshot.json").exists())
            finally:
                with leader.lock:
                    leader._bgsave_in_progress = False
        finally:
            cluster.stop_all()

    def test_unstarted_and_candidate_nodes_answer(self):
        cluster = Cluster(3)
        try:
            node = next(iter(cluster.nodes.values()))
            resp = node._on_save({})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("save"), "OK", resp)
            self.assertTrue(
                (node.data_dir / "snapshot.json").exists())
            self.assertIsInstance(resp.get("lastsave"), int, resp)
            self.assertEqual(node._on_lastsave({})["lastsave"],
                             resp["lastsave"])
            with node.lock:
                node.role = "candidate"
            resp = node._on_save(
                {"type": "client", "op": "save"})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("raft_role"), "candidate",
                             resp)
        finally:
            cluster.stop_all()

    def test_failed_save_leaves_snapshot_and_log_standing(self):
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
                resp = save_req(addr)
            finally:
                blocker.rmdir()
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertIn("save failed",
                          resp.get("error", ""), resp)
            self.assertEqual(resp.get("snapshot_index"), 0, resp)
            self.assertIsNone(resp.get("lastsave"), resp)
            self.assertEqual(leader.snapshot_index, 0)
            self.assertEqual(len(leader.log), log_before)
            self.assertFalse(
                (leader.data_dir / "snapshot.json").exists())
            lastsave = client_request(
                addr, {"type": "client", "op": "lastsave"})
            self.assertIsNone(lastsave.get("lastsave"), lastsave)
            # A failed SAVE is not a failed BGSAVE either.
            self.assertEqual(
                persistence(addr)["rdb_last_bgsave_status"],
                "never")
            # Unblocked, the next SAVE lands and the write
            # that was only in the log is in the snapshot.
            resp = save_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("save"), "OK", resp)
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
                resp = session.save()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("save"), "OK", resp)
                self.assertEqual(resp.get("node_id"), leader.id,
                                 resp)
                # SAVE moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline([{"op": "save"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower snapshots the
            # follower, not the leader.
            self.assertTrue(wait_for_key(follower, "b", "2"))
            resp = client_save(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("save"), "OK", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertGreater(follower.snapshot_index, 0)
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "save"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "OK")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
