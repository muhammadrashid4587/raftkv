"""Tests for raftkv LASTSAVE (v0.160.0), Redis's
last-successful-snapshot timestamp.

``lastsave`` answers Unix seconds when the answering node
last successfully wrote its snapshot.json, or None when it
never has — no fabricated start time. It is node-local,
like INFO, ROLE, PING / ECHO, and TIME: a follower reports
its own snapshot instead of redirecting, and even an
unstarted / candidate node answers. Writes after the
snapshot sit in the fsynced log, so LASTSAVE measures
compaction freshness, not write durability. Nothing is
appended, no snapshot is triggered, and it is not a
pipeline op: the pipeline carries writes only.
"""

import json
import subprocess
import sys
import time as wall_time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import lastsave as client_lastsave
from raftkv.raft import RaftNode
from raftkv.store import KVStore


def lastsave_req(addr, **extra):
    msg = {"type": "client", "op": "lastsave"}
    msg.update(extra)
    return client_request(addr, msg)


def wait_for_snapshot(node, timeout=5.0):
    deadline = wall_time.monotonic() + timeout
    while wall_time.monotonic() < deadline:
        if node.snapshot_index > 0:
            return True
        wall_time.sleep(0.02)
    return False


class TestLastsaveCluster(unittest.TestCase):
    def test_no_snapshot_yet_answers_none_nothing_logs(self):
        # Default threshold is far above a few writes, so no
        # node snapshots: LASTSAVE must say None plainly
        # rather than inventing a save time, on the leader
        # and on a follower answering for itself alike.
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            log_before = len(leader.log)
            resp = lastsave_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("lastsave"), resp)
            self.assertEqual(resp.get("snapshot_index"), 0, resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            self.assertEqual(resp.get("raft_role"), "leader", resp)
            self.assertEqual(resp.get("removed"), False, resp)
            # The write is durable in the log even with no
            # snapshot: durable_index is past snapshot_index.
            self.assertGreater(resp.get("durable_index"), 0, resp)
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = lastsave_req(cluster.addrs[follower.id])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("lastsave"), resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            # INFO's persistence section agrees: 0 = never.
            info = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["persistence"]})
            persistence = info["sections"]["persistence"]
            self.assertEqual(
                persistence["rdb_last_save_time"], 0, info)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_snapshot_stamps_fresh_time_per_node(self):
        cluster = Cluster(3, snapshot_threshold=10)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            before = wall_time.time()
            for i in range(15):
                resp = client_request(
                    addr, {"type": "client", "op": "set",
                           "key": f"s{i}", "value": f"v{i}"})
                self.assertEqual(resp.get("status"), "ok", resp)
            for node in cluster.nodes.values():
                self.assertTrue(wait_for_key(node, "s14", "v14"))
                self.assertTrue(wait_for_snapshot(node),
                                f"{node.id} never snapshotted")
                resp = lastsave_req(cluster.addrs[node.id])
                after = wall_time.time()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertIsInstance(resp.get("lastsave"), int,
                                      resp)
                self.assertGreaterEqual(resp["lastsave"],
                                        int(before) - 1, resp)
                self.assertLessEqual(resp["lastsave"],
                                     int(after) + 1, resp)
                self.assertEqual(resp.get("node_id"), node.id,
                                 resp)
                self.assertEqual(resp.get("snapshot_index"),
                                 node.snapshot_index, resp)
                self.assertGreater(resp["snapshot_index"], 0,
                                   resp)
                # The stamp is the snapshot file's own mtime.
                mtime = int((node.data_dir / "snapshot.json")
                            .stat().st_mtime)
                self.assertEqual(resp["lastsave"], mtime, resp)
            # INFO carries the same stamp under Redis's name.
            info = client_request(
                addr, {"type": "client", "op": "info",
                       "sections": ["persistence"]})
            persistence = info["sections"]["persistence"]
            resp = lastsave_req(addr)
            self.assertEqual(persistence["rdb_last_save_time"],
                             resp["lastsave"], info)
            self.assertEqual(
                persistence["rdb_changes_since_last_save"],
                leader.last_applied - leader.snapshot_index,
                info)
        finally:
            cluster.stop_all()

    def test_restart_seeds_from_snapshot_file(self):
        cluster = Cluster(3, snapshot_threshold=10)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for i in range(12):
                client_request(addr, {"type": "client",
                                      "op": "set",
                                      "key": f"s{i}",
                                      "value": f"v{i}"})
            victim = next(n for n in cluster.nodes.values()
                          if n is not leader)
            self.assertTrue(wait_for_key(victim, "s11", "v11"))
            self.assertTrue(wait_for_snapshot(victim))
            stamp = lastsave_req(
                cluster.addrs[victim.id])["lastsave"]
            self.assertIsInstance(stamp, int)
            for node_id in list(cluster.nodes):
                cluster.stop_node(node_id)
            # Reloaded alone, unstarted: LASTSAVE still
            # reports the snapshot it resumed from, seeded
            # from the file, and a candidate answers too.
            peers = {p: cluster.addrs[p] for p in cluster.nodes
                     if p != victim.id}
            node = RaftNode(victim.id, peers,
                            cluster.base / victim.id, KVStore(),
                            snapshot_threshold=10)
            resp = node._on_lastsave({})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lastsave"), stamp, resp)
            self.assertGreater(resp.get("snapshot_index"), 0,
                               resp)
            with node.lock:
                node.role = "candidate"
            resp = node._on_lastsave(
                {"type": "client", "op": "lastsave"})
            self.assertEqual(resp.get("lastsave"), stamp, resp)
            self.assertEqual(resp.get("raft_role"), "candidate",
                             resp)
        finally:
            cluster.stop_all()

    def test_failed_snapshot_write_never_stamps(self):
        # Only a snapshot that actually lands counts: a write
        # that fails before the atomic replace leaves the
        # previous timestamp (here, never) standing.
        cluster = Cluster(3)
        try:
            node = next(iter(cluster.nodes.values()))
            self.assertIsNone(node._on_lastsave({})["lastsave"])
            # Block the temp file with a directory so the
            # snapshot write fails before any replace.
            blocker = node.data_dir / "snapshot.json.tmp"
            blocker.mkdir()
            try:
                with node.lock:
                    with self.assertRaises(OSError):
                        node._write_snapshot_file()
            finally:
                blocker.rmdir()
            self.assertIsNone(node._on_lastsave({})["lastsave"])
            self.assertFalse(
                (node.data_dir / "snapshot.json").exists())
        finally:
            cluster.stop_all()

    def test_arguments_are_an_error_and_append_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            log_before = len(leader.log)
            # LASTSAVE takes no arguments, as in Redis.
            for resp in (lastsave_req(addr, message="x"),
                         lastsave_req(addr, seconds=1)):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3, snapshot_threshold=10)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            follower_addr = cluster.addrs[follower.id]
            with Session(addr) as session:
                for i in range(15):
                    session.set(f"s{i}", f"v{i}")
                watermark = session.last_write_index
                self.assertTrue(wait_for_snapshot(leader))
                resp = session.lastsave()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertIsInstance(resp.get("lastsave"), int,
                                      resp)
                self.assertEqual(resp.get("node_id"), leader.id,
                                 resp)
                # LASTSAVE moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline([{"op": "lastsave"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower reports the
            # follower's snapshot, not the leader's.
            self.assertTrue(wait_for_key(follower, "s14", "v14"))
            self.assertTrue(wait_for_snapshot(follower))
            resp = client_lastsave(follower_addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsInstance(resp.get("lastsave"), int, resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "lastsave"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertIsInstance(printed, int, out.stdout)
            self.assertAlmostEqual(printed, wall_time.time(),
                                   delta=30)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
