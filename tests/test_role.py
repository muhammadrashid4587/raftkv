"""Tests for raftkv ROLE (v0.157.0), Redis's compact
replication reply over a node's own state.

``role`` answers node-locally, like INFO: a leader answers
``["master", last_log_index, [[host, port, match_index],
...]]`` and any other node ``["slave", leader_host,
leader_port, state, last_log_index]``, log indexes as the
offsets. A follower reports itself instead of redirecting;
a candidate (Redis has none) answers slave/connect with
``raft_role`` telling the truth. Nothing is appended, and
it is not a pipeline op: the pipeline carries writes only.
"""

import json
import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import role as client_role


def role_req(addr):
    return client_request(addr, {"type": "client", "op": "role"})


def set_key(addr, key, value):
    return client_request(addr, {"type": "client", "op": "set",
                                 "key": key, "value": value})


class TestRoleCluster(unittest.TestCase):
    def test_leader_master_shape_nothing_logs(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            set_key(addr, "a", "1")
            set_key(addr, "b", "2")
            log_before = len(leader.log)
            # A committed write only proves a majority; poll
            # ROLE itself until both replicas report the
            # leader's offset.
            deadline = time.monotonic() + 5.0
            while True:
                resp = role_req(addr)
                role = resp.get("role") or []
                if (len(role) == 3 and len(role[2]) == 2
                        and all(r[2] == role[1]
                                for r in role[2])):
                    break
                if time.monotonic() > deadline:
                    self.fail(f"replicas never caught up: {resp}")
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            self.assertEqual(resp.get("raft_role"), "leader", resp)
            self.assertEqual(resp.get("leader_id"), leader.id, resp)
            self.assertEqual(resp.get("removed"), False, resp)
            offset = role[1]
            self.assertEqual(role[0], "master", resp)
            self.assertEqual(offset, leader.commit_index, resp)
            self.assertEqual(resp.get("commit_index"), offset,
                             resp)
            # One [host, port, match_index] triple per
            # follower, sorted peer order, caught up.
            follower_addrs = sorted(
                cluster.addrs[n.id]
                for n in cluster.nodes.values()
                if n is not leader)
            # Sorted by peer id, which need not be port
            # order: compare as sets of (host, port).
            self.assertEqual(
                sorted((r[0], r[1]) for r in role[2]),
                follower_addrs, resp)
            peer_ids = sorted(p for p in cluster.nodes
                              if p != leader.id)
            for triple, peer_id in zip(role[2], peer_ids):
                host, port = cluster.addrs[peer_id]
                self.assertEqual(triple, [host, port, offset],
                                 resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_follower_slave_shape_no_redirect(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            set_key(cluster.addrs[leader.id], "a", "1")
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            # Poll until the follower holds the committed
            # entry, so its offset is the leader's.
            deadline = time.monotonic() + 5.0
            while True:
                resp = role_req(cluster.addrs[follower.id])
                role = resp.get("role") or []
                if len(role) == 5 and role[4] >= 1:
                    break
                if time.monotonic() > deadline:
                    self.fail(f"follower never caught up: {resp}")
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            self.assertEqual(resp.get("leader_id"), leader.id,
                             resp)
            host, port = cluster.addrs[leader.id]
            self.assertEqual(role[0], "slave", resp)
            self.assertEqual(role[1], host, resp)
            self.assertEqual(role[2], port, resp)
            self.assertEqual(role[3], "connected", resp)
            self.assertGreaterEqual(role[4], 1, resp)
        finally:
            cluster.stop_all()

    def test_no_leader_and_candidate_answer_connect(self):
        # An unstarted node knows no leader; a candidate
        # knows none either. Both answer slave/connect
        # rather than inventing a master, and raft_role
        # distinguishes them.
        cluster = Cluster(3)
        try:
            node = next(iter(cluster.nodes.values()))
            resp = node._on_role({})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("role"),
                             ["slave", "", 0, "connect", 0],
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            self.assertEqual(resp.get("leader_id"), "", resp)
            with node.lock:
                node.role = "candidate"
            resp = node._on_role({})
            self.assertEqual(resp.get("role"),
                             ["slave", "", 0, "connect", 0],
                             resp)
            self.assertEqual(resp.get("raft_role"), "candidate",
                             resp)
        finally:
            cluster.stop_all()

    def test_single_node_master_no_replicas(self):
        cluster = Cluster(1)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            resp = role_req(cluster.addrs[leader.id])
            self.assertEqual(resp.get("status"), "ok", resp)
            role = resp.get("role") or []
            self.assertEqual(role[0], "master", resp)
            self.assertEqual(role[2], [], resp)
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
                resp = session.role()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp["role"][0], "master", resp)
                self.assertEqual(len(resp["role"][2]), 2, resp)
                # ROLE moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline([{"op": "role"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower reports the
            # follower, not the leader it would redirect to.
            resp = client_role(follower_addr)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp["role"][0], "slave", resp)
            self.assertEqual(resp["role"][3], "connected", resp)
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "role"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(printed[0], "slave", out.stdout)
            self.assertEqual(printed[2],
                             cluster.addrs[leader.id][1],
                             out.stdout)
            self.assertEqual(printed[3], "connected",
                             out.stdout)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "role"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            printed = json.loads(out.stdout)
            self.assertEqual(printed[0], "master", out.stdout)
            self.assertEqual(len(printed[2]), 2, out.stdout)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
