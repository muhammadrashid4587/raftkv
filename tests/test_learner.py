"""Tests for non-voting learners (since v0.93.0).

A learner is a server that catches up through replication and serves
stale reads but never votes, never stands for election, and is never
counted toward a quorum — so a new node can warm up before it joins
the voting config. These spin up real nodes (real TCP transport, real
threads, real disk persistence) on localhost, so they exercise the
actual code paths rather than mocks.
"""

import time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.transport import send_rpc


def _set(addr, key, value):
    return client_request(addr, {"type": "client", "op": "set",
                                 "key": key, "value": value})


def _add_learner(addr, server_id, server_addr):
    return client_request(addr, {"type": "client", "op": "add_learner",
                                 "server_id": server_id,
                                 "addr": [server_addr[0], server_addr[1]]})


def _remove_learner(addr, server_id):
    return client_request(addr, {"type": "client", "op": "remove_learner",
                                 "server_id": server_id})


def _promote_learner(addr, server_id):
    return client_request(addr, {"type": "client", "op": "promote_learner",
                                 "server_id": server_id})


def _wait_for_learners(cluster, node_id, learners, timeout=5.0):
    """Poll a node's status until its learner set is ``learners``."""
    deadline = time.monotonic() + timeout
    want = sorted(learners)
    while time.monotonic() < deadline:
        got = (cluster.status(node_id).get("membership") or {}).get(
            "learners")
        if got is not None and sorted(got) == want:
            return True
        time.sleep(0.05)
    return False


class TestAddLearner(unittest.TestCase):
    def test_add_learner_catches_up_and_replicates(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            for i in range(5):
                self.assertEqual(
                    _set(cluster.addrs[leader.id], f"k{i}", f"v{i}").get("status"),
                    "ok")
            node4 = cluster.add_node("node4")
            resp = _add_learner(cluster.addrs[leader.id], "node4",
                                cluster.addrs["node4"])
            self.assertEqual(resp.get("status"), "ok", resp)
            # The learner caught up: it holds every key written before
            # the add, and every node's learner set names it — while
            # the voting config on every node is still the 3 voters.
            for i in range(5):
                self.assertTrue(wait_for_key(node4, f"k{i}", f"v{i}"),
                                f"node4 never caught up key k{i}")
            for nid in ("node1", "node2", "node3", "node4"):
                self.assertTrue(
                    _wait_for_learners(cluster, nid, ["node4"]),
                    f"{nid} learners are not [node4]: "
                    f"{cluster.status(nid).get('membership')}")
                self.assertTrue(
                    cluster.wait_for_config(
                        nid, ["node1", "node2", "node3"]),
                    f"{nid} config is not the 3-node config: "
                    f"{cluster.status(nid).get('config')}")
            # A write after the add replicates to the learner too.
            self.assertEqual(
                _set(cluster.addrs[leader.id], "after", "yes").get("status"),
                "ok")
            self.assertTrue(wait_for_key(node4, "after", "yes"))
        finally:
            cluster.stop_all()

    def test_learner_never_votes_or_stands_for_election(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(_wait_for_learners(cluster, "node4", ["node4"]),
                            "node4 never learned it is a learner")
            # A learner refuses both vote rounds outright, without
            # changing any state — no grant, and no term bump from a
            # higher-term request.
            term_before = node4.current_term
            vote = node4.handle_rpc({
                "type": "request_vote", "term": term_before + 1,
                "candidate_id": "node1",
                "last_log_index": node4._last_log_index(),
                "last_log_term": node4._last_log_term()})
            self.assertFalse(vote.get("vote_granted"), vote)
            self.assertEqual(node4.current_term, term_before)
            pre_vote = node4.handle_rpc({
                "type": "request_pre_vote", "term": term_before + 1,
                "candidate_id": "node1",
                "last_log_index": node4._last_log_index(),
                "last_log_term": node4._last_log_term()})
            self.assertFalse(pre_vote.get("pre_vote_granted"), pre_vote)
            self.assertEqual(node4.current_term, term_before)
            # Kill the leader: the two remaining voters elect a new
            # one, and the learner stays a follower throughout — it
            # never stands, even with no leader to hear from.
            cluster.stop_node(leader.id)
            new_leader = cluster.wait_for_leader()
            self.assertIn(new_leader.id, ("node1", "node2", "node3"))
            self.assertNotEqual(new_leader.id, "node4")
            deadline = time.monotonic() + 1.5
            while time.monotonic() < deadline:
                self.assertEqual(
                    cluster.status("node4").get("role"), "follower",
                    "learner left the follower role")
                time.sleep(0.05)
        finally:
            cluster.stop_all()

    def test_learner_ack_does_not_count_toward_commit(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(_wait_for_learners(cluster, "node4", ["node4"]))
            # Stop both followers: the leader plus the learner hold
            # the log, but a learner's ack is not a vote — 1 of 3
            # voters is no majority, so the write must not commit.
            # The server answers "timeout" after its 10s commit wait
            # plus the replication joins, so allow 20s client-side.
            followers = [n for n in ("node1", "node2", "node3")
                         if n != leader.id]
            for nid in followers:
                cluster.stop_node(nid)
            resp = client_request(
                cluster.addrs[leader.id],
                {"type": "client", "op": "set", "key": "quorum",
                 "value": "no"}, timeout=20.0)
            self.assertEqual(resp.get("status"), "timeout", resp)
            self.assertIsNone(node4.sm.get("quorum"))
        finally:
            cluster.stop_all()

    def test_learner_serves_stale_reads(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            self.assertEqual(
                _set(cluster.addrs[leader.id], "k", "v").get("status"), "ok")
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(wait_for_key(node4, "k", "v"))
            # A stale read sent straight to the learner is served
            # from its own state (no redirect to the leader), while
            # its follower lease is valid. The lease is short (100ms
            # against 50ms heartbeats), so retry briefly: a read
            # landing between heartbeats redirects instead.
            host, port = cluster.addrs["node4"]
            deadline = time.monotonic() + 2.0
            served = False
            while time.monotonic() < deadline:
                resp = send_rpc(host, port,
                                {"type": "client", "op": "get", "key": "k",
                                 "stale_ok": True}, timeout=5.0)
                if (resp or {}).get("status") == "ok":
                    self.assertEqual(resp.get("value"), "v")
                    served = True
                    break
                time.sleep(0.05)
            self.assertTrue(served, "learner never served the stale read")
        finally:
            cluster.stop_all()

    def test_add_learner_rejects_member_duplicate_and_unknown_remove(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            # A voting member cannot also be a learner.
            resp = _add_learner(cluster.addrs[leader.id], "node1",
                                cluster.addrs["node1"])
            self.assertEqual(resp.get("status"), "error", resp)
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(_wait_for_learners(cluster, "node4", ["node4"]))
            resp = _add_learner(cluster.addrs[leader.id], "node4",
                                cluster.addrs["node4"])
            self.assertEqual(resp.get("status"), "error", resp)
            # Removing a server that was never a learner is an error,
            # and a learner cannot be added as a voter either.
            resp = _remove_learner(cluster.addrs[leader.id], "node2")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = client_request(
                cluster.addrs[leader.id],
                {"type": "client", "op": "add_server", "server_id": "node4",
                 "addr": [cluster.addrs["node4"][0],
                          cluster.addrs["node4"][1]]})
            self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_remove_learner(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(_wait_for_learners(cluster, "node4", ["node4"]))
            resp = _remove_learner(cluster.addrs[leader.id], "node4")
            self.assertEqual(resp.get("status"), "ok", resp)
            # Every node drops the learner, and the cluster keeps
            # working: a write after the removal still commits.
            for nid in ("node1", "node2", "node3", "node4"):
                self.assertTrue(
                    _wait_for_learners(cluster, nid, []),
                    f"{nid} still lists a learner: "
                    f"{cluster.status(nid).get('membership')}")
            self.assertEqual(
                _set(cluster.addrs[leader.id], "after", "yes").get("status"),
                "ok")
            # The leader keeps replicating to the ex-learner until it
            # has applied its own removal, so one in-flight write may
            # still land there — but once the leader drops it from
            # its peers, no later write ever reaches it.
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if "node4" not in (cluster.status(leader.id).get("peers")
                                   or []):
                    break
                time.sleep(0.05)
            self.assertNotIn("node4",
                             cluster.status(leader.id).get("peers") or [],
                             "leader never stopped replicating to node4")
            self.assertEqual(
                _set(cluster.addrs[leader.id], "after2", "yes2").get("status"),
                "ok")
            time.sleep(0.5)
            self.assertIsNone(node4.sm.get("after2"))
        finally:
            cluster.stop_all()

    def test_learner_survives_restart(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            self.assertEqual(
                _set(cluster.addrs[leader.id], "k", "v").get("status"), "ok")
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(wait_for_key(node4, "k", "v"))
            # Restart the learner: it comes back a learner (the set
            # is persisted) and catches up again.
            cluster.stop_node("node4")
            node4 = cluster.restart_node("node4")
            self.assertTrue(_wait_for_learners(cluster, "node4", ["node4"]),
                            "restarted node4 is not a learner any more")
            self.assertTrue(wait_for_key(node4, "k", "v"))
            self.assertEqual(
                _set(cluster.addrs[leader.id], "k2", "v2").get("status"),
                "ok")
            self.assertTrue(wait_for_key(node4, "k2", "v2"))
        finally:
            cluster.stop_all()

    def test_learner_adopts_learners_from_snapshot(self):
        cluster = Cluster(3, snapshot_threshold=10)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            for i in range(5):
                self.assertEqual(
                    _set(cluster.addrs[leader.id], f"k{i}", f"v{i}").get("status"),
                    "ok")
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(wait_for_key(node4, "k4", "v4"))
            # Stop the learner, then write past the snapshot threshold
            # so the leader compacts away the prefix the learner
            # holds: on restart the learner must catch up through a
            # snapshot, and the snapshot carries the learner set.
            cluster.stop_node("node4")
            for i in range(5, 30):
                self.assertEqual(
                    _set(cluster.addrs[leader.id], f"k{i}", f"v{i}").get("status"),
                    "ok")
            node4 = cluster.restart_node("node4")
            self.assertTrue(wait_for_key(node4, "k29", "v29", timeout=10.0),
                            "learner never caught up through the snapshot")
            self.assertTrue(_wait_for_learners(cluster, "node4", ["node4"]),
                            "learner lost its learner status to a snapshot")
            self.assertTrue(
                cluster.wait_for_config(
                    "node4", ["node1", "node2", "node3"]),
                "learner adopted the wrong voting config from a snapshot")
        finally:
            cluster.stop_all()


class TestPromoteLearner(unittest.TestCase):
    def test_promote_learner_joins_voting_config(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            for i in range(5):
                self.assertEqual(
                    _set(cluster.addrs[leader.id], f"k{i}", f"v{i}").get("status"),
                    "ok")
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(wait_for_key(node4, "k4", "v4"))
            resp = _promote_learner(cluster.addrs[leader.id], "node4")
            self.assertEqual(resp.get("status"), "ok", resp)
            # The promotion is one first-class joint transition, not
            # a remove-learner plus an add-server: the leader's log
            # holds a single joint entry naming the promotion, and
            # no remove_learner entry for node4 at all.
            joint = [e for e in leader.log
                     if e["command"].get("op") == "joint_config"]
            self.assertEqual(len(joint), 1, leader.log)
            self.assertEqual(joint[0]["command"].get("change_op"),
                             "promote_learner", joint[0])
            self.assertEqual(
                [e for e in leader.log
                 if e["command"].get("op") == "remove_learner"], [])
            # Every node now votes node4 and lists no learners, and
            # a write after the promotion replicates to it as a voter.
            for nid in ("node1", "node2", "node3", "node4"):
                self.assertTrue(
                    cluster.wait_for_config(
                        nid, ["node1", "node2", "node3", "node4"]),
                    f"{nid} config is not the 4-node config: "
                    f"{cluster.status(nid).get('config')}")
                self.assertTrue(
                    _wait_for_learners(cluster, nid, []),
                    f"{nid} still lists a learner: "
                    f"{cluster.status(nid).get('membership')}")
            self.assertEqual(
                _set(cluster.addrs[leader.id], "after", "yes").get("status"),
                "ok")
            self.assertTrue(wait_for_key(node4, "after", "yes"))
        finally:
            cluster.stop_all()

    def test_promoted_learner_votes(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertEqual(
                _promote_learner(cluster.addrs[leader.id], "node4").get("status"),
                "ok")
            self.assertTrue(cluster.wait_for_config(
                "node4", ["node1", "node2", "node3", "node4"]))
            # Kill the leader: a majority of the 4 voters is 3, so
            # the three survivors must all vote for the candidate —
            # if the promoted node could not vote, no leader could
            # be elected at all.
            cluster.stop_node(leader.id)
            new_leader = cluster.wait_for_leader()
            self.assertIn(new_leader.id,
                          ("node1", "node2", "node3", "node4"))
            self.assertEqual(
                _set(cluster.addrs[new_leader.id], "k", "v").get("status"),
                "ok")
            self.assertTrue(wait_for_key(node4, "k", "v"))
        finally:
            cluster.stop_all()

    def test_promote_rejects_non_learner(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            # A voting member is not a learner, and neither is a
            # server that was never added.
            resp = _promote_learner(cluster.addrs[leader.id], "node2")
            self.assertEqual(resp.get("status"), "error", resp)
            resp = _promote_learner(cluster.addrs[leader.id], "node5")
            self.assertEqual(resp.get("status"), "error", resp)
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertEqual(
                _promote_learner(cluster.addrs[leader.id], "node4").get("status"),
                "ok")
            # Promoting it again is an error: it is a voter now.
            resp = _promote_learner(cluster.addrs[leader.id], "node4")
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertTrue(cluster.wait_for_config(
                "node1", ["node1", "node2", "node3", "node4"]))
        finally:
            cluster.stop_all()

    def test_promote_down_learner_fails_and_learner_survives(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertTrue(_wait_for_learners(cluster, "node4", ["node4"]))
            # Stop the learner, then write past it: the promotion's
            # catch-up target is past what it holds, so the promote
            # times out — and the learner stays a learner, still
            # replicating once it is back.
            cluster.stop_node("node4")
            self.assertEqual(
                _set(cluster.addrs[leader.id], "past", "it").get("status"),
                "ok")
            resp = _promote_learner(cluster.addrs[leader.id], "node4")
            self.assertEqual(resp.get("status"), "error", resp)
            self.assertIn("catch up", resp.get("error") or "", resp)
            for nid in ("node1", "node2", "node3"):
                self.assertTrue(
                    _wait_for_learners(cluster, nid, ["node4"]),
                    f"{nid} dropped the learner after a failed promote")
                self.assertTrue(
                    cluster.wait_for_config(
                        nid, ["node1", "node2", "node3"]),
                    f"{nid} config changed after a failed promote")
            node4 = cluster.restart_node("node4")
            self.assertTrue(wait_for_key(node4, "past", "it", timeout=10.0),
                            "learner never caught up after restart")
            self.assertEqual(
                _promote_learner(cluster.addrs[leader.id], "node4").get("status"),
                "ok")
            self.assertTrue(cluster.wait_for_config(
                "node4", ["node1", "node2", "node3", "node4"]))
        finally:
            cluster.stop_all()

    def test_promoted_learner_survives_restart(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            self.assertEqual(
                _set(cluster.addrs[leader.id], "k", "v").get("status"), "ok")
            node4 = cluster.add_node("node4")
            self.assertEqual(
                _add_learner(cluster.addrs[leader.id], "node4",
                             cluster.addrs["node4"]).get("status"), "ok")
            self.assertEqual(
                _promote_learner(cluster.addrs[leader.id], "node4").get("status"),
                "ok")
            self.assertTrue(cluster.wait_for_config(
                "node4", ["node1", "node2", "node3", "node4"]))
            # Restart the promoted node: it comes back a voter (the
            # config is persisted), not a learner, and keeps serving.
            cluster.stop_node("node4")
            node4 = cluster.restart_node("node4")
            self.assertTrue(cluster.wait_for_config(
                "node4", ["node1", "node2", "node3", "node4"]),
                "restarted node4 lost its voter status")
            self.assertTrue(_wait_for_learners(cluster, "node4", []),
                            "restarted node4 came back a learner")
            self.assertTrue(wait_for_key(node4, "k", "v"))
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
