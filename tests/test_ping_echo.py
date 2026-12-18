"""Tests for raftkv PING / ECHO (v0.158.0), Redis's
connection-liveness replies.

``ping`` with no message answers ``"PONG"``; ``ping
message`` and ``echo message`` answer the message back
verbatim. Both answer node-locally, like INFO and ROLE: a
follower reports itself instead of redirecting, and even an
unstarted / candidate node answers — a PONG proves that
node is up, not that it leads. Nothing is appended, and
neither is a pipeline op: the pipeline carries writes only.
"""

import subprocess
import sys
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import echo as client_echo
from raftkv.client import ping as client_ping


def ping_req(addr, message=None):
    msg = {"type": "client", "op": "ping"}
    if message is not None:
        msg["message"] = message
    return client_request(addr, msg)


def echo_req(addr, message=None):
    msg = {"type": "client", "op": "echo"}
    if message is not None:
        msg["message"] = message
    return client_request(addr, msg)


class TestPingEchoCluster(unittest.TestCase):
    def test_leader_pong_message_and_echo_nothing_logs(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            client_request(addr, {"type": "client", "op": "set",
                                  "key": "a", "value": "1"})
            log_before = len(leader.log)
            resp = ping_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("ping"), "PONG", resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            self.assertEqual(resp.get("raft_role"), "leader", resp)
            self.assertEqual(resp.get("leader_id"), leader.id, resp)
            self.assertEqual(resp.get("removed"), False, resp)
            # A message comes back verbatim instead of PONG,
            # empty string included.
            resp = ping_req(addr, "hello raft")
            self.assertEqual(resp.get("ping"), "hello raft", resp)
            resp = ping_req(addr, "")
            self.assertEqual(resp.get("ping"), "", resp)
            resp = echo_req(addr, "echo me")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("echo"), "echo me", resp)
            resp = echo_req(addr, "")
            self.assertEqual(resp.get("echo"), "", resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_follower_answers_itself_no_redirect(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            addr = cluster.addrs[follower.id]
            resp = ping_req(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("ping"), "PONG", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            resp = echo_req(addr, "from follower")
            self.assertEqual(resp.get("echo"), "from follower",
                             resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
        finally:
            cluster.stop_all()

    def test_malformed_appends_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            log_before = len(leader.log)
            # ECHO requires its message; non-strings are
            # client errors on both ops.
            for resp in (echo_req(addr),
                         ping_req(addr, 42),
                         echo_req(addr, ["x"]),
                         ping_req(addr, True)):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_unstarted_and_candidate_answer(self):
        # Liveness is about the process, not the role: a
        # node that has not started (and a candidate) still
        # answers, with raft_role telling the truth.
        cluster = Cluster(3)
        try:
            node = next(iter(cluster.nodes.values()))
            resp = node._on_ping_echo({}, "ping")
            self.assertEqual(resp.get("ping"), "PONG", resp)
            self.assertEqual(resp.get("raft_role"), "follower",
                             resp)
            with node.lock:
                node.role = "candidate"
            resp = node._on_ping_echo({"message": "hi"}, "echo")
            self.assertEqual(resp.get("echo"), "hi", resp)
            self.assertEqual(resp.get("raft_role"), "candidate",
                             resp)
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
                self.assertEqual(session.ping().get("ping"),
                                 "PONG")
                self.assertEqual(
                    session.ping("yo").get("ping"), "yo")
                self.assertEqual(
                    session.echo("yo").get("echo"), "yo")
                # Bad arguments answered locally.
                self.assertEqual(session.ping(42).get("status"),
                                 "error")
                self.assertEqual(session.echo(None).get("status"),
                                 "error")
                # Neither moves a watermark or spends an id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                replies = session.pipeline(
                    [{"op": "ping"}, {"op": "echo",
                                      "message": "x"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error", "error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module forms against a follower report the
            # follower, not the leader.
            resp = client_ping(follower_addr)
            self.assertEqual(resp.get("ping"), "PONG", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            resp = client_echo(follower_addr, "mod")
            self.assertEqual(resp.get("echo"), "mod", resp)
            self.assertEqual(client_echo(addr, None).get(
                "status"), "error")
            host, port = follower_addr
            for argv, expected in (
                    (["ping"], "PONG"),
                    (["ping", "cli hi"], "cli hi"),
                    (["echo", "cli echo"], "cli echo")):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, 0, out.stderr)
                self.assertEqual(out.stdout.strip(), expected,
                                 out.stdout)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
