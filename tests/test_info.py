"""Tests for raftkv INFO (v0.156.0), a Redis-shaped
server/cluster info reply over a node's own state.

``info [section ...]`` answers node-locally, like Redis: any
node reports itself — a follower says ``role:slave`` with its
own commit index instead of redirecting — in server,
replication, persistence, keyspace, cluster, and
commandstats sections,
the fields this store can fill honestly (no clients/memory/
cpu numbers are invented). The reply carries ``info`` (the
Redis text form) plus ``sections`` (the same fields
structured). Nothing is appended, and it is not a pipeline
op: the pipeline carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv import __version__
from raftkv.client import Session
from raftkv.client import info as client_info


def info_req(addr, **extra):
    msg = {"type": "client", "op": "info"}
    msg.update(extra)
    return client_request(addr, msg)


def set_key(addr, key, value):
    return client_request(addr, {"type": "client", "op": "set",
                                 "key": key, "value": value})


class TestInfoCluster(unittest.TestCase):
    def test_leader_reports_all_sections_nothing_logs(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            set_key(addr, "a", "1")
            set_key(addr, "b", "2")
            log_before = len(leader.log)
            # A committed write only proves a majority; poll
            # INFO itself until both followers report lag 0.
            deadline = time.monotonic() + 5.0
            while True:
                resp = info_req(addr)
                replication = (resp.get("sections") or {}).get(
                    "replication") or {}
                if all(replication.get(f"slave{i}", "")
                       .endswith(",lag=0") for i in (0, 1)):
                    break
                if time.monotonic() > deadline:
                    self.fail(f"followers never caught up: {resp}")
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), leader.id, resp)
            sections = resp.get("sections") or {}
            self.assertEqual(
                list(sections),
                ["server", "replication", "persistence",
                 "keyspace", "cluster", "commandstats",
                 "errorstats"], resp)
            server = sections["server"]
            self.assertEqual(server["raftkv_version"],
                             __version__, resp)
            self.assertEqual(server["node_id"], leader.id, resp)
            self.assertEqual(server["raft_role"], "leader", resp)
            self.assertEqual(server["tcp_port"], addr[1], resp)
            self.assertGreaterEqual(
                server["uptime_in_seconds"], 0, resp)
            replication = sections["replication"]
            self.assertEqual(replication["role"], "master", resp)
            self.assertEqual(replication["connected_slaves"], 2,
                             resp)
            self.assertEqual(replication["leader_id"],
                             leader.id, resp)
            self.assertEqual(replication["current_term"],
                             leader.current_term, resp)
            self.assertEqual(replication["commit_index"],
                             leader.commit_index, resp)
            self.assertEqual(replication["last_log_index"],
                             leader.commit_index, resp)
            # One slaveN line per follower, caught up: lag 0.
            for i in (0, 1):
                line = replication[f"slave{i}"]
                self.assertIn("match_index=", line, resp)
                self.assertTrue(line.endswith(",lag=0"),
                                (line, resp))
            persistence = sections["persistence"]
            self.assertEqual(persistence["aof_enabled"], 1, resp)
            self.assertEqual(persistence["durable_index"],
                             leader.commit_index, resp)
            self.assertEqual(persistence["log_length"],
                             len(leader.log), resp)
            self.assertGreaterEqual(
                persistence["group_commit_fsyncs"], 1, resp)
            self.assertEqual(sections["keyspace"]["db0"],
                             "keys=2,expires=0", resp)
            cluster_section = sections["cluster"]
            self.assertEqual(cluster_section["cluster_enabled"],
                             1, resp)
            self.assertEqual(cluster_section["cluster_size"], 3,
                             resp)
            self.assertEqual(
                cluster_section["membership_phase"], "stable",
                resp)
            self.assertEqual(cluster_section["removed"], 0, resp)
            # The text form is the same fields, Redis-shaped.
            text = resp.get("info") or ""
            self.assertIn("# Server\r\n", text, resp)
            self.assertIn(f"raftkv_version:{__version__}\r\n",
                          text, resp)
            self.assertIn("# Replication\r\nrole:master\r\n",
                          text, resp)
            self.assertIn("# Keyspace\r\ndb0:keys=2,expires=0",
                          text, resp)
            self.assertEqual(len(leader.log), log_before)
        finally:
            cluster.stop_all()

    def test_follower_reports_itself_no_redirect(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            set_key(cluster.addrs[leader.id], "a", "1")
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = info_req(cluster.addrs[follower.id])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            sections = resp.get("sections") or {}
            self.assertEqual(sections["server"]["raft_role"],
                             "follower", resp)
            replication = sections["replication"]
            self.assertEqual(replication["role"], "slave", resp)
            self.assertEqual(replication["connected_slaves"], 0,
                             resp)
            self.assertEqual(replication["leader_id"],
                             leader.id, resp)
            self.assertEqual(
                replication["master_port"],
                cluster.addrs[leader.id][1], resp)
            self.assertNotIn("slave0", replication, resp)
        finally:
            cluster.stop_all()

    def test_section_filtering_and_unknown(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = info_req(addr, sections=["replication"])
            self.assertEqual(list(resp.get("sections") or {}),
                             ["replication"], resp)
            self.assertNotIn("# Server", resp.get("info") or "",
                             resp)
            # Case-insensitive, canonical order, duplicates
            # collapse.
            resp = info_req(
                addr, sections=["KEYSPACE", "Server", "server"])
            self.assertEqual(list(resp.get("sections") or {}),
                             ["server", "keyspace"], resp)
            # all / default mean every section, as in Redis.
            for name in ("all", "default"):
                resp = info_req(addr, sections=[name])
                self.assertEqual(
                    len(resp.get("sections") or {}), 7, resp)
            # An unknown section matches nothing: empty reply,
            # still ok, as in Redis.
            resp = info_req(addr, sections=["memory"])
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("sections"), {}, resp)
            self.assertEqual(resp.get("info"), "", resp)
            # Unknown mixed with known: the known still answers.
            resp = info_req(addr,
                            sections=["memory", "cluster"])
            self.assertEqual(list(resp.get("sections") or {}),
                             ["cluster"], resp)
        finally:
            cluster.stop_all()

    def test_bad_args_append_nothing(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            set_key(addr, "a", "1")
            log_before = len(leader.log)
            for resp in (
                    info_req(addr, sections="server"),
                    info_req(addr, sections=[1]),
                    info_req(addr, sections=[None]),
                    info_req(addr, sections=3)):
                self.assertEqual(resp.get("status"), "error",
                                 resp)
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
            with Session(addr) as session:
                session.set("a", "1")
                watermark = session.last_write_index
                resp = session.info()
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(
                    resp["sections"]["replication"]["role"],
                    "master", resp)
                resp = session.info("keyspace")
                self.assertEqual(list(resp.get("sections") or {}),
                                 ["keyspace"], resp)
                resp = session.info(["server", "cluster"])
                self.assertEqual(list(resp.get("sections") or {}),
                                 ["server", "cluster"], resp)
                # INFO moves no watermark and spends no id.
                self.assertEqual(session.last_write_index,
                                 watermark)
                self.assertEqual(session.info(3).get("status"),
                                 "error")
                self.assertEqual(
                    session.info([1]).get("status"), "error")
                replies = session.pipeline([{"op": "info"}])
                self.assertEqual(
                    [r.get("status") for r in replies],
                    ["error"], replies)
                self.assertEqual(
                    session.set("b", "2").get("status"), "ok")
            # Module form against a follower reports the
            # follower, not the leader it would redirect to.
            resp = client_info(follower_addr, "replication")
            self.assertEqual(resp.get("node_id"), follower.id,
                             resp)
            self.assertEqual(
                resp["sections"]["replication"]["role"],
                "slave", resp)
            self.assertEqual(client_info(addr, 3).get("status"),
                             "error")
            host, port = follower_addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "info"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("# Server", out.stdout)
            self.assertIn("role:slave", out.stdout)
            self.assertIn("# Keyspace", out.stdout)
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "info", "replication"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("# Replication", out.stdout)
            self.assertNotIn("# Server", out.stdout)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
