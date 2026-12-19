"""Tests for raftkv HOTKEYS (v0.175.0).

``hotkeys`` answers the most-accessed keys by LFU
frequency — redis-cli ``--hotkeys`` as one read instead
of a client-side SCAN walk calling OBJECT FREQ per key,
the access-ranked sibling of BIGKEYS / MEMKEYS: ``keys``
plus ``hot``, at most ten entries hottest first
(``key`` / ``freq`` / ``type``), only keys above the
counter's initial 5 named, ties to the smallest key
name. The counters are node-local access metadata,
never replicated, exactly as OBJECT FREQ's are, so the
leader ranks by its reads plus every applied write and
a follower lease by that follower's accesses. Not a
pipeline op: the pipeline carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import hotkeys as client_hotkeys
from raftkv.store import KVStore


def hotkeys(addr, **extra):
    msg = {"type": "client", "op": "hotkeys"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def heat(store, key, times):
    """Note ``times`` accesses deterministically: a draw
    of 0.0 always beats the logarithmic probability, so
    each note raises the counter by exactly one."""
    base = store._access[key][0]
    for i in range(times):
        store.note_access(key, now=base + 1 + i, rand=0.0)


class TestHotkeysStore(unittest.TestCase):
    def test_empty_baseline_ranking_types_ties(self):
        store = KVStore()
        self.assertEqual(store.hotkeys(),
                         {"keys": 0, "hot": []})
        store.apply({"op": "set", "key": "cold",
                     "value": "v"})
        store.apply({"op": "set", "key": "hot",
                     "value": "v"})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f1", "v"]]})
        store.apply({"op": "geoadd", "key": "g",
                     "members": [[0.0, 0.0, "place"]]})
        store.apply({"op": "pfadd", "key": "pf",
                     "elements": ["a"]})
        # Created but never accessed: every counter sits
        # at the initial 5 and nothing is hot yet.
        report = store.hotkeys()
        self.assertEqual(report["keys"], 5)
        self.assertEqual(report["hot"], [])
        heat(store, "hot", 3)   # freq 8
        heat(store, "h", 1)     # freq 6
        heat(store, "g", 1)     # freq 6, a zset to TYPE
        heat(store, "pf", 2)    # freq 7, a string to TYPE
        report = store.hotkeys()
        self.assertEqual(
            report["hot"],
            [{"key": "hot", "freq": 8, "type": "string"},
             {"key": "pf", "freq": 7, "type": "string"},
             # The freq-6 tie breaks to the smallest
             # key name, whatever the insertion order.
             {"key": "g", "freq": 6, "type": "zset"},
             {"key": "h", "freq": 6, "type": "hash"}])
        # Each named freq agrees with OBJECT FREQ.
        for entry in report["hot"]:
            self.assertEqual(
                entry["freq"],
                store.object_freq(entry["key"]), entry)
        # Deleting the hottest promotes the runner-up;
        # the cold key is still not named.
        store.apply({"op": "del", "keys": ["hot"]})
        self.assertEqual(
            [e["key"] for e in store.hotkeys()["hot"]],
            ["pf", "g", "h"])

    def test_limit_is_ten_hottest(self):
        store = KVStore()
        for i in range(12):
            key = f"k{i:02d}"
            store.apply({"op": "set", "key": key,
                         "value": "v"})
            heat(store, key, i + 1)  # freq 6 + i
        report = store.hotkeys()
        self.assertEqual(report["keys"], 12)
        self.assertEqual(len(report["hot"]), 10)
        self.assertEqual(report["hot"][0],
                         {"key": "k11", "freq": 17,
                          "type": "string"})
        self.assertEqual(report["hot"][-1]["key"], "k02")

    def test_decay_no_access_missing_entry_non_string(self):
        store = KVStore()
        store.apply({"op": "set", "key": "hot",
                     "value": "v"})
        heat(store, "hot", 3)   # freq 8
        base = store._access["hot"][2]
        last_access = store._access["hot"][0]
        # Two idle minutes decay the counter by two,
        # exactly as OBJECT FREQ answers it, and the
        # scan notes no access: last-access is unmoved
        # and a repeat scan at the same instant agrees.
        report = store.hotkeys(now=base + 121)
        self.assertEqual(report["hot"],
                         [{"key": "hot", "freq": 6,
                           "type": "string"}])
        self.assertEqual(
            report["hot"][0]["freq"],
            store.object_freq("hot", now=base + 121))
        self.assertEqual(store.hotkeys(now=base + 121),
                         report)
        self.assertEqual(store._access["hot"][0],
                         last_access)
        # Long enough idle and it decays out of the
        # list entirely, back through the baseline.
        self.assertEqual(
            store.hotkeys(now=base + 100000)["hot"], [])
        # A key with no access entry counts as baseline:
        # not named, and the scan creates no entry.
        store._data["hand"] = "v"
        store._keys.append("hand")
        self.assertNotIn(
            "hand",
            [e["key"] for e in store.hotkeys()["hot"]])
        self.assertNotIn("hand", store._access)
        store._data["bad"] = 123
        with self.assertRaises(TypeError):
            store.hotkeys()


class TestHotkeysCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = hotkeys(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp["hotkeys"],
                             {"keys": 0, "hot": []})
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "set", key="cold", value="v")
            write(addr, "set", key="hot", value="v")
            # One read past creation raises the counter
            # 5 -> 6 deterministically (probability 1).
            write(addr, "get", key="hot")
            # A second write notes access the same way.
            write(addr, "set", key="warm", value="v")
            write(addr, "set", key="warm", value="v2")
            write(addr, "hset", key="h",
                  pairs=[["f1", "v"]])
            write(addr, "hget", key="h", field="f1")
            resp = hotkeys(addr)
            report = resp.get("hotkeys", {})
            self.assertEqual(report.get("keys"), 4, resp)
            # All freq 6, ties to the smallest name; the
            # untouched cold key is not named.
            self.assertEqual(
                report.get("hot"),
                [{"key": "h", "freq": 6, "type": "hash"},
                 {"key": "hot", "freq": 6,
                  "type": "string"},
                 {"key": "warm", "freq": 6,
                  "type": "string"}], resp)
            # HOTKEYS takes no arguments; an extra field
            # or bad read params are client errors, and
            # the scans themselves note no access.
            for extra in ({"key": "hot"},
                          {"count": 5},
                          {"min_commit_index": -1}):
                resp = hotkeys(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(hotkeys(addr).get("hotkeys"),
                             report)
            # A follower redirects (client_request follows
            # it): the ranking is the leader's, counters
            # included.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = hotkeys(cluster.addrs[follower])
            self.assertEqual(resp.get("hotkeys"), report, resp)
            # A wall-expired hot key drops out: the read
            # purges it first, like a get would.
            write(addr, "psetex", key="short", value="v",
                  milliseconds=700)
            write(addr, "get", key="short")
            self.assertIn(
                "short",
                [e["key"] for e in
                 hotkeys(addr)["hotkeys"]["hot"]])
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = hotkeys(addr)
                if "short" not in [
                        e["key"] for e in
                        resp["hotkeys"]["hot"]]:
                    break
                time.sleep(0.05)
            self.assertNotIn(
                "short",
                [e["key"] for e in resp["hotkeys"]["hot"]],
                resp)
        finally:
            cluster.stop_all()

    def test_stale_served_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            addr = cluster.addrs[leader.id]
            # Written twice: the second apply notes access
            # on every node, follower included, so the
            # follower's own counter reaches 6.
            write(addr, "set", key="hot", value="v")
            write(addr, "set", key="hot", value="v2")
            # Read only on the leader: hot there, baseline
            # on the follower — counters are node-local.
            write(addr, "set", key="readonly", value="v")
            write(addr, "get", key="readonly")
            self.assertIn(
                "readonly",
                [e["key"] for e in
                 hotkeys(addr)["hotkeys"]["hot"]])
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = hotkeys(cluster.addrs[follower.id],
                               stale_ok=True)
                if (resp.get("lease") == "follower"
                        and resp.get("hotkeys", {})
                        .get("hot") == [
                            {"key": "hot", "freq": 6,
                             "type": "string"}]):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("lease"), "follower",
                             resp)
            self.assertEqual(
                resp["hotkeys"]["hot"],
                [{"key": "hot", "freq": 6,
                  "type": "string"}], resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            follower = next(n for n in cluster.live
                            if n != leader.id)
            with Session(addr) as session:
                self.assertEqual(
                    session.hotkeys()["hotkeys"],
                    {"keys": 0, "hot": []})
                session.set("skey", "v")
                session.get("skey")
                # Read-your-writes: the scan ranks the
                # keyspace the session's own write made,
                # with the access its own read noted.
                report = session.hotkeys().get("hotkeys", {})
                self.assertEqual(
                    report,
                    {"keys": 1,
                     "hot": [{"key": "skey", "freq": 6,
                              "type": "string"}]})
                replies = session.pipeline(
                    [{"op": "hotkeys"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's
            # redirect and agrees with the session's report.
            self.assertEqual(
                client_hotkeys(cluster.addrs[follower])
                .get("hotkeys"), report)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "hotkeys"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("keys: 1", out.stdout)
            self.assertIn("hot 'skey' freq 6 type string",
                          out.stdout)
            # memkeys still works alongside it.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "memkeys"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("biggest string: 'skey'",
                          out.stdout)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
