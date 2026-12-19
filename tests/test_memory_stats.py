"""Tests for raftkv MEMORY STATS (v0.171.0).

``memory_stats`` answers the keyspace-wide roll-up of the
per-key MEMORY USAGE estimates — Redis MEMORY STATS, the
subset this store can answer honestly: ``keys.count``,
``keys.bytes-per-key``, ``dataset.bytes``,
``overhead.total``, and ``total.allocated`` (exactly the
sum of ``memory_usage`` over every key). The allocator,
peak, startup, and fragmentation fields of Redis's reply
are absent rather than invented: this store has no
allocator accounting, and the figures estimate the serving
node's own representation, not RSS. Like MEMORY USAGE it
is a data read on the ReadIndex/lease path, not node-local
introspection like INFO. Not a pipeline op: the pipeline
carries writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import memory_stats as client_memory_stats
from raftkv.store import KVStore


def memory(addr, **extra):
    msg = {"type": "client", "op": "memory", "sub": "STATS"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestMemoryStatsStore(unittest.TestCase):
    def test_empty_and_rollup_invariants(self):
        store = KVStore()
        self.assertEqual(store.memory_stats(), {
            "keys.count": 0, "keys.bytes-per-key": 0,
            "dataset.bytes": 0, "overhead.total": 0,
            "total.allocated": 0})
        store.apply({"op": "set", "key": "k",
                     "value": "x" * 100})
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v" * 40]]})
        store.apply({"op": "set", "key": "empty", "value": ""})
        stats = store.memory_stats()
        self.assertEqual(stats["keys.count"], 3)
        # The roll-up is exactly the per-key figures summed,
        # split dataset vs overhead.
        self.assertEqual(
            stats["total.allocated"],
            sum(store.memory_usage(k)
                for k in ("k", "h", "empty")))
        self.assertEqual(
            stats["dataset.bytes"] + stats["overhead.total"],
            stats["total.allocated"])
        self.assertEqual(stats["keys.bytes-per-key"],
                         stats["dataset.bytes"] // 3)
        self.assertGreater(stats["dataset.bytes"], 140)
        self.assertGreater(stats["overhead.total"], 0)
        # No allocator fields are invented.
        for absent in ("peak.allocated", "startup.allocated",
                       "allocator.allocated",
                       "fragmentation"):
            self.assertNotIn(absent, stats)
        # Growing a value grows the dataset byte for byte;
        # deleting a key drops its whole figure.
        store.apply({"op": "set", "key": "k",
                     "value": "x" * 300})
        grown = store.memory_stats()
        self.assertEqual(grown["dataset.bytes"]
                         - stats["dataset.bytes"], 200)
        usage_k = store.memory_usage("k")
        store.apply({"op": "del", "keys": ["k"]})
        shrunk = store.memory_stats()
        self.assertEqual(shrunk["keys.count"], 2)
        self.assertEqual(grown["total.allocated"]
                         - shrunk["total.allocated"], usage_k)

    def test_deadline_and_access_overhead_and_no_access(self):
        store = KVStore()
        store.apply({"op": "set", "key": "plain",
                     "value": "v"})
        base = store.memory_stats()
        store.apply({"op": "set", "key": "timed",
                     "value": "v", "ttl_entries": 100},
                    index=1)
        timed = store.memory_stats()
        # The deadline entry lands in overhead, not dataset:
        # dataset grows only by the key/value strings.
        self.assertGreater(timed["overhead.total"],
                           base["overhead.total"])
        # A hand-placed key has no access entry until one is
        # noted, and the query itself notes none.
        store._data["hand"] = "v"
        store._keys.append("hand")
        before = store.memory_stats()
        self.assertEqual(store.memory_stats(), before)
        self.assertNotIn("hand", store._access)
        store.note_access("hand", now=1000.0)
        after = store.memory_stats()
        self.assertGreater(after["overhead.total"],
                           before["overhead.total"])
        self.assertEqual(after["dataset.bytes"],
                         before["dataset.bytes"])

    def test_non_string_value_is_type_error(self):
        store = KVStore()
        store._data["bad"] = 123
        with self.assertRaises(TypeError):
            store.memory_stats()


class TestMemoryStatsCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = memory(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                resp.get("memory_stats", {}).get("keys.count"),
                0, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            write(addr, "set", key="k", value="v" * 100)
            write(addr, "set", key="a", value="v")
            resp = memory(addr)
            stats = resp.get("memory_stats", {})
            self.assertEqual(stats.get("keys.count"), 2, resp)
            self.assertEqual(
                stats.get("dataset.bytes", 0)
                + stats.get("overhead.total", 0),
                stats.get("total.allocated"), resp)
            self.assertGreater(stats.get("total.allocated", 0),
                               100, resp)
            # STATS takes no key or samples; a bad
            # subcommand, extra field, or bad read params
            # are client errors.
            for extra in ({"key": "k"},
                          {"samples": 5},
                          {"sub": "DOCTOR"},
                          {"sub": 1},
                          {"db": 0},
                          {"min_commit_index": -1}):
                resp = memory(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(memory(addr).get("memory_stats"),
                             stats)
            # A follower redirects (client_request follows
            # it): the roll-up totals the leader's committed
            # keyspace.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = memory(cluster.addrs[follower])
            self.assertEqual(resp.get("memory_stats"), stats,
                             resp)
            # A wall-expired key drops out of the roll-up:
            # the read purges it first, like a get would.
            write(addr, "psetex", key="short", value="v",
                  milliseconds=700)
            self.assertEqual(
                memory(addr).get("memory_stats", {})
                .get("keys.count"), 3)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = memory(addr)
                if (resp.get("memory_stats", {})
                        .get("keys.count") == 2):
                    break
                time.sleep(0.05)
            self.assertEqual(
                resp.get("memory_stats", {}).get("keys.count"),
                2, resp)
        finally:
            cluster.stop_all()

    def test_stale_served_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            resp = write(cluster.addrs[leader.id], "set",
                         key="k", value="v" * 50)
            self.assertEqual(resp.get("status"), "ok", resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = memory(cluster.addrs[follower.id],
                              stale_ok=True)
                stats = resp.get("memory_stats", {})
                if (stats.get("keys.count") == 1
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertGreater(
                resp.get("memory_stats", {})
                .get("total.allocated", 0), 50, resp)
            self.assertEqual(resp.get("lease"), "follower",
                             resp)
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
                    session.memory_stats()
                    .get("memory_stats", {}).get("keys.count"),
                    0)
                session.set("k", "v" * 10)
                # Read-your-writes: the roll-up totals the
                # keyspace the session's own write produced.
                small = session.memory_stats().get(
                    "memory_stats", {})
                self.assertEqual(small.get("keys.count"), 1)
                session.set("k", "v" * 210)
                big = session.memory_stats().get(
                    "memory_stats", {})
                self.assertEqual(
                    big["dataset.bytes"]
                    - small["dataset.bytes"], 200)
                replies = session.pipeline(
                    [{"op": "memory", "sub": "STATS"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's
            # redirect and agrees with the session's figures.
            self.assertEqual(
                client_memory_stats(
                    cluster.addrs[follower])
                .get("memory_stats"), big)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "memory", "stats"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(
                out.stdout.strip().splitlines(),
                [f"{name}: {value}"
                 for name, value in big.items()])
            # usage still works; stats with a key and usage
            # without one are CLI errors.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "memory", "usage", "k"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertGreater(int(out.stdout.strip()), 210)
            for argv in (["memory", "stats", "k"],
                         ["memory", "stats", "--samples", "0"],
                         ["memory", "usage"]):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *argv],
                    capture_output=True, text=True, timeout=15)
                self.assertNotEqual(out.returncode, 0, argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
