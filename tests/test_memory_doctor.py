"""Tests for raftkv MEMORY DOCTOR (v0.172.0).

``memory_doctor`` answers advice derived from the per-key
MEMORY USAGE estimates — Redis MEMORY DOCTOR, the subset
this store can answer honestly: overhead's share of the
total with bytes-per-key (high overhead from many small
keys), a dominant largest key named for MEMORY USAGE, and
HyperLogLogs carrying their 16 KiB register blobs. The
fragmentation, peak, and allocator advice of Redis's
doctor is absent rather than invented: this store has no
allocator accounting, and the figures estimate the serving
node's own representation, not RSS. Like MEMORY STATS it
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
from raftkv.client import memory_doctor as client_memory_doctor
from raftkv.store import KVStore


def memory(addr, **extra):
    msg = {"type": "client", "op": "memory", "sub": "DOCTOR"}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestMemoryDoctorStore(unittest.TestCase):
    def test_empty_and_healthy_agree_with_stats(self):
        store = KVStore()
        text = store.memory_doctor()
        self.assertIn("can't find any memory issue", text)
        self.assertIn("keyspace is empty", text)
        self.assertIn("not RSS", text)
        for i in range(5):
            store.apply({"op": "set", "key": f"k{i}",
                         "value": "v" * 1000})
        stats = store.memory_stats()
        text = store.memory_doctor()
        self.assertIn("can't find any memory issue", text)
        self.assertNotIn("High overhead", text)
        self.assertNotIn("One key dominates", text)
        # The healthy answer quotes the STATS figures, so
        # it is checkable rather than a bare OK.
        share = (stats["overhead.total"]
                 / stats["total.allocated"])
        self.assertIn(f"{share:.1%}", text)
        self.assertIn(
            f"({stats['overhead.total']} of "
            f"{stats['total.allocated']} bytes)", text)
        self.assertIn(
            f"{stats['keys.bytes-per-key']} dataset bytes "
            "per key", text)
        # No allocator advice is invented.
        self.assertIn("no fragmentation or peak advice",
                      text)

    def test_high_overhead_dominant_and_hll(self):
        store = KVStore()
        for i in range(10):
            store.apply({"op": "set", "key": f"k{i}",
                         "value": ""})
        stats = store.memory_stats()
        self.assertGreaterEqual(
            stats["overhead.total"]
            / stats["total.allocated"], 0.40)
        text = store.memory_doctor()
        self.assertIn("a few issues to report", text)
        self.assertIn("High overhead", text)
        self.assertIn(
            f"{stats['keys.bytes-per-key']} dataset bytes "
            "per key", text)
        self.assertIn("merging related small keys", text)
        # Growing the values past the overhead share
        # clears the issue.
        for i in range(10):
            store.apply({"op": "set", "key": f"k{i}",
                         "value": "v" * 1000})
        self.assertNotIn("High overhead",
                         store.memory_doctor())
        # One key at or above a quarter of the total is
        # named, with its MEMORY USAGE figure.
        store.apply({"op": "set", "key": "big",
                     "value": "x" * 10000})
        text = store.memory_doctor()
        self.assertIn("One key dominates: 'big'", text)
        self.assertIn(f"({store.memory_usage('big')} of ",
                      text)
        # A single key is the whole keyspace, not a
        # dominant-key issue.
        single = KVStore()
        single.apply({"op": "set", "key": "only",
                      "value": "x" * 10000})
        self.assertNotIn("One key dominates",
                         single.memory_doctor())
        # An HLL carrying its register blob past a quarter
        # of the total gets its own line.
        hll = KVStore()
        hll.apply({"op": "pfadd", "key": "h",
                   "elements": ["a"]})
        for i in range(5):
            hll.apply({"op": "set", "key": f"k{i}",
                       "value": "v" * 1000})
        text = hll.memory_doctor()
        self.assertIn("HyperLogLogs: 1 HLL key(s)", text)
        self.assertIn("16 KiB register blob", text)

    def test_no_access_and_non_string(self):
        store = KVStore()
        store._data["hand"] = "v"
        store._keys.append("hand")
        before = store.memory_doctor()
        self.assertEqual(store.memory_doctor(), before)
        self.assertNotIn("hand", store._access)
        store._data["bad"] = 123
        with self.assertRaises(TypeError):
            store.memory_doctor()


class TestMemoryDoctorCluster(unittest.TestCase):
    def test_reads_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = memory(addr)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIn("keyspace is empty",
                          resp.get("memory_doctor", ""), resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            for i in range(10):
                write(addr, "set", key=f"k{i}", value="")
            resp = memory(addr)
            text = resp.get("memory_doctor", "")
            self.assertIn("High overhead", text, resp)
            # DOCTOR takes no key or samples; a bad
            # subcommand, extra field, or bad read params
            # are client errors.
            for extra in ({"key": "k0"},
                          {"samples": 5},
                          {"sub": "PURGE"},
                          {"sub": 1},
                          {"db": 0},
                          {"min_commit_index": -1}):
                resp = memory(addr, **extra)
                self.assertEqual(resp.get("status"), "error",
                                 (extra, resp))
            self.assertEqual(memory(addr).get("memory_doctor"),
                             text)
            # A follower redirects (client_request follows
            # it): the advice is on the leader's committed
            # keyspace.
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = memory(cluster.addrs[follower])
            self.assertEqual(resp.get("memory_doctor"), text,
                             resp)
            # A wall-expired key drops out of the advice:
            # the read purges it first, like a get would.
            write(addr, "psetex", key="short",
                  value="v" * 100000, milliseconds=700)
            self.assertIn("One key dominates: 'short'",
                          memory(addr).get("memory_doctor",
                                           ""))
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = memory(addr)
                if "short" not in resp.get("memory_doctor",
                                           ""):
                    break
                time.sleep(0.05)
            self.assertNotIn("short",
                             resp.get("memory_doctor", ""),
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
            for i in range(10):
                resp = write(cluster.addrs[leader.id], "set",
                             key=f"k{i}", value="")
                self.assertEqual(resp.get("status"), "ok",
                                 resp)
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = memory(cluster.addrs[follower.id],
                              stale_ok=True)
                if (resp.get("lease") == "follower"
                        and "High overhead" in resp.get(
                            "memory_doctor", "")):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIn("High overhead",
                          resp.get("memory_doctor", ""), resp)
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
                self.assertIn(
                    "keyspace is empty",
                    session.memory_doctor()
                    .get("memory_doctor", ""))
                for i in range(10):
                    session.set(f"k{i}", "")
                # Read-your-writes: the advice is on the
                # keyspace the session's own writes made.
                text = session.memory_doctor().get(
                    "memory_doctor", "")
                self.assertIn("High overhead", text)
                replies = session.pipeline(
                    [{"op": "memory", "sub": "DOCTOR"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            # The module form follows the follower's
            # redirect and agrees with the session's text.
            self.assertEqual(
                client_memory_doctor(
                    cluster.addrs[follower])
                .get("memory_doctor"), text)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "memory", "doctor"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), text)
            # stats still works; doctor with a key or
            # samples is a CLI error.
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "memory", "stats"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertIn("keys.count: 10", out.stdout)
            for argv in (["memory", "doctor", "k0"],
                         ["memory", "doctor",
                          "--samples", "0"]):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}", *argv],
                    capture_output=True, text=True, timeout=15)
                self.assertNotEqual(out.returncode, 0, argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
