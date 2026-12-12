"""Tests for raftkv OBJECT IDLETIME/FREQ (v0.136.0).

``object idletime key`` answers whole seconds since the
serving node last noted an access to the key and ``object
freq key`` its LFU logarithmic counter — Redis OBJECT
IDLETIME / FREQ, None (Redis's nil) for a missing key. The
tracking underneath is local access metadata, never
replicated and never in a snapshot, like Redis's LRU/LFU
clock: writes a node applies note access, GET/MGET and
TOUCH reads it serves note access, the OBJECT query itself
does not, and a snapshot install restamps every key. Both
halves are tracked at once and both queries always answer,
where Redis gates each on the eviction policy — this store
has no maxmemory policy. The counter starts at 5, grows
with Redis's logarithmic probability, and decays one per
idle minute. OBJECT rides the ReadIndex/lease path like a
``get`` and is not a pipeline op: the pipeline carries
writes only.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request
from raftkv.client import Session
from raftkv.client import object_freq as client_object_freq
from raftkv.client import object_idletime as client_object_idletime
from raftkv.store import KVStore


def object_query(addr, sub, key, **extra):
    msg = {"type": "client", "op": "object", "sub": sub,
           "key": key}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


class TestObjectStore(unittest.TestCase):
    def test_missing_and_creation(self):
        store = KVStore()
        self.assertIsNone(store.object_idletime("nope"))
        self.assertIsNone(store.object_freq("nope"))
        self.assertFalse(store.note_access("nope"))
        self.assertIsNone(store.object_freq("nope"))
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        # A just-written key: idle 0, counter at the LFU
        # initial value, like Redis.
        self.assertEqual(store.object_idletime("k", now=base), 0)
        self.assertEqual(store.object_freq("k", now=base), 5)
        # The query is not an access: idle time keeps
        # growing across queries.
        self.assertEqual(
            store.object_idletime("k", now=base + 10), 10)
        self.assertEqual(
            store.object_idletime("k", now=base + 11), 11)
        self.assertEqual(store.object_freq("k", now=base + 11), 5)

    def test_every_value_kind(self):
        store = KVStore()
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "zadd", "key": "z",
                     "pairs": [["m", 1.0]]})
        store.apply({"op": "xadd", "key": "x", "id": "1-0",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "mset",
                     "pairs": [["a", "1"], ["b", "2"]]})
        for key in ("h", "z", "x", "a", "b"):
            self.assertEqual(store.object_freq(key), 5, key)
            self.assertEqual(store.object_idletime(key), 0, key)

    def test_freq_growth_is_logarithmic(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        # A zero draw always raises the counter; the first
        # access after creation raises it with probability 1
        # whatever the draw, as in Redis.
        store.note_access("k", now=base + 1, rand=0.999)
        self.assertEqual(store.object_freq("k", now=base + 1), 6)
        for i in range(9):
            store.note_access("k", now=base + 2 + i, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 11),
                         15)
        # At 15 the raise probability is 1/101: a high draw
        # leaves the counter, a zero draw raises it.
        store.note_access("k", now=base + 12, rand=0.99)
        self.assertEqual(store.object_freq("k", now=base + 12),
                         15)
        store.note_access("k", now=base + 13, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 13),
                         16)
        # The counter caps at 255.
        for i in range(300):
            store.note_access("k", now=base + 14, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 14),
                         255)

    def test_freq_decays_per_idle_minute(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        for i in range(5):
            store.note_access("k", now=base + 1, rand=0.0)
        self.assertEqual(store.object_freq("k", now=base + 1),
                         10)
        # Reading the counter applies decay due: one per
        # whole idle minute, floored at 0.
        self.assertEqual(store.object_freq("k", now=base + 61),
                         9)
        self.assertEqual(store.object_freq("k", now=base + 121),
                         8)
        self.assertEqual(
            store.object_freq("k", now=base + 100000), 0)
        # Decay does not move the last-access stamp.
        self.assertEqual(
            store.object_idletime("k", now=base + 100000),
            99999)

    def test_touch_and_write_note_access(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        # TOUCH feeds the clock now: idle restarts from the
        # touch and the counter rises (probability 1 from 5).
        self.assertEqual(store.touch(["k", "nope"],
                                     now=base + 50), 1)
        self.assertEqual(
            store.object_idletime("k", now=base + 53), 3)
        self.assertEqual(store.object_freq("k", now=base + 53),
                         6)
        # A later write notes access too, on the real clock.
        store.apply({"op": "append", "key": "k", "value": "x"})
        self.assertEqual(store.object_idletime("k"), 0)
        self.assertGreaterEqual(store.object_freq("k"), 6)

    def test_delete_rename_expiry_and_load(self):
        store = KVStore()
        store.apply({"op": "set", "key": "k", "value": "v"})
        base = store._access["k"][0]
        store.note_access("k", now=base + 1, rand=0.0)
        store.note_access("k", now=base + 2, rand=0.0)
        # A rename carries the metadata to the new name
        # (the rename itself is one more noted access, which
        # may or may not raise the counter past 7).
        store.apply({"op": "rename", "key": "k",
                     "newkey": "k2"})
        self.assertIsNone(store.object_freq("k"))
        self.assertIn(store.object_freq("k2"), (7, 8))
        self.assertEqual(store.object_idletime("k2"), 0)
        # A delete drops the metadata with the key.
        store.apply({"op": "del", "key": "k2"})
        self.assertIsNone(store.object_idletime("k2"))
        self.assertIsNone(store.object_freq("k2"))
        self.assertNotIn("k2", store._access)
        # Log-TTL expiry drops it too.
        store.apply({"op": "set", "key": "t", "value": "v",
                     "ttl_entries": 2}, index=1)
        self.assertEqual(store.object_freq("t"), 5)
        store.expire_up_to(3)
        self.assertIsNone(store.object_freq("t"))
        # A snapshot install restamps: fresh counter, idle
        # from the install, stale keys gone.
        store.load({"a": "1"})
        self.assertEqual(store.object_freq("a"), 5)
        self.assertEqual(store.object_idletime("a"), 0)
        self.assertIsNone(store.object_freq("t"))


class TestObjectCluster(unittest.TestCase):
    def test_reads_get_touch_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            resp = object_query(addr, "IDLETIME", "a")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertIsNone(resp.get("idletime"), resp)
            resp = object_query(addr, "FREQ", "a")
            self.assertIsNone(resp.get("freq"), resp)
            write(addr, "set", key="a", value="1")
            resp = object_query(addr, "FREQ", "a")
            self.assertEqual(resp.get("freq"), 5, resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            resp = object_query(addr, "idletime", "a")
            self.assertGreaterEqual(resp.get("idletime"), 0, resp)
            self.assertLess(resp.get("idletime"), 5, resp)
            # A served GET notes access: the counter rises
            # from 5 with probability 1.
            resp = write(addr, "get", key="a")
            self.assertEqual(resp.get("value"), "1", resp)
            resp = object_query(addr, "FREQ", "a")
            self.assertEqual(resp.get("freq"), 6, resp)
            # TOUCH restarts the idle clock on the leader.
            resp = client_request(
                addr, {"type": "client", "op": "touch",
                       "keys": ["a"]})
            self.assertEqual(resp.get("touch"), 1, resp)
            resp = object_query(addr, "IDLETIME", "a")
            self.assertEqual(resp.get("idletime"), 0, resp)
            # Bad subcommands are client errors; a follower
            # redirects (client_request follows it).
            for bad in ("REFCOUNT", "", None, 3):
                resp = object_query(addr, bad, "a")
                self.assertEqual(resp.get("status"), "error",
                                 resp)
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = object_query(cluster.addrs[follower],
                                "FREQ", "a")
            self.assertGreaterEqual(resp.get("freq"), 6, resp)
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
                         key="a", value="1")
            self.assertEqual(resp.get("status"), "ok", resp)
            # Bounded-stale by design: wait until the follower
            # has applied the write. Its clock is its own:
            # the counter is the creation value on that node,
            # whatever the leader has noted since.
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = object_query(cluster.addrs[follower.id],
                                    "FREQ", "a", stale_ok=True)
                if (resp.get("freq") is not None
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("freq"), 5, resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_cli_and_pipeline_reject(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.set("a", "1")
                # Read-your-writes: the counter sees the
                # session's own write, at its creation value.
                self.assertEqual(
                    session.object_freq("a").get("freq"), 5)
                self.assertIsNone(
                    session.object_idletime("b").get("idletime"))
                session.get("a")
                self.assertEqual(
                    session.object_freq("a").get("freq"), 6)
                replies = session.pipeline(
                    [{"op": "object", "sub": "FREQ",
                      "key": "a"}])
                self.assertEqual(replies[0].get("status"),
                                 "error", replies[0])
            self.assertGreaterEqual(
                client_object_freq(addr, "a").get("freq"), 6)
            self.assertIsNone(
                client_object_idletime(addr, "b").get("idletime"))
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "freq", "a"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertGreaterEqual(int(out.stdout.strip()), 6)
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}",
                 "object", "idletime", "b"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            self.assertEqual(out.stdout.strip(), "(nil)")
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
