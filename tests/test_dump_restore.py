"""Tests for raftkv DUMP / RESTORE (v0.118.0).

``dump key`` serializes the value at a key — whatever kind it
is — into a portable, checksummed payload (None for a missing
key), and ``restore key ttl serialized [REPLACE]`` creates a
key from such a payload, Redis DUMP / RESTORE. The ttl counts
log entries (0 for no deadline), an existing key without
REPLACE fails busykey, and a corrupt payload is a client error
rejected before anything logs. Restore is decided at apply
time, so a retry with the same session id returns the first
attempt's result instead of restoring over a later write.
"""

import subprocess
import sys
import time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session
from raftkv.client import dump as client_dump
from raftkv.client import restore as client_restore
from raftkv.store import KVStore, deserialize_value, serialize_value


def dump(addr, key="a", **extra):
    msg = {"type": "client", "op": "dump", "key": key}
    msg.update(extra)
    return client_request(addr, msg)


def restore(addr, key="b", serialized=None, ttl=0, **extra):
    msg = {"type": "client", "op": "restore", "key": key,
           "serialized": serialized, "ttl": ttl}
    msg.update(extra)
    return client_request(addr, msg)


def write(addr, op, **fields):
    msg = {"type": "client", "op": op}
    msg.update(fields)
    return client_request(addr, msg)


def read(addr, key):
    return client_request(addr, {"type": "client", "op": "get",
                                 "key": key})


def tamper(payload):
    # Flip the last checksum digit to a different one.
    return payload[:-1] + ("0" if payload[-1] != "0" else "1")


class TestDumpRestoreStore(unittest.TestCase):
    def test_roundtrip_every_kind_and_missing(self):
        store = KVStore()
        self.assertIsNone(store.dump("nope"))
        for key, value in (("a", "1"), ("e", ""),
                           ("u", "héllo\x00world")):
            store.apply({"op": "set", "key": key, "value": value})
            payload = store.dump(key)
            self.assertTrue(payload.startswith("raftkv-dump-v1:"))
            self.assertEqual(deserialize_value(payload), value)
            resp = store.apply({"op": "restore", "key": key + "2",
                                "serialized": payload, "ttl": 0})
            self.assertEqual(resp["restore"], 1, resp)
            self.assertIsNone(resp["deadline"], resp)
            self.assertEqual(store.get(key + "2"), value)
        # A hash dumps and restores as a hash, then mutates
        # independently of the source.
        store.apply({"op": "hset", "key": "h",
                     "pairs": [["f", "v"]]})
        store.apply({"op": "restore", "key": "h2",
                     "serialized": store.dump("h"), "ttl": 0})
        self.assertEqual(store.key_type("h2"), "hash")
        self.assertEqual(store.hgetall("h2"), {"f": "v"})
        store.apply({"op": "hset", "key": "h2",
                     "pairs": [["g", "w"]]})
        self.assertEqual(store.hgetall("h"), {"f": "v"})

    def test_busykey_replace_and_bad_payload(self):
        store = KVStore()
        store.apply({"op": "set", "key": "b", "value": "old"})
        payload = serialize_value("new")
        resp = store.apply({"op": "restore", "key": "b",
                            "serialized": payload, "ttl": 0})
        self.assertEqual(resp["status"], "restore_failed", resp)
        self.assertEqual(resp["reason"], "busykey", resp)
        self.assertEqual(store.get("b"), "old")
        resp = store.apply({"op": "restore", "key": "b",
                            "serialized": payload, "ttl": 0,
                            "replace": True})
        self.assertEqual(resp["restore"], 1, resp)
        self.assertEqual(store.get("b"), "new")
        for bad in (tamper(payload), "hello", "", None, 1,
                    payload.replace("v1", "v2"),
                    payload + "x", payload[:-3]):
            resp = store.apply({"op": "restore", "key": "c",
                                "serialized": bad, "ttl": 0})
            self.assertEqual(resp["status"], "restore_failed",
                             (bad, resp))
            self.assertEqual(resp["reason"], "bad_payload", resp)
            with self.assertRaises(ValueError):
                deserialize_value(bad)
        self.assertEqual(store.exists(["c"]), 0)

    def test_ttl_deadline_and_wall_deadline_dropped(self):
        store = KVStore()
        payload = serialize_value("1")
        resp = store.apply({"op": "restore", "key": "a",
                            "serialized": payload, "ttl": 2},
                           index=10)
        self.assertEqual(resp["deadline"], 12, resp)
        self.assertEqual(store.ttl("a", 10), (2, 12))
        store.expire_up_to(12)
        self.assertEqual(store.exists(["a"]), 0)
        # REPLACE with ttl 0 clears both deadline kinds.
        store.apply({"op": "setex", "key": "w", "value": "old",
                     "wall_deadline": 9999999999.0}, index=13)
        store.apply({"op": "restore", "key": "w",
                     "serialized": payload, "ttl": 0,
                     "replace": True}, index=14)
        self.assertEqual(store.ttl("w", 14), (-1, None))
        self.assertEqual(store.wall_ttl("w", 0.0), (-1, None))
        # A ttl with no log index cannot be honoured.
        with self.assertRaises(ValueError):
            store.apply({"op": "restore", "key": "z",
                         "serialized": payload, "ttl": 5})


class TestDumpRestoreCluster(unittest.TestCase):
    def test_dump_restore_busykey_and_bad_args(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            write(addr, "set", key="a", value="1")
            write(addr, "set", key="b", value="old")
            resp = dump(addr)
            payload = resp.get("serialized")
            self.assertIsNotNone(payload, resp)
            self.assertEqual(deserialize_value(payload), "1", resp)
            self.assertIsNotNone(resp.get("read_index"), resp)
            self.assertIsNone(dump(addr, "nope").get("serialized"))
            # Busykey without REPLACE; REPLACE overwrites.
            resp = restore(addr, serialized=payload)
            self.assertEqual(resp.get("status"), "restore_failed",
                             resp)
            self.assertEqual(resp.get("reason"), "busykey", resp)
            self.assertEqual(read(addr, "b").get("value"), "old")
            resp = restore(addr, serialized=payload, replace=True)
            self.assertEqual(resp.get("restore"), 1, resp)
            self.assertEqual(read(addr, "b").get("value"), "1")
            # Replicates: every node ends with the restored key.
            for node in cluster.nodes.values():
                self.assertTrue(
                    wait_for_key(node, "b", "1", timeout=5.0))
            # Corrupt payload, bad ttl, bad replace, bad key are
            # client errors: no entry.
            before = len(leader.log)
            for fields in ({"serialized": tamper(payload)},
                           {"serialized": "hello"},
                           {"serialized": None},
                           {"serialized": payload, "ttl": -1},
                           {"serialized": payload, "ttl": 1_000_001},
                           {"serialized": payload, "ttl": "5"},
                           {"serialized": payload, "ttl": True},
                           {"serialized": payload,
                            "replace": "yes"},
                           {"key": 1, "serialized": payload}):
                resp = restore(addr, **{"key": "z", **fields})
                self.assertEqual(resp.get("status"), "error", resp)
            self.assertEqual(len(leader.log), before)
            self.assertIsNone(read(addr, "z").get("value"))
            # A follower redirects dump (client_request follows).
            follower = next(n for n in cluster.live
                            if n != leader.id)
            resp = dump(cluster.addrs[follower], "a")
            self.assertEqual(resp.get("serialized"), payload, resp)
        finally:
            cluster.stop_all()

    def test_dedup_retry_and_watch_events(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            events = []
            leader.watch.watch("k:", events.append, prefix=True)
            payload = serialize_value("1")
            resp = restore(addr, key="k:b", serialized=payload,
                           client_id="s1", request_id="r1")
            self.assertEqual(resp.get("restore"), 1, resp)
            write(addr, "set", key="k:b", value="2")
            retry = restore(addr, key="k:b", serialized=payload,
                            client_id="s1", request_id="r1")
            self.assertEqual(retry.get("restore"), 1, retry)
            self.assertEqual(retry.get("index"), resp.get("index"))
            self.assertEqual(read(addr, "k:b").get("value"), "2")
            # A busykey failure dedups the same way.
            resp = restore(addr, key="k:b", serialized=payload,
                           client_id="s1", request_id="r2")
            self.assertEqual(resp.get("reason"), "busykey", resp)
            write(addr, "del", key="k:b")
            retry = restore(addr, key="k:b", serialized=payload,
                            client_id="s1", request_id="r2")
            self.assertEqual(retry.get("reason"), "busykey", retry)
            self.assertIsNone(read(addr, "k:b").get("value"))
            entries = [e for e in leader.log
                       if e["command"].get("request_id")
                       in ("r1", "r2")]
            self.assertEqual(len(entries), 2)
            # Watch: one set at the restore's index; the busykey
            # failure fired nothing.
            sets = [e for e in events if e["key"] == "k:b"
                    and e["op"] == "set"
                    and e.get("index") is not None]
            self.assertEqual([e["value"] for e in sets],
                             ["1", "2"], sets)
        finally:
            cluster.stop_all()

    def test_stale_dump_from_follower_lease(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower = next(n for n in cluster.nodes.values()
                            if n is not leader)
            write(cluster.addrs[leader.id], "set", key="a",
                  value="1")
            deadline = time.monotonic() + 5.0
            resp = {}
            while time.monotonic() < deadline:
                resp = dump(cluster.addrs[follower.id], "a",
                            stale_ok=True)
                if (resp.get("serialized")
                        and resp.get("lease") == "follower"):
                    break
                time.sleep(0.05)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                deserialize_value(resp.get("serialized")), "1",
                resp)
            self.assertEqual(resp.get("lease"), "follower", resp)
        finally:
            cluster.stop_all()

    def test_session_module_pipeline_cli(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                session.set("a", "1")
                payload = session.dump("a").get("serialized")
                self.assertEqual(deserialize_value(payload), "1")
                self.assertIsNone(
                    session.dump("nope").get("serialized"))
                resp = session.restore("b", payload)
                self.assertEqual(resp.get("restore"), 1, resp)
                self.assertEqual(session.get("b").get("value"), "1")
                self.assertEqual(
                    session.restore("b", payload).get("reason"),
                    "busykey")
                self.assertEqual(
                    session.restore("b", tamper(payload)).get(
                        "status"), "error")
                replies = session.pipeline([
                    {"op": "restore", "key": "c",
                     "serialized": payload},
                    {"op": "restore", "key": "c",
                     "serialized": payload},
                    {"op": "restore", "key": "c", "ttl": 100,
                     "serialized": serialize_value("2"),
                     "replace": True},
                    {"op": "restore", "key": "d",
                     "serialized": tamper(payload)},
                    {"op": "restore", "key": "d"},
                    {"op": "restore", "key": "d",
                     "serialized": payload, "ttl": -1},
                    {"op": "restore", "key": "d",
                     "serialized": payload, "replace": "yes"},
                ])
                self.assertEqual(replies[0].get("restore"), 1,
                                 replies)
                self.assertEqual(replies[1].get("reason"),
                                 "busykey", replies)
                self.assertEqual(replies[2].get("restore"), 1,
                                 replies)
                for reply in replies[3:]:
                    self.assertEqual(reply.get("status"), "error",
                                     replies)
                self.assertEqual(session.get("c").get("value"), "2")
            payload = client_dump(addr, "c").get("serialized")
            self.assertEqual(deserialize_value(payload), "2")
            self.assertEqual(
                client_restore(addr, "e", payload).get("restore"),
                1)
            self.assertEqual(
                client_restore(addr, "e", payload).get("reason"),
                "busykey")
            self.assertEqual(
                client_restore(addr, "e", payload,
                               replace=True).get("restore"), 1)
            host, port = addr
            out = subprocess.run(
                [sys.executable, "-m", "raftkv.client",
                 "--node", f"{host}:{port}", "dump", "e"],
                capture_output=True, text=True, timeout=15)
            self.assertEqual(out.returncode, 0, out.stderr)
            cli_payload = out.stdout.strip()
            self.assertEqual(deserialize_value(cli_payload), "2")
            for argv, expected, code in (
                    (["dump", "nope"], "(nil)", 0),
                    (["restore", "f", "0", cli_payload], "OK", 0),
                    (["restore", "f", "0", cli_payload], "", 1),
                    (["restore", "f", "0", cli_payload,
                      "--replace"], "OK", 0),
                    (["restore", "g", "0", tamper(cli_payload)],
                     "", 1)):
                out = subprocess.run(
                    [sys.executable, "-m", "raftkv.client",
                     "--node", f"{host}:{port}"] + argv,
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(out.returncode, code,
                                 (argv, out.stdout, out.stderr))
                self.assertEqual(out.stdout.strip(), expected, argv)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
