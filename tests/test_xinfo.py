"""Tests for raftkv stream introspection: XINFO STREAM / GROUPS /
CONSUMERS (v0.70.0).

``xinfo_stream key`` reports the stream itself — its length, top ID,
group count, entries-added count (since v0.87.0), max-deleted-entry-id
(since v0.88.0), and first / last entry. ``xinfo_groups key`` lists one
dict per consumer group — its last-delivered ID, entries-read count,
lag, and pending count. ``xinfo_consumers key group`` lists one dict
per consumer — its pending count, its idle time, the milliseconds since
that consumer was last handed an entry, and its lag, the entries in
the stream past the newest entry ever handed to that consumer. The idle
time is tracked, not guessed: every xreadgroup stamps the consumer's
last-seen millisecond — fixed by the leader at log time, like an xadd
auto ID — in the group's "consumers" map in the stream blob, so it
survives snapshots and replay like the rest of the group, and a
DELCONSUMER drops the record with the consumer. A consumer only appears once it has been
handed at least one entry: a readgroup that hands out nothing writes
nothing at all, so a consumer that only ever polled an empty group is
not listed. These spin up real nodes (real TCP, real threads, real
disk) on localhost, like the rest of the suite.
"""

import contextlib
import io
import json
import time
import unittest

from harness import Cluster, client_request, wait_for_key
from raftkv.client import Session, main as client_main
from raftkv.client import xack as client_xack
from raftkv.client import xadd as client_xadd
from raftkv.client import xgroup_create as client_xgroup_create
from raftkv.client import xgroup_delconsumer as client_xgroup_delconsumer
from raftkv.client import xgroup_destroy as client_xgroup_destroy
from raftkv.client import xgroup_setid as client_xgroup_setid
from raftkv.client import xinfo_consumers as client_xinfo_consumers
from raftkv.client import xinfo_groups as client_xinfo_groups
from raftkv.client import xinfo_stream as client_xinfo_stream
from raftkv.client import xreadgroup as client_xreadgroup
from raftkv.store import KVStore


def xadd(addr, key="events", pairs=(("type", "login"),), id="*",
         client_id=None, request_id=None):
    msg = {"type": "client", "op": "xadd", "key": key,
           "pairs": [[f, v] for f, v in pairs], "id": id}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def xgroup_create(addr, key="events", group="workers",
                  start_id="$", mkstream=None, client_id=None,
                  request_id=None):
    msg = {"type": "client", "op": "xgroup_create", "key": key,
           "group": group, "start_id": start_id}
    if mkstream is not None:
        msg["mkstream"] = mkstream
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def xreadgroup(addr, key="events", group="workers",
               consumer="c1", id=">", count=None, noack=None,
               block=None, client_id=None, request_id=None):
    msg = {"type": "client", "op": "xreadgroup", "key": key,
           "group": group, "consumer": consumer, "id": id}
    if count is not None:
        msg["count"] = count
    if noack is not None:
        msg["noack"] = noack
    if block is not None:
        msg["block"] = block
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def xgroup_setid(addr, key="events", group="workers", id="$",
                 entries_read=None, client_id=None, request_id=None):
    msg = {"type": "client", "op": "xgroup_setid", "key": key,
           "group": group, "id": id}
    if entries_read is not None:
        msg["entries_read"] = entries_read
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def xgroup_destroy(addr, key="events", group="workers",
                   client_id=None, request_id=None):
    msg = {"type": "client", "op": "xgroup_destroy", "key": key,
           "group": group}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def xgroup_delconsumer(addr, key="events", group="workers",
                       consumer="c1", client_id=None, request_id=None):
    msg = {"type": "client", "op": "xgroup_delconsumer", "key": key,
           "group": group, "consumer": consumer}
    if client_id is not None:
        msg["client_id"] = client_id
    if request_id is not None:
        msg["request_id"] = request_id
    return client_request(addr, msg)


def xinfo(addr, key="events", sub="STREAM", group=None):
    msg = {"type": "client", "op": "xinfo", "sub": sub, "key": key}
    if group is not None:
        msg["group"] = group
    return client_request(addr, msg)


def _seed_store():
    """A store with a stream of three entries and a group created
    from "0" that has already been handed the first two — to c1,
    stamped at a fixed millisecond so the idle is exact."""
    store = KVStore()
    for entry_id in ("100-5", "100-6", "101-0"):
        store.apply({"op": "xadd", "key": "s",
                     "pairs": [["a", entry_id]], "id": entry_id})
    store.apply({"op": "xgroup_create", "key": "s",
                 "group": "g", "start_id": "0"})
    store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                 "consumer": "c1", "id": ">", "count": 2,
                 "seen_ms": 1700000000000})
    return store


class TestXInfoStore(unittest.TestCase):
    def test_stream_reports_length_top_groups_and_ends(self):
        """XINFO STREAM answers the length, the top ID, how many
        groups the stream has, and the first / last entry as [id,
        {field: value}] pairs."""
        store = _seed_store()
        self.assertEqual(store.xinfo_stream("s"), {
            "length": 3,
            "last_generated_id": "101-0",
            "groups": 1,
            "entries_added": 3,
            "max_deleted_entry_id": "0-0",
            "first_entry": ["100-5", {"a": "100-5"}],
            "last_entry": ["101-0", {"a": "101-0"}]})

    def test_stream_empty_reports_zero_and_no_ends(self):
        """A stream created with MKSTREAM and no entries yet
        reports length 0, top "0-0" like Redis, and no first or
        last entry — but it does have its one group."""
        store = KVStore()
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "g", "start_id": "$", "mkstream": True})
        self.assertEqual(store.xinfo_stream("s"), {
            "length": 0,
            "last_generated_id": "0-0",
            "groups": 1,
            "entries_added": 0,
            "max_deleted_entry_id": "0-0",
            "first_entry": None,
            "last_entry": None})

    def test_entries_added_survives_trim_and_delete(self):
        """XINFO STREAM `entries-added` (since v0.87.0) counts the
        entries ever appended: three appends, then an XTRIM that
        keeps one and an XDEL that takes another, leave length 0
        and entries-added 3 — the count survives both, since
        neither un-appends an entry."""
        store = _seed_store()
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 3)
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 1})
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 3)
        store.apply({"op": "xdel", "key": "s", "ids": ["101-0"]})
        self.assertEqual(store.xinfo_stream("s")["length"], 0)
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 3)

    def test_entries_added_counts_inline_trimmed_append(self):
        """An entry appended by an xadd with an inline MAXLEN 0
        trim — trimmed straight back out the moment it lands —
        still counts: it was appended, and the reply still
        carries its ID. The trim empties the stream and deletes
        the key, so the counter dies with it: a fresh stream
        after that starts at 1 again, like Redis."""
        store = KVStore()
        resp = store.apply({"op": "xadd", "key": "s",
                            "pairs": [["a", "1"]], "id": "100-5",
                            "trim_strategy": "MAXLEN",
                            "trim_threshold": 0})
        self.assertEqual(resp.get("xadd"), "100-5")
        self.assertEqual(resp.get("trimmed"), 1)
        self.assertIsNone(store.get("s"))
        resp = store.apply({"op": "xadd", "key": "s",
                            "pairs": [["a", "2"]], "id": "100-6"})
        self.assertEqual(resp.get("xadd"), "100-6")
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 1)

    def test_entries_added_on_pre_counter_blob(self):
        """A stream blob written before v0.87.0 carries no
        counter: XINFO STREAM reports the entries still present
        as the count — the best number knowable — and the first
        append after the upgrade starts the counter from there,
        so entries lost to trims before the upgrade stay
        uncounted, and later trims stop moving it."""
        store = KVStore()
        stream = {"last": "101-0",
                  "entries": [["100-5", {"a": "1"}],
                              ["101-0", {"a": "2"}]]}
        store.apply({"op": "xadd", "key": "s",
                     "pairs": [["a", "0"]], "id": "100-0"})
        # Replace the blob with a hand-built pre-v0.87.0 one: two
        # entries, no counter — as if an earlier version wrote
        # it and a trim had already taken a third.
        from raftkv.store import STREAM_PREFIX
        store._data["s"] = STREAM_PREFIX + json.dumps(
            stream, sort_keys=True, separators=(",", ":"))
        self.assertEqual(store.xinfo_stream("s")["length"], 2)
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 2)
        store.apply({"op": "xadd", "key": "s",
                     "pairs": [["a", "3"]], "id": "102-0"})
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 3)
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 1})
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 3)

    def test_max_deleted_entry_id_tracks_trim_and_delete(self):
        """XINFO STREAM `max-deleted-entry-id` (since v0.88.0) is
        the ID of the last entry a trim or delete took: three
        appends, an XTRIM that keeps one, and an XDEL that takes
        another, leave the max at the greatest ID that went — the
        trimmed head first, then the deleted tail — while
        entries-added still counts all three appends."""
        store = _seed_store()
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "0-0")
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 1})
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "100-6")
        store.apply({"op": "xdel", "key": "s", "ids": ["101-0"]})
        self.assertEqual(store.xinfo_stream("s")["length"], 0)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "101-0")
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 3)

    def test_max_deleted_entry_id_never_moves_backwards(self):
        """Deleting the newest entry first, then trimming older
        ones, leaves the max at the newest: the record is the
        greatest ID ever deleted, not the most recent deletion —
        an xdel of an entry already gone cannot rewind it
        either."""
        store = _seed_store()
        store.apply({"op": "xdel", "key": "s", "ids": ["101-0"]})
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "101-0")
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 1})
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "101-0")

    def test_max_deleted_entry_id_minid_trim(self):
        """A MINID trim records the greatest ID below the bound —
        the last entry the bound took, not the bound itself."""
        store = _seed_store()
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MINID", "threshold": "101-0"})
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "100-6")

    def test_max_deleted_entry_id_counts_inline_trimmed_append(self):
        """An entry appended by an xadd with an inline MAXLEN 0
        trim — trimmed straight back out the moment it lands —
        still counts as deleted: it was appended and then taken,
        so the max is its ID. The trim empties the stream and
        deletes the key, so the record dies with it: a fresh
        stream after that starts at "0-0" again, like Redis."""
        store = KVStore()
        resp = store.apply({"op": "xadd", "key": "s",
                            "pairs": [["a", "1"]], "id": "100-5",
                            "trim_strategy": "MAXLEN",
                            "trim_threshold": 0})
        self.assertEqual(resp.get("xadd"), "100-5")
        self.assertEqual(resp.get("trimmed"), 1)
        self.assertIsNone(store.get("s"))
        resp = store.apply({"op": "xadd", "key": "s",
                            "pairs": [["a", "2"]], "id": "100-6"})
        self.assertEqual(resp.get("xadd"), "100-6")
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "0-0")

    def test_max_deleted_entry_id_on_pre_counter_blob(self):
        """A stream blob written before v0.88.0 carries no
        max-deleted record: XINFO STREAM reports "0-0" — the
        entries it lost to trims before the upgrade are not
        knowable — and the first delete after the upgrade starts
        the record from the greatest ID that delete took, so a
        later delete of an already-gone entry cannot move it."""
        store = KVStore()
        stream = {"last": "101-0",
                  "entries": [["100-5", {"a": "1"}],
                              ["101-0", {"a": "2"}]],
                  "entries_added": 3}
        store.apply({"op": "xadd", "key": "s",
                     "pairs": [["a", "0"]], "id": "100-0"})
        # Replace the blob with a hand-built pre-v0.88.0 one: two
        # entries and an entries-added count, no max-deleted
        # record — as if an earlier version wrote it and a trim
        # had already taken a third.
        from raftkv.store import STREAM_PREFIX
        store._data["s"] = STREAM_PREFIX + json.dumps(
            stream, sort_keys=True, separators=(",", ":"))
        self.assertEqual(store.xinfo_stream("s")["length"], 2)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "0-0")
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 1})
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "100-5")
        store.apply({"op": "xdel", "key": "s", "ids": ["100-5"]})
        self.assertEqual(store.xinfo_stream("s")["length"], 1)
        self.assertEqual(
            store.xinfo_stream("s")["max_deleted_entry_id"], "100-5")

    def test_groups_report_last_delivered_lag_and_pending(self):
        """XINFO GROUPS answers one dict per group, sorted by name:
        the last-delivered ID, the entries-read count (None when
        no SETID ever set it), the lag — the entries after the
        last delivery — and the pending count."""
        store = _seed_store()
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "a", "start_id": "0"})
        self.assertEqual(store.xinfo_groups("s"), [
            {"name": "a", "last_delivered_id": "0-0",
             "entries_read": None, "lag": 3, "pending": 0},
            {"name": "g", "last_delivered_id": "100-6",
             "entries_read": None, "lag": 1, "pending": 2}])
        # A SETID that rewinds and sets ENTRIESREAD moves the lag
        # and reports the count it set.
        store.apply({"op": "xgroup_setid", "key": "s", "group": "g",
                     "id": "100-5", "entries_read": 9})
        self.assertEqual(store.xinfo_groups("s")[1], {
            "name": "g", "last_delivered_id": "100-5",
            "entries_read": 9, "lag": 2, "pending": 2})

    def test_consumers_report_pending_and_idle(self):
        """XINFO CONSUMERS answers one dict per consumer, sorted by
        name: the pending count and the idle milliseconds since
        that consumer was last handed an entry — measured against
        the now the caller passes in, so the store itself never
        reads a clock."""
        store = _seed_store()
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 3000, "lag": 1}])
        # A consumer handed entries by a delivery this version did
        # not stamp — a replayed pre-v0.70.0 log entry carries no
        # seen_ms — is still listed, with an idle of None rather
        # than a fabricated number, and a lag of None too: with no
        # last-delivered ID there is nothing to count past.
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c2", "id": ">"})
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 3000, "lag": 1},
             {"name": "c2", "pending": 1, "idle": None,
              "lag": None}])
        # An ack drops the pending count but the consumer stays
        # listed, with its idle still counting — and its lag
        # unchanged, since acking does not move what it was
        # handed last.
        store.apply({"op": "xack", "key": "s", "group": "g",
                     "ids": ["100-5"]})
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 1, "idle": 3000, "lag": 1},
             {"name": "c2", "pending": 1, "idle": None,
              "lag": None}])

    def test_consumers_report_lag(self):
        """XINFO CONSUMERS answers each consumer's lag — the
        entries in the stream past the newest entry ever handed
        to that consumer, the per-consumer analogue of the group
        lag: 0 when the consumer read to the head, more when
        entries it never saw were appended after its last
        delivery, and None when its deliveries all came from
        replays of pre-v0.74.0 log entries, which carry no
        last-delivered ID."""
        store = _seed_store()
        # c1 was handed 100-5 and 100-6; 101-0 sits past them.
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 3000, "lag": 1}])
        # c2 reads the rest: its lag is 0, and c1's is unchanged —
        # entries handed to another consumer still count as lag
        # for c1, since it has not read them.
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c2", "id": ">",
                     "seen_ms": 1700000001000})
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 3000, "lag": 1},
             {"name": "c2", "pending": 1, "idle": 2000, "lag": 0}])
        # A NOACK delivery hands entries out without recording
        # them pending, but it still moves the consumer's last
        # delivery: a second group shows c3 with pending 0 and
        # lag 2 after a one-entry NOACK read.
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "h", "start_id": "0"})
        store.apply({"op": "xreadgroup", "key": "s", "group": "h",
                     "consumer": "c3", "id": ">", "count": 1,
                     "noack": True, "seen_ms": 1700000002000})
        self.assertEqual(
            store.xinfo_consumers("s", "h", 1700000003000),
            [{"name": "c3", "pending": 0, "idle": 1000, "lag": 2}])
        # A re-read hands c1 its pending entries again — the
        # delivery counts rise — but never moves its last
        # delivery past what it was handed, so its lag stays 1.
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c1", "id": "0",
                     "seen_ms": 1700000002500})
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 500, "lag": 1},
             {"name": "c2", "pending": 1, "idle": 2000, "lag": 0}])
        # A claim moves the claimed entry to its new consumer and
        # records it as that consumer's last delivery: a fresh
        # c4 takes 100-5 off c1, so c4's lag is 2 — every entry
        # past 100-5 — while c1's stays 1 and c2's stays 0, since
        # c2 already read to the head and a claim of an older
        # entry never moves a last delivery backwards.
        store.apply({"op": "xclaim", "key": "s", "group": "g",
                     "consumer": "c4", "ids": ["100-5"],
                     "min_idle_ms": 0, "force": True,
                     "seen_ms": 1700000002800})
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 1, "idle": 500, "lag": 1},
             {"name": "c2", "pending": 1, "idle": 2000, "lag": 0},
             {"name": "c4", "pending": 1, "idle": 200, "lag": 2}])
        # The last-delivered IDs ride in the blob, so a snapshot
        # load rebuilds the lags exactly.
        loaded = KVStore()
        loaded.load(store.items())
        self.assertEqual(
            loaded.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 1, "idle": 500, "lag": 1},
             {"name": "c2", "pending": 1, "idle": 2000, "lag": 0},
             {"name": "c4", "pending": 1, "idle": 200, "lag": 2}])
        self.assertEqual(
            loaded.xinfo_consumers("s", "h", 1700000003000),
            [{"name": "c3", "pending": 0, "idle": 1000, "lag": 2}])

    def test_group_lag_survives_trim_of_unread_entries(self):
        """XINFO GROUPS lag (since v0.89.0) is counted from the
        entries-added counter, not the entries still in the
        stream: five appends, a group that read two, and a trim
        that takes a third entry the group never read leave the
        lag at 3 — the trimmed entry still counts, and so do the
        two that survive — and reading the rest brings it to 0,
        since the group has passed the trimmed entry by then."""
        store = KVStore()
        for entry_id in ("100-1", "100-2", "100-3", "100-4",
                         "100-5"):
            store.apply({"op": "xadd", "key": "s",
                         "pairs": [["a", entry_id]], "id": entry_id})
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "g", "start_id": "0"})
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c1", "id": ">", "count": 2,
                     "seen_ms": 1700000000000})
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 3)
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 2})
        self.assertEqual(store.xinfo_stream("s")["length"], 2)
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 5)
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 3)
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c1", "id": ">",
                     "seen_ms": 1700000001000})
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 0)

    def test_group_lag_survives_xdel_of_unread_entry(self):
        """An XDEL that takes an entry past the group's last
        delivery leaves the lag alone: the entry was appended
        after the delivery and never read, so it still counts —
        the old count from the surviving entries would have
        dropped it."""
        store = _seed_store()
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 1)
        store.apply({"op": "xdel", "key": "s", "ids": ["101-0"]})
        self.assertEqual(store.xinfo_stream("s")["length"], 2)
        self.assertEqual(
            store.xinfo_stream("s")["entries_added"], 3)
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 1)

    def test_consumer_lag_survives_trim_of_unread_entries(self):
        """XINFO CONSUMERS lag (since v0.89.0) is counted from
        the entries-added counter too: a consumer that read two
        of five keeps a lag of 3 after a trim takes a third entry
        it never read, and reading the rest brings it to 0."""
        store = KVStore()
        for entry_id in ("100-1", "100-2", "100-3", "100-4",
                         "100-5"):
            store.apply({"op": "xadd", "key": "s",
                         "pairs": [["a", entry_id]], "id": entry_id})
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "g", "start_id": "0"})
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c1", "id": ">", "count": 2,
                     "seen_ms": 1700000000000})
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 3000, "lag": 3}])
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 2})
        # The trim drops the pending references too — the default
        # mode is DELREF — but the consumer stays listed, and
        # its lag is still 3.
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 0, "idle": 3000, "lag": 3}])
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c1", "id": ">",
                     "seen_ms": 1700000001000})
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 2000, "lag": 0}])

    def test_setid_rewind_recomputes_lag(self):
        """A SETID that rewinds the read position recomputes the
        lag from the new position: a group that had read to the
        second of three entries and is set back to the first
        owes two again, not the one it owed before the rewind."""
        store = _seed_store()
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 1)
        store.apply({"op": "xgroup_setid", "key": "s", "group": "g",
                     "id": "100-5"})
        self.assertEqual(store.xinfo_groups("s")[0], {
            "name": "g", "last_delivered_id": "100-5",
            "entries_read": None, "lag": 2, "pending": 2})

    def test_group_lag_dollar_create_counts_only_new_entries(self):
        """A group created with "$" starts its lag at the entries
        added after it: three entries already there do not count,
        and reading the two appended after it brings the lag to
        0."""
        store = KVStore()
        for entry_id in ("100-5", "100-6", "101-0"):
            store.apply({"op": "xadd", "key": "s",
                         "pairs": [["a", entry_id]], "id": entry_id})
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "g", "start_id": "$"})
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 0)
        for entry_id in ("102-0", "103-0"):
            store.apply({"op": "xadd", "key": "s",
                         "pairs": [["a", entry_id]], "id": entry_id})
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 2)
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c1", "id": ">",
                     "seen_ms": 1700000000000})
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 0)

    def test_group_without_entries_upto_falls_back(self):
        """A group from before v0.89.0 carries no entries-upto
        count: when the counters can prove the count — nothing
        was ever deleted — its lag is still exact, and when they
        cannot — a trim took an entry past its last delivery —
        it falls back to counting the entries still in the
        stream, the old undercount, rather than guessing. The
        same holds for the consumer's lag."""
        store = KVStore()
        stream = {"last": "100-5",
                  "entries": [["100-1", {"a": "1"}],
                              ["100-2", {"a": "2"}],
                              ["100-3", {"a": "3"}],
                              ["100-4", {"a": "4"}],
                              ["100-5", {"a": "5"}]],
                  "entries_added": 5,
                  "groups": {"g": {
                      "last_delivered": "100-2",
                      "pending": {
                          "100-1": {"consumer": "c1",
                                    "deliveries": 1},
                          "100-2": {"consumer": "c1",
                                    "deliveries": 1}},
                      "consumers": {
                          "c1": {"last_seen_ms": 1700000000000,
                                 "last_delivered_id": "100-2"}}}}}
        store.apply({"op": "xadd", "key": "s",
                     "pairs": [["a", "0"]], "id": "100-0"})
        # Replace the blob with a hand-built pre-v0.89.0 one: a
        # group with no entries-upto count, as if an earlier
        # version wrote it.
        from raftkv.store import STREAM_PREFIX
        store._data["s"] = STREAM_PREFIX + json.dumps(
            stream, sort_keys=True, separators=(",", ":"))
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 3)
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 3000, "lag": 3}])
        # A trim that takes 100-3 — past the group's last
        # delivery, never read — leaves the counters unable to
        # prove the split, so both lags fall back to the two
        # entries still past it, one short of the true three.
        # The trim drops the pending references too — the
        # default mode is DELREF — but the group and consumer
        # stay listed.
        store.apply({"op": "xtrim", "key": "s",
                     "strategy": "MAXLEN", "threshold": 2})
        self.assertEqual(store.xinfo_groups("s")[0]["lag"], 2)
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 0, "idle": 3000, "lag": 2}])

    def test_consumer_that_only_polled_is_not_listed(self):
        """A consumer that only ever polled an empty group was
        never handed an entry, so the read wrote nothing and the
        consumer is not listed at all."""
        store = KVStore()
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "g", "start_id": "$", "mkstream": True})
        result = store.apply({"op": "xreadgroup", "key": "s",
                              "group": "g", "consumer": "c1",
                              "id": ">", "seen_ms": 1700000000000})
        self.assertEqual(result["entries"], [])
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000), [])

    def test_missing_key_group_and_wrongtype(self):
        """A missing key fails all three reports, a missing group
        fails CONSUMERS, and a plain string value fails all three
        as WRONGTYPE — a typo'd key or group must not read as an
        empty stream or group."""
        store = _seed_store()
        for fn in (lambda: store.xinfo_stream("nope"),
                   lambda: store.xinfo_groups("nope"),
                   lambda: store.xinfo_consumers("nope", "g", 0)):
            with self.assertRaises(ValueError):
                fn()
        with self.assertRaises(ValueError):
            store.xinfo_consumers("s", "nope", 0)
        store.apply({"op": "set", "key": "plain", "value": "v"})
        for fn in (lambda: store.xinfo_stream("plain"),
                   lambda: store.xinfo_groups("plain"),
                   lambda: store.xinfo_consumers("plain", "g", 0)):
            with self.assertRaises(TypeError):
                fn()

    def test_delconsumer_drops_last_seen_record(self):
        """DELCONSUMER drops the consumer's pending entries and its
        last-seen record, so XINFO CONSUMERS stops listing it —
        and the reply says a record went, even when the consumer
        held nothing pending."""
        store = _seed_store()
        result = store.apply({"op": "xgroup_delconsumer", "key": "s",
                              "group": "g", "consumer": "c1"})
        self.assertEqual(result["xgroup_delconsumer"], 2, result)
        self.assertEqual(result.get("consumer_dropped"), 1, result)
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000), [])
        self.assertEqual(store.xinfo_groups("s")[0]["pending"], 0)
        # A consumer that held nothing pending but was seen is
        # still dropped from the listing.
        store.apply({"op": "xreadgroup", "key": "s", "group": "g",
                     "consumer": "c2", "id": ">",
                     "seen_ms": 1700000000000})
        store.apply({"op": "xack", "key": "s", "group": "g",
                     "ids": ["101-0"]})
        result = store.apply({"op": "xgroup_delconsumer", "key": "s",
                              "group": "g", "consumer": "c2"})
        self.assertEqual(result["xgroup_delconsumer"], 0, result)
        self.assertEqual(result.get("consumer_dropped"), 1, result)
        self.assertEqual(
            store.xinfo_consumers("s", "g", 1700000003000), [])

    def test_xinfo_survives_snapshot_load(self):
        """The last-seen stamps and the entries-read count ride in
        the blob, so a snapshot load rebuilds the idle times and
        the group report exactly."""
        store = _seed_store()
        store.apply({"op": "xgroup_setid", "key": "s", "group": "g",
                     "id": "100-5", "entries_read": 9})
        loaded = KVStore()
        loaded.load(store.items())
        self.assertEqual(loaded.xinfo_stream("s")["length"], 3)
        self.assertEqual(loaded.xinfo_groups("s"), [
            {"name": "g", "last_delivered_id": "100-5",
             "entries_read": 9, "lag": 2, "pending": 2}])
        self.assertEqual(
            loaded.xinfo_consumers("s", "g", 1700000003000),
            [{"name": "c1", "pending": 2, "idle": 3000, "lag": 1}])

    def test_full_reports_entries_groups_and_pending(self):
        """XINFO STREAM FULL (since v0.92.0) reports the summary
        fields plus every entry still in the stream and the group
        with its pending list and its consumer: the seeded store
        has three entries, group g handed the first two to c1 at
        a fixed millisecond, so the full report lists all three
        entries, the group's pel with both pending entries —
        consumer c1, idle 3000ms at the queried now, one delivery
        each — and c1 with seen-time and active-time both 3000,
        since a delivery is the only interaction this store
        records, and its own pel with the same two entries."""
        store = _seed_store()
        self.assertEqual(store.xinfo_stream_full(
            "s", now_ms=1700000003000), {
                "length": 3,
                "last_generated_id": "101-0",
                "entries_added": 3,
                "max_deleted_entry_id": "0-0",
                "entries": [["100-5", {"a": "100-5"}],
                            ["100-6", {"a": "100-6"}],
                            ["101-0", {"a": "101-0"}]],
                "groups": [{
                    "name": "g",
                    "last_delivered_id": "100-6",
                    "entries_read": None,
                    "lag": 1,
                    "pel": [{"id": "100-5", "consumer": "c1",
                             "idle": 3000, "deliveries": 1},
                            {"id": "100-6", "consumer": "c1",
                             "idle": 3000, "deliveries": 1}],
                    "consumers": [{
                        "name": "c1",
                        "seen_time": 3000,
                        "active_time": 3000,
                        "pel": [{"id": "100-5", "idle": 3000,
                                 "deliveries": 1},
                                {"id": "100-6", "idle": 3000,
                                 "deliveries": 1}]}]}]})

    def test_full_count_caps_entries_only(self):
        """COUNT caps the entries in a FULL report — two of three
        with count 2, none with count 0 — while the groups ride
        whole, like Redis's COUNT."""
        store = _seed_store()
        report = store.xinfo_stream_full("s", now_ms=1700000003000,
                                         count=2)
        self.assertEqual(report["length"], 3, report)
        self.assertEqual(report["entries"],
                         [["100-5", {"a": "100-5"}],
                          ["100-6", {"a": "100-6"}]], report)
        self.assertEqual(len(report["groups"]), 1, report)
        self.assertEqual(len(report["groups"][0]["pel"]), 2, report)
        report = store.xinfo_stream_full("s", now_ms=1700000003000,
                                         count=0)
        self.assertEqual(report["entries"], [], report)
        self.assertEqual(len(report["groups"]), 1, report)

    def test_full_empty_stream_and_errors(self):
        """A FULL report on a stream created with MKSTREAM and no
        entries yet lists no entries and its one group with an
        empty pending list and no consumers — and a missing key,
        a plain string value, and a bad count are the same
        errors the summary form raises."""
        store = KVStore()
        store.apply({"op": "xgroup_create", "key": "s",
                     "group": "g", "start_id": "$", "mkstream": True})
        self.assertEqual(store.xinfo_stream_full(
            "s", now_ms=1700000003000), {
                "length": 0,
                "last_generated_id": "0-0",
                "entries_added": 0,
                "max_deleted_entry_id": "0-0",
                "entries": [],
                "groups": [{"name": "g",
                            "last_delivered_id": None,
                            "entries_read": None,
                            "lag": 0,
                            "pel": [],
                            "consumers": []}]})
        with self.assertRaises(ValueError):
            store.xinfo_stream_full("nope", now_ms=1700000003000)
        store.apply({"op": "set", "key": "plain", "value": "x"})
        with self.assertRaises(TypeError):
            store.xinfo_stream_full("plain", now_ms=1700000003000)
        with self.assertRaises(ValueError):
            store.xinfo_stream_full("s", now_ms=1700000003000,
                                    count=-1)
        with self.assertRaises(ValueError):
            store.xinfo_stream_full("s", now_ms=1700000003000,
                                    count=True)

    def test_full_ack_shrinks_the_pending_lists(self):
        """An ack drops the entry from the group's pel and from
        the consumer's pel, while the entries and the consumer
        listing stay: the consumer still holds nothing pending,
        but it was handed an entry, so it is still listed."""
        store = _seed_store()
        store.apply({"op": "xack", "key": "s", "group": "g",
                     "ids": ["100-5"]})
        report = store.xinfo_stream_full("s", now_ms=1700000003000)
        group = report["groups"][0]
        self.assertEqual([e["id"] for e in group["pel"]],
                         ["100-6"], report)
        self.assertEqual(group["consumers"][0]["pel"],
                         [{"id": "100-6", "idle": 3000,
                           "deliveries": 1}], report)
        self.assertEqual(len(report["entries"]), 3, report)


class TestXInfoCluster(unittest.TestCase):
    def test_full_flow_reports_replicate(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for entry_id in ("100-5", "100-6", "101-0"):
                resp = xadd(addr, pairs=(("a", entry_id),),
                            id=entry_id)
                self.assertEqual(resp.get("status"), "ok", resp)
            resp = xgroup_create(addr, start_id="0")
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = xreadgroup(addr, consumer="c1", count=2)
            self.assertEqual([e[0] for e in resp.get("entries")],
                             ["100-5", "100-6"])
            resp = xreadgroup(addr, consumer="c2")
            self.assertEqual([e[0] for e in resp.get("entries")],
                             ["101-0"])
            # Every node agrees on the stream report, once the
            # deliveries have replicated to each of them.
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "events",
                                 cluster.nodes[leader.id].sm.get(
                                     "events")))
                node = cluster.nodes[node_id]
                self.assertEqual(node.sm.xinfo_stream("events"), {
                    "length": 3,
                    "last_generated_id": "101-0",
                    "groups": 1,
                    "entries_added": 3,
                    "max_deleted_entry_id": "0-0",
                    "first_entry": ["100-5", {"a": "100-5"}],
                    "last_entry": ["101-0", {"a": "101-0"}]})
                self.assertEqual(node.sm.xinfo_groups("events"), [
                    {"name": "workers",
                     "last_delivered_id": "101-0",
                     "entries_read": None, "lag": 0,
                     "pending": 3}])
            # The consumers report rides the ReadIndex path, so it
            # is linearizable: both consumers are listed, c1 with
            # two pending and c2 with one, and both idle times are
            # real — non-negative integers that grow as time passes.
            resp = xinfo(addr, sub="CONSUMERS", group="workers")
            self.assertEqual(resp.get("status"), "ok", resp)
            consumers = resp.get("consumers")
            self.assertEqual(
                [(c["name"], c["pending"]) for c in consumers],
                [("c1", 2), ("c2", 1)], resp)
            for consumer in consumers:
                self.assertIsInstance(consumer["idle"], int, resp)
                self.assertGreaterEqual(consumer["idle"], 0, resp)
            first_idle = {c["name"]: c["idle"] for c in consumers}
            time.sleep(0.5)
            resp = xinfo(addr, sub="CONSUMERS", group="workers")
            second_idle = {c["name"]: c["idle"]
                           for c in resp.get("consumers")}
            for name in first_idle:
                self.assertGreater(second_idle[name], first_idle[name],
                                   (name, first_idle, second_idle))
            # An ack drops the pending count in the report, and a
            # SETID ENTRIESREAD shows up in the groups report.
            self.assertEqual(
                client_xack(addr, "events", "workers",
                            ["100-5"]).get("xack"), 1)
            resp = xinfo(addr, sub="GROUPS")
            self.assertEqual(resp.get("groups"), [
                {"name": "workers", "last_delivered_id": "101-0",
                 "entries_read": None, "lag": 0, "pending": 2}],
                resp)
            self.assertEqual(
                xgroup_setid(addr, id="100-5",
                             entries_read=2).get("status"), "ok")
            resp = xinfo(addr, sub="GROUPS")
            self.assertEqual(resp.get("groups"), [
                {"name": "workers", "last_delivered_id": "100-5",
                 "entries_read": 2, "lag": 2, "pending": 2}],
                resp)
            # Dropping a consumer removes it from the consumers
            # report; destroying the group removes it from the
            # groups report, and CONSUMERS then errors.
            self.assertEqual(
                xgroup_delconsumer(addr, consumer="c1")
                .get("xgroup_delconsumer"), 1)
            resp = xinfo(addr, sub="CONSUMERS", group="workers")
            self.assertEqual(
                [c["name"] for c in resp.get("consumers")], ["c2"],
                resp)
            self.assertEqual(
                xgroup_destroy(addr).get("xgroup_destroy"), 1)
            resp = xinfo(addr, sub="GROUPS")
            self.assertEqual(resp.get("groups"), [], resp)
            resp = xinfo(addr, sub="CONSUMERS", group="workers")
            self.assertEqual(resp.get("status"), "error", resp)
            # The stream itself is untouched by the destroy.
            resp = xinfo(addr, sub="STREAM")
            self.assertEqual(resp.get("length"), 3, resp)
            self.assertEqual(resp.get("groups"), 0, resp)
        finally:
            cluster.stop_all()

    def test_entries_added_replicates_and_survives_trim(self):
        """XINFO STREAM `entries-added` replicates to every node
        and survives a trim: five appends, then an XTRIM that
        keeps two, leave length 2 and entries-added 5 on every
        node — and the Session method reports the same count,
        since it rides the same ReadIndex path."""
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for entry_id in ("100-1", "100-2", "100-3", "100-4",
                             "100-5"):
                resp = xadd(addr, pairs=(("n", entry_id),),
                            id=entry_id)
                self.assertEqual(resp.get("status"), "ok", resp)
            msg = {"type": "client", "op": "xtrim", "key": "events",
                   "strategy": "MAXLEN", "threshold": 2}
            resp = client_request(addr, msg)
            self.assertEqual(resp.get("xtrim"), 3, resp)
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "events",
                                 cluster.nodes[leader.id].sm.get(
                                     "events")))
                report = cluster.nodes[node_id].sm.xinfo_stream(
                    "events")
                self.assertEqual(report["length"], 2, report)
                self.assertEqual(report["entries_added"], 5, report)
            session = Session(addr)
            resp = session.xinfo_stream("events")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("length"), 2, resp)
            self.assertEqual(resp.get("entries_added"), 5, resp)
        finally:
            cluster.stop_all()

    def test_group_lag_replicates_and_survives_trim(self):
        """XINFO GROUPS / CONSUMERS lag replicates to every node
        and survives a trim: five appends, a group that read two,
        and a trim that takes a third entry the group never read
        leave the lag at 3 on every node — and the Session
        methods report the same count, since they ride the same
        ReadIndex path."""
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for entry_id in ("100-1", "100-2", "100-3", "100-4",
                             "100-5"):
                resp = xadd(addr, pairs=(("n", entry_id),),
                            id=entry_id)
                self.assertEqual(resp.get("status"), "ok", resp)
            resp = xgroup_create(addr, start_id="0")
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = xreadgroup(addr, consumer="c1", count=2)
            self.assertEqual([e[0] for e in resp.get("entries")],
                             ["100-1", "100-2"])
            msg = {"type": "client", "op": "xtrim", "key": "events",
                   "strategy": "MAXLEN", "threshold": 2}
            resp = client_request(addr, msg)
            self.assertEqual(resp.get("xtrim"), 3, resp)
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "events",
                                 cluster.nodes[leader.id].sm.get(
                                     "events")))
                node = cluster.nodes[node_id]
                self.assertEqual(node.sm.xinfo_groups("events"), [
                    {"name": "workers",
                     "last_delivered_id": "100-2",
                     "entries_read": None, "lag": 3,
                     "pending": 0}])
                consumers = node.sm.xinfo_consumers(
                    "events", "workers", 1700000003000)
                self.assertEqual(
                    [(c["name"], c["pending"], c["lag"])
                     for c in consumers],
                    [("c1", 0, 3)])
            session = Session(addr)
            resp = session.xinfo_groups("events")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("groups")[0]["lag"], 3, resp)
            resp = session.xinfo_consumers("events", "workers")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(
                resp.get("consumers")[0]["lag"], 3, resp)
        finally:
            cluster.stop_all()

    def test_max_deleted_entry_id_replicates_and_survives_trim(self):
        """XINFO STREAM `max-deleted-entry-id` replicates to every
        node and survives a later trim: five appends, an XDEL of
        the newest, and an XTRIM that keeps two, leave length 2
        and max-deleted-entry-id at the deleted newest on every
        node — the later trim of older entries cannot move it
        backwards — and the Session method reports the same ID,
        since it rides the same ReadIndex path."""
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for entry_id in ("100-1", "100-2", "100-3", "100-4",
                             "100-5"):
                resp = xadd(addr, pairs=(("n", entry_id),),
                            id=entry_id)
                self.assertEqual(resp.get("status"), "ok", resp)
            msg = {"type": "client", "op": "xdel", "key": "events",
                   "ids": ["100-5"]}
            resp = client_request(addr, msg)
            self.assertEqual(resp.get("xdel"), 1, resp)
            msg = {"type": "client", "op": "xtrim", "key": "events",
                   "strategy": "MAXLEN", "threshold": 2}
            resp = client_request(addr, msg)
            self.assertEqual(resp.get("xtrim"), 2, resp)
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "events",
                                 cluster.nodes[leader.id].sm.get(
                                     "events")))
                report = cluster.nodes[node_id].sm.xinfo_stream(
                    "events")
                self.assertEqual(report["length"], 2, report)
                self.assertEqual(report["entries_added"], 5, report)
                self.assertEqual(report["max_deleted_entry_id"],
                                 "100-5", report)
            session = Session(addr)
            resp = session.xinfo_stream("events")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("length"), 2, resp)
            self.assertEqual(resp.get("max_deleted_entry_id"),
                             "100-5", resp)
        finally:
            cluster.stop_all()

    def test_consumers_report_lag_replicated(self):
        """XINFO CONSUMERS reports each consumer's lag on every
        node: the entries past the newest entry that consumer was
        handed — 1 for a consumer that stopped one entry short of
        the head, 0 for one that read to it — and the lag grows
        when a new entry is appended past a consumer that has
        stopped reading."""
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for entry_id in ("100-5", "100-6", "101-0"):
                self.assertEqual(
                    xadd(addr, pairs=(("a", entry_id),),
                         id=entry_id).get("status"), "ok")
            self.assertEqual(
                xgroup_create(addr, start_id="0").get("status"), "ok")
            self.assertEqual(
                [e[0] for e in xreadgroup(addr, consumer="c1",
                                          count=2).get("entries")],
                ["100-5", "100-6"])
            self.assertEqual(
                [e[0] for e in xreadgroup(addr, consumer="c2")
                 .get("entries")],
                ["101-0"])
            # Both consumers' lags replicate to every node.
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "events",
                                 cluster.nodes[leader.id].sm.get(
                                     "events")))
                by_name = {
                    c["name"]: c
                    for c in cluster.nodes[node_id].sm
                    .xinfo_consumers("events", "workers",
                                     int(time.time() * 1000))}
                self.assertEqual(by_name["c1"]["lag"], 1, by_name)
                self.assertEqual(by_name["c2"]["lag"], 0, by_name)
            # One more entry past c1, which has stopped reading:
            # its lag grows to 2, and c2's stays 0 once it reads
            # the new entry too.
            self.assertEqual(
                xadd(addr, pairs=(("a", "102-0"),),
                     id="102-0").get("status"), "ok")
            self.assertEqual(
                [e[0] for e in xreadgroup(addr, consumer="c2")
                 .get("entries")],
                ["102-0"])
            resp = xinfo(addr, sub="CONSUMERS", group="workers")
            by_name = {c["name"]: c for c in resp.get("consumers")}
            self.assertEqual(by_name["c1"]["lag"], 2, resp)
            self.assertEqual(by_name["c2"]["lag"], 0, resp)
        finally:
            cluster.stop_all()

    def test_invalid_args_rejected_with_no_log_entry(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(
                client_request(addr, {"type": "client", "op": "set",
                                      "key": "plain",
                                      "value": "v"}).get("status"),
                "ok")
            before = len(leader.log)
            # A bad subcommand, an empty key, or an empty group for
            # CONSUMERS is a client error with no log entry.
            for msg in (
                    {"type": "client", "op": "xinfo", "sub": "BOGUS",
                     "key": "events"},
                    {"type": "client", "op": "xinfo", "sub": "stream",
                     "key": ""},
                    {"type": "client", "op": "xinfo",
                     "sub": "CONSUMERS", "key": "events",
                     "group": ""},
                    {"type": "client", "op": "xinfo",
                     "sub": "CONSUMERS", "key": "events"}):
                resp = client_request(addr, msg)
                self.assertEqual(resp.get("status"), "error", (msg,
                                                                resp))
            self.assertEqual(len(leader.log), before)
            # A missing key or group, and a plain string value, are
            # errors in the payload — also with no log entry, since
            # a read never appends one.
            for msg in (
                    {"type": "client", "op": "xinfo", "sub": "STREAM",
                     "key": "nope"},
                    {"type": "client", "op": "xinfo", "sub": "GROUPS",
                     "key": "nope"},
                    {"type": "client", "op": "xinfo",
                     "sub": "CONSUMERS", "key": "nope",
                     "group": "workers"},
                    {"type": "client", "op": "xinfo", "sub": "STREAM",
                     "key": "plain"},
                    {"type": "client", "op": "xinfo", "sub": "GROUPS",
                     "key": "plain"},
                    {"type": "client", "op": "xinfo",
                     "sub": "CONSUMERS", "key": "plain",
                     "group": "workers"}):
                resp = client_request(addr, msg)
                self.assertEqual(resp.get("status"), "error", (msg,
                                                                resp))
            self.assertEqual(len(leader.log), before)
            # The subcommand is matched case-insensitively.
            self.assertEqual(
                client_request(addr, {"type": "client", "op": "xinfo",
                                      "sub": "stream",
                                      "key": "plain"})
                .get("status"), "error")
            xadd(addr, id="100-5")
            resp = client_request(addr, {"type": "client",
                                         "op": "xinfo", "sub": "stream",
                                         "key": "events"})
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("length"), 1, resp)
        finally:
            cluster.stop_all()

    def test_session_methods(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.xadd("events", {"a": "1"},
                                 id="100-5").get("status"), "ok")
                self.assertEqual(
                    session.xgroup_create("events", "workers",
                                          "0").get("status"), "ok")
                self.assertEqual(
                    session.xreadgroup("events", "workers", "c1")
                    .get("entries"),
                    [["100-5", {"a": "1"}]])
                resp = session.xinfo_stream("events")
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(resp.get("length"), 1, resp)
                self.assertEqual(resp.get("groups"), 1, resp)
                self.assertEqual(resp.get("first_entry"),
                                 ["100-5", {"a": "1"}], resp)
                resp = session.xinfo_groups("events")
                self.assertEqual(resp.get("groups"), [
                    {"name": "workers",
                     "last_delivered_id": "100-5",
                     "entries_read": None, "lag": 0,
                     "pending": 1}], resp)
                resp = session.xinfo_consumers("events", "workers")
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(len(resp.get("consumers")), 1, resp)
                self.assertEqual(resp["consumers"][0]["name"], "c1",
                                 resp)
                self.assertEqual(resp["consumers"][0]["pending"], 1,
                                 resp)
                self.assertIsInstance(resp["consumers"][0]["idle"],
                                      int, resp)
                # A bad group never goes on the wire, and a missing
                # key or group is an error, not an empty report.
                resp = session.xinfo_consumers("events", "")
                self.assertEqual(resp.get("status"), "error", resp)
                resp = session.xinfo_stream("nope")
                self.assertEqual(resp.get("status"), "error", resp)
                resp = session.xinfo_groups("nope")
                self.assertEqual(resp.get("status"), "error", resp)
                resp = session.xinfo_consumers("events", "ghost")
                self.assertEqual(resp.get("status"), "error", resp)
        finally:
            cluster.stop_all()

    def test_module_functions_from_follower(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            follower_id = next(n for n in cluster.live
                               if n != leader.id)
            follower_addr = cluster.addrs[follower_id]
            leader_addr = cluster.addrs[leader.id]
            self.assertEqual(
                client_xadd(leader_addr, "events", {"a": "1"},
                            id="100-5").get("status"), "ok")
            self.assertEqual(
                client_xgroup_create(follower_addr, "events",
                                     "workers",
                                     "0").get("status"), "ok")
            self.assertEqual(
                client_xreadgroup(follower_addr, "events", "workers",
                                  "c1").get("entries"),
                [["100-5", {"a": "1"}]])
            resp = client_xinfo_stream(follower_addr, "events")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("length"), 1, resp)
            self.assertEqual(resp.get("last_generated_id"), "100-5",
                             resp)
            resp = client_xinfo_groups(follower_addr, "events")
            self.assertEqual(resp.get("groups"), [
                {"name": "workers", "last_delivered_id": "100-5",
                 "entries_read": None, "lag": 0, "pending": 1}],
                resp)
            resp = client_xinfo_consumers(follower_addr, "events",
                                          "workers")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(len(resp.get("consumers")), 1, resp)
            self.assertEqual(resp["consumers"][0]["name"], "c1", resp)
            self.assertIsInstance(resp["consumers"][0]["idle"], int,
                                  resp)
            # A bad group never goes on the wire.
            self.assertEqual(
                client_xinfo_consumers(follower_addr, "events", "")
                .get("status"), "error")
            self.assertEqual(
                client_xinfo_stream(follower_addr, "nope")
                .get("status"), "error")
        finally:
            cluster.stop_all()

    def test_pipelined_readgroup_stamps_last_seen(self):
        """A readgroup sent through a pipeline is stamped by the
        leader like any other, so its consumer shows up in XINFO
        CONSUMERS with a real idle — the stamp covers the pipeline
        path, not just the direct one."""
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            with Session(addr) as session:
                self.assertEqual(
                    session.xadd("events", {"a": "1"},
                                 id="100-5").get("status"), "ok")
                self.assertEqual(
                    session.xgroup_create("events", "workers",
                                          "0").get("status"), "ok")
                replies = session.pipeline([
                    {"op": "xreadgroup", "key": "events",
                     "group": "workers", "consumer": "c1"},
                ])
                self.assertEqual(len(replies), 1, replies)
                self.assertEqual(replies[0].get("entries"),
                                 [["100-5", {"a": "1"}]], replies[0])
                resp = session.xinfo_consumers("events", "workers")
                self.assertEqual(resp.get("status"), "ok", resp)
                self.assertEqual(len(resp.get("consumers")), 1, resp)
                self.assertEqual(resp["consumers"][0]["name"], "c1",
                                 resp)
                self.assertIsInstance(resp["consumers"][0]["idle"],
                                      int, resp)
                self.assertGreaterEqual(resp["consumers"][0]["idle"],
                                        0, resp)
        finally:
            cluster.stop_all()

    def test_xinfo_survives_snapshot_and_restart(self):
        cluster = Cluster(3, snapshot_threshold=5)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            self.assertEqual(xadd(addr, id="100-5").get("xadd"),
                             "100-5")
            self.assertEqual(
                xgroup_create(addr, start_id="0").get("status"), "ok")
            self.assertEqual(
                xreadgroup(addr).get("entries"),
                [["100-5", {"type": "login"}]])
            self.assertEqual(
                xgroup_setid(addr, id="0",
                             entries_read=4).get("status"), "ok")
            # Enough writes to compact the log past the group ops.
            for i in range(10):
                self.assertEqual(
                    client_request(
                        addr, {"type": "client", "op": "set",
                               "key": f"pad{i}", "value": "x"})
                    .get("status"), "ok")
            cluster.stop_node(leader.id)
            cluster.restart_node(leader.id)
            new_leader = cluster.wait_for_leader()
            addr = cluster.addrs[new_leader.id]
            # The group survived the snapshot + restart with its
            # rewound position, entries-read count, and the
            # consumer's last-seen stamp: the idle is real, not
            # None, and the entry is still pending for c1 — and
            # the lag survived too: c1 was handed 100-5, the only
            # entry, so it sits at 0.
            resp = xinfo(addr, sub="GROUPS")
            self.assertEqual(resp.get("groups"), [
                {"name": "workers", "last_delivered_id": "0-0",
                 "entries_read": 4, "lag": 1, "pending": 1}], resp)
            resp = xinfo(addr, sub="CONSUMERS", group="workers")
            self.assertEqual(len(resp.get("consumers")), 1, resp)
            self.assertEqual(resp["consumers"][0]["name"], "c1", resp)
            self.assertEqual(resp["consumers"][0]["pending"], 1, resp)
            self.assertEqual(resp["consumers"][0]["lag"], 0, resp)
            self.assertIsInstance(resp["consumers"][0]["idle"], int,
                                  resp)
        finally:
            cluster.stop_all()

    def test_cli_end_to_end(self):
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            node = f"127.0.0.1:{cluster.addrs[leader.id][1]}"
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xadd", "events",
                                  "100-5", "a", "1"])
            self.assertEqual(rc, 0, out.getvalue())
            self.assertEqual(out.getvalue().strip(), "100-5")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xgroup_create",
                                  "events", "workers", "0"])
            self.assertEqual(rc, 0, out.getvalue())
            self.assertEqual(out.getvalue().strip(), "OK")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xreadgroup",
                                  "events", "workers", "c1"])
            self.assertEqual(rc, 0, out.getvalue())
            self.assertEqual(json.loads(out.getvalue()),
                             [["100-5", {"a": "1"}]])
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xinfo", "STREAM",
                                  "events"])
            self.assertEqual(rc, 0, out.getvalue())
            self.assertEqual(json.loads(out.getvalue()), {
                "length": 1, "last_generated_id": "100-5",
                "groups": 1, "entries_added": 1,
                "max_deleted_entry_id": "0-0",
                "first_entry": ["100-5", {"a": "1"}],
                "last_entry": ["100-5", {"a": "1"}]})
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xinfo", "GROUPS",
                                  "events"])
            self.assertEqual(rc, 0, out.getvalue())
            self.assertEqual(json.loads(out.getvalue()), [
                {"name": "workers", "last_delivered_id": "100-5",
                 "entries_read": None, "lag": 0, "pending": 1}])
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xinfo",
                                  "CONSUMERS", "events", "workers"])
            self.assertEqual(rc, 0, out.getvalue())
            consumers = json.loads(out.getvalue())
            self.assertEqual(len(consumers), 1)
            self.assertEqual(consumers[0]["name"], "c1")
            self.assertEqual(consumers[0]["pending"], 1)
            self.assertEqual(consumers[0]["lag"], 0)
            self.assertIsInstance(consumers[0]["idle"], int)
            # A missing key errors, and CONSUMERS without a group
            # is a usage error, not a request.
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xinfo", "STREAM",
                                  "nope"])
            self.assertEqual(rc, 1, out.getvalue())
        finally:
            cluster.stop_all()

    def test_full_reports_replicate(self):
        """XINFO STREAM FULL rides the ReadIndex path, so the
        Session method reports the whole stream — its entries and
        its group with the pending list and the consumers — and
        every node agrees on it once the deliveries have
        replicated; COUNT caps the entries the Session sees, and
        a bad count is an error, not a request."""
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            for entry_id in ("100-5", "100-6", "101-0"):
                resp = xadd(addr, pairs=(("a", entry_id),),
                            id=entry_id)
                self.assertEqual(resp.get("status"), "ok", resp)
            resp = xgroup_create(addr, start_id="0")
            self.assertEqual(resp.get("status"), "ok", resp)
            resp = xreadgroup(addr, consumer="c1", count=2)
            self.assertEqual([e[0] for e in resp.get("entries")],
                             ["100-5", "100-6"])
            resp = xreadgroup(addr, consumer="c2")
            self.assertEqual([e[0] for e in resp.get("entries")],
                             ["101-0"])
            for node_id in cluster.live:
                self.assertTrue(
                    wait_for_key(cluster.nodes[node_id], "events",
                                 cluster.nodes[leader.id].sm.get(
                                     "events")))
                report = cluster.nodes[node_id].sm.xinfo_stream_full(
                    "events", now_ms=int(time.time() * 1000))
                self.assertEqual(report["length"], 3, report)
                self.assertEqual(
                    [e[0] for e in report["entries"]],
                    ["100-5", "100-6", "101-0"], report)
                self.assertEqual(len(report["groups"]), 1, report)
                group = report["groups"][0]
                self.assertEqual(group["name"], "workers", report)
                self.assertEqual(group["last_delivered_id"], "101-0",
                                 report)
                self.assertEqual(group["lag"], 0, report)
                self.assertEqual(
                    [(e["id"], e["consumer"])
                     for e in group["pel"]],
                    [("100-5", "c1"), ("100-6", "c1"),
                     ("101-0", "c2")], report)
                for entry in group["pel"]:
                    self.assertIsInstance(entry["idle"], int, report)
                    self.assertGreaterEqual(entry["idle"], 0, report)
                    self.assertEqual(entry["deliveries"], 1, report)
                self.assertEqual(
                    [(c["name"],
                      [e["id"] for e in c["pel"]])
                     for c in group["consumers"]],
                    [("c1", ["100-5", "100-6"]), ("c2", ["101-0"])],
                    report)
                for consumer in group["consumers"]:
                    self.assertIsInstance(consumer["seen_time"], int,
                                          report)
                    self.assertEqual(consumer["seen_time"],
                                     consumer["active_time"], report)
            session = Session(addr)
            resp = session.xinfo_stream("events", full=True)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("length"), 3, resp)
            self.assertEqual(
                [e[0] for e in resp.get("entries")],
                ["100-5", "100-6", "101-0"], resp)
            self.assertEqual(
                [e["id"] for e in resp.get("groups")[0]["pel"]],
                ["100-5", "100-6", "101-0"], resp)
            resp = session.xinfo_stream("events", full=True, count=1)
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertEqual(resp.get("entries"),
                             [["100-5", {"a": "100-5"}]], resp)
            self.assertEqual(len(resp.get("groups")[0]["pel"]), 3,
                             resp)
            resp = session.xinfo_stream("events", full=True, count=-1)
            self.assertEqual(resp.get("status"), "error", resp)
            # The plain summary form is unchanged by the FULL flag.
            resp = session.xinfo_stream("events")
            self.assertEqual(resp.get("status"), "ok", resp)
            self.assertNotIn("entries", resp, resp)
            self.assertEqual(resp.get("first_entry"),
                             ["100-5", {"a": "100-5"}], resp)
        finally:
            cluster.stop_all()

    def test_full_cli(self):
        """The CLI prints a FULL report as JSON with --full, and
        --count caps the entries it prints."""
        cluster = Cluster(3)
        try:
            cluster.start_all()
            leader = cluster.wait_for_leader()
            addr = cluster.addrs[leader.id]
            node = f"{addr[0]}:{addr[1]}"
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xadd", "events",
                                  "100-5", "a", "1"])
            self.assertEqual(rc, 0, out.getvalue())
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xgroup_create",
                                  "events", "workers", "0"])
            self.assertEqual(rc, 0, out.getvalue())
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xreadgroup",
                                  "events", "workers", "c1"])
            self.assertEqual(rc, 0, out.getvalue())
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xinfo", "STREAM",
                                  "events", "--full"])
            self.assertEqual(rc, 0, out.getvalue())
            report = json.loads(out.getvalue())
            self.assertEqual(report["length"], 1, report)
            self.assertEqual(report["entries"],
                             [["100-5", {"a": "1"}]], report)
            self.assertEqual(report["groups"][0]["name"], "workers",
                             report)
            self.assertEqual(
                [e["id"] for e in report["groups"][0]["pel"]],
                ["100-5"], report)
            self.assertEqual(
                report["groups"][0]["consumers"][0]["name"], "c1",
                report)
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = client_main(["--node", node, "xinfo", "STREAM",
                                  "events", "--full", "--count", "0"])
            self.assertEqual(rc, 0, out.getvalue())
            report = json.loads(out.getvalue())
            self.assertEqual(report["entries"], [], report)
            self.assertEqual(len(report["groups"][0]["pel"]), 1,
                             report)
        finally:
            cluster.stop_all()


if __name__ == "__main__":
    unittest.main()
