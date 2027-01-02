"""Raft consensus (Ongaro & Ousterhout, 2014), one class, stdlib only.

Threading model
---------------
- A TCP server thread accepts RPCs; each connection gets a handler thread.
- A timer thread drives elections and heartbeats.
- Client requests run on connection threads.
All mutable Raft state is guarded by a single re-entrant lock, and network
I/O is *always* done outside the lock. That last rule is load-bearing:
two nodes RPC-ing each other at the same time must never hold each
other's lock while waiting on the network, or they deadlock.

Log indexing
-------------
Log entries are 1-based, as in the Raft paper (entry 1 is log[0]).
``prev_log_index == 0`` means "no previous entry" (empty prefix).

Persistence
-----------
Per node, in ``data_dir``:
- ``meta.json`` — current_term, voted_for, commit_index (rewritten
  atomically via tmp file + rename whenever it changes).
- ``log.jsonl`` — one JSON object per line,
  {"term": n, "index": g, "command": {...}}. Appended in batches with
  one fsync per batch (group commit); rewritten whole when the log is
  truncated by a conflicting AppendEntries or compacted by a snapshot.
  Each entry carries its global log index so a restart can tell a
  pre-snapshot entry (index <= snapshot_index) from a live one.
- ``snapshot.json`` — {"last_included_index": n, "last_included_term": t,
  "state": {...}}, the compacted state machine as of index n, written
  atomically. The in-memory log holds only entries *after* the
  snapshot; global index of log[k] is snapshot_index + k + 1. The
  snapshot also carries the voting config and the client-dedup keys
  covered by the compacted prefix, so neither is lost to compaction.

On restart the node loads the snapshot into the state machine, then
replays the remaining committed log entries, so it rejoins with the
same state it had — without replaying the whole history.
"""

from __future__ import annotations

import bisect
import json
import math
import os
import random
import threading
import time
from pathlib import Path

from .store import (_parse_zlex_bound, _parse_zscore_bound,
                    deserialize_value, SORT_MAX_GET_PATTERNS,
                    ZMSCORE_MAX_MEMBERS)
from .transport import send_rpc, serve_in_background
from .watch import WatchManager

# Randomized election timeout. Short values keep the test suite and the
# demo snappy; 150-300 ms is comfortably above localhost RTT.
ELECTION_TIMEOUT_MIN = 0.15
ELECTION_TIMEOUT_MAX = 0.30
HEARTBEAT_INTERVAL = 0.05
RPC_TIMEOUT = 0.5
CLIENT_COMMIT_TIMEOUT = 10.0
LEADER_LEASE_TIMEOUT = 1.0
# A watch RPC waits at most this long for an event. The transport
# handler thread's socket timeout is 30s, so a watch must answer
# before that or its reply can never be sent; 25s leaves headroom.
WATCH_MAX_TIMEOUT = 25.0
# A multi-get RPC serves at most this many keys in one request. One
# frame carries the whole batch, so an unbounded list could hold a
# worker (and its connection) for an arbitrarily long encode; 1000
# keys of 32-byte values is ~32 KiB of payload, small next to a
# snapshot chunk. A client that needs more splits the batch itself —
# get_many already does exactly that, one pipelined batch at a time.
MAX_MGET_KEYS = 1000
# A multi-set RPC writes at most this many pairs in one log entry,
# for the same reason as the mget cap: one frame carries the whole
# batch, so an unbounded list could hold a worker (and its
# connection) for an arbitrarily long encode — and one log entry
# holds the whole batch, so it also bounds the entry. A client that
# needs more splits the batch itself.
MAX_MSET_PAIRS = 1000
# A keys/scan RPC returns at most this many keys in one reply, for
# the same reason as the mget cap: one frame carries the whole list,
# so an unbounded scan could hold a worker (and its connection) for
# an arbitrarily long encode. The reply carries ``truncated`` when
# more keys matched than the limit, plus ``next_start_after`` — the
# last key returned — so a client pages by re-issuing with
# ``start_after`` set to it, an exclusive lower bound on the sorted
# key order: no repeats, no gaps, as long as the state does not
# change between pages.
MAX_KEYS_SCAN = 1000
# Largest TTL a ``set`` may carry, in log entries. A TTL is a
# distance in the log (see KVStore._expiry), so the cap bounds how
# far ahead one key's deadline can sit — 1,000,000 entries is far
# past any live cluster's log between snapshots, so it only rejects
# nonsense, never a real use.
TTL_MAX_ENTRIES = 1_000_000
# Largest wall-clock TTL a ``setex`` may carry, in seconds. The
# deadline is an absolute Unix time (now + seconds), so the cap
# bounds how far ahead one key's deadline can sit — 1,000,000
# seconds is about 11 days, far past any real cache TTL, so it
# only rejects nonsense, never a real use. The same scale as the
# log-entry TTL cap, for the same reason.
WALL_TTL_MAX_SECONDS = 1_000_000
# Largest wall-clock TTL a ``set`` may carry with PX (or a
# ``psetex`` / ``pexpire`` may carry), in milliseconds: the same
# 1,000,000-second span as the seconds cap, so EX and PX reject
# the same nonsense at the same horizon.
WALL_TTL_MAX_MS = 1_000_000_000
# How often the background sweep checks for wall-clock deadlines
# that have passed: a key dies at most this long after its
# deadline even on a quiet cluster, with no log advance at all.
# Reads purge first anyway (see _serve_read), so a read never
# waits for the sweep — the sweep is what retires the key
# (and fires its watch event) when nobody is reading it.
WALL_TTL_SWEEP_INTERVAL = 0.1
# Largest offset a ``setrange`` may carry. The offset bounds how
# far past the current value one write may reach — past it the op
# pads with zero bytes, so an unbounded offset would let one entry
# grow a value without limit (and replicate that growth to every
# node). 1,000,000 characters is far past any real use of an
# in-place overwrite, so it only rejects nonsense, never a real
# use — the same scale as the TTL cap above, for the same reason.
SETRANGE_MAX_OFFSET = 1_000_000
# Largest bit offset a ``setbit`` may carry. The offset bounds how
# far past the current value one write may reach — past it the op
# pads with zero bytes, so an unbounded offset would let one entry
# grow a value without limit (and replicate that growth to every
# node). 1,000,000 bits is 125,000 bytes of value — far past any
# real use of a bit flag, so it only rejects nonsense, never a real
# use — the same scale as the setrange cap above, for the same
# reason.
SETBIT_MAX_OFFSET = 1_000_000
# Largest number of elements one ``pfadd`` may carry. The elements
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit (and replicate that growth to
# every node). 1,000 elements is far past a real use of one PFADD
# call — a client adding more splits the batch, like an mget client
# splits a batch past 1000 keys — so it only rejects nonsense,
# never a real use — the same scale as the TTL cap above, for the
# same reason.
PFADD_MAX_ELEMENTS = 1000
# Largest number of source keys one ``bitop`` may carry. The keys
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit (and replicate that growth to
# every node). 1,000 keys is far past a real use of one BITOP call
# — a client combining more splits the batch, like an mget client
# splits a batch past 1000 keys — so it only rejects nonsense,
# never a real use — the same scale as the pfadd cap above, for the
# same reason.
BITOP_MAX_KEYS = 1000
# Largest number of source keys one ``zunionstore`` /
# ``zinterstore`` may carry. The keys ride in one log entry and
# one frame, so an unbounded list would let one entry grow without
# limit — the same scale as the bitop cap above, for the same
# reason.
ZUNIONSTORE_MAX_KEYS = 1000
# Largest number of field-value pairs one ``hset`` may carry. The
# pairs ride in one log entry and one frame, so an unbounded list
# would let one entry grow without limit (and replicate that growth
# to every node). 1,000 pairs is far past a real use of one HSET
# call — a client setting more splits the batch, like an mget client
# splits a batch past 1000 keys — so it only rejects nonsense,
# never a real use — the same scale as the pfadd cap above, for the
# same reason.
HSET_MAX_PAIRS = 1000
# Largest number of elements one ``lpush`` may carry. The
# elements ride in one log entry and one frame, so an unbounded
# list would let one entry grow without limit (and replicate
# that growth to every node). 1,000 elements is far past a real
# use of one LPUSH call — a client pushing more splits the
# batch, like an hset client splits past 1000 pairs — so it
# only rejects nonsense, never a real use — the same scale as
# the hset cap above, for the same reason.
LPUSH_MAX_ELEMENTS = 1000
# Largest number of elements one ``rpush`` may carry — the
# lpush cap above, for the same reason.
RPUSH_MAX_ELEMENTS = 1000
# Largest number of members one ``sadd`` may carry — the lpush
# cap above, for the same reason.
SADD_MAX_MEMBERS = 1000
# Largest number of members one ``srem`` may carry — the sadd
# cap above, for the same reason.
SREM_MAX_MEMBERS = 1000
# Largest number of source keys one ``sinter`` / ``sunion`` /
# ``sdiff`` (or their STORE forms) may carry. The keys ride in one request and the
# reply in one frame, so an unbounded list would let one call
# grow without limit — the same scale as the sadd cap, for
# the same reason.
SET_ALGEBRA_MAX_KEYS = 1000
# Largest number of fields one ``hdel`` may carry. The fields
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit (and replicate that growth to
# every node). 1,000 fields is far past a real use of one HDEL
# call — a client deleting more splits the batch, like an mget
# client splits a batch past 1000 keys — so it only rejects
# nonsense, never a real use — the same scale as the hset cap
# above, for the same reason.
HDEL_MAX_FIELDS = 1000
# Largest number of fields one ``hmget`` may carry. The fields
# ride in one frame, so an unbounded list would let one request
# grow without limit. 1,000 fields is far past a real use of one
# HMGET call — a client reading more splits the batch, like an
# mget client splits a batch past 1000 keys — so it only rejects
# nonsense, never a real use — the same scale as the hdel cap
# above, for the same reason.
HMGET_MAX_FIELDS = 1000
# Largest number of members one ``geoadd`` may carry. The members
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit (and replicate that growth to
# every node). 1,000 members is far past a real use of one GEOADD
# call — a client adding more splits the batch, like an mget client
# splits a batch past 1000 keys — so it only rejects nonsense,
# never a real use — the same scale as the pfadd cap above, for the
# same reason.
GEOADD_MAX_MEMBERS = 1000
# Largest number of members one ``zadd`` may carry. The members
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit (and replicate that growth to
# every node). 1,000 members is far past a real use of one ZADD
# call — a client adding more splits the batch, like an mget client
# splits a batch past 1000 keys — so it only rejects nonsense,
# never a real use — the same scale as the geoadd cap above, for
# the same reason.
ZADD_MAX_MEMBERS = 1000
# Largest number of members one ``zrem`` may carry. The members
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit (and replicate that growth to
# every node). 1,000 members is far past a real use of one ZREM
# call — a client removing more splits the batch, like an mget
# client splits a batch past 1000 keys — so it only rejects
# nonsense, never a real use — the same scale as the zadd cap
# above, for the same reason.
ZREM_MAX_MEMBERS = 1000
# Redis's coordinate ranges for a ``geoadd``: longitude -180..180,
# latitude -85.05112878..85.05112878 (the latitude of the Mercator
# projection's edge — beyond it the geohash math breaks down, and
# Redis rejects it, so this does too).
GEO_LON_MIN = -180.0
GEO_LON_MAX = 180.0
GEO_LAT_MIN = -85.05112878
GEO_LAT_MAX = 85.05112878
# Largest number of fields one ``xadd`` may carry. The pairs ride
# in one log entry and one frame, so an unbounded list would let
# one entry grow without limit (and replicate that growth to every
# node). 1,000 fields is far past a real use of one XADD call — a
# client appending more splits the batch, like an mget client
# splits a batch past 1000 keys — so it only rejects nonsense,
# never a real use — the same scale as the hset cap above, for the
# same reason.
XADD_MAX_FIELDS = 1000
# Largest number of IDs one ``xack`` may carry. The IDs ride in
# one log entry and one frame, so an unbounded list would let one
# entry grow without limit — the same scale as the xadd cap above,
# for the same reason.
XACK_MAX_IDS = 1000
# Largest number of streams one ``xreadgroup_multi`` may read.
# The streams ride in one log entry and one frame, so an
# unbounded list would let one entry grow without limit — the
# same scale as the xack cap above, for the same reason.
XREADGROUP_MULTI_MAX_STREAMS = 1000
# A stream ID is two 64-bit halves, milliseconds and sequence,
# Redis's shape: each half is an unsigned 64-bit integer, and 0-0
# is not a valid ID.
STREAM_ID_MAX = 2 ** 64 - 1
# Default and largest number of fields one ``hscan`` call
# examines. The count is a hint, like Redis's COUNT — a page
# examines at most that many fields, matching or not — so the
# cap bounds one reply the way the hmget cap bounds one
# request: 1,000 fields is far past a real page of one hash,
# and a client scanning more just calls again with the cursor
# the reply carried, like a keys client paging past the limit.
HSCAN_DEFAULT_COUNT = 10
HSCAN_MAX_COUNT = 1000
# Same default and cap for one ``scan`` call over the keyspace
# (v0.166.0): COUNT is a hint for keys examined, matching or
# not, and the cap bounds one reply the same way.
SCAN_DEFAULT_COUNT = 10
SCAN_MAX_COUNT = 1000
# Leader lease for reads (Raft dissertation §6.4): how long a majority
# ack stays fresh. Must be shorter than ELECTION_TIMEOUT_MIN (150ms):
# a follower that acked at time T heard from the leader no later than
# T, so it cannot start an election before T + 150ms, and any new
# election majority overlaps the acking majority in at least one node —
# so no new leader can be elected while this lease holds. 100ms leaves
# 50ms of slack. Heartbeats go out every 50ms, so a healthy leader's
# lease is almost always fresh and reads skip the heartbeat round.
LEADER_LEASE_DURATION = 0.1
# How long a ReadIndex read waits for the state machine to apply up to
# its read index before falling back to a plain heartbeat-confirmed read.
READ_INDEX_TIMEOUT = 2.0
# Follower lease for reads: how long a follower may serve a plain read
# from its applied state after hearing from the leader. Same length as
# the leader lease (100ms, shorter than ELECTION_TIMEOUT_MIN): the last
# heartbeat proves the leader was alive and leading at that moment, and
# no new leader can be elected before the follower's election timeout
# (150ms) expires, so within the window every entry the follower has
# applied still came from that same leader's committed log. The read is
# NOT linearizable — a write committed after the last heartbeat may be
# missing — but its staleness is bounded: it reflects the leader's
# committed state as of the last heartbeat, at most ~one heartbeat
# interval (50ms) plus apply lag behind the leader, and a partitioned
# follower stops serving within 100ms of losing contact. Session reads
# never take this path: they carry a watermark the follower may not
# have applied, so they still redirect to the leader.
FOLLOWER_LEASE_DURATION = LEADER_LEASE_DURATION
# Compact the log once it holds more than this many post-snapshot
# entries. 1000 is large enough that compaction is rare in normal use
# but still bounds log.jsonl on a long-lived cluster. Tests pass a
# much smaller value to force snapshots quickly.
SNAPSHOT_THRESHOLD = 1000
# InstallSnapshot streams the snapshot in chunks of at most this many
# characters of serialized JSON (64 KiB by default), instead of one
# RPC carrying the whole state machine. A large state (megabytes of
# keys, plus the config and dedup table) would otherwise ride in a
# single message — blocking the leader's replication driver and the
# follower's handler thread for the whole transfer, and a failure
# mid-transfer would discard all of it. Chunked, each chunk is acked
# before the next is sent, so a failed chunk aborts cleanly and the
# follower keeps only the buffered prefix; the transfer resumes from
# chunk 0 on the next replication pass. Tests pass a tiny value to
# force many chunks through a small snapshot.
SNAPSHOT_CHUNK_SIZE = 65536
# Pipelined replication: at most this many AppendEntries batches in
# flight per follower, each carrying at most PIPELINE_BATCH_SIZE
# entries. 10 x 32 = 320 entries can be outstanding, which is plenty
# on a LAN and still bounds memory and threads per peer.
PIPELINE_WINDOW = 10
PIPELINE_BATCH_SIZE = 32
# Backoff before re-dispatching to a peer whose batches timed out
# (unknown outcome) or were rejected for a log mismatch. Without it a
# dead peer would spin the window as fast as connections fail.
PIPELINE_RETRY_BACKOFF = 0.1
PIPELINE_MISMATCH_BACKOFF = 0.05
# Membership changes: how long the leader waits for a server being
# added to catch up with the log before appending the config entry
# that makes it a voting member. 5s is generous on localhost (catch-up
# is normally well under a second); tests pass a shorter value to make
# a down server fail fast.
MEMBERSHIP_CATCHUP_TIMEOUT = 5.0
# Leader-side group commit: how long the first writer in a batch waits
# for concurrent client writes to join it before flushing. 2ms is
# long enough for threads woken together to pile in, and short enough
# that a lone sequential write barely notices it — it pays one window
# instead of one fsync per write either way. 0 disables batching: the
# first writer flushes immediately, so every write pays its own fsync
# exactly as before group commit existed (see group_commit_window_ms).
GROUP_COMMIT_WINDOW_MS = 2.0
# Leader-side group commit: at most this many client writes per batch.
# 0 means no cap — the batch is whatever piles in during the window.
# A positive cap makes the flusher flush as soon as the batch fills,
# instead of waiting out the rest of the window (see
# group_commit_max_batch).
GROUP_COMMIT_MAX_BATCH = 0
# Client session deduplication (at-most-once writes): how many applied
# (client_id, request_id) pairs the dedup table keeps. 10000 is far
# above what a retry window needs, and evicting the oldest is
# deterministic — every node applies the same log in the same order,
# so every node's table stays identical.
DEDUP_MAX_ENTRIES = 10000
# Per-op client latency samples (v0.176.0): each op keeps its
# most recent handler durations (microseconds) so status / INFO
# can show the shape of recent calls, not just an average a
# single slow commit would hide in. 16 is enough to see a
# recent tail without the status reply growing per call.
OP_LATENCY_SAMPLES = 16
# Distinct op names tracked before new names fold into the
# "unknown" bucket. The dispatch knows ~150 ops, so 256 leaves
# headroom for real ops while a client inventing op names
# cannot grow the table without limit.
OP_LATENCY_MAX_OPS = 256
# LATENCY DOCTOR thresholds (v0.178.0): a recent p50 at or
# above 10ms is slow for a handler whose ordinary work is
# in-memory (a write's commit wait and a blocking op's block
# are the honest exceptions the advice names); a window
# maximum at or above both 10ms and ten times the p50 is a
# tail spike rather than a uniformly slow op; and failed
# calls are worth reporting only once there are at least
# five of them and they are at least a tenth of all calls,
# so one malformed request cannot raise a diagnosis.
LATENCY_DOCTOR_SLOW_US = 10_000
LATENCY_DOCTOR_TAIL_RATIO = 10
LATENCY_DOCTOR_MIN_FAILED = 5
LATENCY_DOCTOR_FAILED_SHARE = 0.10
# Lifetime-tail diagnosis (v0.182.0): DOCTOR only calls a
# histogram p99 a lifetime tail once an op has this many
# calls, so the p99 rank is a real top-percentile reading
# and not just the maximum of a handful of calls wearing a
# percentile's name. Below it, LATEST still quotes the
# histogram percentiles; DOCTOR just does not diagnose
# from them.
LATENCY_DOCTOR_MIN_LIFETIME_CALLS = 100
# LATENCY HISTORY ring (v0.179.0): only calls at or above
# the DOCTOR slow floor are retained, timestamped, so a
# spike LATEST/DOCTOR can only describe as recent-window
# shape gains a when. 128 entries bounds the reply and the
# memory; older slow calls fall off the ring, so HISTORY
# is a recent-slow-calls view, never a complete record.
LATENCY_HISTORY_THRESHOLD_US = LATENCY_DOCTOR_SLOW_US
LATENCY_HISTORY_MAX = 128
# LATENCY GRAPH sparkline (v0.180.0): the HISTORY ring
# bucketed by time into at most this many equal-width
# buckets, each bucket's height its peak elapsed time
# scaled against the ring's peak. 32 fits a terminal
# line beside a caption and, with at most 128 retained
# calls, keeps buckets from pretending to a resolution
# the ring does not have. Levels run low to high; an
# empty bucket is a space, so a gap in slow calls reads
# as a gap, not as a fast call (fast calls never enter
# the ring at all).
LATENCY_GRAPH_BUCKETS = 32
LATENCY_GRAPH_LEVELS = ".:-=+*#%@"
# Per-op latency histogram (v0.181.0): fixed log-spaced
# upper bounds (microseconds, each bucket 2-2.5x the
# previous) counted for every call since the node started
# or the op was last RESET, plus one overflow bucket past
# the last bound. Unlike the 16 retained samples, the
# counts never evict, so a lifetime tail percentile (read
# as the upper bound of the bucket it lands in) survives
# long after the slow calls leave the sample window. The
# resolution is the honest limit: a percentile is only
# known to within its bucket, and one landing in the
# overflow bucket (>5s, a long block) has no finite bound
# to quote, so status reports it as None beside max_us.
OP_LATENCY_HISTOGRAM_BOUNDS_US = (
    100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000,
    50_000, 100_000, 250_000, 500_000, 1_000_000, 5_000_000)


def _dedup_key(command: dict) -> tuple[str, str] | None:
    """The dedup key for a client write command, or None when the
    client sent no session id (old clients, and internal entries like
    no-ops and membership changes, are never deduplicated)."""
    client_id = command.get("client_id")
    request_id = command.get("request_id")
    if client_id is None or request_id is None:
        return None
    return (str(client_id), str(request_id))


def _config_list_of(config: dict[str, tuple[str, int] | None]) -> list:
    """A config dict as JSON: [[id, [host, port] | null], ...] in
    sorted id order, so meta.json and snapshot.json agree."""
    return [[mid, (list(addr) if addr else None)]
            for mid, addr in sorted(config.items())]


def _config_dict_of(entries: list | None) -> dict[str, tuple[str, int] | None] | None:
    """The inverse of _config_list_of: a JSON config list back into a
    dict, or None when there is no config to adopt."""
    if entries is None:
        return None
    return {str(mid): (tuple(addr) if addr else None)
            for mid, addr in entries}


class RaftNode:
    def __init__(
        self,
        node_id: str,
        peers: dict[str, tuple[str, int]],
        data_dir: str | os.PathLike,
        state_machine,
        snapshot_threshold: int = SNAPSHOT_THRESHOLD,
        snapshot_chunk_size: int = SNAPSHOT_CHUNK_SIZE,
        pipeline_window: int = PIPELINE_WINDOW,
        pipeline_batch_size: int = PIPELINE_BATCH_SIZE,
        membership_catchup_timeout: float = MEMBERSHIP_CATCHUP_TIMEOUT,
        group_commit_window_ms: float = GROUP_COMMIT_WINDOW_MS,
        group_commit_max_batch: int = GROUP_COMMIT_MAX_BATCH,
    ) -> None:
        """
        node_id: this node's id, e.g. "node1".
        peers:   {peer_id: (host, port)} for every *other* node in the cluster.
        data_dir: directory holding meta.json + log.jsonl for this node.
        state_machine: object with an ``apply(command: dict,
        index: int | None)`` method, an ``expire_up_to(index)``
        method returning the keys expired at that log index, an
        ``expiries()`` method returning the live deadlines, and a
        ``load(state, expiry)`` method for snapshots.
        snapshot_threshold: compact the log once it holds more than this
            many post-snapshot entries (see SNAPSHOT_THRESHOLD).
        snapshot_chunk_size: at most this many characters of serialized
            snapshot JSON per InstallSnapshot chunk (see
            SNAPSHOT_CHUNK_SIZE). Tests pass a tiny value to force a
            snapshot through many chunks.
        pipeline_window: at most this many AppendEntries batches in
            flight per follower (see PIPELINE_WINDOW). 1 means strictly
            sequential replication; tests use it to compare against.
        pipeline_batch_size: at most this many entries per
            AppendEntries batch (see PIPELINE_BATCH_SIZE).
        membership_catchup_timeout: how long an add waits for the new
            server to catch up before giving up (see
            MEMBERSHIP_CATCHUP_TIMEOUT).
        group_commit_window_ms: how long the first writer in a
            leader-side group-commit batch waits for concurrent client
            writes to join it before flushing (see
            GROUP_COMMIT_WINDOW_MS). 0 disables batching: each write
            flushes immediately, one fsync per write, exactly as
            before group commit.
        group_commit_max_batch: at most this many client writes per
            leader-side batch (see GROUP_COMMIT_MAX_BATCH). 0 means no
            cap. A positive cap flushes the batch as soon as it fills
            instead of waiting out the window, and a writer arriving
            at a full batch waits for the flusher to take it, then
            opens the next batch — so no batch ever exceeds the cap.
        """
        self.id = node_id
        self.peers = dict(peers)
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.sm = state_machine
        # Watch/subscribe registry (v0.11.0): callbacks registered here
        # fire from _apply_committed whenever a committed entry
        # changes a watched key. Local to this node, in-memory only —
        # not replicated, not persisted, not rebuilt on restart.
        self.watch = WatchManager()
        self.snapshot_threshold = snapshot_threshold
        self.snapshot_chunk_size = max(1, snapshot_chunk_size)
        # Partial InstallSnapshot transfer in progress (see
        # _on_snapshot_chunk): {"key": (term, leader_id,
        # last_included_index, chunk_total), "chunks": {index: str},
        # "last_included_term": int} — or None. In-memory only: a
        # restart drops it and the leader re-sends from chunk 0.
        self._snapshot_transfer: dict | None = None
        self.pipeline_window = pipeline_window
        self.pipeline_batch_size = pipeline_batch_size
        self.membership_catchup_timeout = membership_catchup_timeout
        # Group commit knobs (see _submit_write): the window in
        # seconds, and the per-batch cap (0 = unbounded).
        self.group_commit_window = max(0.0, group_commit_window_ms) / 1000.0
        self.group_commit_window_ms = max(0.0, group_commit_window_ms)
        self.group_commit_max_batch = max(0, group_commit_max_batch)
        # Group-commit stats, for the status RPC (see
        # _group_commit_status): every log append is one batch and one
        # fsync, so batches == fsyncs for the log — the interesting
        # numbers are entries per batch and the largest batch seen.
        # In-memory only: a restart resets them. Updated in
        # _append_log_entries, which every log append goes through
        # with the lock held.
        self._group_commit = {"batches": 0, "entries": 0, "fsyncs": 0,
                              "largest_batch": 0}

        # Membership (Raft §6). ``config`` is the voting configuration:
        # every server that counts toward a majority, mapped to its
        # address (this node's own address is None until start() records
        # it). ``peers`` is the wider address book — every node this one
        # sends RPCs to, which is the config minus itself plus any
        # non-voting server currently catching up for an add. The two
        # are kept in sync by _apply_config_entry and _load; the
        # distinction matters because a server being added must receive
        # log entries before it may vote, and a vote or a commit must
        # never count a non-voting server.
        self.config: dict[str, tuple[str, int] | None] = {
            p: addr for p, addr in self.peers.items()
        }
        self.config[self.id] = None
        # Peers being added: in self.peers (so they get replicated to)
        # but not yet in self.config (so they cannot vote or count
        # toward commit). Cleared when the add's config entry commits.
        self._non_voting: set[str] = set()
        # Learners (non-voting members, since v0.93.0): servers that
        # receive replication and serve stale reads but never vote,
        # never stand for election, and are never counted toward a
        # quorum. ``learners`` is the learner set, mapped to its
        # address (this node's own address is None until start()
        # records it) — the same shape as ``config``, and persisted
        # the same way (meta.json, snapshot.json, log entries), so a
        # learner survives restarts and a node that installs a
        # snapshot adopts the learner set it was written with. A
        # learner is deliberately NOT in ``config``: every quorum
        # check intersects with the voting config(s), so keeping
        # learners out of it is what keeps them out of commit,
        # election, lease, and leadership-confirmation quorums.
        # ``_learner_removal_pending`` mirrors ``_removal_pending``:
        # peer -> index of the remove_learner entry, so the leader
        # keeps replicating to a removed learner until it has applied
        # its own removal instead of cutting it off mid-transfer.
        self.learners: dict[str, tuple[str, int] | None] = {}
        self._learner_removal_pending: dict[str, int] = {}
        # The membership change currently being driven by this leader,
        # {"op", "server_id", "index" (or None until appended)} — or
        # None. Only one change at a time: a second request is rejected
        # while one is in flight (see _membership_change_in_progress).
        self._membership_change: dict | None = None
        # Removal in progress: peer -> index of the remove_server
        # entry. The leader keeps replicating to a removed peer until
        # that peer's commit index reaches the entry — otherwise the
        # peer never learns it was removed (the leader would stop
        # sending heartbeats the moment it applied the entry, and the
        # peer would sit there election-timing-out forever). The peer
        # is already out of self.config, so it cannot vote or count
        # toward a majority while it catches up on its own removal.
        self._removal_pending: dict[str, int] = {}
        # Joint consensus (Raft dissertation §6). While a membership
        # change is mid-flight, ``_joint_new`` holds C-new and
        # ``config`` still holds C-old: the joint config C-old,new is
        # in effect, and every quorum check (commit, election, lease)
        # needs a majority of BOTH configs. The final config entry
        # adopts C-new and clears this. Persisted in meta.json and
        # snapshot.json, so a restart mid-transition resumes in joint
        # phase instead of forgetting the change halfway.
        self._joint_new: dict[str, tuple[str, int] | None] | None = None
        # Removal is an event, not a config derivation (see
        # _is_removed): True once this node has been removed from the
        # cluster, and False for a server that was never a member —
        # a server being added adopts the old config from a snapshot
        # before it ever joins, so "not in the config" must not by
        # itself mean "removed". Persisted in meta.json, so a restart
        # of a removed node stays removed.
        self._removed = False
        # True once this node has been a member of a cluster config —
        # via a config entry, a snapshot, or applying entries while
        # in the config. A snapshot whose config excludes a server
        # that has been a member is a removal; the same snapshot
        # landing on a server that never was one is just catch-up.
        self._was_member = False
        # True while a thread is driving the final config entry that
        # completes a joint transition (see _complete_joint_transition):
        # exactly one driver, so a leader that applies a joint entry
        # and the client thread that submitted it cannot each append
        # their own final entry.
        self._joint_completion_running = False
        # This node's own address once start() runs; recorded into the
        # config so other members learn it from the log/snapshot.
        self._self_addr: tuple[str, int] | None = None
        # Simulated network partition (see partition()/heal()): peer
        # ids this node refuses to talk to — no peer RPC is sent to
        # them, and their peer RPCs are dropped on arrival. Client and
        # status traffic is unaffected, so a partitioned node still
        # answers status and still claims leadership to a client that
        # asks it directly — exactly like a real partition. In-memory
        # only, never persisted: a restart heals every partition.
        self._partitioned: set[str] = set()

        self.lock = threading.RLock()
        self.commit_cond = threading.Condition(self.lock)

        # Persistent state (must survive restarts).
        self.current_term = 0
        self.voted_for: str | None = None
        # self.log holds only entries AFTER snapshot_index; the global
        # index of log[k] is snapshot_index + k + 1.
        self.log: list[dict] = []  # {"term": int, "index": int, "command": dict}
        self.snapshot_index = 0
        self.snapshot_term = 0
        # Unix seconds when snapshot.json was last successfully
        # written on this node (LASTSAVE, v0.160.0), or None
        # when this node has never written one. Set only after
        # _write_snapshot_file's atomic replace lands — a failed
        # write leaves the previous value standing — and seeded
        # from the file's mtime on load, so a restart reports
        # the snapshot it actually resumed from. Node-local:
        # each replica snapshots on its own schedule, and the
        # fsynced log (see _durable_index) is the durability
        # story for writes after the snapshot, not this time.
        self._last_snapshot_at: int | None = None
        # Explicit BGSAVE state (v0.161.0), node-local like
        # LASTSAVE: whether a background snapshot thread is
        # running on this node, and how the last explicit
        # BGSAVE ended. Threshold compaction and installed
        # snapshots do not touch these — they are not BGSAVEs,
        # and INFO must not claim they were. In-memory only:
        # a restart has no BGSAVE in flight and none to report.
        self._bgsave_in_progress = False
        self._bgsave_last_status: str | None = None  # ok | err
        self._bgsave_last_error: str | None = None
        self._bgsave_started_at: float | None = None
        self._bgsave_last_duration: float | None = None
        self._bgsave_thread: threading.Thread | None = None
        # Explicit BGREWRITEAOF state (v0.163.0), node-local
        # like BGSAVE: whether a background log.jsonl rewrite
        # thread is running on this node, and how the last
        # explicit BGREWRITEAOF ended. Internal rewrites
        # (truncation, compaction, snapshot install) do not
        # touch these — they are not BGREWRITEAOFs, and INFO
        # must not claim they were. In-memory only: a restart
        # has no rewrite in flight and none to report.
        self._aof_rewrite_in_progress = False
        self._aof_rewrite_last_status: str | None = None  # ok | err
        self._aof_rewrite_last_error: str | None = None
        self._aof_rewrite_started_at: float | None = None
        self._aof_rewrite_last_duration: float | None = None
        self._aof_rewrite_thread: threading.Thread | None = None
        # Highest log index known fsynced on this node (the
        # snapshot file covers up to snapshot_index, log.jsonl
        # the rest): WAITAOF's local leg. Every append fsyncs
        # before it returns and a rewrite fsyncs the whole
        # file, so this only ever moves in _append_entries /
        # _rewrite_log / load — never ahead of the disk.
        self._durable_index = 0

        # Volatile state.
        self.commit_index = 0
        self.last_applied = 0
        self.role = "follower"  # follower | candidate | leader
        self.leader_id: str | None = None
        self.votes: set[str] = set()

        # Leader-only volatile state, rebuilt on every election win.
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        self._last_heartbeat = time.monotonic()
        self._election_timeout = self._random_timeout()
        # Last time this node heard from a leader it accepts (a valid
        # AppendEntries / InstallSnapshot in the current term). Kept
        # separate from _last_heartbeat on purpose: _last_heartbeat is
        # reset by vote grants and election attempts too, but the
        # pre-vote voter rule is only about leader contact — a node
        # that just ran its own (failed) pre-vote must still be able
        # to grant one to a peer, or a fresh cluster could never elect
        # a leader at all. None means "never heard from a leader".
        self._last_leader_contact: float | None = None
        # The term the last leader contact arrived in. The follower
        # lease (see _follower_lease_valid) only holds while the term
        # is unchanged: a higher term means a new election happened
        # since the contact, so the old leader may be deposed even
        # though the contact itself is still recent.
        self._last_leader_contact_term: int | None = None
        self._last_heartbeat_sent = 0.0
        # ReadIndex reads waiting for the state machine to apply up to
        # their read index. Each entry is {"read_index": int,
        # "term": int, "event": threading.Event}; the event is set by
        # _resolve_pending_reads once last_applied passes the index, or
        # by _fail_pending_reads when the node loses leadership.
        self._pending_reads: list[dict] = []
        # Leader lease (see _lease_valid): last time each peer acked an
        # AppendEntries (batch or heartbeat) or InstallSnapshot in our
        # term. A deposed leader holds no lease, so this is cleared on
        # step-down and rebuilt on every election win.
        self._last_ack: dict[str, float] = {}
        # How many explicit leadership-confirmation rounds _serve_read
        # has run (lease-served reads do not count). Exposed in
        # status() so tests can tell the two read paths apart.
        self._confirm_rounds = 0
        # Pipelined replication state (leader only, rebuilt on every
        # election win by _become_leader). Per peer:
        # - _in_flight: {batch_start_index: {"prev", "end", "epoch"}}
        #   for AppendEntries batches sent but not yet answered.
        # - _next_to_send: next log index not yet dispatched.
        # - _pipeline_epoch: bumped on every log-mismatch backoff, so
        #   replies from superseded batches are ignored.
        # - _pipeline_acks: successful AppendEntries acks this term.
        # - _max_in_flight: high-water mark of concurrent batches.
        # - _peer_retry_after: monotonic time before which no new batch
        #   is dispatched (backoff after timeouts / mismatches).
        # - _pipeline_failures: consecutive AppendEntries timeouts /
        #   refusals per peer since the last ack. A driver gives up
        #   after 5 fresh failures in one call (the old code retried 5
        #   times) instead of spinning until its deadline — otherwise
        #   every write while a follower is down would cost the full
        #   2s driver deadline.
        # - _replicating: peers with an active replication driver; a
        #   second caller for the same peer waits for an ack instead of
        #   driving a second window, so a dead peer cannot spin up a
        #   driver per heartbeat.
        self._in_flight: dict[str, dict[int, dict]] = {}
        self._next_to_send: dict[str, int] = {}
        self._pipeline_epoch: dict[str, int] = {}
        self._pipeline_acks: dict[str, int] = {}
        self._max_in_flight: dict[str, int] = {}
        self._peer_retry_after: dict[str, float] = {}
        self._pipeline_failures: dict[str, int] = {}
        self._replicating: set[str] = set()
        # Leader-side group commit (see _submit_write): client writes
        # arriving while a batch is open join it instead of appending
        # on their own, so one fsync covers several client requests.
        # A batch is a list of {"command", "index", "event", "result"};
        # None means no batch is open. The first writer in a batch is
        # its flusher: it waits group_commit_window for joiners, then
        # appends the whole batch with a single fsync.
        self._write_batch: list[dict] | None = None
        # _batch_ready is set when a batch fills up to
        # group_commit_max_batch, so the flusher flushes at once
        # instead of waiting out the window. _batch_taken is set when
        # the flusher takes the open batch (see _flush_write_batch),
        # so a writer that arrived at a full batch knows it can open
        # the next one. Both are cleared when a new batch is opened.
        self._batch_ready = threading.Event()
        self._batch_taken = threading.Event()
        # Client session deduplication (at-most-once writes): applied
        # (client_id, request_id) -> cached {"status": "ok"} result.
        # A retry of a write whose response was lost returns the cached
        # result instead of appending a second log entry. The table is
        # derived from the applied log (see _apply_committed), so a new
        # leader rebuilds it by replay and a snapshot carries it (see
        # _write_snapshot_file). Insertion-ordered and bounded (see
        # DEDUP_MAX_ENTRIES). _dedup_inflight maps a key to the waiter
        # of a write that is appended but not yet committed, so a retry
        # arriving mid-commit joins the same waiter instead of
        # appending a duplicate.
        self._dedup: dict[tuple[str, str], dict] = {}
        self._dedup_inflight: dict[tuple[str, str], dict] = {}
        # Apply-time results by log index, for CAS entries only (see
        # _apply_committed): a CAS outcome is decided when its entry
        # applies, so the leader records it here and _flush_write_batch
        # hands each waiter its own entry's result instead of a shared
        # "ok". Entries are pruned once their batch's waiters are woken,
        # so this stays tiny; followers never read it.
        self._apply_results: dict[int, dict] = {}
        self._running = False
        self._server = None
        self._timer_thread: threading.Thread | None = None
        # Last wall-clock sweep (monotonic seconds): the timer loop
        # purges wall-expired keys at most every
        # WALL_TTL_SWEEP_INTERVAL, so a quiet cluster still retires
        # them promptly without scanning on every tick.
        self._last_wall_sweep = 0.0
        # When start() last brought this node up (monotonic
        # seconds), for INFO's uptime_in_seconds; None until
        # then, and a restart of the process resets it, like
        # Redis's uptime.
        self._started_at: float | None = None
        # Per-op client latency (v0.176.0), node-local like
        # INFO: op name -> {"calls", "failed_calls",
        # "total_us", "max_us", "last_us", "samples",
        # "histogram", "errors"} where samples is the last
        # OP_LATENCY_SAMPLES handler durations in
        # microseconds, oldest first, and histogram is the
        # lifetime bucket counts over
        # OP_LATENCY_HISTOGRAM_BOUNDS_US plus overflow
        # (v0.181.0), and errors is the per-kind non-ok
        # outcome counts INFO errorstats reports
        # (v0.184.0). Handler
        # elapsed, not CPU: a write's sample includes its
        # commit wait and a blocking op's includes its block,
        # which is the latency a client of this node felt.
        # In-memory only: a restart starts the samples over,
        # like Redis's commandstats.
        self._op_latency: dict[str, dict] = {}
        # LATENCY HISTORY ring (v0.179.0), node-local like
        # the table above: timestamped slow calls only
        # (at or above LATENCY_HISTORY_THRESHOLD_US),
        # oldest first, capped at LATENCY_HISTORY_MAX.
        # In-memory only: a restart starts it over, and
        # LATENCY RESET clears it with the table.
        self._latency_history: list[dict] = []

        self._load_persistent_state()

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------
    @property
    def _meta_path(self) -> Path:
        return self.data_dir / "meta.json"

    @property
    def _log_path(self) -> Path:
        return self.data_dir / "log.jsonl"

    @property
    def _snapshot_path(self) -> Path:
        return self.data_dir / "snapshot.json"

    def _load_persistent_state(self) -> None:
        meta_config = False
        meta_joint = False
        meta_learners = False
        removed_from_meta: bool | None = None
        was_member_from_meta: bool | None = None
        meta_exists = self._meta_path.exists()
        if meta_exists:
            with open(self._meta_path, "r", encoding="utf-8") as f:
                meta = json.load(f)
            self.current_term = int(meta.get("current_term", 0))
            self.voted_for = meta.get("voted_for")
            self.commit_index = int(meta.get("commit_index", 0))
            removed_from_meta = meta.get("removed")
            was_member_from_meta = meta.get("was_member")
            # The config as of the last applied prefix (see _save_meta):
            # newest first, so it wins over the snapshot's older one.
            # meta.json written before membership changes existed has no
            # "config" key; then the snapshot's config (or the initial
            # constructor config) stands.
            if meta.get("config") is not None:
                meta_config = True
                self.config = {
                    str(mid): (tuple(addr) if addr else None)
                    for mid, addr in meta["config"]
                }
            # The joint phase as of the last applied prefix, same
            # newest-first rule: meta.json written before joint
            # consensus existed has no "joint_new" key, so the
            # snapshot's value (or none) stands.
            if "joint_new" in meta:
                meta_joint = True
                self._joint_new = _config_dict_of(meta["joint_new"])
            # The learner set as of the last applied prefix, same
            # newest-first rule as the config: meta.json written
            # before learners existed has no "learners" key, so the
            # snapshot's set (or none) stands.
            if meta.get("learners") is not None:
                meta_learners = True
                self.learners = {
                    str(mid): (tuple(addr) if addr else None)
                    for mid, addr in meta["learners"]
                }
        # The snapshot comes first: it defines the state machine's
        # starting point and which log indices are already covered.
        if self._snapshot_path.exists():
            # The file's mtime is when this snapshot was last
            # successfully written (by this node, a previous
            # incarnation, or an install): LASTSAVE's seed.
            self._last_snapshot_at = int(
                self._snapshot_path.stat().st_mtime)
            with open(self._snapshot_path, "r", encoding="utf-8") as f:
                snap = json.load(f)
            self.snapshot_index = int(snap.get("last_included_index", 0))
            self.snapshot_term = int(snap.get("last_included_term", 0))
            self.sm.load(snap.get("state") or {},
                         snap.get("expiry") or {},
                         snap.get("wall_expiry") or {})
            # The dedup table for entries the snapshot covers: without
            # it a retry of a compacted-away write would append a
            # duplicate. The result is always ok once committed for
            # set/del, so only the keys need storing for those — but a
            # CAS result (success, mismatch, or missing key) is part of
            # the reply a retry must get back, so CAS entries store
            # [client_id, request_id, result] triples. Snapshots
            # written before CAS existed store pairs and still load as
            # ok, exactly as before.
            self._dedup = {}
            for item in (snap.get("dedup") or []):
                if len(item) == 3:
                    c, r, res = item
                    self._dedup[(str(c), str(r))] = dict(res)
                else:
                    c, r = item
                    self._dedup[(str(c), str(r))] = {
                        "type": "client_response", "status": "ok"}
            # A snapshot only ever covers committed entries, so a config
            # entry compacted into it is committed state too: adopt the
            # config it was written with, unless meta.json (newer)
            # already supplied one above. Snapshot files written before
            # membership changes existed have no "config" key.
            if snap.get("config") is not None and not meta_config:
                self.config = {
                    str(mid): (tuple(addr) if addr else None)
                    for mid, addr in snap["config"]
                }
            # The joint phase as of the snapshot, unless meta.json
            # (newer) already supplied one above.
            if snap.get("joint_new") is not None and not meta_joint:
                self._joint_new = _config_dict_of(snap["joint_new"])
            # The learner set as of the snapshot, unless meta.json
            # (newer) already supplied one above. Snapshots written
            # before learners existed carry no "learners" key.
            if snap.get("learners") is not None and not meta_learners:
                self.learners = {
                    str(mid): (tuple(addr) if addr else None)
                    for mid, addr in snap["learners"]
                }
        # The address book follows the config: every voting member
        # except this node. A stale --peers list on the command line
        # cannot resurrect a removed server, and a server added since
        # this node last ran is learned from the persisted config.
        # Removal and membership survive restarts too. Metas written
        # before the flags existed have neither key: derive removal
        # from the config, as _is_removed used to — a node whose
        # persisted config leaves it out was removed. A node with no
        # meta file at all is fresh: it keeps the __init__ defaults
        # (not removed, never a member), so the derivation must not
        # run for it — its constructor config still names itself.
        if removed_from_meta is not None:
            self._removed = bool(removed_from_meta)
            self._was_member = bool(was_member_from_meta)
        elif meta_exists:
            self._removed = (self.id not in self.config
                             and (self._joint_new is None
                                  or self.id not in self._joint_new))
            self._was_member = self.id in self.config
        self._rebuild_peers_from_config()
        if self._log_path.exists():
            expected = 1
            with open(self._log_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    entry = json.loads(line)
                    # Log files written before snapshots existed have no
                    # "index" field; their entries are 1..N in order.
                    idx = entry.get("index")
                    if idx is None:
                        idx = expected
                        entry["index"] = idx
                    expected = idx + 1
                    # A crash between writing snapshot.json and rewriting
                    # log.jsonl leaves covered entries in the file; the
                    # snapshot already holds their effect, so drop them.
                    if idx <= self.snapshot_index:
                        continue
                    self.log.append(entry)
        # The snapshot covers committed state, so the commit index can
        # never be behind it, even if meta.json was saved before the
        # snapshot landed.
        self.commit_index = max(self.commit_index, self.snapshot_index)
        # Re-apply the committed entries after the snapshot so the state
        # machine matches what this node had before the restart. SET/DEL
        # are deterministic, so replaying the committed suffix is safe.
        self.last_applied = self.snapshot_index
        self._apply_committed()
        # Everything just loaded came off disk (snapshot +
        # log.jsonl), so the whole loaded log is durable.
        self._durable_index = self._last_log_index()

    def _save_meta(self) -> None:
        """Persist term/vote/commit/config atomically. Call with the lock
        held."""
        meta = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "config": self._config_list(),
            # C-new while a joint transition is in flight (None
            # otherwise): a restart mid-transition resumes in joint
            # phase instead of forgetting the change halfway.
            "joint_new": self._joint_list(),
            # The learner set (see __init__): a restart of a learner
            # comes back a learner, and a restart of any other node
            # keeps knowing who the learners are.
            "learners": self._learners_list(),
            # Removal and membership (see _is_removed): a restart of
            # a removed node stays removed, and a joining server
            # that restarts mid-add comes back not-removed.
            "removed": self._removed,
            "was_member": self._was_member,
        }
        tmp = self._meta_path.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(meta, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._meta_path)

    def _append_log_entry(self, entry: dict) -> None:
        """Append one entry to log.jsonl and fsync. Call with lock held."""
        self._append_log_entries([entry])

    def _append_log_entries(self, entries: list) -> None:
        """Append entries to log.jsonl with a single fsync (group commit).

        Every entry in the batch is written and flushed before the one
        fsync, so a crash can never leave a later entry durable while
        an earlier one is lost — the batch is durable as a unit. Call
        with the lock held. Also records the batch in the group-commit
        stats (see _group_commit_status).
        """
        if entries:
            self._group_commit["batches"] += 1
            self._group_commit["entries"] += len(entries)
            self._group_commit["fsyncs"] += 1
            self._group_commit["largest_batch"] = max(
                self._group_commit["largest_batch"], len(entries))
        with open(self._log_path, "a", encoding="utf-8") as f:
            for entry in entries:
                f.write(json.dumps(entry) + "\n")
            f.flush()
            os.fsync(f.fileno())

    def _rewrite_log(self) -> None:
        """Rewrite the whole log file (used after truncation). Lock held."""
        tmp = self._log_path.with_suffix(".jsonl.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            for entry in self.log:
                f.write(json.dumps(entry) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._log_path)
        # The rewritten file (plus the fsynced snapshot under
        # it) is exactly the in-memory log: durable up to its
        # end — which a truncation may have just lowered.
        self._durable_index = self._last_log_index()

    def _append_entry(self, entry: dict) -> int:
        """Append one entry to the in-memory log and log.jsonl, stamping
        it with its global log index. Call with the lock held. Returns
        the entry's global index."""
        return self._append_entries([entry])

    def _append_entries(self, entries: list) -> int:
        """Append entries to the in-memory log and log.jsonl, stamping
        each with its global log index, with a single fsync for the
        whole batch (group commit). Call with the lock held. Returns
        the last entry's global index."""
        index = self.snapshot_index + len(self.log)
        for entry in entries:
            index += 1
            entry["index"] = index
            self.log.append(entry)
        self._append_log_entries(entries)
        # The batch fsynced before returning (see
        # _append_log_entries), so the log is durable to its
        # end; wake a WAITAOF waiting on the local leg.
        self._durable_index = index
        self.commit_cond.notify_all()
        return index

    def _write_snapshot_file(self) -> None:
        """Write snapshot.json atomically from the current snapshot
        index/term and state machine. Call with the lock held."""
        snap = {
            "last_included_index": self.snapshot_index,
            "last_included_term": self.snapshot_term,
            "state": self.sm.items(),
            # The live TTL deadlines as of the snapshot index, so a
            # node that installs this snapshot keeps expiring keys
            # on schedule instead of holding them forever. Keys
            # whose deadline the snapshot already passed were
            # purged when those entries applied, so every deadline
            # here is still in the future.
            "expiry": self.sm.expiries(),
            # The live wall-clock deadlines as of the snapshot
            # index, alongside the log-entry ones: a node that
            # installs this snapshot keeps expiring wall-clock
            # keys on schedule instead of holding them forever.
            # A wall deadline can already be past in wall-clock
            # time when the snapshot is written (the key just
            # has not been swept yet) — the sweep purges it on
            # the installing node, so carrying it is still
            # correct: it is a deadline, not a live key.
            "wall_expiry": self.sm.wall_expiries(),
            "config": self._config_list(),
            # C-new while a joint transition is in flight: a snapshot
            # taken mid-transition carries it, so a follower that
            # installs the snapshot resumes in joint phase.
            "joint_new": self._joint_list(),
            # The learner set, so a node that installs this snapshot
            # adopts it (see _install_snapshot_payload).
            "learners": self._learners_list(),
            # The dedup table as [client_id, request_id, result]
            # triples: a CAS result is part of the reply a retry must
            # get back, so it rides in the snapshot with the key.
            "dedup": [[c, r, res] for (c, r), res in self._dedup.items()],
        }
        tmp = self._snapshot_path.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(snap, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._snapshot_path)
        # Only a snapshot that actually landed counts for
        # LASTSAVE: stamp from the file itself, so the answer
        # matches what a restart would seed from its mtime.
        # A failure anywhere above raises before this line
        # and leaves the previous timestamp standing.
        self._last_snapshot_at = int(
            self._snapshot_path.stat().st_mtime)

    def _take_snapshot(self, index: int) -> None:
        """Compact the log up to ``index``. Only correct when ``index``
        equals ``last_applied``: the state machine then holds exactly
        the state as of that index, so the covered prefix can be
        discarded. Writes snapshot.json *before* truncating the log,
        so a crash mid-compaction is recoverable on reload (covered
        entries left in log.jsonl are dropped by their index). Lock held.
        """
        if index <= self.snapshot_index or index != self.last_applied:
            return
        term = self._term_at(index)
        cut = index - self.snapshot_index
        old_index, old_term = self.snapshot_index, self.snapshot_term
        self.snapshot_index = index
        self.snapshot_term = term
        try:
            self._write_snapshot_file()
        except BaseException:
            # The snapshot never landed: the in-memory index
            # must not claim coverage the file does not have,
            # or log indexes (snapshot_index + offset) would
            # shift under the entries still in the log.
            self.snapshot_index = old_index
            self.snapshot_term = old_term
            raise
        del self.log[:cut]
        self._rewrite_log()

    # ------------------------------------------------------------------
    # Membership helpers (Raft §6; call with the lock held unless noted)
    # ------------------------------------------------------------------
    def _config_list(self) -> list:
        """The voting config as JSON: [[id, [host, port] | null], ...]
        in sorted id order, so meta.json and snapshot.json agree."""
        return _config_list_of(self.config)

    def _learners_list(self) -> list:
        """The learner set as JSON, same shape and ordering as
        _config_list, so meta.json and snapshot.json agree."""
        return _config_list_of(self.learners)

    def _is_learner(self) -> bool:
        """True if this node is a non-voting learner: it receives
        replication and serves stale reads, but it has no vote to
        give and must never stand for election. A learner is not in
        the voting config by construction (see __init__)."""
        return self.id in self.learners

    def _joint_list(self) -> list | None:
        """C-new as JSON while a joint transition is in flight, else
        None. Persisted alongside the config so a restart resumes in
        the joint phase."""
        if self._joint_new is None:
            return None
        return _config_list_of(self._joint_new)

    def _has_quorum(self, holders: set[str]) -> bool:
        """True if ``holders`` (servers holding an entry, granting a
        vote, or acking recently — always including this node itself)
        form a quorum. Outside a transition that is a majority of the
        voting config; inside a joint transition (Raft dissertation
        §6) it is a majority of BOTH C-old and C-new. That is the
        whole safety point of joint consensus: a majority of the old
        config alone cannot commit anything while the transition is
        open, so an old leader and a new leader can never both win in
        the same term, and a new leader that inherits the joint config
        still needs the new servers' agreement."""
        if self._joint_new is None:
            return (len(holders & set(self.config))
                    >= self._majority())
        old = set(self.config)
        new = set(self._joint_new)
        return (len(holders & old) >= len(old) // 2 + 1
                and len(holders & new) >= len(new) // 2 + 1)

    def _is_removed(self) -> bool:
        """True once this node has been removed from the cluster.

        Removal is an explicit event, not a reading of the config: a
        node is removed when it applies a config entry that takes it
        out (see _apply_removal), or when it installs a snapshot
        whose config leaves it out after it has been a member (see
        _install_snapshot_payload). It used to be derived from the
        config — "not in the voting config means removed" — but a
        server being added is not in the config yet either, and it
        adopts the old config from the snapshot it installs to catch
        up: the derivation flipped a joining server to removed the
        moment the transfer landed, it then refused every
        AppendEntries after it, and the add could never complete.
        The flag is persisted in meta.json, so a restart of a removed
        node stays removed; a joining server that restarts mid-add
        comes back not-removed and the add can finish."""
        return self._removed

    def _rebuild_peers_from_config(self) -> None:
        """Reset the address book from the voting config (every member
        except this node), plus the learner set: the leader must
        replicate to learners too. Non-voting catch-up peers are
        re-added by the leader when it drives an add; a plain restart
        never resurrects a removed server from a stale --peers list.
        During a joint transition the address book is the union of
        both configs: the leader must replicate to every server in
        either one, including a server being added (in C-new only) and
        a server being removed (in C-old only)."""
        members = dict(self._joint_new or {})
        members.update(self.config)
        members.update(self.learners)
        self.peers = {mid: addr for mid, addr in members.items()
                      if mid != self.id and addr is not None}

    def _apply_config_entry(self, command: dict) -> None:
        """Apply one committed membership command to the config. Lock
        held. Called from _apply_committed instead of the KV state
        machine: membership is Raft state, not key-value data.

        Two-phase changes (joint consensus, Raft dissertation §6):
        a ``joint_config`` entry opens the transition — C-old,new is
        in effect from here, so every quorum needs a majority of both
        configs — and a ``final_config`` entry closes it by adopting
        C-new. The old single-entry ``add_server`` / ``remove_server``
        commands are still applied on replay (logs written before
        joint consensus exist), but no new change uses them.
        """
        op = command.get("op")
        server_id = command.get("server_id")
        if op == "joint_config":
            # Enter the joint phase. The config itself stays C-old
            # until the final entry applies; _joint_new holds C-new,
            # and _has_quorum requires a majority of both from now
            # on. The address book becomes the union, so the leader
            # replicates to every server in either config.
            self._joint_new = _config_dict_of(command.get("new"))
            for mid, addr in (self._joint_new or {}).items():
                if mid != self.id and addr is not None:
                    self.peers.setdefault(mid, tuple(addr))
                    if (self.role == "leader"
                            and mid not in self.next_index):
                        # A server the leader first meets through this
                        # entry (no catch-up ran for it — e.g. a new
                        # leader inherited the joint config) has no
                        # leader state yet: replicate the whole log to
                        # it from index 1. The driver would heal this
                        # on its own via the reject/backoff path, but
                        # starting at 1 skips the wasted round trip.
                        # A catch-up peer that already has state keeps
                        # it: the guard never clobbers match_index.
                        self._init_peer_state(mid, 1)
            # A leader that just applied a joint entry must drive the
            # transition to its end: if it does not, the cluster sits
            # in joint phase forever and every later membership change
            # is rejected. This fires for the leader that submitted
            # the entry (its own client thread joins the same driver)
            # and for a leader that inherited an uncommitted joint
            # entry from a dead predecessor and only just committed
            # it with its no-op. Followers do nothing — they cannot
            # drive it.
            if self.role == "leader":
                threading.Thread(
                    target=self._complete_joint_transition,
                    daemon=True).start()
        elif op == "final_config":
            # Close the transition: adopt C-new, leave the joint
            # phase. The one server that differs between the configs
            # is the change itself: an added server stops being
            # non-voting, a removed server gets the removal treatment
            # (a leader that removed itself steps down here).
            new_config = _config_dict_of(command.get("new"))
            if new_config is None:
                return
            old_config = self.config
            self.config = new_config
            self._joint_new = None
            self._rebuild_peers_from_config()
            for mid in new_config:
                if mid not in old_config:
                    self._non_voting.discard(mid)
                    # A server that becomes a voter stops being a
                    # learner: the two sets are disjoint by
                    # construction, and a voter must never hit the
                    # learner vote/election guards.
                    self.learners.pop(mid, None)
            for mid in old_config:
                if mid not in new_config:
                    self._non_voting.discard(mid)
                    self.learners.pop(mid, None)
                    self._apply_removal(mid, old_config)
        elif op == "add_server":
            addr = command.get("addr")
            self.config[server_id] = tuple(addr) if addr else None
            if server_id != self.id and addr is not None:
                self.peers[server_id] = tuple(addr)
            self._non_voting.discard(server_id)
            self.learners.pop(server_id, None)
        elif op == "remove_server":
            self.config.pop(server_id, None)
            self._non_voting.discard(server_id)
            self.learners.pop(server_id, None)
            self._apply_removal(server_id)
        elif op == "add_learner":
            # A learner joins the learner set, not the voting config:
            # it gets replicated to (it is in self.peers) but never
            # votes and never counts toward a quorum — see __init__.
            # A server the leader first meets through this entry has
            # no leader state yet: replicate the whole log to it from
            # index 1, like a joint entry does for a new server.
            # A voting member (or one mid-transition in C-new) can
            # never be a learner: an add_learner entry that raced a
            # voting add is ignored here, deterministically on every
            # node, so the sets stay disjoint. The one node whose
            # config cannot be trusted for that check is the learner
            # itself: a fresh node's constructor config still names
            # itself a voter until a config entry corrects it, so the
            # entry naming it a learner is authoritative for it — it
            # drops itself from its own config view. A voting change
            # for the same server ordered after this entry still wins:
            # its final_config adopts C-new and pops the server from
            # the learner set.
            if server_id == self.id:
                self.config.pop(self.id, None)
            elif (server_id in self.config
                    or (self._joint_new is not None
                        and server_id in self._joint_new)):
                return
            addr = command.get("addr")
            self.learners[server_id] = tuple(addr) if addr else None
            if server_id != self.id and addr is not None:
                self.peers[server_id] = tuple(addr)
            if (self.role == "leader"
                    and server_id != self.id
                    and server_id not in self.next_index):
                self._init_peer_state(server_id, 1)
        elif op == "remove_learner":
            self.learners.pop(server_id, None)
            self._apply_learner_removal(server_id)
        # Membership is learned here too: a server the change adds
        # (in C-new, or the subject of a legacy add) is a member from
        # the joint entry on, and one the change keeps is still one —
        # so a snapshot that later leaves it out registers as its
        # removal (see _install_snapshot_payload), while a server the
        # change removes is not one any more.
        if (self.id in self.config
                or (self._joint_new is not None
                    and self.id in self._joint_new)):
            self._was_member = True

    def _apply_removal(self, server_id: str,
                       old_config: dict | None = None) -> None:
        """Bookkeeping for a server leaving the config. Lock held.

        A removed server stops participating at once: if it is this
        node, step down (it will not vote, run for election, or serve
        client requests). A leader that removed someone else keeps
        replicating to it until its commit index reaches this entry
        (see _apply_append_reply), so it actually learns it was
        removed instead of timing out forever — the peer is already
        out of the config, so it cannot vote or count toward a
        majority in the meantime. Dropping it from self.peers here
        would cut off the heartbeats that carry the commit index.
        A follower (or a node that just stepped down) drops the peer
        from the address book and the leader-state tables at once.
        ``old_config`` is the pre-change config, so a leader closing
        a joint removal can put the removed server's address back in
        its address book: _rebuild_peers_from_config dropped it when
        the config changed, and the removal-pending replication needs
        an address to send to."""
        if server_id == self.id:
            # This node was removed: stop participating at once. It
            # keeps its server socket (a status query still answers)
            # but it will not vote, run for election, or serve
            # client requests, and a leader that removed itself
            # steps down here — the removal entry is committed, so
            # the cluster has already agreed on it. This is the
            # removal event _is_removed is built on: a config entry
            # taking this node out marks it removed here, not a
            # reading of the config afterwards.
            self._removed = True
            self.role = "follower"
            self.leader_id = None
            self._fail_pending_reads()
            self._reset_election_timer()
        if self.role == "leader":
            addr = (old_config or {}).get(server_id)
            if addr is not None and server_id != self.id:
                self.peers[server_id] = tuple(addr)
            # self.last_applied is this entry's index: _apply_committed
            # increments it before calling here.
            self._removal_pending[server_id] = self.last_applied
        else:
            # Follower (or a node that just stepped down): it does
            # not replicate, so the peer can leave the address book
            # and the leader-state tables at once.
            self.peers.pop(server_id, None)
            for table in (self.next_index, self.match_index):
                table.pop(server_id, None)
            self._in_flight.pop(server_id, None)
            self._next_to_send.pop(server_id, None)
            self._pipeline_epoch.pop(server_id, None)
            self._pipeline_acks.pop(server_id, None)
            self._max_in_flight.pop(server_id, None)
            self._peer_retry_after.pop(server_id, None)
            self._pipeline_failures.pop(server_id, None)
            self._replicating.discard(server_id)

    def _apply_learner_removal(self, server_id: str) -> None:
        """Bookkeeping for a server leaving the learner set. Lock held.

        Unlike a voting removal this is not a removal event: the
        server was never a member, so it is not marked removed and it
        keeps its server socket. A leader keeps replicating to the
        ex-learner until its commit index reaches this entry (see
        _apply_append_reply), so it actually learns it is out instead
        of timing out on heartbeats it will never get again — and
        until then it still believes it is a learner, so it still
        refuses to stand for election. A follower (or a node that
        just stepped down) drops the peer from the address book and
        the leader-state tables at once, like _apply_removal. The
        server itself just stops being a learner: it becomes a plain
        non-member node, like a server whose add never completed.
        """
        if server_id == self.id:
            return
        if self.role == "leader":
            # self.last_applied is this entry's index: _apply_committed
            # increments it before calling here.
            self._learner_removal_pending[server_id] = self.last_applied
        else:
            self.peers.pop(server_id, None)
            for table in (self.next_index, self.match_index):
                table.pop(server_id, None)
            self._in_flight.pop(server_id, None)
            self._next_to_send.pop(server_id, None)
            self._pipeline_epoch.pop(server_id, None)
            self._pipeline_acks.pop(server_id, None)
            self._max_in_flight.pop(server_id, None)
            self._peer_retry_after.pop(server_id, None)
            self._pipeline_failures.pop(server_id, None)
            self._replicating.discard(server_id)

    def _has_uncommitted_config_entry(self) -> bool:
        """True if the log holds a membership entry past the commit
        index. Lock held. Used alongside the in-flight flag so a new
        leader that inherited an uncommitted config entry still
        enforces one change at a time."""
        return any(
            entry["index"] > self.commit_index
            and entry["command"].get("op") in (
                "add_server", "remove_server",
                "joint_config", "final_config")
            for entry in self.log
        )

    def _membership_change_in_progress(self) -> bool:
        """True while a membership change is being driven or sits
        uncommitted in the log. Lock held. A flag whose entry has
        since committed is stale — the change is done, so clear it
        and let the next change through. A joint phase with no
        uncommitted entry left (the joint entry committed, the final
        one not yet appended — e.g. the driving leader just died) is
        still a change in progress: the next change must wait until
        the new leader completes this one."""
        if self._joint_new is not None:
            return True
        flag = self._membership_change
        if flag is not None:
            idx = flag.get("index")
            if idx is None or idx > self.commit_index:
                return True
            self._membership_change = None
        return self._has_uncommitted_config_entry()

    def _membership_status(self) -> dict:
        """The cluster's membership as this node sees it, for the
        status RPC and the ``membership-status`` CLI subcommand. Lock
        held.

        A client driving an add/remove only hears back once the
        change has fully committed, so while a change is in flight
        there is otherwise no way to see where it stands: this
        reports the current voting config, the joint config while a
        transition is open, which phase the transition is in, and
        the change itself (op, server, and the log indexes of its
        entries).

        Phases:
        - "stable": no transition open, nothing in flight.
        - "catching_up": the leader is still replicating the log to
          a server being added as a non-voting peer; no config entry
          has been appended yet.
        - "joint_pending": the joint_config entry is in the log but
          has not committed yet.
        - "joint_committed": the joint entry committed, so a majority
          of BOTH configs is now needed for every quorum; the final
          entry has not been appended yet.
        - "final_pending": the final_config entry is in the log but
          has not committed yet.

        ``pending_change`` is None when the cluster is stable. Its
        op/server come from the joint entry itself while the entry
        is still in the log; when a snapshot taken mid-transition
        has compacted it away, they are derived by diffing C-old
        against C-new (exactly one server differs); when the change
        has not reached the log yet, they come from the flag the
        driving leader holds. ``joint_index`` / ``final_index`` are
        None when the entry is not in this node's log.
        """
        joint_entry = None
        final_entry = None
        legacy_entry = None
        for entry in self.log:
            op = entry["command"].get("op")
            if op == "joint_config":
                joint_entry = entry
                final_entry = None
            elif op == "final_config":
                final_entry = entry
            elif op in ("add_server", "remove_server"):
                legacy_entry = entry
        if (final_entry is not None
                and final_entry["index"] > self.commit_index):
            phase = "final_pending"
        elif self._joint_new is not None:
            phase = "joint_committed"
        elif (joint_entry is not None
                and joint_entry["index"] > self.commit_index):
            phase = "joint_pending"
        elif (legacy_entry is not None
                and legacy_entry["index"] > self.commit_index):
            phase = "joint_pending"
        elif self._membership_change is not None:
            phase = "catching_up"
        else:
            phase = "stable"
        pending: dict | None = None
        if (joint_entry is not None
                and (final_entry is None
                     or final_entry["index"] > self.commit_index)):
            cmd = joint_entry["command"]
            pending = {
                "op": cmd.get("change_op"),
                "server_id": cmd.get("server_id"),
                "joint_index": joint_entry["index"],
                "final_index": (final_entry["index"]
                                if final_entry is not None else None),
            }
        elif self._joint_new is not None:
            old, new = set(self.config), set(self._joint_new)
            added, removed = new - old, old - new
            if len(added) == 1 and not removed:
                added_id = sorted(added)[0]
                # A server the joint phase adds that is still a
                # learner is being promoted, not added fresh: the
                # joint entry (which named the op) has been compacted
                # away, so the learner set is the only record left.
                op = ("promote_learner" if added_id in self.learners
                      else "add_server")
                pending = {"op": op,
                           "server_id": added_id,
                           "joint_index": None, "final_index": None}
            elif len(removed) == 1 and not added:
                pending = {"op": "remove_server",
                           "server_id": sorted(removed)[0],
                           "joint_index": None, "final_index": None}
        elif (legacy_entry is not None
                and legacy_entry["index"] > self.commit_index):
            cmd = legacy_entry["command"]
            pending = {"op": cmd.get("op"),
                       "server_id": cmd.get("server_id"),
                       "joint_index": None, "final_index": None}
        elif self._membership_change is not None:
            flag = self._membership_change
            pending = {"op": flag.get("op"),
                       "server_id": flag.get("server_id"),
                       "joint_index": flag.get("index"),
                       "final_index": None}
        return {
            "config": sorted(self.config),
            "joint_new": (sorted(self._joint_new)
                          if self._joint_new is not None else None),
            "learners": sorted(self.learners),
            "phase": phase,
            "change_in_progress": self._membership_change_in_progress(),
            "pending_change": pending,
            "joint_committed": self._joint_new is not None,
            "non_voting": sorted(self._non_voting),
            "removal_pending": dict(self._removal_pending),
            "learner_removal_pending": dict(self._learner_removal_pending),
        }

    def _group_commit_status(self) -> dict:
        """The group-commit config and stats, for the status RPC. Lock
        held. ``batches`` counts log appends (leader batches, follower
        AppendEntries batches, and single entries like the election
        no-op — each is one fsync), ``entries`` counts the entries in
        them, and ``fsyncs`` counts the log fsyncs, so the batching
        ratio is entries / fsyncs: 1.0 with the window disabled, well
        above it under concurrent load."""
        stats = self._group_commit
        return {
            "window_ms": self.group_commit_window_ms,
            "max_batch": self.group_commit_max_batch,
            "batches": stats["batches"],
            "entries": stats["entries"],
            "fsyncs": stats["fsyncs"],
            "largest_batch": stats["largest_batch"],
        }

    def _record_op_latency(self, op, elapsed_us: int,
                           failed: bool,
                           at: float | None = None,
                           error_kind: str | None = None) -> None:
        """Record one client op's handler duration (v0.176.0).
        A name that is not shaped like a dispatch op
        (lowercase, digits, underscores, at most 32 chars),
        and a new name past OP_LATENCY_MAX_OPS distinct
        names, fold into the "unknown" bucket so invented
        names can neither grow the table nor break INFO's
        one-line-per-op text form. Takes the lock itself:
        the handler runs outside it (network I/O rule), and
        this update is the only shared state the timing
        touches. A call at or above
        LATENCY_HISTORY_THRESHOLD_US also lands in the
        LATENCY HISTORY ring (v0.179.0) under its folded
        name, stamped with ``at`` (Unix seconds; the wall
        clock now when not given — the parameter exists
        so tests can stamp deterministically), evicting
        the oldest entry past LATENCY_HISTORY_MAX. Every
        call also increments its
        OP_LATENCY_HISTOGRAM_BOUNDS_US bucket (the first
        bound at or above ``elapsed_us``, or the overflow
        bucket past the last bound), so the histogram
        counts always sum to ``calls``. ``error_kind``
        (v0.184.0) names the non-ok outcome for INFO
        errorstats — a client-error kind, ``not_leader``,
        ``timeout``, an apply-time failure reason, or
        ``exception``; it is counted in the entry's
        ``errors`` whether or not ``failed`` is set, since
        a redirect or a CAS mismatch is an outcome an
        operator acts on without being a failed call. A
        failed call with no kind counts as ``error``, and
        a kind not shaped like an op name folds to
        ``other``, so reply text can never grow the table
        or break INFO's one-line form. Since v0.187.0 the
        folded kind (None for an ok call) also rides on
        the call's LATENCY HISTORY ring entry when it is
        slow enough to enter it.
        """
        name = op if (isinstance(op, str) and 0 < len(op) <= 32
                      and op[0].islower()
                      and all(c.islower() or c.isdigit()
                              or c == "_" for c in op)) \
            else "unknown"
        with self.lock:
            if (name not in self._op_latency
                    and len(self._op_latency)
                    >= OP_LATENCY_MAX_OPS):
                name = "unknown"
            entry = self._op_latency.get(name)
            if entry is None:
                entry = {"calls": 0, "failed_calls": 0,
                         "total_us": 0, "max_us": 0,
                         "last_us": 0, "samples": [],
                         "errors": {},
                         "histogram": [0] * (
                             len(OP_LATENCY_HISTOGRAM_BOUNDS_US)
                             + 1)}
                self._op_latency[name] = entry
            entry["calls"] += 1
            if failed:
                entry["failed_calls"] += 1
            kind = error_kind or ("error" if failed else None)
            if kind is not None:
                if not (isinstance(kind, str)
                        and 0 < len(kind) <= 32
                        and kind[0].islower()
                        and all(c.islower() or c.isdigit()
                                or c == "_" for c in kind)):
                    kind = "other"
                errors = entry.setdefault("errors", {})
                errors[kind] = errors.get(kind, 0) + 1
            entry["total_us"] += elapsed_us
            entry["max_us"] = max(entry["max_us"], elapsed_us)
            entry["last_us"] = elapsed_us
            entry["samples"].append(elapsed_us)
            del entry["samples"][:-OP_LATENCY_SAMPLES]
            entry["histogram"][bisect.bisect_left(
                OP_LATENCY_HISTOGRAM_BOUNDS_US,
                elapsed_us)] += 1
            if elapsed_us >= LATENCY_HISTORY_THRESHOLD_US:
                self._latency_history.append({
                    "op": name,
                    "at": time.time() if at is None else at,
                    "elapsed_us": elapsed_us,
                    "failed": bool(failed),
                    "error_kind": kind,
                })
                del self._latency_history[
                    :-LATENCY_HISTORY_MAX]

    @staticmethod
    def _histogram_percentile_us(counts: list[int], calls: int,
                                 pct: int) -> int | None:
        """Nearest-rank percentile read off histogram bucket
        counts: the upper bound of the bucket the rank lands
        in, so the true percentile is at most the figure
        quoted and above the previous bound. None when there
        are no calls, or when the rank lands in the overflow
        bucket past the last bound — there is no finite
        bound to quote there, only ``max_us`` beside it."""
        if not calls:
            return None
        rank = max(-(-pct * calls // 100), 1)
        seen = 0
        for bound, count in zip(
                OP_LATENCY_HISTOGRAM_BOUNDS_US, counts):
            seen += count
            if seen >= rank:
                return bound
        return None

    @staticmethod
    def _histogram_percentile_text(value: int | None) -> str:
        """A histogram percentile for INFO's text form: the
        bucket upper bound as digits, or ``null`` in the
        overflow bucket — the same null status and LATENCY
        LATEST answer in JSON, never a fabricated bound
        past the last one and never 0, which would read as
        instant."""
        return "null" if value is None else str(value)

    @staticmethod
    def _error_kind(reply) -> str | None:
        """The INFO errorstats kind (v0.184.0) for a client
        reply, or None for an ok one. ``not_leader`` and
        ``timeout`` keep their status names; an apply-time
        ``*_failed`` outcome keeps its ``reason``
        (``wrongtype``, ``not_an_integer``, ``mismatch``,
        ...) or its status when it carries none; a plain
        ``error`` reply is split by its message into the
        few kinds an operator acts on separately —
        ``wrongtype``, ``removed``, ``unknown``,
        ``in_progress`` — with every other validation or
        argument error as ``client_error``, so free-form
        messages never become unbounded table keys. Any
        other non-ok status keeps its own name (folded to
        ``other`` at record time if unshaped)."""
        if not isinstance(reply, dict):
            return None
        status = reply.get("status")
        if not isinstance(status, str) or status == "ok":
            return None
        if status in ("not_leader", "timeout"):
            return status
        if status.endswith("_failed"):
            reason = reply.get("reason")
            return reason if isinstance(reason, str) \
                and reason else status
        if status == "error":
            message = reply.get("error")
            text = message.lower() \
                if isinstance(message, str) else ""
            if text.startswith("wrongtype"):
                return "wrongtype"
            if "removed from the cluster" in text:
                return "removed"
            if text.startswith("unknown"):
                return "unknown"
            if "already in progress" in text:
                return "in_progress"
            return "client_error"
        return status

    @classmethod
    def _commandstats_line(cls, entry: dict) -> str:
        """One INFO commandstats ``cmdstat_<op>`` value
        (v0.176.0, histogram percentiles v0.183.0) from a
        status-table entry: calls, total/avg/max/last
        handler microseconds, failed calls, retained
        sample count, then the lifetime histogram
        percentiles as bucket upper bounds (``null`` in
        the overflow bucket). The samples and histogram
        counts themselves stay on the status RPC, where
        lists fit; these are the scalars the text form
        can carry without inventing a shape."""
        pct = cls._histogram_percentile_text
        return (
            f"calls={entry['calls']},"
            f"total_us={entry['total_us']},"
            f"avg_us={entry['avg_us']},"
            f"max_us={entry['max_us']},"
            f"last_us={entry['last_us']},"
            f"failed_calls={entry['failed_calls']},"
            f"samples={len(entry['samples'])},"
            "histogram_p50_us="
            f"{pct(entry['histogram_p50_us'])},"
            "histogram_p95_us="
            f"{pct(entry['histogram_p95_us'])},"
            "histogram_p99_us="
            f"{pct(entry['histogram_p99_us'])}")

    def _op_latency_status(self) -> dict:
        """The per-op latency table for the status RPC and
        INFO's commandstats section, sorted by op name with
        the average derived. Lock held. Copies, so a caller
        mutating the reply cannot reach the live table.
        Since v0.181.0 each entry also carries the lifetime
        histogram: ``histogram_bounds_us`` (the fixed
        log-spaced upper bounds), ``histogram_counts`` (one
        count per bound, plus a final overflow count for
        calls past the last bound; the counts sum to
        ``calls`` and never evict, unlike ``samples``), and
        ``histogram_p50_us`` / ``histogram_p95_us`` /
        ``histogram_p99_us`` — lifetime nearest-rank
        percentiles as bucket upper bounds (None in the
        overflow bucket), so a tail survives past the
        16-sample window LATEST reads."""
        return {
            name: {
                "calls": entry["calls"],
                "failed_calls": entry["failed_calls"],
                "errors": dict(sorted(
                    entry.get("errors", {}).items())),
                "total_us": entry["total_us"],
                "avg_us": (entry["total_us"] // entry["calls"]
                           if entry["calls"] else 0),
                "max_us": entry["max_us"],
                "last_us": entry["last_us"],
                "samples": list(entry["samples"]),
                "histogram_bounds_us": list(
                    OP_LATENCY_HISTOGRAM_BOUNDS_US),
                "histogram_counts": list(entry["histogram"]),
                "histogram_p50_us": self._histogram_percentile_us(
                    entry["histogram"], entry["calls"], 50),
                "histogram_p95_us": self._histogram_percentile_us(
                    entry["histogram"], entry["calls"], 95),
                "histogram_p99_us": self._histogram_percentile_us(
                    entry["histogram"], entry["calls"], 99),
            }
            for name, entry in sorted(self._op_latency.items())
        }

    @staticmethod
    def _latency_percentile(sorted_samples: list[int],
                            pct: int) -> int:
        """Nearest-rank percentile of a non-empty sorted sample
        list: the smallest sample at or above ``pct`` percent
        of the window. With at most OP_LATENCY_SAMPLES (16)
        retained samples p95 and p99 both land on the window
        maximum — that is the honest reading of a 16-sample
        window, not a lifetime tail estimate."""
        rank = -(-pct * len(sorted_samples) // 100)
        return sorted_samples[max(rank, 1) - 1]

    def _op_latency_latest(self) -> dict:
        """The LATENCY LATEST view (v0.177.0) of the per-op
        table, sorted by op name. Lock held. ``calls`` /
        ``failed_calls`` / ``avg_us`` / ``max_us`` / ``last_us``
        are the lifetime figures INFO commandstats reports;
        ``p50_us`` / ``p95_us`` / ``p99_us`` are nearest-rank
        percentiles over only the retained recent samples
        (``samples`` says how many), so they describe the
        recent window, never the lifetime. Since v0.182.0
        each entry also carries ``histogram_p50_us`` /
        ``histogram_p95_us`` / ``histogram_p99_us`` — the
        lifetime percentiles status reports (v0.181.0),
        read as the upper bound of the histogram bucket
        the rank lands in, None when that bucket is the
        overflow past the last bound — so a tail that has
        left the recent window is still quoted here,
        beside the window figures, at bucket resolution
        rather than as an exact figure. Since v0.186.0
        each entry also carries ``errors`` — the per-op
        errorstats kind counts (v0.184.0) status and INFO
        errorstats report, sorted by kind, empty when the
        op has answered nothing non-ok — so the entry
        DOCTOR's advice (v0.185.0) quotes against shows
        the same split, wider than ``failed_calls``:
        redirects, timeouts, and apply-time failures
        count here without counting as failed calls.
        A copy, so mutating the reply cannot reach the
        live table."""
        latest = {}
        for name, entry in sorted(self._op_latency.items()):
            ordered = sorted(entry["samples"])
            latest[name] = {
                "calls": entry["calls"],
                "failed_calls": entry["failed_calls"],
                "errors": dict(sorted(
                    entry.get("errors", {}).items())),
                "samples": len(ordered),
                "last_us": entry["last_us"],
                "avg_us": (entry["total_us"] // entry["calls"]
                           if entry["calls"] else 0),
                "max_us": entry["max_us"],
                "p50_us": (self._latency_percentile(ordered, 50)
                           if ordered else 0),
                "p95_us": (self._latency_percentile(ordered, 95)
                           if ordered else 0),
                "p99_us": (self._latency_percentile(ordered, 99)
                           if ordered else 0),
                "histogram_p50_us":
                    self._histogram_percentile_us(
                        entry["histogram"], entry["calls"], 50),
                "histogram_p95_us":
                    self._histogram_percentile_us(
                        entry["histogram"], entry["calls"], 95),
                "histogram_p99_us":
                    self._histogram_percentile_us(
                        entry["histogram"], entry["calls"], 99),
            }
        return latest

    def _op_latency_history(self, events=None) -> list:
        """The LATENCY HISTORY view (v0.179.0): the retained
        ring of timestamped slow calls, oldest first, each
        ``{"op", "at", "elapsed_us", "failed",
        "error_kind"}`` with ``at`` in Unix seconds.
        ``error_kind`` (v0.187.0) is that call's own
        errorstats kind (v0.184.0) — ``not_leader``,
        ``timeout``, an apply-time reason, ``client_error``,
        ``error`` for a failed call with no kind, ``other``
        for an unshaped one — or None for an ok slow call,
        so a retained call says not only that it failed but
        under which kind, wider than ``failed`` exactly as
        the per-op ``errors`` counts are. ``events`` filters to those op
        names (case-insensitive; an unknown name matches
        nothing, duplicates count once); None is every op.
        Only calls at or above
        LATENCY_HISTORY_THRESHOLD_US ever enter the ring
        and only the most recent LATENCY_HISTORY_MAX are
        kept, so an empty history means no slow call is
        retained — not that none ever happened. Lock held.
        Copies, so a caller mutating the reply cannot
        reach the live ring. The HISTORY reply also
        carries ``latency_history_errors`` (v0.192.0),
        the kind total over exactly these filtered
        entries (see _latency_errors_total), so the
        ring's wider kind split is readable without
        scanning every call, and since v0.193.0
        ``latency_history_failed_calls``, how many of
        exactly these filtered entries actually failed
        (see _latency_failed_total), mirroring GRAPH's
        top-level ``failed_calls`` (v0.190.0), and since
        v0.194.0 ``latency_history_peak_us``, the peak
        handler time over exactly these filtered entries
        (see _latency_peak_us), mirroring GRAPH's
        ``peak_us``, and since v0.195.0
        ``latency_history_from_at`` /
        ``latency_history_to_at``, the retained span of
        exactly these filtered entries (see
        _latency_span), mirroring GRAPH's ``from_at`` /
        ``to_at``, and since v0.196.0
        ``latency_history_count``, how many entries
        exactly this filtered view retains, mirroring
        GRAPH's ``count``, and since v0.197.0
        ``latency_history_total_us``, the summed handler
        time over exactly these filtered entries (see
        _latency_total_us)."""
        if events:
            wanted = {e.lower() for e in events}
            return [dict(entry)
                    for entry in self._latency_history
                    if entry["op"] in wanted]
        return [dict(entry)
                for entry in self._latency_history]

    @staticmethod
    def _latency_errors_total(entries) -> dict:
        """The error-kind total over retained slow calls:
        per-kind counts of their ``error_kind`` flags,
        sorted by kind, empty when every entry is ok (or
        there are none) — wider than the failed calls,
        since redirects, timeouts, and apply-time
        outcomes carry a kind without failing, and its
        values sum to at most ``len(entries)``. Shared by
        the HISTORY reply's ``latency_history_errors``
        (v0.192.0) and the GRAPH reply's top-level
        ``errors`` (v0.191.0), so both headlines count
        the same filtered ring the same way. A fresh
        dict, so mutating it cannot reach the ring."""
        counts: dict = {}
        for entry in entries:
            kind = entry.get("error_kind")
            if kind is not None:
                counts[kind] = counts.get(kind, 0) + 1
        return dict(sorted(counts.items()))

    @staticmethod
    def _latency_failed_total(entries) -> int:
        """The failed-call total over retained slow calls:
        how many entries carry ``failed`` — narrower than
        the error-kind total, since redirects, timeouts,
        and apply-time outcomes carry a kind without
        failing, 0 on an empty or ok-only ring, and never
        past ``len(entries)``. Shared by the HISTORY
        reply's ``latency_history_failed_calls``
        (v0.193.0) and the GRAPH reply's top-level
        ``failed_calls`` (v0.190.0), so both headlines
        count the same filtered ring the same way."""
        return sum(1 for e in entries if e.get("failed"))

    @staticmethod
    def _latency_peak_us(entries) -> int:
        """The peak handler time over retained slow calls:
        the largest ``elapsed_us`` among them, 0 on an
        empty ring — so the worst retained slow call is
        readable without scanning every call, and never
        below the history threshold on a non-empty ring.
        Shared by the HISTORY reply's
        ``latency_history_peak_us`` (v0.194.0) and the
        GRAPH reply's ``peak_us`` (v0.180.0), so both
        headlines peak the same filtered ring the same
        way."""
        return max((e["elapsed_us"] for e in entries),
                   default=0)

    @staticmethod
    def _latency_total_us(entries) -> int:
        """The total handler time over retained slow
        calls: the sum of their ``elapsed_us``, 0 on an
        empty ring — so the retained slow calls'
        combined handler time is readable without
        scanning every call, and with the count beside
        it their mean handler time is one division
        away. Never below the peak on a non-empty ring.
        Serves the HISTORY reply's
        ``latency_history_total_us`` (v0.197.0)."""
        return sum(e["elapsed_us"] for e in entries)

    @staticmethod
    def _latency_span(entries) -> tuple:
        """The retained span over slow calls: the
        earliest and latest ``at`` stamps among them as
        ``(from_at, to_at)`` in Unix seconds, both None
        on an empty ring — so how far back the retained
        slow calls reach is readable without scanning
        every call, and a single retained call (or
        several at one instant) spans that one stamp.
        Min/max, not first/last, so out-of-order stamps
        still span every retained call. Shared by the
        HISTORY reply's ``latency_history_from_at`` /
        ``latency_history_to_at`` (v0.195.0) and the
        GRAPH reply's ``from_at`` / ``to_at``
        (v0.180.0), so both headlines span the same
        filtered ring the same way."""
        if not entries:
            return None, None
        return (min(e["at"] for e in entries),
                max(e["at"] for e in entries))

    def _op_latency_graph(self, events=None) -> dict:
        """The LATENCY GRAPH view (v0.180.0): an ASCII
        sparkline of the HISTORY ring bucketed by time,
        the last Redis LATENCY subcommand. The retained
        slow calls (``events`` filtering exactly as
        HISTORY) are spread over at most
        LATENCY_GRAPH_BUCKETS equal-width buckets spanning
        the earliest to the latest retained stamp; each
        bucket reports its ``start_at`` (Unix seconds),
        ``count`` of slow calls, ``max_us``, their
        peak handler time, and since v0.188.0 ``errors``,
        the per-kind errorstats counts (v0.184.0) of the
        retained calls in that bucket — sorted by kind,
        empty for an ok-only or empty bucket, wider than
        failed calls exactly as HISTORY's per-call
        ``error_kind`` (v0.187.0) is, so a slow stretch
        says whether it was redirects, timeouts, or real
        failures, and summing ``errors`` over the buckets
        counts the kinds off the filtered ring. Since
        v0.189.0 each bucket also reports ``failed_calls``,
        how many of its retained calls were actual failed
        calls (HISTORY's per-call ``failed``) — narrower
        than ``errors``, which also counts redirects,
        timeouts, and apply-time outcomes, so a bucket
        separates real failures from the wider kind total
        beside it; summing it over the buckets counts the
        filtered ring's failed calls. Since v0.190.0 the
        reply also carries a top-level ``failed_calls``
        total beside ``count`` — that same filtered-ring
        sum, so the headline says how many retained slow
        calls failed without summing the buckets; it is 0
        on an empty ring and never exceeds ``count``.
        Since v0.191.0 the reply also carries a top-level
        ``errors`` kind total beside ``failed_calls`` —
        the per-bucket ``errors`` counts summed over the
        filtered ring, sorted by kind, empty on an empty
        or ok-only ring — so the headline carries the
        wider kind split (redirects, timeouts, and
        apply-time outcomes included) without summing
        the buckets; its values sum to at most ``count``.
        ``sparkline`` is one character
        per bucket, oldest first: a space for a bucket
        with no retained slow call, otherwise a
        LATENCY_GRAPH_LEVELS character scaled by that
        bucket's peak against the ring's ``peak_us`` — so
        the shape is relative to the worst retained call,
        never an absolute scale, and the exact figures
        ride along in ``buckets`` for anyone who needs
        them. A single stamp (or several at one instant)
        is one bucket, not 32 buckets of invented empty
        future; an empty ring is an empty sparkline with
        ``from_at`` / ``to_at`` None, meaning no slow
        call is retained, not that none ever happened
        (fast calls never enter the ring, older slow
        ones fall off it, RESET clears it). Lock held.
        Pure read, like HISTORY."""
        entries = self._op_latency_history(events)
        graph = {
            "sparkline": "",
            "buckets": [],
            "count": len(entries),
            "failed_calls":
                self._latency_failed_total(entries),
            "errors": self._latency_errors_total(entries),
            "peak_us": self._latency_peak_us(entries),
            "from_at": None,
            "to_at": None,
            "bucket_seconds": 0.0,
            "threshold_us": LATENCY_HISTORY_THRESHOLD_US,
            "retained_max": LATENCY_HISTORY_MAX,
            "events": (sorted({e.lower() for e in events})
                       if events else None),
        }
        if not entries:
            return graph
        from_at, to_at = self._latency_span(entries)
        peak_us = graph["peak_us"]
        span = to_at - from_at
        if span <= 0:
            width = 0.0
            buckets = [{"start_at": from_at, "count": 0,
                        "max_us": 0, "errors": {},
                        "failed_calls": 0}]
        else:
            width = span / LATENCY_GRAPH_BUCKETS
            buckets = [{"start_at": from_at + i * width,
                        "count": 0, "max_us": 0, "errors": {},
                        "failed_calls": 0}
                       for i in range(LATENCY_GRAPH_BUCKETS)]
        for entry in entries:
            if width:
                index = min(
                    LATENCY_GRAPH_BUCKETS - 1,
                    int((entry["at"] - from_at) / width))
            else:
                index = 0
            bucket = buckets[index]
            bucket["count"] += 1
            if entry.get("failed"):
                bucket["failed_calls"] += 1
            bucket["max_us"] = max(bucket["max_us"],
                                   entry["elapsed_us"])
            kind = entry.get("error_kind")
            if kind is not None:
                bucket["errors"][kind] = \
                    bucket["errors"].get(kind, 0) + 1
        for bucket in buckets:
            bucket["errors"] = dict(
                sorted(bucket["errors"].items()))
        levels = LATENCY_GRAPH_LEVELS
        graph.update({
            "sparkline": "".join(
                " " if not bucket["count"] else levels[min(
                    len(levels) - 1,
                    int(bucket["max_us"] / peak_us
                        * len(levels)))]
                for bucket in buckets),
            "buckets": buckets,
            "peak_us": peak_us,
            "from_at": from_at,
            "to_at": to_at,
            "bucket_seconds": width,
        })
        return graph

    def _op_latency_doctor(self) -> str:
        """Advice derived from the per-op latency table —
        Redis LATENCY DOCTOR (v0.178.0), the subset this
        table can answer honestly. Redis's doctor diagnoses
        latency events (fork, AOF fsync, slow commands) from
        its event history; the only history kept here is the
        slow-call ring behind LATENCY HISTORY (v0.179.0),
        which records handler calls, not fork/fsync events,
        so none of that is invented. What the LATEST figures do
        support, quoted so every claim is checkable against
        a LATEST reply at the same moment: the slowest
        recent p50 (at or above LATENCY_DOCTOR_SLOW_US the
        op is named with its window size and lifetime
        avg/max), a tail spike (a window maximum — p99 over
        at most 16 samples — at or above both that floor
        and LATENCY_DOCTOR_TAIL_RATIO times the p50, over
        at least four samples so one call is not a tail),
        the failed-call share (at least
        LATENCY_DOCTOR_MIN_FAILED failures and at least
        LATENCY_DOCTOR_FAILED_SHARE of all calls, naming
        the op with the most failures), and an
        ``unknown`` bucket (malformed or
        invented op names folded there, v0.176.0). Since
        v0.182.0 the lifetime histogram percentiles LATEST
        now carries are quoted beside the window figures
        (in the slow-median and tail-spike advice, and as
        the slowest lifetime p99 in a no-issue answer),
        and an op the window no longer flags can still be
        named for a lifetime tail: at least
        LATENCY_DOCTOR_MIN_LIFETIME_CALLS calls, a
        histogram p99 at or above the slow floor (or in
        the overflow bucket past the last bound), and
        either a histogram p50 itself at or above the
        floor or a p99 at least LATENCY_DOCTOR_TAIL_RATIO
        times that p50 — a slow tail the retained samples
        may already have forgotten. Since v0.185.0 the
        failed-call advice also names the dominant
        errorstats kind (v0.184.0) over all non-ok
        outcomes — redirects, timeouts, client errors,
        and apply-time failure reasons, which are wider
        than ``failed_calls`` — with the next kinds beside
        it and advice aimed at that kind, and a node whose
        failures stay under the floor but whose non-ok
        outcomes clear it on a kind that is not a failed
        call (a not_leader redirect storm, timeouts, CAS
        mismatches) is named for those outcomes instead
        of passing as healthy. With none of those,
        the reply says no issue was found and quotes the
        slowest p50, the failed share, and that lifetime
        p99; an empty table says there is nothing to
        examine. Every reply closes by naming the limit:
        handler elapsed time on this node only, a write's
        including its commit wait and a blocking op's its
        block, over a 16-sample window whose p95/p99 are
        its maximum, not a lifetime tail — the histogram
        percentiles are that lifetime view, at bucket
        resolution. Lock held. Pure read of the
        table: nothing is recorded or cleared here (the
        DOCTOR call itself is recorded after its reply,
        like LATEST)."""
        latest = self._op_latency_latest()

        def hist_pct(value) -> str:
            # A histogram percentile is a bucket upper
            # bound; None is the overflow bucket, where
            # only "past the last bound" can be quoted.
            if value is None:
                return ("past "
                        f"{OP_LATENCY_HISTOGRAM_BOUNDS_US[-1]}"
                        " us")
            return f"at most {value} us"

        def hist_quote(name, entry) -> str:
            return (f"Lifetime histogram for {name!r} over "
                    f"{entry['calls']} call(s): p50 "
                    f"{hist_pct(entry['histogram_p50_us'])}, "
                    f"p95 {hist_pct(entry['histogram_p95_us'])}, "
                    f"p99 {hist_pct(entry['histogram_p99_us'])} "
                    "(bucket upper bounds, not exact "
                    "figures).")

        limit = ("These are handler elapsed times on this "
                 "node only — a write's includes its "
                 "commit wait and a blocking op's its "
                 "block, so they are not CPU time — over "
                 "at most 16 retained samples per op, so "
                 "p95/p99 are the window maximum, not a "
                 "lifetime tail; the histogram_p50_us / "
                 "histogram_p95_us / histogram_p99_us "
                 "figures in LATENCY LATEST are that "
                 "lifetime view, known only to within "
                 "their bucket (null past the last bound). "
                 "LATENCY HISTORY retains "
                 f"the last {len(self._latency_history)} "
                 "call(s) at or above "
                 f"{LATENCY_HISTORY_THRESHOLD_US} us with "
                 "timestamps (capped at "
                 f"{LATENCY_HISTORY_MAX}); no fork or "
                 "fsync events are recorded to diagnose "
                 "from.")
        if not latest:
            return ("Sam, I can't find any latency issue "
                    "in your instance. No op has been "
                    "handled on this node yet (or LATENCY "
                    "RESET just cleared the table), so "
                    "there are no samples to examine. "
                    + limit)
        total_calls = sum(e["calls"] for e in latest.values())
        total_failed = sum(e["failed_calls"]
                           for e in latest.values())
        failed_share = (total_failed / total_calls
                        if total_calls else 0.0)
        # Errorstats kinds (v0.184.0) over every op, so the
        # failed-call advice can name what actually
        # dominates instead of one lumped share. Kinds are
        # wider than failed_calls: redirects, timeouts, and
        # apply-time failures count here without being
        # failed calls. Ties break to the smallest kind.
        kind_totals: dict[str, int] = {}
        for entry in self._op_latency.values():
            for kind, count in entry.get(
                    "errors", {}).items():
                kind_totals[kind] = (
                    kind_totals.get(kind, 0) + count)
        kinds = sorted(kind_totals.items(),
                       key=lambda kv: (-kv[1], kv[0]))
        total_outcomes = sum(kind_totals.values())

        def kind_advice(kind: str) -> str:
            if kind == "not_leader":
                return ("That is clients landing on a "
                        "follower or holding a stale leader "
                        "hint, not work this node accepted "
                        "and failed: check client leader "
                        "discovery and whether leadership "
                        "has been moving.")
            if kind == "timeout":
                return ("That is calls waiting out their "
                        "commit or reply deadline: check "
                        "quorum health and whether a "
                        "majority can still ack, before "
                        "blaming the ops themselves.")
            if kind in ("client_error", "unknown",
                        "removed", "in_progress"):
                return ("That is requests this node "
                        "rejected before doing work — "
                        "malformed arguments, invented ops, "
                        "or a removed member — so fix the "
                        "client or its configuration before "
                        "treating this as the node failing.")
            if kind in ("exception", "error", "other"):
                return ("That is unclassified or "
                        "node-side failure, the one shape "
                        "that does point at this node: "
                        "check its logs for the exceptions "
                        "behind the count.")
            return ("That is an apply-time failure "
                    "against the stored values (a type or "
                    "content mismatch the entry committed "
                    "and then could not apply), so look "
                    "at what shape the keys hold and "
                    "whether writers are racing, not at "
                    "this node's health.")

        def kind_quote() -> str:
            # Dominant kind plus the runners-up, quoted
            # against the non-ok outcome total — never
            # against failed_calls, which excludes some
            # of these kinds.
            shown = ", ".join(
                f"{kind!r} {count}" for kind, count
                in kinds[:3])
            return (f"By errorstats kind the non-ok "
                    f"outcomes are {shown} of "
                    f"{total_outcomes} (INFO errorstats "
                    f"has the per-op split; kinds count "
                    f"redirects, timeouts, and apply-time "
                    f"failures that failed_calls does "
                    f"not). " + kind_advice(kinds[0][0]))
        # Slowest recent median; ties break to the smallest
        # op name so the advice is deterministic.
        slow_name, slow = min(
            latest.items(),
            key=lambda kv: (-kv[1]["p50_us"], kv[0]))
        issues = []
        if slow["p50_us"] >= LATENCY_DOCTOR_SLOW_US:
            issues.append(
                f"Slow recent median: {slow_name!r} has a "
                f"p50 of {slow['p50_us']} us over "
                f"{slow['samples']} retained sample(s) "
                f"(lifetime avg {slow['avg_us']} us, max "
                f"{slow['max_us']} us, {slow['calls']} "
                f"call(s)). {hist_quote(slow_name, slow)} "
                "Before treating it as slow "
                "work, check what the op waits on: a "
                "write's handler time includes its "
                "group-commit window and commit wait and "
                "a blocking op's includes its block. "
                "Compare the same op in LATENCY LATEST "
                "on the other replicas — slow on one "
                "node only points at that node, slow "
                "everywhere at the workload.")
        # Worst tail spike by window-maximum/p50 ratio.
        tail = None
        for name, entry in latest.items():
            if (entry["samples"] >= 4
                    and entry["p50_us"] > 0
                    and entry["p99_us"]
                    >= LATENCY_DOCTOR_SLOW_US
                    and entry["p99_us"] >= (
                        LATENCY_DOCTOR_TAIL_RATIO
                        * entry["p50_us"])):
                ratio = entry["p99_us"] / entry["p50_us"]
                if tail is None or ratio > tail[0]:
                    tail = (ratio, name, entry)
        if tail is not None:
            ratio, name, entry = tail
            issues.append(
                f"Tail spike: {name!r} reached "
                f"{entry['p99_us']} us in its retained "
                f"window, {ratio:.1f}x its p50 of "
                f"{entry['p50_us']} us over "
                f"{entry['samples']} sample(s), so the "
                "op is usually fast and occasionally "
                f"stalls rather than uniformly slow. "
                f"{hist_quote(name, entry)} "
                "LATENCY RESET that op and watch whether "
                "the spike returns with load, a snapshot, "
                "or a leader change before blaming the "
                "op itself.")
        # Lifetime tail the window may have forgotten:
        # worst histogram p99 (overflow counts worst)
        # among ops not already named above, over enough
        # calls for a p99 to mean a top percentile.
        flagged = set()
        if slow["p50_us"] >= LATENCY_DOCTOR_SLOW_US:
            flagged.add(slow_name)
        if tail is not None:
            flagged.add(tail[1])
        lifetime = None
        for name, entry in sorted(latest.items()):
            hp50 = entry["histogram_p50_us"]
            hp99 = entry["histogram_p99_us"]
            if (name in flagged
                    or entry["calls"]
                    < LATENCY_DOCTOR_MIN_LIFETIME_CALLS
                    or (hp99 is not None
                        and hp99 < LATENCY_DOCTOR_SLOW_US)
                    or not (hp50 is None
                            or hp50 >= LATENCY_DOCTOR_SLOW_US
                            or hp99 is None
                            or hp99 >= (
                                LATENCY_DOCTOR_TAIL_RATIO
                                * hp50))):
                continue
            score = (hp99 is None, hp99 or 0)
            if lifetime is None or score > lifetime[0]:
                lifetime = (score, name, entry)
        if lifetime is not None:
            _, name, entry = lifetime
            if entry["p99_us"] < LATENCY_DOCTOR_SLOW_US:
                window = ("its retained window no longer "
                          "shows it (recent p50 "
                          f"{entry['p50_us']} us, p99 "
                          f"{entry['p99_us']} us over "
                          f"{entry['samples']} sample(s))")
            else:
                window = ("its retained window still shows "
                          "slow calls too (recent p50 "
                          f"{entry['p50_us']} us, p99 "
                          f"{entry['p99_us']} us over "
                          f"{entry['samples']} sample(s))")
            issues.append(
                f"Lifetime tail: {name!r} has a histogram "
                f"p99 {hist_pct(entry['histogram_p99_us'])} "
                f"over {entry['calls']} call(s) (lifetime "
                f"max {entry['max_us']} us), and {window}, "
                "so judging by the recent window alone "
                "would miss how slow this op's top "
                f"percentile has been. {hist_quote(name, entry)} "
                "LATENCY HISTORY may still retain the "
                "timestamps of the slow calls; compare "
                "the same op on the other replicas, then "
                "LATENCY RESET it and watch whether the "
                "tail rebuilds under current load before "
                "treating it as present behaviour.")
        if (total_failed >= LATENCY_DOCTOR_MIN_FAILED
                and failed_share
                >= LATENCY_DOCTOR_FAILED_SHARE):
            worst_name, worst = min(
                latest.items(),
                key=lambda kv: (-kv[1]["failed_calls"],
                                kv[0]))
            issues.append(
                f"Failed calls: {total_failed} of "
                f"{total_calls} call(s) on this node "
                f"failed ({failed_share:.1%}), most of "
                f"them {worst_name!r} "
                f"({worst['failed_calls']} of "
                f"{worst['calls']}). "
                + (kind_quote() if kinds else
                   "No errorstats kind was recorded "
                   "beside them, so INFO errorstats "
                   "cannot split them further."))
        elif (kinds
                and total_outcomes
                >= LATENCY_DOCTOR_MIN_FAILED
                and total_calls
                and total_outcomes / total_calls
                >= LATENCY_DOCTOR_FAILED_SHARE
                and kinds[0][0] not in (
                    "client_error", "unknown", "removed",
                    "in_progress", "exception", "error",
                    "other", "wrongtype")):
            # Failures stay under the floor, but non-ok
            # outcomes that are not failed calls clear it:
            # a redirect storm or a run of apply-time
            # mismatches is not a healthy node just
            # because failed_calls cannot see it. Kinds
            # that are failed calls (client errors,
            # exceptions) do not take this path — the
            # failed-share floor above already judged
            # them — and wrongtype is excluded because it
            # arrives both ways.
            issues.append(
                f"Non-ok outcomes: {total_outcomes} of "
                f"{total_calls} call(s) on this node "
                f"answered non-ok "
                f"({total_outcomes / total_calls:.1%}) "
                f"while only {total_failed} counted as "
                f"failed calls. " + kind_quote())
        if "unknown" in latest:
            unknown = latest["unknown"]
            issues.append(
                f"Unknown ops: {unknown['calls']} call(s) "
                "arrived with a malformed or invented op "
                "name and folded into the 'unknown' "
                "bucket. Some client is sending ops this "
                "node does not dispatch; INFO "
                "commandstats shows the bucket's shape.")
        if not issues:
            life_name, life = min(
                latest.items(),
                key=lambda kv: (
                    kv[1]["histogram_p99_us"] is not None,
                    -(kv[1]["histogram_p99_us"] or 0),
                    kv[0]))
            return ("Sam, I can't find any latency issue "
                    "in your instance. The slowest recent "
                    f"p50 is {slow_name!r} at "
                    f"{slow['p50_us']} us across "
                    f"{len(latest)} op(s) and "
                    f"{total_calls} call(s), and failed "
                    f"calls are {total_failed} of "
                    f"{total_calls} ({failed_share:.1%}). "
                    "The slowest lifetime histogram p99 is "
                    f"{life_name!r} "
                    f"{hist_pct(life['histogram_p99_us'])} "
                    f"over {life['calls']} call(s). "
                    + (f"The dominant non-ok outcome kind "
                       f"is {kinds[0][0]!r} "
                       f"({kinds[0][1]} of "
                       f"{total_outcomes}). "
                       if kinds else
                       "No non-ok outcome kind has been "
                       "recorded. ")
                    + limit)
        return ("Sam, I have a few issues to report:\n\n"
                + "\n\n".join(f"* {issue}"
                              for issue in issues)
                + "\n\n" + limit)

    def _init_peer_state(self, peer: str, next_index: int) -> None:
        """(Re)initialize all per-peer leader state for ``peer``. Lock
        held. Used by _become_leader for the whole cluster and when a
        server is added mid-term: the new peer starts with next_index 1
        so the leader replicates the whole log to it (or sends it a
        snapshot if the prefix is already compacted), instead of
        assuming — as for an established follower — that it is caught
        up to the log end."""
        self.next_index[peer] = next_index
        self.match_index[peer] = 0
        self._in_flight[peer] = {}
        self._next_to_send[peer] = next_index
        self._pipeline_epoch[peer] = 0
        self._pipeline_acks[peer] = 0
        self._max_in_flight[peer] = 0
        self._peer_retry_after[peer] = 0.0
        self._pipeline_failures[peer] = 0
        self._replicating.discard(peer)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def start(self, host: str, port: int) -> None:
        with self.lock:
            if self._running:
                return
            self._running = True
            self._started_at = time.monotonic()
            # Record our own address in the config so the other members
            # learn it from the log/snapshot, and so a restart on the
            # same port keeps a config that names us correctly.
            self._self_addr = (host, port)
            if self.config.get(self.id) != (host, port):
                self.config[self.id] = (host, port)
                self._save_meta()
        self._server = serve_in_background(host, port, self.handle_rpc)
        self._timer_thread = threading.Thread(
            target=self._timer_loop, name=f"raft-timer-{self.id}", daemon=True
        )
        self._timer_thread.start()

    def stop(self) -> None:
        with self.lock:
            self._running = False
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._timer_thread is not None:
            self._timer_thread.join(timeout=2.0)
            self._timer_thread = None

    # ------------------------------------------------------------------
    # Simulated network partitions (test tooling, see also handle_rpc)
    # ------------------------------------------------------------------
    def partition(self, peer_id: str) -> None:
        """Drop all peer RPC traffic with ``peer_id``, both ways: this
        node sends nothing to the peer, and the peer's RPCs are
        dropped on arrival. Partition both directions (each node
        partitions the other) for a clean split; a one-sided partition
        still isolates the peer because its RPCs never get a reply
        here and its own sends to us are dropped at our dispatch.
        A partitioned leader keeps its role — it simply cannot commit
        anything, because no majority can ack it — and a partitioned
        follower times out and (with pre-vote) cannot depose the live
        leader on the other side."""
        with self.lock:
            self._partitioned.add(peer_id)

    def heal(self, peer_id: str) -> None:
        """Restore peer RPC traffic with ``peer_id``."""
        with self.lock:
            self._partitioned.discard(peer_id)

    def heal_all(self) -> None:
        """Restore peer RPC traffic with every peer."""
        with self.lock:
            self._partitioned.clear()

    def partitioned_peers(self) -> set[str]:
        """Peer ids currently partitioned from this node."""
        with self.lock:
            return set(self._partitioned)

    def _is_partitioned(self, peer_id: str | None) -> bool:
        if peer_id is None:
            return False
        with self.lock:
            return peer_id in self._partitioned

    def _send_peer_rpc(self, peer: str, msg: dict,
                       timeout: float = RPC_TIMEOUT) -> dict | None:
        """One-shot RPC to a peer, or None without touching the
        network when the peer is partitioned (callers already treat
        None as "peer did not answer")."""
        if self._is_partitioned(peer):
            return None
        addr = self.peers.get(peer)
        if addr is None:
            return None
        host, port = addr
        return send_rpc(host, port, msg, timeout=timeout)

    @property
    def is_leader(self) -> bool:
        with self.lock:
            return self.role == "leader"

    def leader_info(self) -> tuple[str | None, tuple[str, int] | None]:
        """(leader_id, (host, port) or None). Lock-free read via the lock."""
        with self.lock:
            lid = self.leader_id
        addr = self.peers.get(lid) if lid and lid != self.id else None
        return lid, addr

    # ------------------------------------------------------------------
    # Small helpers (call with the lock held unless noted)
    # ------------------------------------------------------------------
    def _random_timeout(self) -> float:
        return random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

    def _reset_election_timer(self) -> None:
        self._last_heartbeat = time.monotonic()
        self._election_timeout = self._random_timeout()

    def _last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def _last_log_term(self) -> int:
        return self.log[-1]["term"] if self.log else self.snapshot_term

    def _term_at(self, index: int) -> int:
        """Term of the entry at global log ``index``. Index 0 has term 0;
        anything at or below the snapshot is covered by the snapshot, so
        it reports the snapshot term. Call with the lock held."""
        if index <= 0:
            return 0
        if index <= self.snapshot_index:
            return self.snapshot_term
        return self.log[index - self.snapshot_index - 1]["term"]

    def _majority(self) -> int:
        """Majority of the *voting* config. A server being added does
        not count until its config entry commits; a removed server
        stops counting as soon as its removal commits."""
        return len(self.config) // 2 + 1

    def _step_down(self, term: int) -> None:
        """Move to follower at a newer term. Lock held."""
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._save_meta()
        self.role = "follower"
        self.leader_id = None
        self._last_ack = {}
        self._fail_pending_reads()
        self._reset_election_timer()

    def _purge_wall_expired(self) -> list[str]:
        """Drop every key whose wall-clock deadline has passed and
        fire a ``del`` watch event per key, at the currently applied
        index — the index the state reflects, so a watcher can order
        the event against the log. Lock held. Called from three
        places: the apply path (before each entry applies), the
        background sweep in the timer loop (so a key dies on a quiet
        cluster too), and the read path (so a read never returns a
        key whose deadline passed between sweeps). Returns the
        dropped keys, sorted."""
        expired = self.sm.expire_wall_up_to(time.time())
        for key in expired:
            self.watch.notify(key, None, "del",
                              index=self.last_applied)
        return expired

    def _apply_committed(self) -> None:
        """Apply every committed-but-unapplied entry, in order. Lock held.

        Entries are addressed by global index; the in-memory log starts
        just after the snapshot, so the position of index ``i`` is
        ``i - snapshot_index - 1``. Once the applied prefix grows past
        the threshold, compact it into a snapshot so the log (and the
        replay on the next restart) stays bounded.
        """
        applied_from = self.last_applied
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - self.snapshot_index - 1]
            # Expiry runs before the entry applies, for every entry
            # type: the log advancing is what moves TTL time, so a
            # key whose deadline this entry reaches is gone before
            # the entry's own effect lands — and a noop or config
            # entry advances the clock exactly like a write. The
            # expiry fires a ``del`` watch event per key, at this
            # entry's index, so a watcher sees the key vanish
            # exactly when it vanishes, in log order with the other
            # events from this apply.
            for key in self.sm.expire_up_to(self.last_applied):
                self.watch.notify(key, None, "del",
                                  index=self.last_applied)
            # Wall-clock expiry runs the same way, before the entry
            # applies: a key whose wall deadline passed since the
            # last entry is gone before this entry's effect lands,
            # with the same ``del`` watch event at this entry's
            # index. The log advancing is not what moves this
            # clock — the sweep and the read path purge too — but
            # purging here keeps a busy cluster's purges in log
            # order with the other events from this apply.
            self._purge_wall_expired()
            # Membership commands are Raft state, not key-value data:
            # they update the config (and the address book) instead of
            # the state machine. A "noop" entry (appended by a new
            # leader to commit earlier terms) changes no state at all.
            # Everything else applies to the KV store exactly as before.
            op = entry["command"].get("op")
            if op in ("add_server", "remove_server",
                      "add_learner", "remove_learner",
                      "joint_config", "final_config"):
                self._apply_config_entry(entry["command"])
            elif op == "noop":
                pass
            else:
                # The apply result matters for set, CAS, expire,
                # expireat, pexpireat, pexpire, persist, incr, incrbyfloat, setnx, msetnx,
                # getset, append, getdel, rename, renamenx, copy, sort,
                # setrange, getex, setbit,
                # bitop, pfadd, hset, hdel, geoadd, zadd, zrem,
                # zremrangebyscore, zremrangebyrank, zremrangebylex,
                # zunionstore, zinterstore, zrangestore, zdiffstore,
                # sinterstore, sunionstore, sdiffstore, spop, smove,
                # xadd, xtrim,
                # xdel, xgroup_create, xreadgroup, xreadgroup_multi,
                # xack, xclaim,
                # xautoclaim, xgroup_setid,
                # xgroup_destroy, xgroup_delconsumer, and
                # xgroup_createconsumer, flushdb, unlink, and del:
                # their outcome is decided here, at this exact point
                # in the log, so the result is recorded in the dedup
                # table
                # (a retry gets the first attempt's outcome, not a
                # re-execution) and, while this node is the leader,
                # by log index for the waiter that submitted the entry
                # (see _flush_write_batch). The index rides along so a
                # ``set`` with a TTL — or an ``expire`` — can record
                # its deadline (index + ttl_entries) deterministically.
                # A flushdb removes the whole keyspace at this
                # entry: capture the keys it is about to remove
                # (after the expiry purges above, so a key that
                # already expired at this index fired its own
                # del and is not fired twice) so the watch
                # branch below can fire one del per removed
                # key, sorted, at this index.
                flush_keys = (self.sm.all_keys()
                              if op == "flushdb" else [])
                # A del / unlink removes the named keys that
                # exist at this entry: capture them (in the
                # order named, each once, after the expiry
                # purges above) so the watch branch below can
                # fire one del per key actually removed — a
                # missing or repeated name fires nothing. A
                # pre-v0.169.0 del entry names one ``key``
                # instead of ``keys``.
                if op in ("del", "unlink"):
                    present = set(self.sm.all_keys())
                    named = entry["command"].get("keys")
                    if not isinstance(named, list):
                        named = [entry["command"].get("key")]
                    removed_keys = [
                        k for k in dict.fromkeys(named)
                        if k in present]
                else:
                    removed_keys = []
                result = self.sm.apply(entry["command"], self.last_applied)
                self._record_dedup(entry["command"], result,
                                   self.last_applied, entry["term"])
                # Watches fire on committed changes only, in log
                # order, from the apply path — so a watcher on any
                # node sees exactly the changes that committed, and a
                # failed CAS (no state change) fires nothing.
                if (op == "set" and result is not None
                        and result.get("set") == 1):
                    # A winning set fires like a set always did;
                    # a set that lost on NX / XX wrote nothing,
                    # so it fires nothing, like a failed CAS.
                    # A set whose absolute deadline was already
                    # past deleted the key outright instead: it
                    # fires like a del, like an expireat whose
                    # deadline was already past — and on a
                    # missing key it fires nothing at all, since
                    # the value was never recorded.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    elif not entry["command"].get("delete_now"):
                        self.watch.notify(entry["command"]["key"],
                                          entry["command"]["value"],
                                          "set",
                                          index=self.last_applied)
                elif op in ("setex", "psetex"):
                    # A setex / psetex writes like a set, so it
                    # fires like one, with the value it wrote.
                    self.watch.notify(entry["command"]["key"],
                                      entry["command"]["value"], "set",
                                      index=self.last_applied)
                elif op == "mset":
                    # One event per pair, in batch order, all at this
                    # entry's index: a watcher sees the batch as the
                    # sequence of sets it is, exactly like the
                    # individual writes it replaces.
                    for key, value in entry["command"]["pairs"]:
                        self.watch.notify(key, value, "set",
                                          index=self.last_applied)
                elif (op == "msetnx" and result is not None
                        and result.get("msetnx") == 1):
                    # A winning msetnx fires one event per pair,
                    # in batch order at this entry's index, like
                    # an mset; a losing one wrote nothing, so it
                    # fires nothing, like a failed setnx.
                    for key, value in entry["command"]["pairs"]:
                        self.watch.notify(key, value, "set",
                                          index=self.last_applied)
                elif op == "del":
                    # One del per key the delete actually
                    # removed, in the order named, all at this
                    # entry's index; missing and repeated names
                    # fire nothing, like an unlink.
                    for key in removed_keys:
                        self.watch.notify(key, None, "del",
                                          index=self.last_applied)
                elif op == "flushdb":
                    # One del per key the flush removed, sorted,
                    # all at this entry's index: a watcher sees
                    # the keyspace empty exactly where it
                    # emptied. An empty flush fires nothing.
                    for key in flush_keys:
                        self.watch.notify(key, None, "del",
                                          index=self.last_applied)
                elif op == "unlink":
                    # One del per key the unlink actually
                    # removed, in the order named, all at this
                    # entry's index; missing and repeated names
                    # fire nothing.
                    for key in removed_keys:
                        self.watch.notify(key, None, "del",
                                          index=self.last_applied)
                elif (op == "cas" and result is not None
                        and result.get("status") == "ok"):
                    self.watch.notify(entry["command"]["key"],
                                      entry["command"]["value"], "set",
                                      index=self.last_applied)
                elif (op == "incr" and result is not None
                        and result.get("status") == "ok"):
                    # A successful incr fires like a set, with the
                    # new value: a failed incr wrote nothing, so it
                    # fires nothing, like a failed CAS.
                    self.watch.notify(entry["command"]["key"],
                                      result["value"], "set",
                                      index=self.last_applied)
                elif (op == "incrbyfloat" and result is not None
                        and result.get("status") == "ok"):
                    # A successful incrbyfloat fires like a set,
                    # with the new value: a failed one wrote
                    # nothing, so it fires nothing, like a failed
                    # incr.
                    self.watch.notify(entry["command"]["key"],
                                      result["value"], "set",
                                      index=self.last_applied)
                elif (op == "setnx" and result is not None
                        and result.get("setnx") == 1):
                    # A successful setnx fires like a set, with the
                    # value it wrote: a setnx on an existing key
                    # wrote nothing, so it fires nothing, like a
                    # failed CAS.
                    self.watch.notify(entry["command"]["key"],
                                      entry["command"]["value"], "set",
                                      index=self.last_applied)
                elif op == "getset":
                    # A getset always writes — even on a missing
                    # key, which it creates — so it always fires
                    # like a set, with the new value (not the old
                    # one the reply carries).
                    self.watch.notify(entry["command"]["key"],
                                      entry["command"]["value"], "set",
                                      index=self.last_applied)
                elif (op == "append" and result is not None
                        and result.get("status") == "ok"):
                    # A successful append fires like a set, with
                    # the new (appended) value: a failed append
                    # wrote nothing, so it fires nothing, like a
                    # failed incr.
                    self.watch.notify(entry["command"]["key"],
                                      result["value"], "set",
                                      index=self.last_applied)
                elif (op == "getdel" and result is not None
                        and result.get("getdel") == 1):
                    # A getdel that found its key fires like a
                    # del: a getdel on a missing key deleted
                    # nothing, so it fires nothing.
                    self.watch.notify(entry["command"]["key"], None, "del",
                                      index=self.last_applied)
                elif (op in ("rename", "renamenx")
                        and result is not None
                        and result.get("status") == "ok"
                        and result.get(op) == 1):
                    # A rename that moved the key fires both
                    # halves at this entry's index: a ``set`` on
                    # the destination with the moved value, then
                    # a ``del`` on the source — in that order, so
                    # a prefix watcher never sees the value
                    # nowhere. A renamenx that lost to an
                    # existing destination, and a rename of a
                    # missing source, changed nothing and fire
                    # nothing, like a failed setnx.
                    self.watch.notify(
                        entry["command"]["newkey"],
                        self.sm.get(entry["command"]["newkey"]),
                        "set", index=self.last_applied)
                    self.watch.notify(entry["command"]["key"], None,
                                      "del",
                                      index=self.last_applied)
                elif (op == "copy"
                        and result is not None
                        and result.get("status") == "ok"
                        and result.get("copy") == 1):
                    # A copy that landed fires a ``set`` on the
                    # destination with the copied value at this
                    # entry's index; the source is untouched, so
                    # no second event. A copy that answered 0 —
                    # missing source, or an existing destination
                    # without REPLACE — changed nothing and fires
                    # nothing, like a losing renamenx.
                    self.watch.notify(
                        entry["command"]["newkey"],
                        self.sm.get(entry["command"]["newkey"]),
                        "set", index=self.last_applied)
                elif (op == "sort"
                        and result is not None
                        and result.get("status") == "ok"
                        and (result.get("deleted")
                             or result.get("sort", 0) > 0)):
                    # A sort ... store that stored elements
                    # fires like the change it made, on the
                    # destination: a ``del`` when an empty
                    # result took the destination with it, a
                    # ``set`` with the new (list blob) value
                    # while elements remain. An empty result
                    # with no destination key to delete changed
                    # nothing, so it fires nothing, like a
                    # zrangestore — and a failed one (wrongtype,
                    # a non-numeric member) wrote nothing
                    # either. The source is untouched unless it
                    # is the destination, in which case this one
                    # event is the whole change.
                    if result.get("deleted"):
                        self.watch.notify(
                            entry["command"]["store"], None,
                            "del", index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["store"],
                            self.sm.get(
                                entry["command"]["store"]),
                            "set", index=self.last_applied)
                elif (op == "restore"
                        and result is not None
                        and result.get("status") == "ok"
                        and result.get("restore") == 1):
                    # A restore that landed fires a ``set`` on
                    # the key with the restored value at this
                    # entry's index; a busykey or bad-payload
                    # failure changed nothing and fires nothing,
                    # like a failed setnx.
                    self.watch.notify(
                        entry["command"]["key"],
                        self.sm.get(entry["command"]["key"]),
                        "set", index=self.last_applied)
                elif (op == "setrange" and result is not None
                        and result.get("status") == "ok"):
                    # A successful setrange fires like a set, with
                    # the new (overwritten) value: a failed
                    # setrange wrote nothing, so it fires nothing,
                    # like a failed append.
                    self.watch.notify(entry["command"]["key"],
                                      result["value"], "set",
                                      index=self.last_applied)
                elif (op == "getex" and result is not None
                        and result.get("deleted")):
                    # A getex whose absolute deadline was already
                    # past deleted the key outright: it fires like
                    # a del. Any other getex changed only the
                    # deadline, not the value, so it fires
                    # nothing — a pure expiry change is a
                    # read-with-side-effect, not a set.
                    self.watch.notify(entry["command"]["key"], None, "del",
                                      index=self.last_applied)
                elif (op in ("expireat", "pexpireat", "pexpire")
                        and result is not None
                        and result.get("deleted")):
                    # An expireat / pexpireat whose deadline was
                    # already past deleted the key outright: it
                    # fires like a del. Any other expireat
                    # changed only the deadline, not the value,
                    # so it fires nothing — a pure expiry change
                    # is not a set, like a getex, an expire, or
                    # a persist (which likewise only clears a
                    # deadline and so has no branch here).
                    self.watch.notify(entry["command"]["key"], None, "del",
                                      index=self.last_applied)
                elif (op == "setbit" and result is not None
                        and result.get("status") == "ok"):
                    # A successful setbit fires like a set, with
                    # the new value: a failed setbit wrote nothing,
                    # so it fires nothing, like a failed append.
                    self.watch.notify(entry["command"]["key"],
                                      result["value"], "set",
                                      index=self.last_applied)
                elif (op == "bitop" and result is not None
                        and result.get("status") == "ok"):
                    # A successful bitop fires like a set, with the
                    # new (combined) value — or like a del when
                    # every input was empty and the destination
                    # went; a failed bitop wrote nothing, so it
                    # fires nothing, like a failed setbit — and an
                    # empty result on a missing destination changed
                    # nothing either, so it fires nothing at all.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    elif result.get("bitop", 0) > 0:
                        self.watch.notify(entry["command"]["key"],
                                          result["value"], "set",
                                          index=self.last_applied)
                elif (op == "pfadd" and result is not None
                        and result.get("status") == "ok"
                        and result.get("pfadd") == 1):
                    # A pfadd that rose a register fires like a
                    # set, with the new (HLL blob) value: a pfadd
                    # that changed nothing wrote nothing new, so
                    # it fires nothing, like a failed setnx — and
                    # a failed pfadd wrote nothing either.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "hset" and result is not None
                        and result.get("status") == "ok"):
                    # A successful hset fires like a set, with the
                    # new (hash blob) value: a failed hset wrote
                    # nothing, so it fires nothing, like a failed
                    # pfadd.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "sadd" and result is not None
                        and result.get("status") == "ok"
                        and result.get("sadd", 0) > 0):
                    # A sadd that added a member fires like a
                    # set, with the new (set blob) value: one
                    # that added nothing changed nothing, so it
                    # fires nothing, like a pfadd that rose no
                    # register; a failed sadd wrote nothing.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "srem" and result is not None
                        and result.get("status") == "ok"
                        and result.get("srem", 0) > 0):
                    # An srem that removed members fires like
                    # the change it made: a ``del`` when the
                    # last member took the key with it, a
                    # ``set`` with the new blob while members
                    # remain. Removing nothing fires nothing,
                    # like an hdel that removed nothing; a
                    # failed srem wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "spop" and result is not None
                        and result.get("status") == "ok"
                        and result.get("spop") not in (None, [])):
                    # A spop that popped members fires like the
                    # change it made: a ``del`` when the last
                    # member took the key with it, a ``set``
                    # with the new blob while members remain.
                    # Popping nothing — a missing key or a count
                    # of 0, whose reply field is None or [] —
                    # changed nothing, so it fires nothing, like
                    # an srem that removed nothing; an empty
                    # string member is a real pop and fires,
                    # since "" is neither None nor []. A failed
                    # spop wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "smove" and result is not None
                        and result.get("status") == "ok"
                        and result.get("smove") == 1
                        and entry["command"]["destination"]
                        != entry["command"]["key"]):
                    # A smove that moved a member fires both
                    # halves at this entry's index, destination
                    # first — a ``set`` with the new blob, but
                    # only when the destination actually gained
                    # the member (``added``; already holding it
                    # changed nothing there, like a sadd that
                    # added nothing) — then the source: a
                    # ``del`` when its last member went, a
                    # ``set`` with the new blob while members
                    # remain. Destination first, like a rename,
                    # so a prefix watcher never sees the member
                    # nowhere. A move within one key, an absent
                    # member, and a failed smove changed nothing
                    # and fire nothing.
                    if result.get("added"):
                        self.watch.notify(
                            entry["command"]["destination"],
                            self.sm.get(
                                entry["command"]["destination"]),
                            "set", index=self.last_applied)
                    if result.get("deleted"):
                        self.watch.notify(
                            entry["command"]["key"], None, "del",
                            index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set", index=self.last_applied)
                elif (op in ("lpush", "rpush")
                        and result is not None
                        and result.get("status") == "ok"):
                    # A successful push fires like a set, with
                    # the new (list blob) value: a failed push
                    # wrote nothing, so it fires nothing, like
                    # a failed hset.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op in ("lpop", "rpop") and result is not None
                        and result.get("status") == "ok"
                        and result.get(op) not in (None, [])):
                    # A pop that popped something fires like
                    # the change it made: a ``del`` when the last
                    # element took the key with it, a ``set``
                    # with the new (list blob) value while
                    # elements remain. A pop of a missing key (or
                    # a count of 0) changed nothing — its reply
                    # field is None or [] — so it fires nothing,
                    # like an hdel that removed nothing; an empty
                    # string element is a real pop and fires,
                    # since "" is neither None nor []. A failed
                    # pop wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)

                elif (op == "lrem" and result is not None
                        and result.get("status") == "ok"
                        and result.get("lrem", 0) > 0):
                    # An lrem that removed something fires like
                    # the change it made: ``del`` when the last
                    # element took the key, ``set`` with the
                    # new blob while elements remain. Removing
                    # nothing (missing key, no match) fires
                    # nothing, like an hdel that removed
                    # nothing; a failed lrem wrote nothing.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "lset" and result is not None
                        and result.get("status") == "ok"):
                    # A successful lset fires like a set, with
                    # the new (list blob) value; a failed one
                    # wrote nothing, so it fires nothing.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "ltrim" and result is not None
                        and result.get("status") == "ok"
                        and result.get("removed", 0) > 0):
                    # An ltrim that removed something fires like
                    # the change it made: ``del`` when trimming
                    # everything took the key, ``set`` with the
                    # new blob while elements remain. Keeping
                    # the whole list (or trimming a missing
                    # key) removed nothing and fires nothing,
                    # like an lrem that matched nothing; a
                    # failed ltrim wrote nothing.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "linsert" and result is not None
                        and result.get("status") == "ok"
                        and result.get("linsert", 0) > 0):
                    # An linsert that inserted fires like a set,
                    # with the new blob. A missing key (0) or a
                    # pivot not found (-1) changed nothing and
                    # fires nothing, like an lrem that matched
                    # nothing; a failed linsert wrote nothing.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "zadd" and result is not None
                        and result.get("status") == "ok"):
                    # A successful zadd fires like a set, with the
                    # new (sorted-set blob) value: a failed zadd
                    # wrote nothing, so it fires nothing, like a
                    # failed hset.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "zrem" and result is not None
                        and result.get("status") == "ok"
                        and result.get("zrem", 0) > 0):
                    # A zrem that removed members fires like the
                    # change it made: a ``del`` when the last
                    # member took the key with it, a ``set`` with
                    # the new (sorted-set blob) value while
                    # members remain. A zrem that removed nothing
                    # — a missing key or missing members — changed
                    # nothing, so it fires nothing, like a failed
                    # hset — and a failed zrem wrote nothing
                    # either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "zremrangebyscore" and result is not None
                        and result.get("status") == "ok"
                        and result.get("zremrangebyscore", 0) > 0):
                    # A zremrangebyscore that removed members
                    # fires like the change it made: a ``del``
                    # when the last member took the key with it,
                    # a ``set`` with the new (sorted-set blob)
                    # value while members remain. One that
                    # removed nothing — a missing key or a range
                    # matching nothing — changed nothing, so it
                    # fires nothing, like a zrem — and a failed
                    # one wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "zremrangebyrank" and result is not None
                        and result.get("status") == "ok"
                        and result.get("zremrangebyrank", 0) > 0):
                    # A zremrangebyrank that removed members
                    # fires like the change it made: a ``del``
                    # when the last member took the key with it,
                    # a ``set`` with the new (sorted-set blob)
                    # value while members remain. One that
                    # removed nothing — a missing key or a range
                    # past the end — changed nothing, so it fires
                    # nothing, like a zrem — and a failed one
                    # wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "zremrangebylex" and result is not None
                        and result.get("status") == "ok"
                        and result.get("zremrangebylex", 0) > 0):
                    # A zremrangebylex that removed members
                    # fires like the change it made: a ``del``
                    # when the last member took the key with it,
                    # a ``set`` with the new (sorted-set blob)
                    # value while members remain. One that
                    # removed nothing — a missing key or a range
                    # matching nothing — changed nothing, so it
                    # fires nothing, like a zrem — and a failed
                    # one wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "zincrby" and result is not None
                        and result.get("status") == "ok"):
                    # A successful zincrby fires like a set, with
                    # the new (sorted-set blob) value: a failed
                    # zincrby wrote nothing, so it fires nothing,
                    # like a failed zadd — and an overflow failure
                    # is a failed zincrby too.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op in ("zpopmin", "zpopmax") and result is not None
                        and result.get("status") == "ok"
                        and len(result.get(op, [])) > 0):
                    # A zpopmin / zpopmax that popped members
                    # fires like the change it made: a ``del``
                    # when the last member took the key with it,
                    # a ``set`` with the new (sorted-set blob)
                    # value while members remain. One that popped
                    # nothing — a missing key — changed nothing,
                    # so it fires nothing, like a zrem — and a
                    # failed one wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op in ("lmove", "blmove")
                        and result is not None
                        and result.get("status") == "ok"
                        and result.get(op) is not None):
                    # An lmove / blmove that moved an element
                    # fires both
                    # halves at this entry's index, destination
                    # first — a ``set`` with the new blob — then
                    # the source: a ``del`` when its last
                    # element went, a ``set`` with the new blob
                    # while elements remain. Destination first,
                    # like a smove, so a prefix watcher never
                    # sees the element nowhere. A move within
                    # one key fires a single ``set`` on that key,
                    # and only when the rotation actually
                    # changed the list (``changed``); a
                    # LEFT-to-LEFT rotation, a missing source
                    # (its reply field is None — an empty-string
                    # element is a real move and fires, since
                    # "" is not None), and a failed lmove /
                    # blmove changed nothing and fire nothing.
                    if (entry["command"]["destination"]
                            == entry["command"]["key"]):
                        if result.get("changed"):
                            self.watch.notify(
                                entry["command"]["key"],
                                self.sm.get(
                                    entry["command"]["key"]),
                                "set", index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["destination"],
                            self.sm.get(
                                entry["command"]["destination"]),
                            "set", index=self.last_applied)
                        if result.get("deleted"):
                            self.watch.notify(
                                entry["command"]["key"], None,
                                "del", index=self.last_applied)
                        else:
                            self.watch.notify(
                                entry["command"]["key"],
                                self.sm.get(
                                    entry["command"]["key"]),
                                "set", index=self.last_applied)
                elif (op in ("lmpop", "blmpop", "blpop", "brpop", "zmpop", "bzmpop", "bzpopmin", "bzpopmax")
                        and result is not None
                        and result.get("status") == "ok"
                        and result.get(op) is not None):
                    # An lmpop / zmpop that popped fires on the
                    # key it popped from — named in the reply,
                    # since the command offered several — like
                    # the change it made: a ``del`` when the
                    # last member took that key with it, a
                    # ``set`` with the new (sorted-set blob)
                    # value while members remain. One that
                    # popped nothing — every key missing —
                    # changed nothing, so it fires nothing, like
                    # a zpopmin — and a failed one wrote nothing
                    # either.
                    popped_key = result[op][0]
                    if result.get("deleted"):
                        self.watch.notify(popped_key, None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            popped_key,
                            self.sm.get(popped_key),
                            "set",
                            index=self.last_applied)
                elif (op in ("zunionstore", "zinterstore",
                             "zrangestore", "zdiffstore",
                             "sinterstore", "sunionstore",
                             "sdiffstore")
                        and result is not None
                        and result.get("status") == "ok"
                        and (result.get("deleted")
                             or result.get(op, 0) > 0)):
                    # A zunionstore / zinterstore / zrangestore /
                    # zdiffstore / sinterstore / sunionstore /
                    # sdiffstore that stored
                    # members fires like the change it made: a
                    # ``del`` when an empty result took the
                    # destination with it, a ``set`` with the new
                    # blob value while members
                    # remain. An empty result with no destination
                    # key to delete changed nothing, so it fires
                    # nothing, like a zrem — and a failed one
                    # wrote nothing either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "hdel" and result is not None
                        and result.get("status") == "ok"
                        and result.get("hdel", 0) > 0):
                    # An hdel that removed fields fires like the
                    # change it made: a ``del`` when the last
                    # field took the key with it, a ``set`` with
                    # the new (hash blob) value while fields
                    # remain. An hdel that removed nothing — a
                    # missing key or missing fields — changed
                    # nothing, so it fires nothing, like a failed
                    # hset — and a failed hdel wrote nothing
                    # either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "geoadd" and result is not None
                        and result.get("status") == "ok"):
                    # A successful geoadd fires like a set, with
                    # the new (geo blob) value: a failed geoadd
                    # wrote nothing, so it fires nothing, like a
                    # failed hset — and a geoadd that added no new
                    # member fires too, like an hset that only
                    # overwrote a field: the entry still committed
                    # a (possibly identical) value.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xadd" and result is not None
                        and result.get("status") == "ok"
                        and result.get("xadd") is not None):
                    # A successful xadd fires like a set, with the
                    # new (stream blob) value: a failed xadd wrote
                    # nothing, so it fires nothing, like a failed
                    # geoadd — and a NOMKSTREAM xadd on a missing
                    # key wrote nothing either, answering ok with
                    # no ID, so it fires nothing too — while an
                    # inline trim that emptied the stream fires a
                    # ``del``, like an xtrim that took the key.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "xtrim" and result is not None
                        and result.get("status") == "ok"
                        and result.get("xtrim", 0) > 0):
                    # A successful xtrim that removed entries fires
                    # like the change it made: a ``del`` when the
                    # trim took the key with it, a ``set`` with the
                    # new (stream blob) value while entries remain.
                    # An xtrim that removed nothing — a missing key
                    # or a threshold past every entry — changed
                    # nothing, so it fires nothing, like a failed
                    # hset — and a failed xtrim wrote nothing
                    # either.
                    if result.get("deleted"):
                        self.watch.notify(entry["command"]["key"],
                                          None, "del",
                                          index=self.last_applied)
                    else:
                        self.watch.notify(
                            entry["command"]["key"],
                            self.sm.get(entry["command"]["key"]),
                            "set",
                            index=self.last_applied)
                elif (op == "xdel" and result is not None
                        and result.get("status") == "ok"
                        and result.get("xdel", 0) > 0):
                    # An xdel that removed entries fires like a set,
                    # with the new (stream blob) value: it changed
                    # the entries and the pending lists, so a watcher
                    # sees the change — and an xdel that removed
                    # nothing changed nothing, so it fires nothing,
                    # like a failed xadd — and a failed xdel wrote
                    # nothing either. The key stays even when the
                    # stream is empty, so there is no ``del`` case
                    # here, unlike an xtrim that took the key with
                    # it.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xgroup_create" and result is not None
                        and result.get("status") == "ok"):
                    # A successful group create fires like a set,
                    # with the new (stream blob) value: a failed
                    # create wrote nothing, so it fires nothing,
                    # like a failed xadd.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xreadgroup" and result is not None
                        and result.get("status") == "ok"
                        and result.get("entries")):
                    # A readgroup that handed entries out fires
                    # like a set, with the new (stream blob) value:
                    # it changed the pending list and the last
                    # delivery, so a watcher sees the change — and
                    # a blocked XREAD waiting on this key wakes
                    # and re-reads, finding nothing new, since no
                    # entry was appended. A readgroup that handed
                    # out nothing changed nothing, so it fires
                    # nothing, like a failed xadd — and a failed
                    # readgroup wrote nothing either.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xreadgroup_multi" and result is not None
                        and result.get("status") == "ok"
                        and result.get("streams")):
                    # A multi-stream readgroup that handed entries
                    # out fires once per stream that handed any
                    # out, like a set, with that stream's new
                    # (blob) value: it changed that stream's
                    # pending list and last delivery, so a watcher
                    # sees the change — and a stream that handed
                    # out nothing changed nothing, so it fires
                    # nothing for it, like a failed xadd — and a
                    # readgroup that handed out nothing anywhere
                    # fires nothing at all.
                    for skey, _entries in result["streams"]:
                        self.watch.notify(
                            skey, self.sm.get(skey), "set",
                            index=self.last_applied)
                elif (op == "xack" and result is not None
                        and result.get("status") == "ok"
                        and result.get("xack", 0) > 0):
                    # An ack that removed pending entries fires
                    # like a set, with the new (stream blob) value:
                    # an ack that removed nothing changed nothing,
                    # so it fires nothing, like a failed xadd —
                    # and a failed ack wrote nothing either.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xclaim" and result is not None
                        and result.get("status") == "ok"
                        and (result.get("entries")
                             or result.get("ids"))):
                    # A claim that took entries over fires like a
                    # set, with the new (stream blob) value: it
                    # changed who holds the entries, so a watcher
                    # sees the change — and a claim that took
                    # nothing changed nothing, so it fires nothing,
                    # like a failed xadd — and a failed claim wrote
                    # nothing either. A JUSTID claim carries its
                    # IDs under "ids", not "entries", so it fires
                    # on those instead.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xautoclaim" and result is not None
                        and result.get("status") == "ok"
                        and (result.get("entries")
                             or result.get("ids")
                             or result.get("deleted"))):
                    # An autoclaim that took entries over — or
                    # dropped trimmed ones from the pending list —
                    # fires like a set, with the new (stream blob)
                    # value: it changed who holds the entries, so
                    # a watcher sees the change — and a call that
                    # took nothing and dropped nothing changed
                    # nothing, so it fires nothing, like a failed
                    # xadd — and a failed autoclaim wrote nothing
                    # either. A JUSTID call carries its IDs under
                    # "ids", not "entries", so it fires on those
                    # instead.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xgroup_setid" and result is not None
                        and result.get("status") == "ok"
                        and result.get("changed")):
                    # A setid that moved the group's read position
                    # (or its entries-read count) fires like a set,
                    # with the new (stream blob) value: a setid to
                    # the ID the group already held changed
                    # nothing, so it fires nothing, like an xtrim
                    # that removed nothing — and a failed setid
                    # wrote nothing either.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xgroup_destroy" and result is not None
                        and result.get("status") == "ok"
                        and result.get("xgroup_destroy", 0) > 0):
                    # A destroy that removed the group fires like
                    # a set, with the new (stream blob) value: a
                    # destroy of a group that was not there
                    # changed nothing, so it fires nothing, like
                    # a failed xadd — and a failed destroy wrote
                    # nothing either.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xgroup_delconsumer" and result is not None
                        and result.get("status") == "ok"
                        and (result.get("xgroup_delconsumer", 0) > 0
                             or result.get("consumer_dropped"))):
                    # A delete that dropped a consumer's pending
                    # entries — or its last-seen record, even when
                    # it held nothing pending — fires like a set,
                    # with the new (stream blob) value: a delete of
                    # a consumer that held nothing and was never
                    # seen changed nothing, so it fires nothing,
                    # like a failed xadd — and a failed delete
                    # wrote nothing either.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                elif (op == "xgroup_createconsumer"
                        and result is not None
                        and result.get("status") == "ok"
                        and result.get("xgroup_createconsumer", 0) > 0):
                    # A create that added the consumer fires like
                    # a set, with the new (stream blob) value: a
                    # create of a consumer that was already there
                    # changed nothing, so it fires nothing, like
                    # a failed xadd — and a failed create wrote
                    # nothing either.
                    self.watch.notify(entry["command"]["key"],
                                      self.sm.get(entry["command"]["key"]),
                                      "set",
                                      index=self.last_applied)
                if (op in ("set", "cas", "expire", "expireat",
                           "pexpireat", "pexpire", "persist",
                           "incr", "incrbyfloat", "setnx", "msetnx",
                           "getset",
                           "append", "getdel", "rename", "renamenx",
                           "copy", "sort", "restore", "setrange", "getex",
                           "setbit", "bitop", "pfadd", "hset", "hdel",
                           "sadd", "srem", "spop", "smove",
                           "sinterstore",
                           "sunionstore", "sdiffstore",
                           "lpush", "rpush", "lpop", "rpop", "lmpop", "blmpop", "blpop", "brpop", "lmove", "blmove", "lrem",
                           "lset", "ltrim", "linsert", "geoadd", "zadd", "zrem",
                           "zremrangebyscore", "zremrangebyrank",
                           "zremrangebylex",
                           "zincrby", "zpopmin", "zpopmax", "zmpop", "bzmpop",
                           "bzpopmin", "bzpopmax",
                           "zunionstore", "zinterstore",
                           "zrangestore", "zdiffstore",
                           "xadd", "xtrim", "xdel",
                           "xgroup_create",
                           "xreadgroup", "xreadgroup_multi", "xack",
                           "xgroup_setid",
                           "xgroup_destroy", "xgroup_delconsumer",
                           "xgroup_createconsumer",
                           "xclaim", "xautoclaim", "flushdb", "unlink",
                           "del")
                        and result is not None
                        and self.role == "leader"):
                    # Record the outcome only when a local waiter is
                    # waiting on it: the waiter is the only consumer,
                    # and a result recorded for an entry this node did
                    # not submit — a new leader applying the old
                    # leader's batch — would never be claimed, so it
                    # would sit in _apply_results forever. A write
                    # without a session id has no dedup key, so it
                    # always records: its waiter is identified by
                    # index alone. Set, CAS, expire, expireat, pexpireat, pexpire, persist,
                    # incr, incrbyfloat, setnx, msetnx, getset,
                    # append,
                    # getdel, rename, renamenx, copy, sort, setrange, getex,
                    # setbit, bitop, pfadd, hset, and
                    # geoadd, xadd, xtrim, xdel, xgroup_create,
                    # xreadgroup,
                    # xreadgroup_multi, xack,
                    # xgroup_setid, xgroup_destroy, xgroup_delconsumer,
                    # xgroup_createconsumer, flushdb, unlink, and
                    # del are the ops whose apply returns a result.
                    key = _dedup_key(entry["command"])
                    if key is None or key in self._dedup_inflight:
                        self._apply_results[self.last_applied] = result
        # Applying entries while in the voting config is membership
        # too: the initial members never apply a config entry that
        # names them, so without this they would never count as
        # members — and a snapshot that later left one out would not
        # register as its removal. Only a call that actually applied
        # something counts: the replay on load runs this check too,
        # and a fresh server's constructor config still names itself,
        # so an empty apply must not mark a joiner a member before
        # it ever held a membership. A joining server applies its
        # catch-up entries while the config still leaves it out, so
        # this never marks one a member early either.
        if (self.last_applied > applied_from
                and (self.id in self.config
                     or (self._joint_new is not None
                         and self.id in self._joint_new))):
            self._was_member = True
        self._save_meta()
        if (self.last_applied > self.snapshot_index
                and len(self.log) > self.snapshot_threshold):
            self._take_snapshot(self.last_applied)
        # Applying advanced: any ReadIndex read waiting on an index now
        # covered by the state machine can be served.
        self._resolve_pending_reads()

    def _record_dedup(self, command: dict, result: dict | None = None,
                      index: int | None = None,
                      term: int | None = None) -> None:
        """Record an applied client write in the dedup table. Lock held.
        The cached result is what a retry with the same session id gets
        back instead of a second log entry. For del the result is
        how many of the named keys went; for a set it is 1 or 0 — whether
        the write happened (a set that lost on NX / XX answers 0);
        for CAS, expire, expireat,
        pexpireat, pexpire, persist, incr, incrbyfloat, setnx,
        msetnx,
        getset, append, getdel, rename, renamenx, copy, sort, setrange,
        getex,
        setbit, bitop,
        pfadd, hset, hdel, geoadd, xadd, xtrim, and xdel
        it is the
        apply-time outcome (success, mismatch, or missing key for a
        CAS; 1 or 0 for an expire; 1 or 0 for an expireat /
        pexpireat / pexpire; 1 or 0 for a persist; the new value, or
        not_an_integer
        / overflow for an incr; the new value, or not_a_float
        / overflow for an incrbyfloat; 1 or 0 for a setnx or
        an msetnx; the old value
        for a getset; the new value and length, or wrongtype for
        an append; the old value and 1 or 0 for a getdel; 1, or
        no_such_key / same_key, for a rename; 1 or 0, or
        no_such_key / same_key, for a renamenx; 1 or 0, or
        same_key, for a copy; the count of elements stored, or
        wrongtype / not_a_number, for a sort ... store; the new
        value and length, or wrongtype for a setrange; the value
        and 1 or 0, plus the deadline, for a getex; the old bit
        and the new value, or wrongtype for a setbit; the result
        length and value, or wrongtype for a bitop; 1 or 0 plus
        the estimate, or wrongtype for a pfadd; the count of
        newly added fields, or wrongtype for an hset; the count
        of removed fields, or wrongtype for an hdel; the count of
        newly added members, or wrongtype for a geoadd; the count of
        newly added members, or wrongtype for a zadd; the count of
        removed members, or wrongtype for a zrem; the count of
        removed members in a score range, or wrongtype for a
        zremrangebyscore; the count of removed members in a rank
        range, or wrongtype for a zremrangebyrank; the count of
        removed members in a lex range, or wrongtype for a
        zremrangebylex; the member's new
        score, or wrongtype / overflow for a zincrby; the popped
        [member, score] pairs, or wrongtype for a zpopmin /
        zpopmax; the [key, pairs] popped, None when every key
        was missing, or wrongtype for a zmpop / bzmpop; the
        [key, elements] popped, None when every key was
        missing, or wrongtype for an lmpop / blmpop; the
        [key, element] popped, None when every key was
        missing, or wrongtype for a blpop / brpop; the
        element moved, None for a missing source, or
        wrongtype for an lmove / blmove; the
        [key, member, score] popped, None on expiry, or
        wrongtype for a bzpopmin / bzpopmax; the count of
        members in the stored set, or
        wrongtype / overflow for a zunionstore / zinterstore; the
        count of members in the stored set, or wrongtype for a
        zrangestore / zdiffstore / sinterstore / sunionstore /
        sdiffstore; the member(s) popped, or wrongtype for a
        spop; 1 or 0, or wrongtype, for a smove; the entry
        ID, or wrongtype / id_not_greater for an xadd; the count
        of removed entries, or wrongtype for an xtrim; the count
        of removed entries, or wrongtype for an xdel; 1, or
        group_exists / no_group / wrongtype for an xgroup_create;
        the entries, or no_group / wrongtype for an xreadgroup;
        the count of acked entries, or no_group / wrongtype for
        an xack; the claimed entries (or just their IDs with
        JUSTID), or no_group / wrongtype for an xclaim; the next
        cursor, the claimed entries (or just their IDs with
        JUSTID), and the deleted IDs, or no_group / wrongtype for
        an xautoclaim; 1, or
        no_group / wrongtype for an xgroup_setid;
        1 or 0, or no_group / wrongtype for an xgroup_destroy;
        the count of dropped pending entries, or no_group /
        wrongtype for an xgroup_delconsumer; 1 or 0, or no_group /
        wrongtype for an xgroup_createconsumer), so a
        retry returns the first
        attempt's exact result. The result also carries the log
        index and term of the entry that produced it: a retried write
        reports the same index as the first attempt, and a client
        session uses that index as its read-your-writes watermark —
        the index of its last acknowledged write. Evicting the oldest
        entry when the table is full is deterministic — every node
        applies the same log in the same order, so every node's table
        stays identical."""
        key = _dedup_key(command)
        if key is None:
            return
        recorded = (dict(result) if result is not None
                    else {"type": "client_response", "status": "ok"})
        if index is not None:
            recorded["index"] = index
        if term is not None:
            recorded["term"] = term
        self._dedup[key] = recorded
        while len(self._dedup) > DEDUP_MAX_ENTRIES:
            self._dedup.pop(next(iter(self._dedup)))

    def _clear_inflight(self, waiter: dict) -> None:
        """Drop a waiter's dedup-inflight claim. Lock held. Only clears
        it when it still points at this waiter — a retry that arrived
        after a timeout may have replaced it with a fresh waiter."""
        key = _dedup_key(waiter["command"])
        if key is not None and self._dedup_inflight.get(key) is waiter:
            del self._dedup_inflight[key]

    def _advance_commit(self) -> None:
        """Leader only: advance commit_index when a majority has an entry
        from the *current* term, then apply it. Lock held.

        The current-term restriction matters: a leader must never conclude
        an old-term entry is committed just by counting replicas (Raft
        section 5.4.2). Committing a current-term entry transitively
        commits everything before it.
        """
        if self.role != "leader":
            return
        for n in range(self._last_log_index(), self.commit_index, -1):
            if self._term_at(n) != self.current_term:
                continue
            # Who holds entry n: the leader itself, plus every peer
            # whose match_index reaches it. A server being added may
            # hold it too, but it is not a voter until its config
            # entry commits — _has_quorum intersects with the voting
            # config(s), so its match_index must not advance the
            # commit index on its own. During a joint transition the
            # same holders must form a majority of BOTH configs.
            holders = {self.id}
            holders.update(pid for pid, m in self.match_index.items()
                           if m >= n)
            if self._has_quorum(holders):
                self.commit_index = n
                self._apply_committed()
                self.commit_cond.notify_all()
                break

    # ------------------------------------------------------------------
    # RPC dispatch
    # ------------------------------------------------------------------
    def handle_rpc(self, msg: dict) -> dict:
        msg_type = msg.get("type")
        if msg_type in ("request_vote", "request_pre_vote"):
            # Peer RPCs from a partitioned sender are dropped on
            # arrival, so a one-sided partition isolates the peer
            # even though its sends to us still land on the socket.
            if self._is_partitioned(msg.get("candidate_id")):
                return {"type": "error", "error": "partitioned"}
        if msg_type in ("append_entries", "install_snapshot"):
            if self._is_partitioned(msg.get("leader_id")):
                return {"type": "error", "error": "partitioned"}
        if msg_type == "partition":
            # Control message for the chaos harness (subprocess
            # clusters have no in-process handle on the node):
            # {"type": "partition", "peer": "node2",
            #  "action": "drop" | "heal"}. Replies ok, or an error
            # for an unknown peer/action. Never persisted.
            peer = msg.get("peer")
            action = msg.get("action")
            if peer not in self.peers and peer != self.id:
                return {"type": "error",
                        "error": f"unknown peer: {peer!r}"}
            if action == "drop":
                self.partition(peer)
            elif action == "heal":
                self.heal(peer)
            else:
                return {"type": "error",
                        "error": f"unknown action: {action!r}"}
            return {"type": "partition_response", "status": "ok",
                    "peer": peer, "action": action,
                    "partitioned": sorted(self.partitioned_peers())}
        if msg_type == "request_vote":
            return self._on_request_vote(msg)
        if msg_type == "request_pre_vote":
            return self._on_request_pre_vote(msg)
        if msg_type == "append_entries":
            return self._on_append_entries(msg)
        if msg_type == "install_snapshot":
            return self._on_install_snapshot(msg)
        if msg_type == "client":
            return self._on_client(msg)
        if msg_type == "watch":
            return self._on_watch(msg)
        if msg_type == "status":
            with self.lock:
                return {
                    "type": "status_response",
                    "node_id": self.id,
                    "role": self.role,
                    "term": self.current_term,
                    "leader_id": self.leader_id,
                    "commit_index": self.commit_index,
                    "durable_index": self._durable_index,
                    "last_applied": self.last_applied,
                    "log_length": len(self.log),
                    "snapshot_index": self.snapshot_index,
                    "snapshot_term": self.snapshot_term,
                    "pending_reads": len(self._pending_reads),
                    "dedup_entries": len(self._dedup),
                    "lease_valid": self._lease_valid(),
                    "follower_lease_valid": self._follower_lease_valid(),
                    "confirm_rounds": self._confirm_rounds,
                    "group_commit": self._group_commit_status(),
                    "op_latency": self._op_latency_status(),
                    "config": sorted(self.config),
                    "joint_new": (sorted(self._joint_new)
                                  if self._joint_new is not None else None),
                    "learners": sorted(self.learners),
                    "membership": self._membership_status(),
                    "peers": sorted(self.peers),
                    "removed": self._is_removed(),
                }
        return {"type": "error", "error": f"unknown message type: {msg_type!r}"}

    # ------------------------------------------------------------------
    # RequestVote
    # ------------------------------------------------------------------
    def _on_request_vote(self, msg: dict) -> dict:
        term = int(msg["term"])
        candidate = msg["candidate_id"]
        with self.lock:
            if self._is_removed():
                # No longer a member: our vote must not count anywhere.
                return {"type": "request_vote_response",
                        "term": self.current_term, "vote_granted": False}
            if self._is_learner():
                # A learner has no vote to give: it never votes, so no
                # candidate can win on a learner's grant.
                return {"type": "request_vote_response",
                        "term": self.current_term, "vote_granted": False}
            if term < self.current_term:
                return {"type": "request_vote_response",
                        "term": self.current_term, "vote_granted": False}
            if term > self.current_term:
                self._step_down(term)
            # A candidate's log is up to date if its last term is newer,
            # or the terms tie and its log is at least as long.
            cand_term = int(msg["last_log_term"])
            cand_index = int(msg["last_log_index"])
            up_to_date = (cand_term > self._last_log_term()) or (
                cand_term == self._last_log_term()
                and cand_index >= self._last_log_index()
            )
            granted = False
            if (self.voted_for is None or self.voted_for == candidate) and up_to_date:
                self.voted_for = candidate
                self._save_meta()
                self._reset_election_timer()
                granted = True
            return {"type": "request_vote_response",
                    "term": self.current_term, "vote_granted": granted}

    # ------------------------------------------------------------------
    # RequestPreVote
    # ------------------------------------------------------------------
    def _on_request_pre_vote(self, msg: dict) -> dict:
        """Pre-vote round (Raft dissertation §4.2.3): a candidate asks
        whether it *would* win an election, without changing any state.

        A pre-vote is granted only if all of these hold:
        - the proposed term is newer than ours (a stale candidate is
          not even a contender);
        - we are not the leader (a live leader never votes itself out);
        - we have not heard from a leader recently — a follower with a
          live leader must not help start an election that would
          disrupt it;
        - the candidate's log is at least as up to date as ours (same
          check as RequestVote).

        Granting or denying a pre-vote changes nothing: no term bump,
        no voted_for, no timer reset. That is the whole point — a
        partitioned node that cannot reach a majority can never inflate
        its term, so when it rejoins it cannot force the cluster to
        step down or re-elect.
        """
        term = int(msg["term"])
        candidate = msg["candidate_id"]
        with self.lock:
            if self._is_removed():
                return {"type": "request_pre_vote_response",
                        "term": self.current_term, "pre_vote_granted": False}
            if self._is_learner():
                # A learner has no vote to give, in the pre-vote round
                # either: it must never help start an election.
                return {"type": "request_pre_vote_response",
                        "term": self.current_term, "pre_vote_granted": False}
            if term <= self.current_term:
                return {"type": "request_pre_vote_response",
                        "term": self.current_term, "pre_vote_granted": False}
            if self.role == "leader":
                return {"type": "request_pre_vote_response",
                        "term": self.current_term, "pre_vote_granted": False}
            if (self._last_leader_contact is not None
                    and time.monotonic() - self._last_leader_contact
                    < self._election_timeout):
                return {"type": "request_pre_vote_response",
                        "term": self.current_term, "pre_vote_granted": False}
            cand_term = int(msg["last_log_term"])
            cand_index = int(msg["last_log_index"])
            up_to_date = (cand_term > self._last_log_term()) or (
                cand_term == self._last_log_term()
                and cand_index >= self._last_log_index()
            )
            return {"type": "request_pre_vote_response",
                    "term": self.current_term, "pre_vote_granted": up_to_date}

    # ------------------------------------------------------------------
    # AppendEntries
    # ------------------------------------------------------------------
    def _on_append_entries(self, msg: dict) -> dict:
        term = int(msg["term"])
        leader_id = msg["leader_id"]
        prev_index = int(msg["prev_log_index"])
        prev_term = int(msg["prev_log_term"])
        entries = msg.get("entries") or []
        leader_commit = int(msg["leader_commit"])
        with self.lock:
            if self._is_removed():
                # No longer a member: do not accept log entries from a
                # leader that has not learned of our removal yet.
                return {"type": "append_entries_response",
                        "term": self.current_term, "success": False,
                        "match_index": self._last_log_index()}
            if term < self.current_term:
                return {"type": "append_entries_response",
                        "term": self.current_term, "success": False,
                        "match_index": self._last_log_index()}
            if term > self.current_term:
                self._step_down(term)
            # A valid AppendEntries from the current term's leader means
            # this node is not a leader any more, even if it was a
            # candidate in the same term.
            self.role = "follower"
            self.leader_id = leader_id
            self._fail_pending_reads()
            self._reset_election_timer()
            self._last_leader_contact = time.monotonic()
            self._last_leader_contact_term = term

            # Log matching property: the log must contain an entry at
            # prev_log_index with term prev_log_term, or the RPC fails
            # and the leader backs up and retries. Entries at or below
            # our snapshot are already compacted: if the snapshot covers
            # prev_log_index, the prefix matches by construction — a
            # snapshot only ever covers committed entries, and committed
            # entries cannot differ between nodes.
            if prev_index > 0:
                if prev_index > self._last_log_index():
                    return {"type": "append_entries_response",
                            "term": self.current_term, "success": False,
                            "match_index": self._last_log_index()}
                if prev_index > self.snapshot_index:
                    if self.log[prev_index - self.snapshot_index - 1]["term"] != prev_term:
                        return {"type": "append_entries_response",
                                "term": self.current_term, "success": False,
                                "match_index": prev_index - 1}
                elif prev_index == self.snapshot_index:
                    if prev_term != self.snapshot_term:
                        return {"type": "append_entries_response",
                                "term": self.current_term, "success": False,
                                "match_index": prev_index - 1}

            # Append new entries, deleting anything that conflicts.
            # Entries at or below the snapshot are already applied here,
            # so they are skipped, not re-appended. The entries that are
            # actually new go on in one batch with a single fsync
            # (group commit): once the first divergent entry is found,
            # everything from there on is new, so the rest of the batch
            # is appended together.
            new_entries: list = []
            idx = prev_index
            for i, entry in enumerate(entries):
                idx += 1
                if idx <= self.snapshot_index:
                    continue
                pos = idx - self.snapshot_index - 1
                if pos < len(self.log) and self.log[pos]["term"] == entry["term"]:
                    continue
                if pos < len(self.log):
                    del self.log[pos:]
                    self._rewrite_log()
                new_entries = entries[i:]
                break
            if new_entries:
                self._append_entries(new_entries)

            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self._last_log_index())
                self._apply_committed()

            return {"type": "append_entries_response",
                    "term": self.current_term, "success": True,
                    # The follower's commit index, so the leader can
                    # tell when a removed peer has applied its own
                    # removal entry (see _apply_append_reply).
                    "commit_index": self.commit_index,
                    "match_index": self._last_log_index()}

    # ------------------------------------------------------------------
    # InstallSnapshot
    # ------------------------------------------------------------------
    def _on_install_snapshot(self, msg: dict) -> dict:
        """Install a snapshot from the leader (Raft §7).

        Sent when a follower is so far behind that the leader has
        already compacted away the entries it is missing — AppendEntries
        can no longer bring it up to date. The snapshot arrives
        streamed in chunks (see _send_install_snapshot): each chunk is
        acked, buffered, and installed only once every chunk has
        arrived. A message with no ``chunk_index`` is the old
        whole-snapshot form and installs immediately, so an older
        leader can still catch a follower up.
        """
        term = int(msg["term"])
        leader_id = msg["leader_id"]
        last_included_index = int(msg["last_included_index"])
        last_included_term = int(msg["last_included_term"])
        with self.lock:
            if self._is_removed():
                return {"type": "install_snapshot_response",
                        "term": self.current_term, "success": False,
                        "match_index": self._last_log_index()}
            if term < self.current_term:
                return {"type": "install_snapshot_response",
                        "term": self.current_term, "success": False,
                        "match_index": self._last_log_index()}
            if term > self.current_term:
                self._step_down(term)
            self.role = "follower"
            self.leader_id = leader_id
            self._fail_pending_reads()
            self._reset_election_timer()
            self._last_leader_contact = time.monotonic()
            self._last_leader_contact_term = term

            if "chunk_index" in msg:
                return self._on_snapshot_chunk(msg, last_included_index,
                                               last_included_term)
            return self._install_snapshot_payload(
                last_included_index, last_included_term,
                msg.get("data") or {}, msg.get("config"),
                msg.get("dedup"), msg.get("joint_new"),
                msg.get("expiry"), learners=msg.get("learners"))

    def _on_snapshot_chunk(self, msg: dict, last_included_index: int,
                           last_included_term: int) -> dict:
        """Buffer one chunk of a streamed InstallSnapshot (lock held).

        The transfer is keyed by (term, leader, last included index,
        chunk total): a chunk for a different snapshot — a newer
        snapshot, a new leader, a new term — drops whatever partial
        transfer was buffered and starts a fresh one, so a superseded
        transfer can never complete from mixed pieces. A duplicate
        chunk (the leader re-sending from chunk 0 after a failed
        chunk) is acked again without storing it twice. The snapshot
        installs only once every chunk 0..total-1 is buffered, in
        whatever order they arrived, so a chunk that arrives out of
        order just waits for the missing ones.
        """
        try:
            chunk_index = int(msg["chunk_index"])
            chunk_total = int(msg["chunk_total"])
            chunk = msg["chunk"]
        except (KeyError, TypeError, ValueError):
            return {"type": "install_snapshot_response",
                    "term": self.current_term, "success": False,
                    "match_index": self._last_log_index()}
        if (chunk_total < 1 or chunk_index < 0
                or chunk_index >= chunk_total
                or not isinstance(chunk, str)):
            return {"type": "install_snapshot_response",
                    "term": self.current_term, "success": False,
                    "match_index": self._last_log_index()}
        if last_included_index <= self.snapshot_index:
            # We already have this snapshot (or a newer one): ack so
            # the leader moves on, and buffer nothing.
            return {"type": "install_snapshot_response",
                    "term": self.current_term, "success": True,
                    "match_index": self._last_log_index()}
        key = (self.current_term, msg["leader_id"],
               last_included_index, chunk_total)
        transfer = self._snapshot_transfer
        if transfer is None or transfer["key"] != key:
            transfer = {"key": key, "chunks": {},
                        "last_included_term": last_included_term}
            self._snapshot_transfer = transfer
        transfer["chunks"].setdefault(chunk_index, chunk)
        if len(transfer["chunks"]) != chunk_total:
            # Still waiting on the rest: ack the chunk, install
            # nothing yet.
            return {"type": "install_snapshot_response",
                    "term": self.current_term, "success": True,
                    "match_index": self._last_log_index()}
        try:
            payload = json.loads("".join(
                transfer["chunks"][i] for i in range(chunk_total)))
        except ValueError:
            self._snapshot_transfer = None
            return {"type": "install_snapshot_response",
                    "term": self.current_term, "success": False,
                    "match_index": self._last_log_index()}
        self._snapshot_transfer = None
        return self._install_snapshot_payload(
            last_included_index, last_included_term,
            payload.get("data") or {}, payload.get("config"),
            payload.get("dedup"), payload.get("joint_new"),
            payload.get("expiry"), learners=payload.get("learners"))

    def _install_snapshot_payload(self, last_included_index: int,
                                  last_included_term: int, data: dict,
                                  config, dedup,
                                  joint_new=None,
                                  expiry=None,
                                  learners=None) -> dict:
        """Install a fully received snapshot (lock held).

        The follower replaces its state machine with the snapshot's
        state, discards its log up to the snapshot's last included
        index, and keeps any log entries after that index whose
        prefix still matches.
        """
        with self.lock:
            if last_included_index <= self.snapshot_index:
                # We already have this snapshot (or a newer one).
                return {"type": "install_snapshot_response",
                        "term": self.current_term, "success": True,
                        "match_index": self._last_log_index()}

            # Whether this node had been a member before this
            # install: the snapshot's config decides removal below,
            # and only a server that had been a member can be removed
            # by one (see _is_removed). Captured before the install
            # mutates anything.
            was_member_before = self._was_member

            # Keep log entries after last_included_index only if the
            # entry at that index still matches the snapshot's term;
            # otherwise the whole log is stale and goes.
            if (last_included_index <= self._last_log_index()
                    and self._term_at(last_included_index) == last_included_term):
                self.log = self.log[last_included_index - self.snapshot_index:]
            else:
                self.log = []
            self.snapshot_index = last_included_index
            self.snapshot_term = last_included_term
            self.sm.load(data, expiry or {})
            # The snapshot covers committed entries, so it covers
            # committed config changes too: adopt the config it was
            # written with (snapshots from before membership changes
            # carry no "config" key and leave ours alone).
            if config is not None:
                self.config = {
                    str(mid): (tuple(addr) if addr else None)
                    for mid, addr in config
                }
                self._rebuild_peers_from_config()
            # The learner set as of the snapshot: adopt it the same
            # way. Snapshots from before learners existed carry no
            # "learners" key and leave ours alone. A learner is
            # never a member, so adopting the set cannot remove this
            # node — see the membership block below.
            if learners is not None:
                self.learners = {
                    str(mid): (tuple(addr) if addr else None)
                    for mid, addr in learners
                }
                self._rebuild_peers_from_config()
            # The joint phase as of the snapshot: adopt it when the
            # snapshot carries one. When it carries none, clear ours
            # — but only if our applied frontier is inside the
            # snapshot: the snapshot then covers every entry that
            # could have put us in joint phase, so its silence is
            # authoritative. If we applied past the snapshot (our
            # joint entry sits in the log after it), keep our state:
            # the entry is still in our log and still in effect.
            if joint_new is not None:
                self._joint_new = _config_dict_of(joint_new)
                self._rebuild_peers_from_config()
            elif self.last_applied <= last_included_index:
                self._joint_new = None
            # Membership from the snapshot's config: a config that
            # includes this node makes it a member; one that leaves
            # it out removes it — but only if it had been a member
            # before. A server being added installs exactly this
            # snapshot to catch up, and the old config it adopts is
            # not a membership it ever held, so the same exclusion
            # must not remove it: it just adopts the config and keeps
            # accepting replication until its own add completes.
            if (self.id in self.config
                    or (self._joint_new is not None
                        and self.id in self._joint_new)):
                self._was_member = True
            elif was_member_before:
                self._removed = True
            # The snapshot carries the dedup table for the entries it
            # covers (see _write_snapshot_file): adopt it, merged with
            # any keys this node already holds for entries past the
            # snapshot index, so a retry of a compacted-away write
            # still dedups after installing a snapshot. Snapshots from
            # before CAS carry pairs and load as ok.
            if dedup is not None:
                for item in dedup:
                    if len(item) == 3:
                        c, r, res = item
                        self._dedup[(str(c), str(r))] = dict(res)
                    else:
                        c, r = item
                        self._dedup[(str(c), str(r))] = {
                            "type": "client_response", "status": "ok"}
                while len(self._dedup) > DEDUP_MAX_ENTRIES:
                    self._dedup.pop(next(iter(self._dedup)))
            # A whole-snapshot install supersedes any partial chunked
            # transfer buffered for an older snapshot.
            self._snapshot_transfer = None
            self._write_snapshot_file()
            self._rewrite_log()
            self.commit_index = max(self.commit_index, last_included_index)
            self.last_applied = max(self.last_applied, last_included_index)
            self._save_meta()
            return {"type": "install_snapshot_response",
                    "term": self.current_term, "success": True,
                    "match_index": last_included_index}

    # ------------------------------------------------------------------
    # Client protocol
    # ------------------------------------------------------------------
    @staticmethod
    def _parse_read_params(msg: dict) -> tuple[int, int | None, dict | None]:
        """Parse a read's session watermark (``min_commit_index`` /
        ``session_term``) into ``(min_index, session_term, error)``:
        ``error`` is a client_response to return when the fields are
        not integers or the index is negative, else None. Shared by
        the single-key ``get`` and the multi-key ``mget`` — both ride
        the same ReadIndex path, so both validate the same way."""
        try:
            min_index = int(msg.get("min_commit_index") or 0)
            session_term = msg.get("session_term")
            session_term = (int(session_term)
                            if session_term is not None else None)
        except (TypeError, ValueError):
            return (0, None,
                    {"type": "client_response", "status": "error",
                     "error": "min_commit_index and session_term "
                              "must be integers"})
        if min_index < 0:
            return (0, None,
                    {"type": "client_response", "status": "error",
                     "error": "min_commit_index must be >= 0"})
        return (min_index, session_term, None)

    def _on_wait(self, msg: dict) -> dict:
        """Serve WAIT (v0.154.0): block on the leader until at
        least ``numreplicas`` followers have acknowledged the
        target log index, or ``timeout_ms`` expires (0 waits up
        to the WATCH_MAX_TIMEOUT cap, like the other blocking
        ops) — Redis WAIT, with Raft's match_index as the
        acknowledgement: a follower counts once the leader
        knows it holds every entry up to the target, which is
        strictly stronger than commit (a majority) when
        numreplicas names every follower. The target is the
        session's last acknowledged write (``min_commit_index``)
        when the client names one — Redis's "previous writes on
        this connection" — else the leader's commit index at
        arrival, so a bare WAIT covers every write committed
        before it. Nothing is appended: WAIT is a wait
        instruction for this leader, not a log entry, so it
        cannot move its own target. The reply carries ``wait``
        (followers at the target when it answered — the leader
        itself never counts, like Redis's master), ``timed_out``,
        and the ``index`` / ``term`` waited on. A follower
        redirects, like every leader-only op; losing leadership
        mid-wait redirects too, and the client re-sends to the
        new leader (a session's target rides along, a bare
        WAIT re-reads the new leader's commit index).
        Learners count: they are replicas holding the log,
        even though they never vote. ``numreplicas`` 0 answers
        at once with the current count."""
        numreplicas = msg.get("numreplicas")
        if (not isinstance(numreplicas, int)
                or isinstance(numreplicas, bool)
                or numreplicas < 0):
            return {"type": "client_response", "status": "error",
                    "error": "wait numreplicas must be a "
                             "non-negative integer"}
        timeout_ms = msg.get("timeout_ms", 0)
        if (not isinstance(timeout_ms, int)
                or isinstance(timeout_ms, bool)
                or timeout_ms < 0):
            return {"type": "client_response", "status": "error",
                    "error": "wait timeout_ms must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        min_index, _session_term, error = \
            self._parse_read_params(msg)
        if error is not None:
            return error
        wait_s = (WATCH_MAX_TIMEOUT if timeout_ms == 0
                  else min(timeout_ms / 1000.0,
                           WATCH_MAX_TIMEOUT))
        deadline = time.monotonic() + wait_s
        with self.lock:
            term = self.current_term
            target = min_index if min_index > 0 \
                else self.commit_index
            while True:
                if (self.role != "leader"
                        or self.current_term != term):
                    return self._redirect()
                count = sum(
                    1 for peer in self.peers
                    if self.match_index.get(peer, 0) >= target)
                if numreplicas == 0 or count >= numreplicas:
                    return {"type": "client_response",
                            "status": "ok", "wait": count,
                            "timed_out": False,
                            "index": target, "term": term}
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {"type": "client_response",
                            "status": "ok", "wait": count,
                            "timed_out": True,
                            "index": target, "term": term}
                # Woken by an ack advancing match_index (see
                # _apply_append_reply); the slice cap also
                # re-checks leadership if no ack ever comes.
                self.commit_cond.wait(min(remaining, 0.05))

    def _on_waitaof(self, msg: dict) -> dict:
        """Serve WAITAOF (v0.155.0): WAIT's fsync sibling —
        block on the leader until the target log index is
        fsynced locally (``numlocal`` 1) and on at least
        ``numreplicas`` followers, or ``timeout_ms`` expires
        (0 waits up to the WATCH_MAX_TIMEOUT cap) — Redis
        WAITAOF, with log.jsonl as the AOF: there is no
        appendonly-off mode here, the log is always fsynced
        before an append returns, so numlocal is never
        refused the way Redis refuses it without AOF. The
        local leg reads ``_durable_index``, advanced only
        after an append's / rewrite's fsync (or by loading
        from disk); the replica leg counts followers whose
        match_index reaches the target, which proves their
        fsync too — a follower appends (and fsyncs) before
        it acks AppendEntries, and a snapshot install fsyncs
        snapshot.json before acking. Target, redirect, and
        learners-count rules match WAIT exactly (session
        watermark, else commit index at arrival). The reply
        carries ``waitaof`` — [local, replicas], Redis's
        pair, local 1/0 — plus ``local`` / ``replicas``,
        ``timed_out``, the ``index`` / ``term`` waited on,
        and the leader's ``durable_index``. Because appends
        fsync synchronously, a target at or below the
        leader's log end is already local-durable and the
        local leg answers at once; it only blocks for a
        target past the log end (a watermark from a previous
        leader this one has not caught up to), and times
        out answering local 0 if it never arrives. Nothing
        is appended, like WAIT."""
        numlocal = msg.get("numlocal")
        if (not isinstance(numlocal, int)
                or isinstance(numlocal, bool)
                or numlocal not in (0, 1)):
            return {"type": "client_response", "status": "error",
                    "error": "waitaof numlocal must be 0 or 1"}
        numreplicas = msg.get("numreplicas")
        if (not isinstance(numreplicas, int)
                or isinstance(numreplicas, bool)
                or numreplicas < 0):
            return {"type": "client_response", "status": "error",
                    "error": "waitaof numreplicas must be a "
                             "non-negative integer"}
        timeout_ms = msg.get("timeout_ms", 0)
        if (not isinstance(timeout_ms, int)
                or isinstance(timeout_ms, bool)
                or timeout_ms < 0):
            return {"type": "client_response", "status": "error",
                    "error": "waitaof timeout_ms must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        min_index, _session_term, error = \
            self._parse_read_params(msg)
        if error is not None:
            return error
        wait_s = (WATCH_MAX_TIMEOUT if timeout_ms == 0
                  else min(timeout_ms / 1000.0,
                           WATCH_MAX_TIMEOUT))
        deadline = time.monotonic() + wait_s
        with self.lock:
            term = self.current_term
            target = min_index if min_index > 0 \
                else self.commit_index
            while True:
                if (self.role != "leader"
                        or self.current_term != term):
                    return self._redirect()
                local = 1 if self._durable_index >= target \
                    else 0
                count = sum(
                    1 for peer in self.peers
                    if self.match_index.get(peer, 0) >= target)
                reply = {"type": "client_response",
                         "status": "ok",
                         "waitaof": [local, count],
                         "local": local, "replicas": count,
                         "index": target, "term": term,
                         "durable_index": self._durable_index}
                if local >= numlocal and count >= numreplicas:
                    reply["timed_out"] = False
                    return reply
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    reply["timed_out"] = True
                    return reply
                # Woken by an ack advancing match_index or an
                # append advancing _durable_index; the slice
                # cap also re-checks leadership.
                self.commit_cond.wait(min(remaining, 0.05))

    # INFO sections, in reply order. A subset of Redis's: the
    # ones this store can fill with real numbers. There is no
    # clients/memory/cpu section because nothing here tracks
    # those honestly yet, and an invented number in an INFO
    # reply is worse than a missing section. Commandstats
    # (v0.176.0) is real now that every client op is timed,
    # and errorstats (v0.184.0) splits its non-ok outcomes
    # by kind.
    INFO_SECTIONS = ("server", "replication", "persistence",
                     "keyspace", "cluster", "commandstats",
                     "errorstats")

    def _on_info(self, msg: dict) -> dict:
        """Serve INFO (v0.156.0): a Redis-shaped server/cluster
        info reply over this node's own state — the status
        RPC's fields, sectioned and named the way Redis names
        them. Node-local by design, like Redis: any node
        answers for itself and never redirects, so a follower
        reports ``role:slave`` and its own commit index, which
        is exactly what an operator comparing replicas wants;
        even a removed node answers, with ``removed:1`` in the
        cluster section. ``sections`` optionally names the
        sections wanted (case-insensitive; ``all`` / ``default``
        mean every section, as in Redis); an unknown name
        matches nothing, so INFO of only unknown sections
        answers empty, also as in Redis. The reply carries
        ``info`` — the Redis text form (``# Server`` headers,
        ``key:value`` lines, CRLF) — plus ``sections``, the
        same fields structured, so a program never has to
        parse the text. Nothing is appended and no leadership
        is confirmed: INFO is a local snapshot, it can lag
        the leader, and it is not a pipeline op (the pipeline
        carries writes only). The commandstats section
        (v0.176.0) carries one ``cmdstat_<op>`` line per op
        this node has handled — calls, total/avg/max/last
        handler microseconds, failed calls, and how many
        recent samples status retains, plus (v0.183.0)
        ``histogram_p50_us`` / ``histogram_p95_us`` /
        ``histogram_p99_us``, the lifetime histogram
        percentiles status and LATENCY LATEST report, as
        bucket upper bounds (``null`` in the overflow
        bucket past the last bound, the same null those
        replies answer in JSON), so the tail survives in
        the INFO text an operator already scrapes, past
        the 16-sample window; an INFO call is
        recorded after its reply is built, so it first
        appears in the next INFO, and a fresh node answers
        an empty section. The errorstats section
        (v0.184.0) carries one
        ``errorstat_<op>_<kind>:count=N`` line per non-ok
        outcome kind this node has answered, sorted by op
        then kind: client errors split into ``wrongtype`` /
        ``removed`` / ``unknown`` / ``in_progress`` /
        ``client_error``, apply-time failures by their
        reason (``not_an_integer``, ``mismatch``, ...),
        and ``not_leader`` redirects and ``timeout``s under
        their own names. It is deliberately wider than
        commandstats' ``failed_calls``, which counts only
        ``error`` replies and exceptions: a redirect or a
        CAS mismatch is not a failed call, but it is an
        outcome worth counting separately. The same
        per-op counts ride the status RPC's ``op_latency``
        entry as ``errors``, and LATENCY RESET clears them
        with the table they live in."""
        sections = msg.get("sections")
        if sections is not None and (
                not isinstance(sections, list)
                or not all(isinstance(s, str) for s in sections)):
            return {"type": "client_response", "status": "error",
                    "error": "info sections must be a list of "
                             "section names"}
        if not sections or any(s.lower() in ("all", "default")
                                for s in sections):
            wanted = list(self.INFO_SECTIONS)
        else:
            named = {s.lower() for s in sections}
            wanted = [s for s in self.INFO_SECTIONS
                      if s in named]
        from . import __version__
        with self.lock:
            # Keyspace counts what a read would see: purge
            # wall-expired keys first, like the read path.
            self._purge_wall_expired()
            last_index = self._last_log_index()
            is_leader = self.role == "leader"
            leader_addr = (self.config.get(self.leader_id)
                           if self.leader_id else None)
            group_commit = self._group_commit_status()
            op_latency = self._op_latency_status()
            membership = self._membership_status()
            expires = (len(self.sm.expiries())
                       + len(self.sm.wall_expiries()))
            fields: dict[str, dict] = {
                "server": {
                    "raftkv_version": __version__,
                    "node_id": self.id,
                    "raft_role": self.role,
                    "tcp_port": (self._self_addr[1]
                                 if self._self_addr else 0),
                    "process_id": os.getpid(),
                    "uptime_in_seconds": (
                        int(time.monotonic() - self._started_at)
                        if self._started_at is not None else 0),
                },
                "replication": {
                    # Redis's spelling: the leader is the master.
                    "role": "master" if is_leader else "slave",
                    "connected_slaves": (len(self.peers)
                                         if is_leader else 0),
                    "leader_id": self.leader_id or "",
                    "current_term": self.current_term,
                    "commit_index": self.commit_index,
                    "last_applied": self.last_applied,
                    "last_log_index": last_index,
                },
                "persistence": {
                    # log.jsonl is always fsynced (see WAITAOF),
                    # so the AOF is always on.
                    "aof_enabled": 1,
                    # Explicit BGREWRITEAOF only (v0.163.0):
                    # internal log rewrites are not
                    # BGREWRITEAOFs. "never" / -1 mean no
                    # explicit BGREWRITEAOF has run on this
                    # node since it started.
                    "aof_rewrite_in_progress":
                        1 if self._aof_rewrite_in_progress else 0,
                    "aof_last_bgrewrite_status":
                        self._aof_rewrite_last_status or "never",
                    "aof_last_rewrite_time_sec": (
                        int(self._aof_rewrite_last_duration)
                        if self._aof_rewrite_last_duration
                        is not None else -1),
                    "aof_current_rewrite_time_sec": (
                        int(time.monotonic()
                            - self._aof_rewrite_started_at)
                        if self._aof_rewrite_in_progress
                        and self._aof_rewrite_started_at
                        is not None else -1),
                    # Bytes of log.jsonl on disk right now
                    # (0 before the first append creates it):
                    # what a BGREWRITEAOF would shrink when
                    # the file still holds covered entries.
                    "aof_current_size": self._aof_current_size(),
                    "durable_index": self._durable_index,
                    "log_length": len(self.log),
                    "snapshot_index": self.snapshot_index,
                    "snapshot_term": self.snapshot_term,
                    # Redis's name for LASTSAVE; 0 here means
                    # no snapshot has ever landed on this
                    # node (LASTSAVE itself answers null).
                    "rdb_last_save_time":
                        self._last_snapshot_at or 0,
                    # Applied entries the snapshot does not
                    # cover yet; they live in the fsynced
                    # log, so this is compaction lag, not
                    # data at risk.
                    "rdb_changes_since_last_save":
                        self.last_applied - self.snapshot_index,
                    # Explicit BGSAVE only (v0.161.0):
                    # threshold compaction is not a BGSAVE.
                    # "never" / -1 mean no explicit BGSAVE
                    # has run on this node since it started.
                    "rdb_bgsave_in_progress":
                        1 if self._bgsave_in_progress else 0,
                    "rdb_last_bgsave_status":
                        self._bgsave_last_status or "never",
                    "rdb_last_bgsave_time_sec": (
                        int(self._bgsave_last_duration)
                        if self._bgsave_last_duration is not None
                        else -1),
                    "rdb_current_bgsave_time_sec": (
                        int(time.monotonic()
                            - self._bgsave_started_at)
                        if self._bgsave_in_progress
                        and self._bgsave_started_at is not None
                        else -1),
                    "group_commit_batches":
                        group_commit["batches"],
                    "group_commit_entries":
                        group_commit["entries"],
                    "group_commit_fsyncs":
                        group_commit["fsyncs"],
                    "group_commit_largest_batch":
                        group_commit["largest_batch"],
                },
                "keyspace": {
                    "db0": f"keys={self.sm.dbsize()},"
                           f"expires={expires}",
                },
                "cluster": {
                    "cluster_enabled": 1,
                    "cluster_size": len(self.config),
                    "learners": len(self.learners),
                    "membership_phase": membership["phase"],
                    "removed": 1 if self._is_removed() else 0,
                },
                # One cmdstat_<op> line per handled op,
                # Redis-shaped; the recent samples behind
                # samples=N ride the status RPC, where a
                # list fits, while the lifetime histogram
                # percentiles (v0.183.0) are scalars and
                # ride the line itself, null in the
                # overflow bucket. Handler elapsed
                # microseconds, not CPU (see _op_latency).
                "commandstats": {
                    f"cmdstat_{name}":
                        self._commandstats_line(entry)
                    for name, entry in op_latency.items()
                },
                # One errorstat_<op>_<kind> line per non-ok
                # outcome kind (v0.184.0), Redis-shaped;
                # wider than failed_calls (see docstring).
                "errorstats": {
                    f"errorstat_{name}_{kind}":
                        f"count={count}"
                    for name, entry in op_latency.items()
                    for kind, count
                    in entry["errors"].items()
                },
            }
            if not is_leader and leader_addr:
                fields["replication"]["master_host"] = \
                    leader_addr[0]
                fields["replication"]["master_port"] = \
                    leader_addr[1]
            if is_leader:
                # One slaveN line per peer, Redis-shaped, with
                # match_index as the acknowledgement and lag in
                # log entries behind the leader's log end.
                for i, peer in enumerate(sorted(self.peers)):
                    match = self.match_index.get(peer, 0)
                    fields["replication"][f"slave{i}"] = (
                        f"id={peer},match_index={match},"
                        f"lag={last_index - match}")
            chosen = {name: fields[name] for name in wanted}
            lines: list[str] = []
            for name in wanted:
                lines.append(f"# {name.capitalize()}")
                lines.extend(f"{k}:{v}" for k, v
                             in fields[name].items())
                lines.append("")
            return {"type": "client_response", "status": "ok",
                    "info": "\r\n".join(lines),
                    "sections": chosen,
                    "node_id": self.id, "role": self.role,
                    "term": self.current_term}

    def _on_role(self, msg: dict) -> dict:
        """Serve ROLE (v0.157.0): Redis's compact replication
        reply over this node's own state — the one-line
        sibling of INFO's replication section. Node-local by
        design, like INFO: any node answers for itself and
        never redirects, and even a removed node answers.
        The reply carries ``role`` in Redis's shape, with log
        indexes as the replication offsets (entries, not
        bytes — the honest unit here): a leader answers
        ``["master", last_log_index, [[host, port,
        match_index], ...]]``, one replica triple per peer
        (learners included, as in INFO and WAIT — they hold
        the log) in sorted peer order, the port an integer;
        any other node answers ``["slave", leader_host,
        leader_port, state, last_log_index]``. Redis has no
        candidate, so a candidate — and a follower that
        knows no leader, or a removed node — answers slave
        with ``""`` / 0 and state ``"connect"`` (Redis's
        needs-to-connect-to-master state); a follower with a
        known leader answers ``"connected"`` with that
        leader's address. ``raft_role`` alongside carries
        the true Raft role (follower / candidate / leader)
        so the candidate case is never hidden, plus
        ``node_id``, ``term``, ``leader_id``,
        ``commit_index``, ``last_applied``, and ``removed``.
        Nothing is appended and no leadership is confirmed:
        a local snapshot that can lag the leader, and not a
        pipeline op (the pipeline carries writes only).
        There is no sentinel form: nothing here monitors
        masters the way Sentinel does."""
        with self.lock:
            last_index = self._last_log_index()
            removed = self._is_removed()
            if self.role == "leader" and not removed:
                replicas = []
                for peer in sorted(self.peers):
                    addr = self.peers.get(peer)
                    replicas.append([
                        addr[0] if addr else "",
                        addr[1] if addr else 0,
                        self.match_index.get(peer, 0)])
                role: list = ["master", last_index, replicas]
            else:
                leader_addr = (self.config.get(self.leader_id)
                               if self.leader_id else None)
                if (self.role == "follower" and not removed
                        and leader_addr):
                    role = ["slave", leader_addr[0],
                            leader_addr[1], "connected",
                            last_index]
                else:
                    role = ["slave", "", 0, "connect",
                            last_index]
            return {"type": "client_response", "status": "ok",
                    "role": role,
                    "node_id": self.id, "raft_role": self.role,
                    "term": self.current_term,
                    "leader_id": self.leader_id or "",
                    "commit_index": self.commit_index,
                    "last_applied": self.last_applied,
                    "removed": removed}

    def _on_ping_echo(self, msg: dict, op: str) -> dict:
        """Serve PING / ECHO (v0.158.0): Redis's connection-
        liveness replies. Node-local by design, like INFO and
        ROLE: any node answers for itself and never redirects,
        and even a removed node answers — the point is proving
        this node's process is up and answering, nothing more.
        ``ping`` with no message answers ``"PONG"``; ``ping
        message`` and ``echo message`` answer the message back
        verbatim (an empty string is a real message). ECHO
        requires its message, as in Redis; a non-string message
        is a client error. The reply carries the answer under
        ``ping`` / ``echo`` plus ``node_id``, ``raft_role``,
        ``term``, ``leader_id``, and ``removed``, so a caller
        pinging around a cluster can tell who answered.
        Nothing is appended and no leadership is confirmed:
        a PONG says nothing about commit, replication, or
        whether this node can serve a write — use ROLE / INFO
        for state and WAIT for durability. Not pipeline ops:
        the pipeline carries writes only."""
        message = msg.get("message")
        if op == "echo" and message is None:
            return {"type": "client_response", "status": "error",
                    "error": "echo takes a message"}
        if message is not None and not isinstance(message, str):
            return {"type": "client_response", "status": "error",
                    "error": f"{op} message must be a string"}
        answer = message if message is not None else "PONG"
        with self.lock:
            return {"type": "client_response", "status": "ok",
                    op: answer,
                    "node_id": self.id, "raft_role": self.role,
                    "term": self.current_term,
                    "leader_id": self.leader_id or "",
                    "removed": self._is_removed()}

    def _on_time(self, msg: dict) -> dict:
        """Serve TIME (v0.159.0): Redis's server-clock reply.
        Node-local by design, like INFO, ROLE, and PING / ECHO:
        any node answers for itself and never redirects, and
        even a removed or candidate node answers — the point is
        reading *that* node's wall clock, e.g. to spot clock
        skew between replicas before trusting a wall-clock
        deadline (EXPIREAT / SET EXAT) one of them fixed. The
        reply carries ``time`` in Redis's shape, ``[unix
        seconds, microseconds]``, both integers here (Redis
        sends bulk strings; this wire is JSON), derived from a
        single ``time.time_ns()`` snapshot so the pair can
        never straddle a second boundary inconsistently, plus
        ``node_id``, ``raft_role``, ``term``, ``leader_id``,
        and ``removed`` so a caller sweeping a cluster can tell
        whose clock each answer is. TIME takes no arguments,
        as in Redis; an extra field is a client error. Nothing
        is appended and no leadership is confirmed: the clock
        read says nothing about commit or replication, and a
        skewed node's answer is faithfully its skewed clock,
        not a corrected one. Not a pipeline op: the pipeline
        carries writes only."""
        if set(msg) - {"type", "op"}:
            return {"type": "client_response", "status": "error",
                    "error": "time takes no arguments"}
        now_ns = time.time_ns()
        with self.lock:
            return {"type": "client_response", "status": "ok",
                    "time": [now_ns // 1_000_000_000,
                             (now_ns // 1_000) % 1_000_000],
                    "node_id": self.id, "raft_role": self.role,
                    "term": self.current_term,
                    "leader_id": self.leader_id or "",
                    "removed": self._is_removed()}

    def _on_lastsave(self, msg: dict) -> dict:
        """Serve LASTSAVE (v0.160.0): Redis's timestamp of the
        last successful snapshot, over this node's own
        snapshot.json. Node-local by design, like INFO, ROLE,
        PING / ECHO, and TIME: any node answers for itself and
        never redirects, and even a removed or candidate node
        answers — each replica compacts on its own schedule,
        so the point is reading *that* node's snapshot age.
        The reply carries ``lastsave`` — Unix seconds when
        snapshot.json was last successfully written here
        (local compaction or an installed snapshot; both go
        through _write_snapshot_file, which stamps only after
        the atomic replace lands, so a failed write never
        moves it), seeded from the file's mtime on restart —
        or None when this node has never written a snapshot,
        where Redis would report its start time: reporting a
        save that never happened would be a fabrication, so
        None says so plainly. ``snapshot_index`` /
        ``snapshot_term`` say what that snapshot covers, and
        ``durable_index`` keeps the honest context alongside:
        writes after the snapshot are not at risk, they sit in
        the fsynced log.jsonl (see WAITAOF) — LASTSAVE here
        measures compaction freshness, not write durability.
        Plus ``node_id``, ``raft_role``, ``term``,
        ``leader_id``, and ``removed``, so sweeping a cluster
        tells you whose snapshot each answer is. LASTSAVE
        takes no arguments, as in Redis; an extra field is a
        client error. Nothing is appended, no snapshot is
        triggered, and no leadership is confirmed. Not a
        pipeline op: the pipeline carries writes only."""
        if set(msg) - {"type", "op"}:
            return {"type": "client_response", "status": "error",
                    "error": "lastsave takes no arguments"}
        with self.lock:
            return {"type": "client_response", "status": "ok",
                    "lastsave": self._last_snapshot_at,
                    "snapshot_index": self.snapshot_index,
                    "snapshot_term": self.snapshot_term,
                    "durable_index": self._durable_index,
                    "node_id": self.id, "raft_role": self.role,
                    "term": self.current_term,
                    "leader_id": self.leader_id or "",
                    "removed": self._is_removed()}

    def _on_latency(self, msg: dict) -> dict:
        """Serve LATENCY (v0.177.0, DOCTOR v0.178.0,
        HISTORY v0.179.0, GRAPH v0.180.0):
        Redis's latency introspection over this node's
        per-op samples (v0.176.0), the subcommands this
        table can answer honestly. LATEST replies ``latency_latest`` — per op
        handled here, sorted by name, the lifetime calls /
        failed_calls / avg_us / max_us / last_us INFO
        commandstats reports plus p50/p95/p99 handler
        microseconds as nearest-rank percentiles over only
        the retained recent samples (at most 16; ``samples``
        says how many, and with so small a window p95/p99
        land on the window maximum — a recent-window tail,
        not a lifetime one) plus, since v0.182.0,
        ``histogram_p50_us`` / ``histogram_p95_us`` /
        ``histogram_p99_us``, the lifetime histogram
        percentiles status reports, as bucket upper bounds
        (None in the overflow bucket), and since v0.186.0
        ``errors``, the per-op errorstats kind counts
        (sorted by kind, empty when nothing non-ok) status
        and INFO errorstats report. RESET clears the
        table — every
        op, or only the named ``events`` (op names, matched
        case-insensitively, duplicates counting once, an
        unknown name resetting nothing) — and replies
        ``latency_reset``, how many op entries were cleared,
        as Redis counts reset events. DOCTOR replies
        ``latency_doctor``, advice text derived from the
        same figures (see _op_latency_doctor): slowest
        recent p50, tail spike, a lifetime histogram tail
        the window may have forgotten, failed-call share,
        and an unknown-op bucket, each quoted against
        LATEST (histogram percentiles included), or a
        no-issue answer quoting the slowest p50, the
        failed share, and the slowest lifetime histogram
        p99. HISTORY replies ``latency_history``
        — the retained ring of timestamped slow calls
        (only calls at or above
        LATENCY_HISTORY_THRESHOLD_US, at most
        LATENCY_HISTORY_MAX, oldest first, each with its
        op, Unix-seconds stamp, elapsed microseconds,
        failed flag, and since v0.187.0 its own
        ``error_kind`` — the errorstats kind that call
        answered under, None for an ok slow call), every
        op or only the named
        ``events`` filtered case-insensitively — plus
        since v0.192.0 ``latency_history_errors``, the
        error-kind total over exactly the filtered
        entries beside them (sorted by kind, empty on an
        empty or ok-only ring, wider than the entries'
        ``failed`` flags, agreeing with GRAPH's top-level
        ``errors`` for the same filter), since v0.193.0
        ``latency_history_failed_calls``, how many of
        exactly the filtered entries actually failed
        (0 on an empty or ok-only ring, never past the
        entry count, narrower than the kind total,
        agreeing with GRAPH's top-level ``failed_calls``
        for the same filter), since v0.194.0
        ``latency_history_peak_us``, the peak handler
        time over exactly the filtered entries (0 on an
        empty ring, never below the threshold otherwise,
        agreeing with GRAPH's ``peak_us`` for the same
        filter), since v0.195.0
        ``latency_history_from_at`` /
        ``latency_history_to_at``, the retained span of
        exactly the filtered entries (both None on an
        empty ring, one stamp for a single retained
        call, agreeing with GRAPH's ``from_at`` /
        ``to_at`` for the same filter), since v0.196.0
        ``latency_history_count``, how many entries
        exactly the filtered view retains (0 on an
        empty ring, never past LATENCY_HISTORY_MAX,
        agreeing with GRAPH's ``count`` for the same
        filter), since v0.197.0
        ``latency_history_total_us``, the summed handler
        time over exactly the filtered entries (0 on an
        empty ring, never below the peak otherwise),
        and the threshold and cap, so an
        empty reply is readable
        as no slow call retained, not none ever. RESET
        clears the ring with the table: a full reset
        empties it, a named reset drops that op's entries
        (the reply still counts op table entries cleared,
        as before). GRAPH replies ``latency_graph`` —
        that same ring as an ASCII sparkline bucketed by
        time (see _op_latency_graph): at most
        LATENCY_GRAPH_BUCKETS buckets from the earliest
        to the latest retained stamp, each bucket's
        height its peak handler time scaled against the
        ring's peak, a space where no slow call is
        retained, with the exact per-bucket count, peak,
        since v0.188.0 per-bucket ``errors`` kind counts,
        since v0.189.0 per-bucket ``failed_calls``,
        since v0.190.0 a top-level ``failed_calls`` total
        beside ``count``, and since v0.191.0 a top-level
        ``errors`` kind total beside it alongside — every op, or only
        the named ``events`` as HISTORY filters. Node-local by design,
        like INFO: any node answers for itself and never
        redirects, and even a removed or candidate node
        answers, because the samples are that node's own
        handler times and comparing replicas is the point.
        A latency call is itself timed and recorded after
        its reply is built, so LATEST on a fresh node answers
        empty and first shows itself in the next LATEST, and
        a RESET leaves exactly the reset's own ``latency``
        entry behind, and a DOCTOR on a fresh node examines
        an empty table, and a HISTORY or GRAPH on a fresh
        node answers empty. Another subcommand, events
        with LATEST or DOCTOR, a
        non-list or non-string events field, or an extra
        field is a client error and clears nothing. Nothing
        is appended to the log and no leadership is
        confirmed. Not a pipeline op: the pipeline carries
        writes only."""
        if set(msg) - {"type", "op", "sub", "events"}:
            return {"type": "client_response", "status": "error",
                    "error": "latency takes a subcommand and "
                             "its arguments only"}
        sub = msg.get("sub")
        if (not isinstance(sub, str)
                or sub.upper() not in ("LATEST", "RESET",
                                       "DOCTOR", "HISTORY",
                                       "GRAPH")):
            return {"type": "client_response", "status": "error",
                    "error": "latency subcommand must be "
                             "LATEST, RESET, DOCTOR, "
                             "HISTORY, or GRAPH"}
        events = msg.get("events")
        if events is not None and (
                not isinstance(events, list)
                or not all(isinstance(e, str) for e in events)):
            return {"type": "client_response", "status": "error",
                    "error": "latency events must be a list of "
                             "op names"}
        if sub.upper() in ("LATEST", "DOCTOR") and events:
            return {"type": "client_response", "status": "error",
                    "error": "latency "
                             + sub.lower()
                             + " takes no events"}
        with self.lock:
            reply = {"type": "client_response", "status": "ok",
                     "node_id": self.id,
                     "raft_role": self.role,
                     "term": self.current_term,
                     "leader_id": self.leader_id or "",
                     "removed": self._is_removed()}
            if sub.upper() == "LATEST":
                reply["latency_latest"] = \
                    self._op_latency_latest()
            elif sub.upper() == "DOCTOR":
                reply["latency_doctor"] = \
                    self._op_latency_doctor()
            elif sub.upper() == "GRAPH":
                reply["latency_graph"] = \
                    self._op_latency_graph(events)
            elif sub.upper() == "HISTORY":
                entries = self._op_latency_history(events)
                reply["latency_history"] = entries
                reply["latency_history_errors"] = \
                    self._latency_errors_total(entries)
                reply["latency_history_failed_calls"] = \
                    self._latency_failed_total(entries)
                reply["latency_history_peak_us"] = \
                    self._latency_peak_us(entries)
                (reply["latency_history_from_at"],
                 reply["latency_history_to_at"]) = \
                    self._latency_span(entries)
                reply["latency_history_count"] = \
                    len(entries)
                reply["latency_history_total_us"] = \
                    self._latency_total_us(entries)
                reply["latency_history_threshold_us"] = \
                    LATENCY_HISTORY_THRESHOLD_US
                reply["latency_history_max"] = \
                    LATENCY_HISTORY_MAX
            elif events:
                names = {e.lower() for e in events}
                cleared = 0
                for name in names:
                    if self._op_latency.pop(name, None) \
                            is not None:
                        cleared += 1
                self._latency_history = [
                    entry for entry in self._latency_history
                    if entry["op"] not in names]
                reply["latency_reset"] = cleared
            else:
                reply["latency_reset"] = len(self._op_latency)
                self._op_latency.clear()
                self._latency_history.clear()
            return reply

    def _compact_now(self) -> None:
        """Snapshot this node's applied state now. Lock held.

        Shared by BGSAVE's background thread and SAVE's
        blocking handler, so both compact exactly the same
        way: up to ``last_applied`` when there is anything
        new, otherwise a rewrite of snapshot.json at the
        same index (the state machine holds exactly that
        state), like Redis rewriting the RDB — refreshing
        LASTSAVE for a save that really landed. Holding the
        lock for the write makes the snapshot a consistent
        cut and serializes SAVE against a BGSAVE write (and
        against another SAVE): they never write the same
        temp file at once. A failure leaves the previous
        snapshot and LASTSAVE standing (see _take_snapshot's
        rollback) and raises to the caller."""
        if self.last_applied > self.snapshot_index:
            self._take_snapshot(self.last_applied)
        else:
            self._write_snapshot_file()

    def _run_bgsave(self) -> None:
        """Background body of BGSAVE: compact this node's
        applied state into snapshot.json. Takes the node lock
        for the write, exactly like threshold compaction, so
        the snapshot is a consistent cut at whatever
        ``last_applied`` is when the thread gets the lock —
        that can include writes applied after the BGSAVE
        request arrived, and the reply's ``last_applied``
        says where things stood when it started. A failure
        leaves the previous snapshot and LASTSAVE standing
        (see _take_snapshot's rollback) and is reported
        through INFO's ``rdb_last_bgsave_status``."""
        status, error = "ok", None
        try:
            with self.lock:
                self._compact_now()
        except Exception as exc:  # reported via INFO, not raised
            status, error = "err", str(exc)
        with self.lock:
            self._bgsave_in_progress = False
            self._bgsave_last_status = status
            self._bgsave_last_error = error
            if self._bgsave_started_at is not None:
                self._bgsave_last_duration = (
                    time.monotonic() - self._bgsave_started_at)
            self._bgsave_started_at = None
            self._bgsave_thread = None
            self.commit_cond.notify_all()

    def _on_bgsave(self, msg: dict) -> dict:
        """Serve BGSAVE (v0.161.0): Redis's background snapshot,
        forcing a snapshot compaction of this node's applied
        state on demand instead of waiting for the threshold.
        Node-local by design, like INFO, ROLE, PING / ECHO,
        TIME, and LASTSAVE: any node snapshots its own
        snapshot.json and never redirects, and even a removed
        or candidate node answers — each replica compacts its
        own disk, so BGSAVE on a follower says nothing about
        the leader's snapshot. The reply is Redis's
        ``"Background saving started"`` and returns before
        the write lands; completion is observed through
        LASTSAVE (the stamp moves only when the atomic
        replace lands) and INFO's ``rdb_bgsave_in_progress``
        / ``rdb_last_bgsave_status``. One at a time: a second
        BGSAVE while one runs is Redis's error,
        ``"Background save already in progress"``, and starts
        nothing. BGSAVE takes no arguments here — Redis's
        SCHEDULE form is not supported and is a client error,
        not silently ignored. Nothing is appended to the log,
        no leadership is confirmed, and no watermark moves:
        this compacts entries already applied on this node,
        it does not make uncommitted writes durable (the
        fsynced log, see WAITAOF, is that story). Not a
        pipeline op: the pipeline carries writes only."""
        if set(msg) - {"type", "op"}:
            return {"type": "client_response", "status": "error",
                    "error": "bgsave takes no arguments"}
        with self.lock:
            if self._bgsave_in_progress:
                return {"type": "client_response",
                        "status": "error",
                        "error": "Background save already "
                                 "in progress",
                        "node_id": self.id,
                        "raft_role": self.role,
                        "term": self.current_term,
                        "leader_id": self.leader_id or "",
                        "removed": self._is_removed()}
            self._bgsave_in_progress = True
            self._bgsave_started_at = time.monotonic()
            thread = threading.Thread(
                target=self._run_bgsave,
                name=f"raft-bgsave-{self.id}", daemon=True)
            self._bgsave_thread = thread
            reply = {"type": "client_response", "status": "ok",
                     "bgsave": "Background saving started",
                     "snapshot_index": self.snapshot_index,
                     "last_applied": self.last_applied,
                     "durable_index": self._durable_index,
                     "node_id": self.id, "raft_role": self.role,
                     "term": self.current_term,
                     "leader_id": self.leader_id or "",
                     "removed": self._is_removed()}
            # Started under the lock: the thread blocks on it
            # until this reply is built, so snapshot_index in
            # the reply is honestly the pre-save coverage.
            thread.start()
            return reply

    def _on_save(self, msg: dict) -> dict:
        """Serve SAVE (v0.162.0): Redis's blocking snapshot,
        the synchronous counterpart of BGSAVE. Forces a
        snapshot compaction of this node's applied state
        and replies only once snapshot.json has landed —
        ``"OK"``, Redis's reply, plus the post-save
        ``snapshot_index`` / ``snapshot_term``,
        ``last_applied``, the new ``lastsave`` stamp, and
        ``durable_index`` — so an ok reply is proof the
        snapshot is on disk, with no LASTSAVE / INFO polling
        to observe completion. Node-local by design, like
        INFO, ROLE, PING / ECHO, TIME, LASTSAVE, and
        BGSAVE: any node snapshots its own snapshot.json and
        never redirects, and even a removed or candidate
        node answers, because each replica compacts its own
        disk — SAVE on a follower says nothing about the
        leader's snapshot. The write holds the node lock,
        exactly like threshold compaction and BGSAVE's
        thread, so the snapshot is a consistent cut at the
        ``last_applied`` it reports and a SAVE racing a
        BGSAVE (or another SAVE) serializes behind that
        write instead of erroring or writing the same temp
        file at once; the later save then rewrites at
        whatever is applied when it gets the lock. With
        nothing new to compact it still rewrites
        snapshot.json at the same index, like Redis
        rewriting the RDB. A failed write is an error reply
        (Redis fails SAVE the same way) and leaves the
        previous snapshot, LASTSAVE, snapshot index, and
        log standing. SAVE is not a BGSAVE: it does not
        touch INFO's ``rdb_bgsave_in_progress`` /
        ``rdb_last_bgsave_status`` — only
        ``rdb_last_save_time`` and
        ``rdb_changes_since_last_save`` move, as they do
        for any landed snapshot. SAVE takes no arguments,
        as in Redis; an extra field is a client error and
        snapshots nothing. Nothing is appended to the log,
        no leadership is confirmed, and no watermark moves:
        this compacts entries already applied on this node,
        it does not make uncommitted writes durable (the
        fsynced log, see WAITAOF, is that story). Not a
        pipeline op: the pipeline carries writes only."""
        if set(msg) - {"type", "op"}:
            return {"type": "client_response", "status": "error",
                    "error": "save takes no arguments"}
        with self.lock:
            try:
                self._compact_now()
            except Exception as exc:
                return {"type": "client_response",
                        "status": "error",
                        "error": f"save failed: {exc}",
                        "snapshot_index": self.snapshot_index,
                        "snapshot_term": self.snapshot_term,
                        "last_applied": self.last_applied,
                        "lastsave": self._last_snapshot_at,
                        "durable_index": self._durable_index,
                        "node_id": self.id,
                        "raft_role": self.role,
                        "term": self.current_term,
                        "leader_id": self.leader_id or "",
                        "removed": self._is_removed()}
            return {"type": "client_response", "status": "ok",
                    "save": "OK",
                    "snapshot_index": self.snapshot_index,
                    "snapshot_term": self.snapshot_term,
                    "last_applied": self.last_applied,
                    "lastsave": self._last_snapshot_at,
                    "durable_index": self._durable_index,
                    "node_id": self.id, "raft_role": self.role,
                    "term": self.current_term,
                    "leader_id": self.leader_id or "",
                    "removed": self._is_removed()}

    def _aof_current_size(self) -> int:
        """Bytes of log.jsonl on disk, 0 if it does not exist
        yet. Lock held by callers; a stat racing an append is
        still an honest size the file had."""
        try:
            return self._log_path.stat().st_size
        except OSError:
            return 0

    def _run_bgrewriteaof(self) -> None:
        """Background body of BGREWRITEAOF: rewrite this
        node's log.jsonl from the in-memory log, which holds
        only entries after ``snapshot_index``. Takes the node
        lock for the write, exactly like BGSAVE, so the file
        is a consistent cut at whatever the log holds when
        the thread gets the lock — that can include entries
        appended after the BGREWRITEAOF request arrived, and
        the reply's ``log_length`` says where things stood
        when it started. A failure leaves the previous
        log.jsonl standing (the rewrite is an atomic replace
        of a temp file) and is reported through INFO's
        ``aof_last_bgrewrite_status``."""
        status, error = "ok", None
        try:
            with self.lock:
                self._rewrite_log()
        except Exception as exc:  # reported via INFO, not raised
            status, error = "err", str(exc)
        with self.lock:
            self._aof_rewrite_in_progress = False
            self._aof_rewrite_last_status = status
            self._aof_rewrite_last_error = error
            if self._aof_rewrite_started_at is not None:
                self._aof_rewrite_last_duration = (
                    time.monotonic()
                    - self._aof_rewrite_started_at)
            self._aof_rewrite_started_at = None
            self._aof_rewrite_thread = None
            self.commit_cond.notify_all()

    def _on_bgrewriteaof(self, msg: dict) -> dict:
        """Serve BGREWRITEAOF (v0.163.0): Redis's background
        AOF rewrite, over this node's log.jsonl. A background
        thread rewrites the file atomically from the
        in-memory log — only the entries after
        ``snapshot_index`` — so entries a snapshot already
        covers that still sit in the file (a crash between
        writing snapshot.json and rewriting log.jsonl leaves
        exactly that, and load drops them in memory but not
        from the file) are dropped from disk, and legacy
        lines are normalized to the current format.
        Node-local by design, like INFO, ROLE, PING / ECHO,
        TIME, LASTSAVE, BGSAVE, and SAVE: any node rewrites
        its own log.jsonl and never redirects, and even a
        removed or candidate node answers, because each
        replica's file is its own — BGREWRITEAOF on a
        follower says nothing about the leader's log. The
        reply is Redis's ``"Background append only file
        rewriting started"`` plus the pre-rewrite
        ``snapshot_index``, ``log_length``,
        ``aof_current_size``, ``last_applied``,
        ``durable_index``, ``node_id``, ``raft_role``,
        ``term``, ``leader_id``, and ``removed``, and returns
        before the write lands; completion is observed
        through INFO's ``aof_rewrite_in_progress`` /
        ``aof_last_bgrewrite_status`` / ``aof_current_size``.
        One at a time: a second BGREWRITEAOF while one runs
        is an error and starts nothing; a BGSAVE or SAVE in
        flight is not an error — the writes serialize on the
        node lock. This is not a snapshot: it does not move
        ``snapshot_index`` or LASTSAVE, does not touch INFO's
        BGSAVE fields, and cannot drop entries no snapshot
        covers yet — unlike Redis's rewrite, which
        synthesizes a minimal command stream from memory,
        the Raft log suffix is the replication and recovery
        record, so only covered entries ever leave the file
        (BGSAVE / SAVE are how coverage advances). Nothing
        is appended to the log, no leadership is confirmed,
        and no watermark moves. BGREWRITEAOF takes no
        arguments, as in Redis; an extra field is a client
        error and rewrites nothing. Not a pipeline op: the
        pipeline carries writes only."""
        if set(msg) - {"type", "op"}:
            return {"type": "client_response", "status": "error",
                    "error": "bgrewriteaof takes no arguments"}
        with self.lock:
            if self._aof_rewrite_in_progress:
                return {"type": "client_response",
                        "status": "error",
                        "error": "Background append only file "
                                 "rewriting already in progress",
                        "node_id": self.id,
                        "raft_role": self.role,
                        "term": self.current_term,
                        "leader_id": self.leader_id or "",
                        "removed": self._is_removed()}
            self._aof_rewrite_in_progress = True
            self._aof_rewrite_started_at = time.monotonic()
            thread = threading.Thread(
                target=self._run_bgrewriteaof,
                name=f"raft-bgrewriteaof-{self.id}",
                daemon=True)
            self._aof_rewrite_thread = thread
            reply = {"type": "client_response", "status": "ok",
                     "bgrewriteaof":
                         "Background append only file "
                         "rewriting started",
                     "snapshot_index": self.snapshot_index,
                     "log_length": len(self.log),
                     "aof_current_size":
                         self._aof_current_size(),
                     "last_applied": self.last_applied,
                     "durable_index": self._durable_index,
                     "node_id": self.id,
                     "raft_role": self.role,
                     "term": self.current_term,
                     "leader_id": self.leader_id or "",
                     "removed": self._is_removed()}
            # Started under the lock: the thread blocks on
            # it until this reply is built, so log_length /
            # aof_current_size are honestly pre-rewrite.
            thread.start()
            return reply

    def _on_mget(self, msg: dict) -> dict:
        """Serve a multi-get: many keys in one request, answered from
        the same ReadIndex/lease path as a single ``get`` — one
        leadership confirmation and one apply wait for the whole
        batch, one frame out, so the per-key cost is one state
        machine lookup instead of one dispatch each. The reply
        carries ``values`` aligned with ``keys`` (None for a missing
        key), plus the same ``read_index`` / ``read_term`` a single
        read carries, so a session can advance its read watermark
        from it exactly as from a ``get``."""
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > MAX_MGET_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "mget takes a list of 1-"
                             f"{MAX_MGET_KEYS} keys"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(keys=keys, min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_exists(self, msg: dict) -> dict:
        """Serve a presence count: how many of the named keys
        exist — Redis EXISTS, a key named twice counting twice
        — answered from the same ReadIndex/lease path as a
        ``get`` / ``mget``: one leadership confirmation and one
        apply wait for the whole batch, so the count reflects
        the committed state as of the read index it names,
        exactly as linearizable, and a session read carries the
        same watermark a get would. The reply carries
        ``exists`` plus the same ``read_index`` / ``read_term``
        a single read carries. Keys are a list of 1 to
        MAX_MGET_KEYS strings — the same cap as an mget, for
        the same reason — validated here, so a malformed
        request is a client error, not a count of nonsense;
        the store validates them itself too."""
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > MAX_MGET_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "exists takes a list of 1-"
                             f"{MAX_MGET_KEYS} keys"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(exists_keys=keys,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_dbsize(self, msg: dict) -> dict:
        """Serve a key count: how many keys the applied state
        machine holds — Redis DBSIZE (v0.164.0). This is a
        data read, not node-local introspection like INFO /
        TIME / LASTSAVE: the count is a fact about the
        replicated keyspace, so it rides the same
        ReadIndex/lease path as ``exists`` / ``keys`` — one
        leadership confirmation and one apply wait, the count
        reflecting the committed state as of the read index it
        names, exactly as linearizable, a session read
        carrying the same watermark a get would, and a stale
        read served from a follower lease. (INFO's keyspace
        ``keys=`` stays the node-local, possibly-lagging
        operator view; DBSIZE is the linearizable one.) The
        reply carries ``dbsize`` plus the same ``read_index``
        / ``read_term`` a single read carries. DBSIZE takes
        no arguments, as in Redis; an extra field beyond the
        read's own session fields is a client error, not a
        count of a database this store does not have. Not a
        pipeline op: the pipeline carries writes only."""
        if set(msg) - {"type", "op", "client_id",
                       "min_commit_index", "session_term",
                       "stale_ok"}:
            return {"type": "client_response", "status": "error",
                    "error": "dbsize takes no arguments"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(dbsize=True,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_bigkeys(self, msg: dict) -> dict:
        """Serve the largest key of each type — redis-cli
        ``--bigkeys`` (v0.173.0), the scan MEMORY DOCTOR's
        dominant-key line points at, as one read instead of
        a client-side SCAN walk. This is a data read, not
        node-local introspection like INFO: which keys are
        biggest is a fact about the replicated keyspace, so
        it rides the same ReadIndex/lease path as
        ``dbsize`` / ``memory`` — one leadership
        confirmation and one apply wait, the keyspace
        measured being the committed one as of the read
        index it names, exactly as linearizable, a session
        read carrying the same watermark a get would, and
        a stale read served from a follower lease. The
        reply carries ``bigkeys`` (see ``KVStore.bigkeys``
        for the shape and the per-type size measure) plus
        the same ``read_index`` / ``read_term`` a single
        read carries. BIGKEYS takes no arguments; an extra
        field beyond the read's own session fields is a
        client error. The scan notes no access on any key
        it measures. Not a pipeline op: the pipeline
        carries writes only."""
        if set(msg) - {"type", "op", "client_id",
                       "min_commit_index", "session_term",
                       "stale_ok"}:
            return {"type": "client_response", "status": "error",
                    "error": "bigkeys takes no arguments"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(bigkeys=True,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_memkeys(self, msg: dict) -> dict:
        """Serve the largest key of each type by memory
        estimate — redis-cli ``--memkeys`` (v0.174.0), the
        byte-ranked sibling of BIGKEYS, as one read
        instead of a client-side SCAN walk calling MEMORY
        USAGE per key. This is a data read, not node-local
        introspection like INFO: which keys hold the bytes
        is a fact about the replicated keyspace, so it
        rides the same ReadIndex/lease path as
        ``bigkeys`` / ``memory`` — one leadership
        confirmation and one apply wait, the keyspace
        measured being the committed one as of the read
        index it names, exactly as linearizable, a session
        read carrying the same watermark a get would, and
        a stale read served from a follower lease (whose
        access-metadata estimates may honestly differ by
        that node-local entry, as MEMORY's do). The reply
        carries ``memkeys`` (see ``KVStore.memkeys`` for
        the shape and the byte measure) plus the same
        ``read_index`` / ``read_term`` a single read
        carries. MEMKEYS takes no arguments; an extra
        field beyond the read's own session fields is a
        client error. The scan notes no access on any key
        it measures. Not a pipeline op: the pipeline
        carries writes only."""
        if set(msg) - {"type", "op", "client_id",
                       "min_commit_index", "session_term",
                       "stale_ok"}:
            return {"type": "client_response", "status": "error",
                    "error": "memkeys takes no arguments"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(memkeys=True,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_hotkeys(self, msg: dict) -> dict:
        """Serve the most-accessed keys by LFU frequency
        — redis-cli ``--hotkeys`` (v0.175.0), the
        access-ranked sibling of BIGKEYS / MEMKEYS, as
        one read instead of a client-side SCAN walk
        calling OBJECT FREQ per key. It rides the same
        ReadIndex/lease path as ``memkeys`` — one
        leadership confirmation and one apply wait, the
        keyspace ranked being the committed one as of the
        read index it names, a session read carrying the
        same watermark a get would, and a stale read
        served from a follower lease. The honest split:
        the keyspace is linearizable, the counters are
        not — access metadata is node-local and never
        replicated (see ``KVStore.hotkeys``), so the
        leader ranks by the accesses it noted (its reads
        plus every applied write) and a follower lease
        ranks by that follower's, mostly the writes, the
        way Redis replicas' LFU counters differ. The
        reply carries ``hotkeys`` (see ``KVStore.hotkeys``
        for the shape) plus the same ``read_index`` /
        ``read_term`` a single read carries. HOTKEYS
        takes no arguments; an extra field beyond the
        read's own session fields is a client error. The
        scan notes no access on any key it ranks —
        scanning for hot keys must not make keys hot.
        Not a pipeline op: the pipeline carries writes
        only."""
        if set(msg) - {"type", "op", "client_id",
                       "min_commit_index", "session_term",
                       "stale_ok"}:
            return {"type": "client_response", "status": "error",
                    "error": "hotkeys takes no arguments"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(hotkeys=True,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_scan(self, msg: dict) -> dict:
        """Serve one page of the keyspace: the keys from
        ``cursor`` on, at most ``count`` keys examined,
        filtered by the glob in ``match`` and the type name in
        ``key_type`` when given, plus the next cursor (0 when
        the scan is done) — Redis SCAN (v0.166.0). This is a
        data read, not a replicated write and not node-local
        introspection: it rides the same ReadIndex/lease path
        as ``dbsize`` / ``keys`` — one leadership confirmation
        and one apply wait, the page reflecting the committed
        state as of the read index it names, exactly as
        linearizable, a session read carrying the same
        watermark a get would, and a stale read served from a
        follower lease. The cursor is an offset into the
        sorted key index, like hscan's into the sorted field
        list: 0 starts the scan and a reply's cursor of 0 ends
        it; each page is linearizable on its own, but the walk
        as a whole is not a snapshot — a key written or
        deleted between pages can be missed, or appear in a
        later page if it sorts ahead of the cursor. The type
        filter rides in ``key_type``, not ``type``: ``type``
        names the frame kind. The cursor must be a
        non-negative integer (a bool is not one), the match a
        string glob, the count an integer from 1 to
        SCAN_MAX_COUNT (default SCAN_DEFAULT_COUNT), and the
        type one of the names TYPE answers — all validated
        here, before anything is served, and an extra field
        beyond the scan's own and the read's session fields
        is a client error (SCAN names no key; that is hscan).
        Not a pipeline op: the pipeline carries writes only.
        """
        if set(msg) - {"type", "op", "cursor", "match", "count",
                       "key_type", "client_id",
                       "min_commit_index", "session_term",
                       "stale_ok"}:
            return {"type": "client_response", "status": "error",
                    "error": "scan takes cursor, match, count, "
                             "and key_type only"}
        cursor = msg.get("cursor", 0)
        if (not isinstance(cursor, int)
                or isinstance(cursor, bool) or cursor < 0):
            return {"type": "client_response", "status": "error",
                    "error": "scan cursor must be a "
                             "non-negative integer"}
        match = msg.get("match")
        if match is not None and not isinstance(match, str):
            return {"type": "client_response", "status": "error",
                    "error": "scan match must be a string"}
        count = msg.get("count")
        if count is None:
            count = SCAN_DEFAULT_COUNT
        if (not isinstance(count, int) or isinstance(count, bool)
                or count < 1 or count > SCAN_MAX_COUNT):
            return {"type": "client_response", "status": "error",
                    "error": "scan count must be an integer "
                             f"between 1 and {SCAN_MAX_COUNT}"}
        key_type = msg.get("key_type")
        if key_type is not None and key_type not in (
                "string", "hash", "list", "set", "zset",
                "stream"):
            return {"type": "client_response", "status": "error",
                    "error": "scan key_type must be one of "
                             "string, hash, list, set, zset, "
                             "stream"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(keyscan=True,
                                keyscan_cursor=cursor,
                                keyscan_match=match,
                                keyscan_count=count,
                                keyscan_type=key_type,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_randomkey(self, msg: dict) -> dict:
        """Serve one key picked uniformly from the keyspace, or
        None when it is empty — Redis RANDOMKEY (v0.167.0).
        This is a data read, not a replicated write and not
        node-local introspection: the pick is a fact about the
        replicated keyspace, so it rides the same
        ReadIndex/lease path as ``dbsize`` / ``scan`` — one
        leadership confirmation and one apply wait, the key
        drawn from the committed state as of the read index
        the reply names, exactly as linearizable (the named
        key existed at that index; a delete committed after
        it can still remove the key before a following get),
        a session read carrying the same watermark a get
        would, and a stale pick served from a follower lease.
        The randomness is the serving node's alone and is
        never replicated: nothing is appended, so two picks
        at the same read index can name different keys, which
        is the command. The reply carries ``randomkey`` plus
        the same ``read_index`` / ``read_term`` a single read
        carries. RANDOMKEY takes no arguments, as in Redis;
        an extra field beyond the read's own session fields
        is a client error. Not a pipeline op: the pipeline
        carries writes only."""
        if set(msg) - {"type", "op", "client_id",
                       "min_commit_index", "session_term",
                       "stale_ok"}:
            return {"type": "client_response", "status": "error",
                    "error": "randomkey takes no arguments"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(randomkey=True,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_memory(self, msg: dict) -> dict:
        """Serve a memory query: the approximate bytes one
        key occupies — Redis MEMORY USAGE (v0.170.0), None
        when the key does not exist — or the keyspace-wide
        roll-up of those estimates, Redis MEMORY STATS
        (v0.171.0), in the reply's ``memory_stats`` field,
        or advice derived from those estimates, Redis
        MEMORY DOCTOR (v0.172.0), in the reply's
        ``memory_doctor`` field.
        All three are data reads, not node-local introspection
        like INFO: which keys and values are measured is a
        fact about the replicated keyspace, so they ride
        the same ReadIndex/lease path as ``object`` /
        ``dbsize`` — one leadership confirmation and one
        apply wait, the values measured being the committed
        ones as of the read index the reply names, exactly
        as linearizable, a session read carrying the same
        watermark a get would, and a stale read served
        from a follower lease. The byte figures themselves
        are the serving node's estimates of its own
        representation (see ``KVStore.memory_usage`` /
        ``KVStore.memory_stats`` /
        ``KVStore.memory_doctor``): the key/value/deadline
        parts agree on every node at that index, the local
        access-metadata entries can differ, as Redis
        replicas' figures can. USAGE takes a key and an
        optional samples count; STATS and DOCTOR take neither — a
        key or samples count with either, another
        subcommand, a missing or non-string key, a samples
        count that is not a non-negative integer, or an
        extra field beyond the query's own and the read's
        session fields is a client error, validated here
        before anything is served. ``samples`` (Redis's
        SAMPLES, default 5) is accepted but cannot change
        the USAGE answer: values are flat blobs, always
        measured whole. Not a pipeline op: the pipeline
        carries writes only."""
        if set(msg) - {"type", "op", "sub", "key", "samples",
                       "client_id", "min_commit_index",
                       "session_term", "stale_ok"}:
            return {"type": "client_response", "status": "error",
                    "error": "memory takes a subcommand and "
                             "its arguments only"}
        sub = msg.get("sub")
        if (not isinstance(sub, str)
                or sub.upper() not in ("USAGE", "STATS",
                                       "DOCTOR")):
            return {"type": "client_response", "status": "error",
                    "error": "memory subcommand must be USAGE, "
                             "STATS, or DOCTOR"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        if sub.upper() in ("STATS", "DOCTOR"):
            if "key" in msg or "samples" in msg:
                return {"type": "client_response",
                        "status": "error",
                        "error": f"memory {sub.lower()} takes "
                                 "no key or samples"}
            return self._serve_read(
                memory_stats=sub.upper() == "STATS",
                memory_doctor=sub.upper() == "DOCTOR",
                min_index=min_index,
                session_term=session_term,
                stale_ok=bool(msg.get("stale_ok")))
        key = msg.get("key")
        if not isinstance(key, str):
            return {"type": "client_response", "status": "error",
                    "error": "memory usage takes a key"}
        samples = msg.get("samples", 5)
        if (not isinstance(samples, int)
                or isinstance(samples, bool) or samples < 0):
            return {"type": "client_response", "status": "error",
                    "error": "memory usage samples must be a "
                             "non-negative integer"}
        return self._serve_read(memory_key=key,
                                memory_samples=samples,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_flushdb(self, msg: dict) -> dict:
        """Serve a keyspace clear: remove every key as one
        replicated log entry — Redis FLUSHDB (v0.165.0). This
        is a write, not node-local introspection: it rides the
        same write path as a ``del`` (group-commit batching,
        dedup by session id — a retry returns the first
        attempt's removed count instead of flushing keys
        written since — and the response's log index/term
        advancing a session's watermark), so every replica
        empties at the same log position and a follower
        redirects to the leader instead of clearing only
        itself. The reply carries ``flushdb``, how many keys
        the entry removed at its position (Redis answers
        plain OK; the count is decided at apply time). There
        is one database here, so FLUSHDB is the whole store;
        the log, snapshots, membership, and dedup table are
        untouched. FLUSHDB takes no arguments — Redis's
        ASYNC/SYNC modifier is not offered, since the state
        machine empties synchronously at apply time on every
        replica — so an extra field beyond the write's own
        session fields is a client error and appends nothing.
        It is a pipeline op, like every other write."""
        if set(msg) - {"type", "op", "client_id", "request_id"}:
            return {"type": "client_response", "status": "error",
                    "error": "flushdb takes no arguments"}
        command: dict = {"op": "flushdb"}
        for field in ("client_id", "request_id"):
            if msg.get(field):
                command[field] = msg[field]
        return self._submit_write(command)

    def _on_del(self, msg: dict) -> dict:
        """Serve a delete: remove the named keys as one
        replicated log entry and answer how many went —
        Redis DEL key [key ...] (v0.169.0). This is a write
        like ``unlink`` / ``flushdb``: group-commit
        batching, dedup by session id (a retry returns the
        first attempt's count instead of deleting keys
        recreated since), and the response's log index/term
        advancing a session's watermark, so every replica
        removes the same keys at the same log position and
        a follower redirects to the leader. The reply
        carries ``del``, how many actually went (a missing
        key counts 0, a key named twice counts once, as in
        Redis), decided at apply time. Keys ride in
        ``keys``, a list of 1 to MAX_MGET_KEYS strings —
        the same cap as an exists batch, so one frame and
        one log entry stay bounded. The pre-v0.169.0 form,
        one ``key``, is still accepted and normalized to a
        one-element ``keys`` in the log entry, so an old
        client keeps working and now gets its 1 or 0;
        naming both, neither, a non-string key, a bad list,
        or an extra field beyond the write's own session
        fields is a client error and appends nothing. It
        is a pipeline op, like every other write."""
        if set(msg) - {"type", "op", "key", "keys",
                       "client_id", "request_id"}:
            return {"type": "client_response", "status": "error",
                    "error": "del takes keys only"}
        if ("key" in msg) == ("keys" in msg):
            return {"type": "client_response", "status": "error",
                    "error": "del takes a key or a list of keys"}
        if "key" in msg:
            if not isinstance(msg["key"], str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "del takes a string key"}
            keys = [msg["key"]]
        else:
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > MAX_MGET_KEYS
                    or not all(isinstance(k, str) for k in keys)):
                return {"type": "client_response",
                        "status": "error",
                        "error": "del takes a list of 1-"
                                 f"{MAX_MGET_KEYS} keys"}
        command: dict = {"op": "del", "keys": list(keys)}
        for field in ("client_id", "request_id"):
            if msg.get(field):
                command[field] = msg[field]
        return self._submit_write(command)

    def _on_unlink(self, msg: dict) -> dict:
        """Serve a multi-key delete: remove the named keys as
        one replicated log entry and answer how many went —
        Redis UNLINK (v0.168.0). This is a write, like
        ``del`` / ``flushdb``: it rides the same write path
        (group-commit batching, dedup by session id — a retry
        returns the first attempt's count instead of
        unlinking keys recreated since — and the response's
        log index/term advancing a session's watermark), so
        every replica removes the same keys at the same log
        position and a follower redirects to the leader
        instead of deleting only locally. Redis reclaims the
        memory asynchronously; here the values drop
        synchronously at apply time on every replica, which
        is the observable semantics — the keys are gone at
        the entry's position and the reply's ``unlink`` count
        is exact (a missing key counts 0, a key named twice
        counts once). Keys are a list of 1 to MAX_MGET_KEYS
        strings — the same cap as an exists batch, so one
        frame and one log entry stay bounded — validated
        here, and an extra field beyond the write's own
        session fields is a client error; either appends
        nothing. It is a pipeline op, like every other
        write."""
        if set(msg) - {"type", "op", "keys", "client_id",
                       "request_id"}:
            return {"type": "client_response", "status": "error",
                    "error": "unlink takes keys only"}
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > MAX_MGET_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "unlink takes a list of 1-"
                             f"{MAX_MGET_KEYS} keys"}
        command: dict = {"op": "unlink", "keys": list(keys)}
        for field in ("client_id", "request_id"):
            if msg.get(field):
                command[field] = msg[field]
        return self._submit_write(command)

    def _on_touch(self, msg: dict) -> dict:
        """Serve a touch count: how many of the named keys
        exist — Redis TOUCH, a key named twice counting twice
        — answered from the same ReadIndex/lease path as an
        ``exists``, not the write path. In Redis TOUCH also
        updates each key's LRU clock; here it notes the
        access in the serving node's local access metadata
        (OBJECT IDLETIME/FREQ), which is likewise local and
        never replicated (Redis marks the command readonly),
        so there is no replicated state a log entry would
        update, and the count is served as the read it is:
        one leadership confirmation and one
        apply wait for the whole batch, the count reflecting
        the committed state as of the read index it names,
        exactly as linearizable, a session read carrying the
        same watermark a get would, and a stale read served
        from a follower lease. The reply carries ``touch``
        plus the same ``read_index`` / ``read_term`` a single
        read carries. Keys are a list of 1 to MAX_MGET_KEYS
        strings — the same cap as an exists, for the same
        reason — validated here, so a malformed request is a
        client error, not a count of nonsense; the store
        validates them itself too."""
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > MAX_MGET_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "touch takes a list of 1-"
                             f"{MAX_MGET_KEYS} keys"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(touch_keys=keys,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_set_algebra(self, msg: dict, op: str) -> dict:
        """Serve a set intersection / union / difference: the
        members present in every source, in any source, or in
        the first source and no later one, sorted — Redis
        SINTER / SUNION / SDIFF — through the same
        ReadIndex/lease path as a ``get``, so the members
        reflect the committed state as of the read index it
        names, exactly as linearizable, and a session read
        carries the same watermark a get would. The sources
        are a non-empty list of at most SET_ALGEBRA_MAX_KEYS
        string keys — the same cap as a zdiff, for the same
        reason — validated here, so a malformed request is a
        client error, not a list of nonsense; the store
        validates them itself too. A missing source counts as
        an empty set and a non-set source is a client error,
        both decided at serve time (see _serve_read)."""
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > SET_ALGEBRA_MAX_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": f"{op} takes a list of 1-"
                             f"{SET_ALGEBRA_MAX_KEYS} keys"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(set_algebra_op=op,
                                set_algebra_keys=keys,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_zdiff(self, msg: dict) -> dict:
        """Serve a sorted-set difference: the members of the
        first source held by no later source, with their scores
        from the first source — Redis ZDIFF, the read-only
        counterpart of zdiffstore — through the same
        ReadIndex/lease path as a ``get``, so the members
        reflect the committed state as of the read index it
        names, exactly as linearizable, and a session read
        carries the same watermark a get would. The sources are
        a non-empty list of at most ZUNIONSTORE_MAX_KEYS string
        keys — the same cap as a zdiffstore, for the same
        reason — and ``withscores`` must be a bool when one is
        given, so a malformed difference is a client error, not
        a list of nonsense; the store validates the keys itself
        too, so a hand-built request is an error there as well.
        A missing source counts as an empty set and a plain
        string source is a client error, both decided at serve
        time (see _serve_read)."""
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > ZUNIONSTORE_MAX_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "zdiff takes a list of 1-"
                             f"{ZUNIONSTORE_MAX_KEYS} keys"}
        withscores = msg.get("withscores", False)
        if not isinstance(withscores, bool):
            return {"type": "client_response", "status": "error",
                    "error": "zdiff withscores must be a bool"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(zdiff_keys=keys,
                                zdiff_withscores=withscores,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_zcombine(self, msg: dict, op: str) -> dict:
        """Serve a sorted-set union / intersection: the combined
        members of the sources, scores weighted and aggregated
        exactly as zunionstore / zinterstore combine them —
        Redis ZUNION / ZINTER, the read-only counterparts —
        through the same ReadIndex/lease path as a ``get``, so
        the members reflect the committed state as of the read
        index it names, exactly as linearizable, a session read
        carries the same watermark a get would, and a stale read
        is served from a follower lease like a stale ``get``.
        Keys (1 to ZUNIONSTORE_MAX_KEYS strings), weights (one
        finite number per key when given), aggregate (SUM / MIN
        / MAX, case-insensitive, normalized to upper case), and
        withscores (a bool) are validated here, so a malformed
        request is a client error, not a list of nonsense; the
        store validates them itself too. A missing source
        counts as an empty set and a plain-string source is a
        client error, both decided at serve time."""
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > ZUNIONSTORE_MAX_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": f"{op} takes a list of 1-"
                             f"{ZUNIONSTORE_MAX_KEYS} keys"}
        weights = msg.get("weights")
        if weights is not None:
            if (not isinstance(weights, list)
                    or len(weights) != len(keys)
                    or any(not isinstance(w, (int, float))
                           or isinstance(w, bool)
                           or not math.isfinite(w)
                           for w in weights)):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} weights must be a list "
                                 "of one finite weight per key"}
            weights = [float(w) for w in weights]
        aggregate = msg.get("aggregate", "SUM")
        if (not isinstance(aggregate, str)
                or aggregate.upper() not in ("SUM", "MIN", "MAX")):
            return {"type": "client_response", "status": "error",
                    "error": f"{op} aggregate must be SUM, MIN, "
                             "or MAX"}
        withscores = msg.get("withscores", False)
        if not isinstance(withscores, bool):
            return {"type": "client_response", "status": "error",
                    "error": f"{op} withscores must be a bool"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(zcombine_op=op,
                                zcombine_keys=keys,
                                zcombine_weights=weights,
                                zcombine_aggregate=aggregate.upper(),
                                zcombine_withscores=withscores,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_zintercard(self, msg: dict) -> dict:
        """Serve a sorted-set intersection cardinality: how many
        members are present in every source, capped by ``limit``
        when one is given (0, the default, means no limit) —
        Redis ZINTERCARD, the counting counterpart of zinter —
        through the same ReadIndex/lease path as a ``get``, so
        the count reflects the committed state as of the read
        index it names, exactly as linearizable, a session read
        carries the same watermark a get would, and a stale read
        is served from a follower lease like a stale ``get``.
        Keys (1 to ZUNIONSTORE_MAX_KEYS strings, the same cap as
        a zinter) and limit (a non-negative integer, a bool is
        not one) are validated here, so a malformed request is a
        client error, not a count of nonsense; the store
        validates them itself too. A missing source counts as an
        empty set and a plain-string source is a client error,
        both decided at serve time."""
        keys = msg.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > ZUNIONSTORE_MAX_KEYS
                or not all(isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "zintercard takes a list of 1-"
                             f"{ZUNIONSTORE_MAX_KEYS} keys"}
        limit = msg.get("limit", 0)
        if (not isinstance(limit, int) or isinstance(limit, bool)
                or limit < 0):
            return {"type": "client_response", "status": "error",
                    "error": "zintercard limit must be a "
                             "non-negative integer "
                             "(0 means no limit)"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(zintercard_keys=keys,
                                zintercard_limit=limit,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_mset(self, msg: dict) -> dict:
        """Serve a multi-set: many key/value pairs in one request,
        appended as ONE log entry and applied atomically at that
        entry's position — a read after it commits sees every pair,
        never a prefix. It rides the same write path as a single
        ``set`` (group-commit batching, dedup by session id, the
        response's log index/term), so a retry with the same
        session id returns the first attempt's result instead of
        appending a second entry, and a session's watermark
        advances to this entry exactly as for a single write. The
        batch is capped at MAX_MSET_PAIRS so one frame — and one
        log entry — stays bounded. With ``ttl_entries`` the batch
        carries one deadline for every pair — this entry's index
        + the TTL — so the whole batch expires together at one
        log position, exactly like a single ``set`` with a TTL;
        without it every pair loses any deadline it had, like a
        plain set. The TTL is validated here, on the leader,
        before the command is ever logged, with the same bounds
        as a single set's (an integer 1..TTL_MAX_ENTRIES)."""
        pairs = msg.get("pairs")
        if (not isinstance(pairs, list) or not pairs
                or len(pairs) > MAX_MSET_PAIRS
                or not all(isinstance(p, (list, tuple)) and len(p) == 2
                           and isinstance(p[0], str)
                           and isinstance(p[1], str) for p in pairs)):
            return {"type": "client_response", "status": "error",
                    "error": "mset takes a list of 1-"
                             f"{MAX_MSET_PAIRS} [key, value] pairs"}
        command: dict = {"op": "mset",
                         "pairs": [[k, v] for k, v in pairs]}
        ttl = msg.get("ttl_entries")
        if ttl is not None:
            if (not isinstance(ttl, int) or isinstance(ttl, bool)
                    or ttl < 1 or ttl > TTL_MAX_ENTRIES):
                return {"type": "client_response", "status": "error",
                        "error": "ttl_entries must be an integer "
                                 f"between 1 and {TTL_MAX_ENTRIES}"}
            command["ttl_entries"] = ttl
        for field in ("client_id", "request_id"):
            if msg.get(field):
                command[field] = msg[field]
        return self._submit_write(command)

    def _on_msetnx(self, msg: dict) -> dict:
        """Serve an atomic multi-key set-if-none-exist, Redis
        MSETNX (v0.148.0): many key/value pairs in one request,
        appended as ONE log entry. Whether the batch writes is
        decided at apply time, at that entry's position — if
        any named key already exists there, nothing is written
        and the reply carries ``msetnx`` 0; otherwise every
        pair is set and it carries 1 — so the leader only
        validates the shape here (the same 1-MAX_MSET_PAIRS
        ``[key, value]`` string pairs an ``mset`` takes) and
        never pre-checks existence against its own state,
        which a concurrent write could invalidate before the
        entry commits. It rides the same write path as
        ``mset`` (group-commit batching, dedup by session id —
        a retry returns the first attempt's 1 or 0 instead of
        re-deciding against keys the first attempt itself
        created — and the response's log index/term). Unlike
        this repo's ``mset`` it carries no TTL, as in Redis:
        a ``ttl_entries`` field is a client error rather than
        silently ignored, so nobody believes the batch will
        expire when it will not."""
        pairs = msg.get("pairs")
        if (not isinstance(pairs, list) or not pairs
                or len(pairs) > MAX_MSET_PAIRS
                or not all(isinstance(p, (list, tuple)) and len(p) == 2
                           and isinstance(p[0], str)
                           and isinstance(p[1], str) for p in pairs)):
            return {"type": "client_response", "status": "error",
                    "error": "msetnx takes a list of 1-"
                             f"{MAX_MSET_PAIRS} [key, value] pairs"}
        if msg.get("ttl_entries") is not None:
            return {"type": "client_response", "status": "error",
                    "error": "msetnx takes no ttl_entries "
                             "(Redis MSETNX carries no TTL)"}
        command: dict = {"op": "msetnx",
                         "pairs": [[k, v] for k, v in pairs]}
        for field in ("client_id", "request_id"):
            if msg.get(field):
                command[field] = msg[field]
        return self._submit_write(command)

    def _on_keys(self, msg: dict) -> dict:
        """Serve a key enumeration: every key in the applied state
        machine, sorted, optionally restricted to a prefix and to
        keys strictly after ``start_after``, capped at
        MAX_KEYS_SCAN. It rides the same ReadIndex/lease path as
        ``get`` and ``mget`` — one leadership confirmation and one
        apply wait — so a scan is exactly as linearizable as a
        single read: it reflects the committed state as of the
        read index it names, never a half-applied prefix. The reply
        carries ``keys`` (the matching keys in sorted order, at most
        ``limit`` of them), ``truncated`` (True when more keys
        matched than the limit returned), ``next_start_after`` (the
        last key returned when truncated, else None — pass it back
        as ``start_after`` to fetch the next page), and the same
        ``read_index`` / ``read_term`` a session uses to advance
        its read watermark. ``start_after`` is an exclusive lower
        bound on the sorted key order, not a page number: resuming
        with the last key returned starts the next page exactly
        after it. Each page is linearizable on its own, but the
        enumeration as a whole is not a snapshot — a key written
        or deleted between pages can be missed, or (if it sorts
        ahead of the cursor) appear in a later page."""
        prefix = msg.get("prefix") or ""
        if not isinstance(prefix, str):
            return {"type": "client_response", "status": "error",
                    "error": "keys prefix must be a string"}
        start_after = msg.get("start_after")
        if start_after is not None and not isinstance(start_after, str):
            return {"type": "client_response", "status": "error",
                    "error": "keys start_after must be a string"}
        limit = msg.get("limit")
        if limit is None:
            limit = MAX_KEYS_SCAN
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            return {"type": "client_response", "status": "error",
                    "error": "keys limit must be an integer"}
        if isinstance(msg.get("limit"), bool) or limit < 1 \
                or limit > MAX_KEYS_SCAN:
            return {"type": "client_response", "status": "error",
                    "error": "keys limit must be between 1 and "
                             f"{MAX_KEYS_SCAN}"}
        min_index, session_term, error = self._parse_read_params(msg)
        if error is not None:
            return error
        return self._serve_read(scan_prefix=prefix, scan_limit=limit,
                                scan_start_after=start_after,
                                min_index=min_index,
                                session_term=session_term,
                                stale_ok=bool(msg.get("stale_ok")))

    def _on_client(self, msg: dict) -> dict:
        """Time every client op (v0.176.0) and record the
        sample for status / INFO commandstats, then answer
        exactly as the dispatch did. Every outcome counts —
        ok, error, and not_leader redirect alike, with
        errors also counting as failed_calls — because the
        node spent the time either way; every non-ok
        outcome also counts under its errorstats kind
        (v0.184.0, see _error_kind), redirects, timeouts,
        and apply-time failures included, though those
        are not failed_calls. An exception is
        recorded as failed, kind ``exception``, and
        re-raised untouched. A
        pipeline is one call: its inner writes are not
        timed separately."""
        started = time.perf_counter()
        failed = False
        error_kind = None
        try:
            reply = self._on_client_dispatch(msg)
            failed = (isinstance(reply, dict)
                      and reply.get("status") == "error")
            error_kind = self._error_kind(reply)
            return reply
        except BaseException:
            failed = True
            error_kind = "exception"
            raise
        finally:
            self._record_op_latency(
                msg.get("op"),
                int((time.perf_counter() - started) * 1_000_000),
                failed, error_kind=error_kind)

    def _on_client_dispatch(self, msg: dict) -> dict:
        op = msg.get("op")
        if op in ("add_server", "remove_server",
                  "add_learner", "remove_learner",
                  "promote_learner"):
            return self._on_membership_request(msg)
        if op in ("info", "role", "ping", "echo", "time",
                  "lastsave", "bgsave", "save",
                  "bgrewriteaof", "latency"):
            # Node-local introspection: no redirect, and a
            # removed node still answers for itself.
            if op == "info":
                return self._on_info(msg)
            if op == "role":
                return self._on_role(msg)
            if op == "time":
                return self._on_time(msg)
            if op == "lastsave":
                return self._on_lastsave(msg)
            if op == "bgsave":
                return self._on_bgsave(msg)
            if op == "save":
                return self._on_save(msg)
            if op == "bgrewriteaof":
                return self._on_bgrewriteaof(msg)
            if op == "latency":
                return self._on_latency(msg)
            return self._on_ping_echo(msg, op)
        if op in ("wait", "waitaof"):
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return (self._on_wait(msg) if op == "wait"
                    else self._on_waitaof(msg))
        if op == "mget":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_mget(msg)
        if op == "exists":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_exists(msg)
        if op == "dbsize":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_dbsize(msg)
        if op == "bigkeys":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_bigkeys(msg)
        if op == "memkeys":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_memkeys(msg)
        if op == "hotkeys":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_hotkeys(msg)
        if op == "scan":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_scan(msg)
        if op == "randomkey":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_randomkey(msg)
        if op == "memory":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_memory(msg)
        if op == "flushdb":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_flushdb(msg)
        if op == "del":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_del(msg)
        if op == "unlink":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_unlink(msg)
        if op == "touch":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_touch(msg)
        if op in ("sinter", "sunion", "sdiff"):
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_set_algebra(msg, op)
        if op == "zdiff":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_zdiff(msg)
        if op in ("zunion", "zinter"):
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_zcombine(msg, op)
        if op == "zintercard":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_zintercard(msg)
        if op == "keys":
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            return self._on_keys(msg)
        if op in ("mset", "msetnx"):
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            if op == "msetnx":
                return self._on_msetnx(msg)
            return self._on_mset(msg)
        if op == "xread":
            # Read the entries appended to one or more streams
            # after one ID per stream: [key, [[id, {field:
            # value}], ...]] pairs for every stream that has any,
            # in the order the keys were given — Redis XREAD. It
            # rides the same ReadIndex/lease path as a ``get`` —
            # one leadership confirmation, one apply wait — so the
            # entries reflect the committed state as of the read
            # index it names, exactly as linearizable, and a
            # session read carries the same watermark a get would.
            # A string key is a client error, not a list: the
            # payload carries its own "status": "error" (see
            # _serve_read), like xlen's wrongtype. The keys must
            # be a non-empty list of non-empty strings, the ids
            # one string per key — "$" (only entries after the
            # stream's top), a bare millisecond, or a full
            # "ms-seq" — and the count, when one is given, a
            # non-negative integer (a bool is not one): a bad key,
            # id, or count is a client error, not a list of
            # nonsense. The count caps how many entries one
            # stream returns, like Redis's COUNT — 0 answers
            # nothing for that stream, and no count means no cap.
            # ``block`` waits that many milliseconds for a new
            # entry when the first read finds none — 0 waits up
            # to the server's WATCH_MAX_TIMEOUT cap, like a watch
            # — and the wait happens on the leader path only (see
            # _serve_read): a stale follower-lease read answers
            # immediately with current data.
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            keys = msg.get("keys")
            ids = msg.get("ids")
            if (not isinstance(keys, list) or not keys
                    or not all(isinstance(k, str) and k
                               for k in keys)):
                return {"type": "client_response", "status": "error",
                        "error": "xread keys must be a non-empty "
                                 "list of non-empty strings"}
            if len(keys) > MAX_MGET_KEYS:
                return {"type": "client_response", "status": "error",
                        "error": "xread serves at most "
                                 f"{MAX_MGET_KEYS} streams"}
            if (not isinstance(ids, list) or len(ids) != len(keys)
                    or not all(isinstance(i, str) for i in ids)):
                return {"type": "client_response", "status": "error",
                        "error": "xread ids must be a list of one "
                                 "id per key"}
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xread count must be a "
                                 "non-negative integer"}
            block = msg.get("block")
            if block is not None and (
                    not isinstance(block, int)
                    or isinstance(block, bool) or block < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xread block must be a "
                                 "non-negative integer number of "
                                 "milliseconds"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(xread_keys=keys,
                                    xread_ids=ids,
                                    xread_count=count,
                                    xread_block_ms=block,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "xpending":
            # The pending-entries summary for one consumer group:
            # how many entries are handed out and not yet acked,
            # the smallest / largest pending ID, and the
            # per-consumer counts — Redis XPENDING, summary form.
            # It rides the same ReadIndex/lease path as a ``get``
            # — one leadership confirmation, one apply wait — so
            # the summary reflects the committed state as of the
            # read index it names, exactly as linearizable, and a
            # session read carries the same watermark a get would.
            # The group must be a non-empty string: a bad group is
            # a client error, not a summary of nonsense. Whether
            # the key or the group exists is decided at serve time,
            # like xlen's wrongtype: a missing key or group is an
            # error in the payload (see _serve_read), not a list
            # of zeros — a typo'd group name must not read as
            # "nothing pending".
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xpending group must be a non-empty "
                                 "string"}
            if (not isinstance(msg.get("key"), str)
                    or not msg.get("key")):
                return {"type": "client_response", "status": "error",
                        "error": "xpending key must be a non-empty "
                                 "string"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(xpending_key=msg.get("key"),
                                    xpending_group=group,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "xpending_entries":
            # The individual pending entries of one consumer group:
            # one dict per entry handed out and not yet acked, in
            # ID order, with who holds it, how many times it has
            # been delivered, and how long it has been idle —
            # Redis XPENDING, per-entry form. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the list reflects
            # the committed state as of the read index it names,
            # exactly as linearizable, and a session read carries
            # the same watermark a get would. The group must be a
            # non-empty string, the bounds strings, the count a
            # non-negative integer, the consumer a non-empty
            # string when one is given, and the minimum idle a
            # non-negative integer when one is given: a bad one
            # is a client error, not a list of nonsense. Whether
            # the key or the group exists is decided at serve
            # time, like xlen's wrongtype: a missing key or group
            # is an error in the payload (see _serve_read), not an
            # empty list — a typo'd group name must not read as
            # "nothing pending" — and a bad bound is the same
            # kind of error, from the store's own validation.
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xpending group must be a non-empty "
                                 "string"}
            if (not isinstance(msg.get("key"), str)
                    or not msg.get("key")):
                return {"type": "client_response", "status": "error",
                        "error": "xpending key must be a non-empty "
                                 "string"}
            start = msg.get("start", "-")
            end = msg.get("end", "+")
            if not isinstance(start, str) or not isinstance(end, str):
                return {"type": "client_response", "status": "error",
                        "error": "xpending start and end must be "
                                 "stream ID bounds"}
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xpending count must be a "
                                 "non-negative integer"}
            consumer = msg.get("consumer")
            if consumer is not None and (
                    not isinstance(consumer, str) or not consumer):
                return {"type": "client_response", "status": "error",
                        "error": "xpending consumer must be a "
                                 "non-empty string"}
            min_idle_ms = msg.get("min_idle_ms")
            if min_idle_ms is not None and (
                    not isinstance(min_idle_ms, int)
                    or isinstance(min_idle_ms, bool)
                    or min_idle_ms < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xpending min_idle_ms must be a "
                                 "non-negative integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(
                xpending_entries_key=msg.get("key"),
                xpending_entries_group=group,
                xpending_entries_start=start,
                xpending_entries_end=end,
                xpending_entries_count=count,
                xpending_entries_consumer=consumer,
                xpending_entries_min_idle_ms=min_idle_ms,
                min_index=min_index,
                session_term=session_term,
                stale_ok=bool(msg.get("stale_ok")))
        if op == "xinfo":
            # Stream introspection: XINFO STREAM (the stream
            # itself: length, top ID, group count, first / last
            # entry — or with FULL the whole stream: the summary
            # fields plus every entry still in it and the groups
            # with their pending lists and consumers), XINFO
            # GROUPS (one dict per consumer group:
            # last delivery, entries-read, lag, pending), or
            # XINFO CONSUMERS (one dict per consumer of one group:
            # pending count, idle time). It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the report
            # reflects the committed state as of the read index it
            # names, exactly as linearizable, and a session read
            # carries the same watermark a get would. The subcommand
            # is matched case-insensitively and normalized to upper
            # case before it is served, so every node reports the
            # same spelling. Whether the key or the group exists is
            # decided at serve time, like xlen's wrongtype: a
            # missing key or group is an error in the payload (see
            # _serve_read), not an empty report — a typo'd group
            # name must not read as "nothing there".
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            sub = msg.get("sub")
            if not isinstance(sub, str) or sub.upper() not in (
                    "STREAM", "GROUPS", "CONSUMERS"):
                return {"type": "client_response", "status": "error",
                        "error": "xinfo sub must be STREAM, GROUPS, "
                                 "or CONSUMERS"}
            if (not isinstance(msg.get("key"), str)
                    or not msg.get("key")):
                return {"type": "client_response", "status": "error",
                        "error": "xinfo key must be a non-empty "
                                 "string"}
            group = msg.get("group")
            if sub.upper() == "CONSUMERS" and (
                    not isinstance(group, str) or not group):
                return {"type": "client_response", "status": "error",
                        "error": "xinfo group must be a non-empty "
                                 "string"}
            full = msg.get("full", False)
            if not isinstance(full, bool):
                return {"type": "client_response", "status": "error",
                        "error": "xinfo full must be a boolean"}
            if full and sub.upper() != "STREAM":
                return {"type": "client_response", "status": "error",
                        "error": "xinfo full is only for STREAM"}
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xinfo count must be a non-negative "
                                 "integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(xinfo_key=msg.get("key"),
                                    xinfo_sub=sub.upper(),
                                    xinfo_group=group,
                                    xinfo_full=full,
                                    xinfo_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        key = msg.get("key")
        if op not in ("set", "get", "del", "cas", "ttl", "pttl",
                      "expiretime", "pexpiretime", "expire",
                      "expireat", "pexpireat", "pexpire", "persist",
                      "incr", "incrbyfloat", "setnx", "getset",
                      "append", "strlen", "type", "object",
                      "getdel", "rename", "renamenx", "copy", "dump", "sort",
                      "sort_ro",
                      "restore", "getrange", "setrange", "getex",
                      "setbit", "getbit", "bitop", "bitcount",
                      "pfadd", "pfcount",
                      "hset", "hget", "hdel", "hgetall",
                      "sadd", "smembers", "srem", "scard",
                      "sismember", "spop", "srandmember", "smove",
                      "sinterstore", "sunionstore",
                      "sdiffstore",
                      "lpush", "rpush", "lpop", "rpop", "lmpop", "blmpop", "blpop", "brpop", "lmove", "blmove", "lrem", "lset", "ltrim", "linsert",
                      "lrange", "llen", "lindex", "lpos",
                      "hlen", "hexists", "hkeys", "hvals", "hmget",
                      "hscan",
                      "geoadd", "geodist",
                      "zadd", "zrem", "zremrangebyscore",
                      "zremrangebyrank", "zremrangebylex", "zincrby", "zpopmin",
                      "zpopmax", "zmpop", "bzmpop", "bzpopmin", "bzpopmax",
                      "zrange", "zrevrange",
                      "zscore",
                      "zrank", "zrevrank", "zcard", "zrangebyscore",
                      "zrevrangebyscore", "zcount",
                      "zmscore", "zrangebylex",
                      "zrevrangebylex", "zlexcount",
                      "zrandmember",
                      "zscan",
                      "zunionstore", "zinterstore",
                      "zrangestore", "zdiffstore",
                      "xadd", "xtrim", "xdel", "xlen", "xrange",
                      "xrevrange",
                      "xgroup_create", "xreadgroup",
                      "xreadgroup_multi", "xack",
                      "xclaim", "xautoclaim",
                      "xgroup_setid", "xgroup_destroy",
                      "xgroup_delconsumer", "xgroup_createconsumer",
                      "setex", "psetex") \
                or (key is None and op not in ("xreadgroup_multi",
                                        "lmpop", "blmpop", "blpop", "brpop", "zmpop", "bzmpop",
                                        "bzpopmin", "bzpopmax")):
            # A multi-stream readgroup names its streams, not one
            # key, and a zmpop names its candidate keys in
            # "keys", so neither carries a "key" — every other op
            # must name one.
            return {"type": "client_response", "status": "error",
                    "error": "op must be set/get/del/cas/ttl/pttl/"
                             "expiretime/pexpiretime/expire/"
                             "expireat/pexpireat/pexpire/persist/"
                             "incr/incrbyfloat/setnx/getset/append/"
                             "strlen/type/object/getdel/rename/renamenx/copy/dump/sort/restore/"
                             "getrange/setrange/getex/setbit/getbit/"
                             "bitop/bitcount/"
                             "pfadd/pfcount/hset/hget/hdel/hgetall/"
                             "sadd/smembers/srem/scard/"
                             "sismember/spop/srandmember/smove/"
                             "sinterstore/sunionstore/"
                             "sdiffstore/"
                             "lpush/rpush/lpop/rpop/lmpop/blmpop/blpop/brpop/lmove/blmove/lrem/lset/ltrim/linsert/lrange/"
                             "llen/lindex/lpos/"
                             "hlen/hexists/hkeys/hvals/hmget/hscan/"
                             "geoadd/geodist/"
                             "zadd/zrem/zremrangebyscore/"
                             "zremrangebyrank/zremrangebylex/zincrby/zpopmin/"
                             "zpopmax/zmpop/bzmpop/bzpopmin/bzpopmax/"
                             "zrange/zrevrange/zscore/"
                             "zrank/zrevrank/"
                             "zcard/zrangebyscore/zrevrangebyscore/"
                             "zcount/zmscore/zrangebylex/"
                             "zrevrangebylex/zlexcount/zrandmember/"
                             "zscan/zunionstore/zinterstore/"
                             "zrangestore/zdiffstore/"
                             "xadd/xtrim/xdel/xlen/xrange/xrevrange/"
                             "xgroup_create/xreadgroup/"
                             "xreadgroup_multi/xack/"
                             "xclaim/xautoclaim/"
                             "xgroup_setid/xgroup_destroy/"
                             "xgroup_delconsumer/"
                             "xgroup_createconsumer/"
                             "setex/psetex "
                             "with a key"}
        if self._is_removed():
            return {"type": "client_response", "status": "error",
                    "error": "this node was removed from the cluster"}
        if op == "strlen":
            # A length query: the length of the string value at
            # this key, 0 for a missing key. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the length
            # reflects the committed state as of the read index
            # it names, exactly as linearizable, and a session
            # read carries the same watermark a get would.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(strlen_key=key, min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "type":
            # A type query: the type of the value at this key —
            # "none" for a missing key, else "string" / "hash" /
            # "zset" / "stream", a geo set answering "zset" and
            # a HyperLogLog "string" exactly as Redis answers —
            # Redis TYPE. It rides the same ReadIndex/lease
            # path as a ``get``, so the type reflects the
            # committed state as of the read index it names,
            # exactly as linearizable, and a session read
            # carries the same watermark a get would. The reply
            # field is ``key_type``, not ``type``: ``type``
            # already names the frame kind ("client_response")
            # in every reply this protocol sends.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(type_key=key, min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "object":
            # An object query: OBJECT IDLETIME (whole
            # seconds since this node last noted an access to
            # the key), OBJECT FREQ (its LFU counter),
            # OBJECT ENCODING (the value's internal encoding
            # name), or OBJECT REFCOUNT (how many keyspace
            # entries reference the value object — always 1
            # here, since each key owns its string outright
            # and nothing is shared), None for a missing
            # key, Redis's nil. It
            # rides the same ReadIndex/lease path as a
            # ``get`` so the key's existence is measured at
            # the read index the reply names — but the
            # access metadata itself is this node's local
            # clock, never replicated, so a stale
            # follower-lease IDLETIME/FREQ read answers from
            # that follower's clock and a leader read from
            # the leader's, and the two can honestly differ,
            # the way Redis replicas differ; the encoding
            # and the refcount are pure functions of the
            # applied value, so every node at that index
            # answers them the same. The query does not
            # count as an access. A subcommand that is not
            # IDLETIME, FREQ, ENCODING, or REFCOUNT is a
            # client error,
            # validated here before anything is served.
            sub = msg.get("sub")
            if not isinstance(sub, str) or sub.upper() not in (
                    "IDLETIME", "FREQ", "ENCODING",
                    "REFCOUNT"):
                return {"type": "client_response",
                        "status": "error",
                        "error": "object subcommand must be "
                                 "IDLETIME, FREQ, ENCODING, "
                                 "or REFCOUNT"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(object_key=key,
                                    object_sub=sub.upper(),
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "dump":
            # A serialization query: the portable payload for the
            # value at this key — Redis DUMP, in the
            # ``serialized`` field, None for a missing key. It
            # rides the same ReadIndex/lease path as a ``get``,
            # so the payload names the value as of the read
            # index it reports, exactly as linearizable, and a
            # session read carries the same watermark a get
            # would. The deadline does not ride in the payload;
            # RESTORE takes its own TTL.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(dump_key=key, min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op in ("sort", "sort_ro"):
            # An ordering query: the elements of the list /
            # members of the sorted set at this key, ordered
            # — Redis SORT, or SORT_RO (v0.141.0), its
            # read-only form: the same ordering and options,
            # but a ``store`` destination is refused outright
            # below, so this op can never reach the write
            # path or append a log entry. Without
            # ``store`` it is a read: it rides the same
            # ReadIndex/lease path as a ``get``, so the order
            # reflects the committed state as of the read index
            # it names, exactly as linearizable, and a session
            # read carries the same watermark a get would.
            # With ``store`` naming a destination key it is a
            # write instead — SORT ... STORE lands the ordered
            # result there as a list — so it falls through to
            # the write path below and is decided at apply
            # time, at its entry's position in the log, like a
            # zrangestore; the destination may be the source
            # itself. The options are validated here, on the
            # leader, before anything is served or logged —
            # by/get patterns non-empty strings (get capped,
            # since each pattern multiplies the reply), limit
            # an offset/count pair with a non-negative offset,
            # desc/alpha bare booleans, store a string key —
            # so a malformed sort is a client error, not an
            # ordering of nonsense.
            by = msg.get("by")
            if by is not None and (not isinstance(by, str)
                                   or not by):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} by must be a "
                                 "non-empty string"}
            get = msg.get("get")
            if get is not None and (
                    not isinstance(get, list)
                    or len(get) > SORT_MAX_GET_PATTERNS
                    or any(not isinstance(pat, str) or not pat
                           for pat in get)):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} get must be a list "
                                 "of at most "
                                 f"{SORT_MAX_GET_PATTERNS} "
                                 "non-empty strings"}
            limit_offset = msg.get("limit_offset")
            limit_count = msg.get("limit_count")
            if (limit_offset is None) != (limit_count is None):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} limit needs an "
                                 "offset and a count"}
            if limit_offset is not None and (
                    not isinstance(limit_offset, int)
                    or isinstance(limit_offset, bool)
                    or limit_offset < 0
                    or not isinstance(limit_count, int)
                    or isinstance(limit_count, bool)):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} limit offset must "
                                 "be a non-negative integer "
                                 "and count an integer"}
            for flag in ("desc", "alpha"):
                if flag in msg and not isinstance(msg[flag], bool):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"{op} {flag} must be "
                                     "a boolean"}
            store_key = msg.get("store")
            if op == "sort_ro" and store_key is not None:
                # Refused before anything is served or logged,
                # whatever shape the destination took: STORE
                # is the one thing SORT_RO exists to forbid,
                # so the answer names that, not a type error.
                return {"type": "client_response",
                        "status": "error",
                        "error": "sort_ro is read-only: "
                                 "STORE is not allowed"}
            if store_key is not None and (
                    not isinstance(store_key, str)
                    or not isinstance(key, str)):
                return {"type": "client_response",
                        "status": "error",
                        "error": "sort store requires a string "
                                 "key and store destination"}
            if store_key is None:
                min_index, session_term, error = \
                    self._parse_read_params(msg)
                if error is not None:
                    return error
                return self._serve_read(
                    sort_key=key, sort_by=by,
                    sort_limit_offset=limit_offset,
                    sort_limit_count=limit_count, sort_get=get,
                    sort_desc=bool(msg.get("desc")),
                    sort_alpha=bool(msg.get("alpha")),
                    min_index=min_index,
                    session_term=session_term,
                    stale_ok=bool(msg.get("stale_ok")))
            # With a store destination this is a write (sort
            # only — sort_ro refused one above and always
            # returns through the read path): fall
            # through the remaining read branches (none of
            # them matches "sort") to the write path, where
            # the command is built from the options validated
            # above.
        if op == "getrange":
            # A substring query: the characters from ``start`` to
            # ``end`` inclusive, negative indexes counting back
            # from the end, out-of-range indexes clamped — Redis
            # GETRANGE. It rides the same ReadIndex/lease path as
            # a ``get`` — one leadership confirmation, one apply
            # wait — so the substring reflects the committed state
            # as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. The bounds are validated
            # here, on the leader, before anything is served: both
            # must be integers (a bool is not one), so a malformed
            # range is a client error, not a slice of nonsense.
            # Negative bounds are legal — they count from the end
            # — and are clamped at serve time, like Redis.
            for field in ("start", "end"):
                bound = msg.get(field)
                if (not isinstance(bound, int)
                        or isinstance(bound, bool)):
                    return {"type": "client_response", "status": "error",
                            "error": f"getrange {field} must be an "
                                     "integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(getrange_key=key,
                                    getrange_start=msg["start"],
                                    getrange_end=msg["end"],
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "getbit":
            # A single bit query: the bit at ``offset`` in the
            # string value at this key — bit 0 the most
            # significant bit of the first byte — 0 when the key
            # does not exist or the offset lies past the end,
            # Redis GETBIT. It rides the same ReadIndex/lease
            # path as a ``get`` — one leadership confirmation,
            # one apply wait — so the bit reflects the committed
            # state as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. The offset is validated
            # here, on the leader, before anything is served: it
            # must be an integer (a bool is not one) and not
            # negative, so a malformed offset is a client error,
            # not a bit of nonsense. No upper cap on the read: a
            # read past the end is 0 and grows nothing, so there
            # is nothing to bound — the cap belongs to setbit,
            # which pads.
            offset = msg.get("offset")
            if (not isinstance(offset, int) or isinstance(offset, bool)
                    or offset < 0):
                return {"type": "client_response", "status": "error",
                        "error": "getbit offset must be a "
                                 "non-negative integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(getbit_key=key,
                                    getbit_offset=offset,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "bitcount":
            # A count of set bits: how many bits are 1 in the
            # string value at this key — 0 when the key does not
            # exist, Redis BITCOUNT. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the count
            # reflects the committed state as of the read index
            # it names, exactly as linearizable, and a session
            # read carries the same watermark a get would. The
            # range is validated here, on the leader, before
            # anything is served: ``start`` and ``end`` must be
            # integers (a bool is not one) and come as a pair,
            # and ``mode`` — when given — must be BYTE or BIT,
            # matched case-insensitively and normalized to upper
            # case before it is served, so every node counts the
            # same range. Negative bounds are legal — they count
            # from the end — and are clamped at serve time, like
            # a getrange. A mode with no range is a client
            # error: the mode only says how the range is read.
            start = msg.get("start")
            end = msg.get("end")
            mode = msg.get("mode")
            for field, bound in (("start", start), ("end", end)):
                if (bound is not None
                        and (not isinstance(bound, int)
                             or isinstance(bound, bool))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"bitcount {field} must be an "
                                     "integer"}
            if (start is None) != (end is None):
                return {"type": "client_response", "status": "error",
                        "error": "bitcount start and end must be "
                                 "given together"}
            if mode is not None:
                if not isinstance(mode, str):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "bitcount mode must be BYTE "
                                     "or BIT"}
                mode = mode.upper()
                if mode not in ("BYTE", "BIT"):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "bitcount mode must be BYTE "
                                     "or BIT"}
                if start is None:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "bitcount mode needs a start "
                                     "and end"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(bitcount_key=key,
                                    bitcount_start=start,
                                    bitcount_end=end,
                                    bitcount_mode=mode or "BYTE",
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "pfcount":
            # A cardinality estimate: the HyperLogLog estimate at
            # this key — 0 when the key does not exist, Redis
            # PFCOUNT. It rides the same ReadIndex/lease path as a
            # ``get`` — one leadership confirmation, one apply
            # wait — so the estimate reflects the committed state
            # as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A string key is a client
            # error, not an estimate: the payload carries its own
            # "status": "error" (see _serve_read), like getbit's
            # wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(pfcount_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "geodist":
            # A distance between two members of a geo set: the
            # haversine over the stored coordinates, in ``unit``
            # — Redis GEODIST. It rides the same ReadIndex/lease
            # path as a ``get`` — one leadership confirmation, one
            # apply wait — so the distance reflects the committed
            # state as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A plain string value is a
            # client error, not a distance: the payload carries its
            # own "status": "error" (see _serve_read), like
            # pfcount's wrongtype. The members must be strings —
            # an empty one names a real member, like Redis — so
            # only a non-string is rejected here; a member that
            # is not in the set answers None, not an error, like
            # a missing key. The unit is matched case-insensitively
            # and normalized to lower case before it is served,
            # so every node measures in the same unit.
            member1 = msg.get("member1")
            member2 = msg.get("member2")
            if not isinstance(member1, str):
                return {"type": "client_response", "status": "error",
                        "error": "geodist member1 must be a string"}
            if not isinstance(member2, str):
                return {"type": "client_response", "status": "error",
                        "error": "geodist member2 must be a string"}
            unit = msg.get("unit", "m")
            if (not isinstance(unit, str)
                    or unit.lower()
                    not in ("m", "km", "mi", "ft")):
                return {"type": "client_response", "status": "error",
                        "error": "geodist unit must be m, km, mi, "
                                 "or ft"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(geodist_key=key,
                                    geodist_member1=member1,
                                    geodist_member2=member2,
                                    geodist_unit=unit.lower(),
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "smembers":
            # Every member of a set, sorted — Redis SMEMBERS.
            # It rides the same ReadIndex/lease path as a
            # ``get``, so the members reflect the committed
            # state as of the read index it names. A non-set
            # key is a client error, not a member list: the
            # payload carries its own "status": "error" (see
            # _serve_read), like llen's wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(smembers_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "scard":
            # The size of a set — Redis SCARD — on the same
            # ReadIndex/lease path as smembers; a non-set key
            # is a client error, not a count.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(scard_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "sismember":
            # One member's presence — Redis SISMEMBER — on the
            # same ReadIndex/lease path as smembers; a non-set
            # key is a client error, not a 0. The member must
            # be a string — an empty one names a real member.
            member = msg.get("member")
            if not isinstance(member, str):
                return {"type": "client_response", "status": "error",
                        "error": "sismember member must be a string"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(sismember_key=key,
                                    sismember_member=member,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "srandmember":
            # Random member(s) of a set: one member with no
            # count — None when the key does not exist, Redis
            # SRANDMEMBER — or a list with one: a positive count
            # draws distinct members, at most the size of the
            # set, a negative count draws with replacement, and
            # 0 draws []. It rides the same ReadIndex/lease path
            # as smembers, so the draw reflects the committed
            # state as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. The draw itself happens at
            # serve time, so two identical calls may answer
            # different members, exactly as in Redis — nothing
            # is removed, so the randomness is in the read, not
            # in the log, and no entry is appended (unlike
            # spop, whose seed rides its entry). A non-set key
            # is a client error, not a member: the payload
            # carries its own "status": "error" (see
            # _serve_read), like smembers' wrongtype. The count
            # must be an integer when one is given (a bool is
            # not one), so a malformed draw is a client error,
            # not a member of nonsense; the store validates the
            # same way.
            count = msg.get("count")
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                return {"type": "client_response",
                        "status": "error",
                        "error": "srandmember count must be an "
                                 "integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(srandmember_key=key,
                                    srandmember_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "lrange":
            # A slice of a list: the elements between start and
            # stop, both inclusive, negative indexes counting
            # back from the tail — Redis LRANGE. It rides the
            # same ReadIndex/lease path as a ``get``, so the
            # elements reflect the committed state as of the
            # read index it names, exactly as linearizable, and
            # a session read carries the same watermark a get
            # would. A non-list key is a client error, not a
            # slice: the payload carries its own
            # "status": "error" (see _serve_read), like hget's
            # wrongtype. Start and stop must be integers (a
            # bool is not one) — a bad bound is a client error,
            # not a slice of nonsense; the store validates
            # them itself too.
            start = msg.get("start")
            stop = msg.get("stop")
            if (not isinstance(start, int)
                    or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lrange start and stop must "
                                 "be integers"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(lrange_key=key,
                                    lrange_start=start,
                                    lrange_stop=stop,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "llen":
            # The size of a list: the number of elements at this
            # key — 0 when the key does not exist, Redis LLEN.
            # It rides the same ReadIndex/lease path as a
            # ``get``, so the count reflects the committed state
            # as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A non-list key is a client
            # error, not a count: the payload carries its own
            # "status": "error" (see _serve_read), like lrange's
            # wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(llen_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "lindex":
            # One element of a list by index: 0 the head, -1
            # the tail, negative indexes counting back from
            # the tail — Redis LINDEX, None for a missing key
            # or an out-of-range index. It rides the same
            # ReadIndex/lease path as a ``get``, so the element
            # reflects the committed state as of the read index
            # it names, exactly as linearizable, and a session
            # read carries the same watermark a get would. A
            # non-list key is a client error, not an element:
            # the payload carries its own "status": "error"
            # (see _serve_read), like llen's wrongtype. The
            # index must be an integer (a bool is not one) — a
            # bad index is a client error; the store validates
            # it itself too.
            index = msg.get("index")
            if (not isinstance(index, int)
                    or isinstance(index, bool)):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lindex index must be an integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(lindex_key=key,
                                    lindex_index=index,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "lpos":
            # The position of an element in a list: the index
            # of the rank-th match (a negative rank searches
            # from the tail), or with count a list of up to
            # that many indexes in search order — Redis LPOS,
            # None for a missing key or no match in the single
            # form, an empty list in the count form. It rides
            # the same ReadIndex/lease path as a ``get``, so
            # the indexes reflect the committed state as of
            # the read index it names, exactly as linearizable,
            # and a session read carries the same watermark a
            # get would. A non-list key is a client error, not
            # a position: the payload carries its own
            # "status": "error" (see _serve_read), like
            # lindex's wrongtype. The element must be a string
            # (an empty one is a real element), rank a non-zero
            # integer, count and maxlen non-negative integers
            # when given (a bool is none of those) — bad
            # options are a client error; the store validates
            # them itself too. Count absent and count given
            # answer different shapes, so presence is checked
            # with ``in``, not by value.
            element = msg.get("element")
            if not isinstance(element, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lpos element must be a string"}
            rank = msg.get("rank", 1)
            if (not isinstance(rank, int)
                    or isinstance(rank, bool) or rank == 0):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lpos rank must be a "
                                 "non-zero integer"}
            count = msg.get("count") if "count" in msg else None
            if "count" in msg and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lpos count must be a "
                                 "non-negative integer"}
            maxlen = msg.get("maxlen", 0)
            if (not isinstance(maxlen, int)
                    or isinstance(maxlen, bool) or maxlen < 0):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lpos maxlen must be a "
                                 "non-negative integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(lpos_key=key,
                                    lpos_element=element,
                                    lpos_rank=rank,
                                    lpos_count=count,
                                    lpos_maxlen=maxlen,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hget":
            # One field of a hash: the value of ``field`` in the
            # hash at this key — None when the key does not exist
            # or the field is not set, Redis HGET. It rides the
            # same ReadIndex/lease path as a ``get`` — one
            # leadership confirmation, one apply wait — so the
            # field reflects the committed state as of the read
            # index it names, exactly as linearizable, and a
            # session read carries the same watermark a get would.
            # A string key is a client error, not a field: the
            # payload carries its own "status": "error" (see
            # _serve_read), like pfcount's wrongtype. The field
            # must be a string — an empty one names a real field,
            # like Redis — so only a non-string is rejected here.
            field = msg.get("field")
            if not isinstance(field, str):
                return {"type": "client_response", "status": "error",
                        "error": "hget field must be a string"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hget_key=key, hget_field=field,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hgetall":
            # Every field of a hash: the whole field map at this
            # key — an empty dict when the key does not exist,
            # Redis HGETALL. It rides the same ReadIndex/lease
            # path as a ``get`` — one leadership confirmation,
            # one apply wait — so the fields reflect the
            # committed state as of the read index it names,
            # exactly as linearizable, and a session read
            # carries the same watermark a get would. A string
            # key is a client error, not a field map: the
            # payload carries its own "status": "error" (see
            # _serve_read), like hget's wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hgetall_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hlen":
            # The size of a hash: the number of fields at this
            # key — 0 when the key does not exist, Redis HLEN.
            # It rides the same ReadIndex/lease path as a
            # ``get`` — one leadership confirmation, one apply
            # wait — so the count reflects the committed state
            # as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A string key is a client
            # error, not a count: the payload carries its own
            # "status": "error" (see _serve_read), like
            # hgetall's wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hlen_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hexists":
            # One field's presence: 1 when ``field`` is set in
            # the hash at this key, 0 otherwise — 0 when the key
            # does not exist or the field is not set, Redis
            # HEXISTS. It rides the same ReadIndex/lease path
            # as a ``get`` — one leadership confirmation, one
            # apply wait — so the answer reflects the committed
            # state as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A string key is a client
            # error, not a 0: the payload carries its own
            # "status": "error" (see _serve_read), like hget's
            # wrongtype. The field must be a string — an empty
            # one names a real field, like Redis — so only a
            # non-string is rejected here.
            field = msg.get("field")
            if not isinstance(field, str):
                return {"type": "client_response", "status": "error",
                        "error": "hexists field must be a string"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hexists_key=key,
                                    hexists_field=field,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hkeys":
            # Every field name of a hash: the field names at this
            # key, sorted — an empty list when the key does not
            # exist, Redis HKEYS. It rides the same ReadIndex/lease
            # path as a ``get`` — one leadership confirmation, one
            # apply wait — so the names reflect the committed state
            # as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A string key is a client
            # error, not a list: the payload carries its own
            # "status": "error" (see _serve_read), like hgetall's
            # wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hkeys_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hvals":
            # Every field value of a hash: the values at this key,
            # in sorted field order — an empty list when the key
            # does not exist, Redis HVALS. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the values reflect
            # the committed state as of the read index it names,
            # exactly as linearizable, and a session read carries
            # the same watermark a get would. A string key is a
            # client error, not a list: the payload carries its
            # own "status": "error" (see _serve_read), like
            # hkeys' wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hvals_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hmget":
            # The values of named fields of a hash: one value per
            # requested field, aligned with the request — None in
            # a position whose field is not set, and None in every
            # position when the key does not exist, Redis HMGET.
            # It rides the same ReadIndex/lease path as a ``get``
            # — one leadership confirmation, one apply wait — so
            # the values reflect the committed state as of the
            # read index it names, exactly as linearizable, and a
            # session read carries the same watermark a get would.
            # A string key is a client error, not a list: the
            # payload carries its own "status": "error" (see
            # _serve_read), like hget's wrongtype. The fields must
            # be a non-empty list of at most HMGET_MAX_FIELDS
            # strings — an empty list names nothing to read, and a
            # longer one would ride in one frame without bound —
            # the same cap rationale as hdel's.
            fields = msg.get("fields")
            if (not isinstance(fields, list) or not fields
                    or len(fields) > HMGET_MAX_FIELDS
                    or any(not isinstance(f, str) for f in fields)):
                return {"type": "client_response", "status": "error",
                        "error": "hmget fields must be a list of 1 to "
                                 f"{HMGET_MAX_FIELDS} strings"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hmget_key=key,
                                    hmget_fields=list(fields),
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "hscan":
            # One page of a hash: the field-value pairs from the
            # cursor on, Redis HSCAN. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the page reflects
            # the committed state as of the read index it names,
            # exactly as linearizable, and a session read carries
            # the same watermark a get would. A string key is a
            # client error, not a page: the payload carries its
            # own "status": "error" (see _serve_read), like
            # hget's wrongtype. The cursor must be a
            # non-negative integer (a bool is not one) — it is an
            # offset into the sorted field list, so 0 starts the
            # scan and a reply's cursor of 0 ends it; the match
            # must be a string glob when one is given; the count
            # is a hint for how many fields one call examines,
            # default 10, at most HSCAN_MAX_COUNT — all validated
            # here, on the leader, before anything is served, so
            # a malformed scan is a client error, not a page of
            # nonsense.
            cursor = msg.get("cursor", 0)
            if (not isinstance(cursor, int)
                    or isinstance(cursor, bool) or cursor < 0):
                return {"type": "client_response", "status": "error",
                        "error": "hscan cursor must be a "
                                 "non-negative integer"}
            match = msg.get("match")
            if match is not None and not isinstance(match, str):
                return {"type": "client_response", "status": "error",
                        "error": "hscan match must be a string"}
            count = msg.get("count")
            if count is None:
                count = HSCAN_DEFAULT_COUNT
            if (not isinstance(count, int) or isinstance(count, bool)
                    or count < 1 or count > HSCAN_MAX_COUNT):
                return {"type": "client_response", "status": "error",
                        "error": "hscan count must be an integer "
                                 f"between 1 and {HSCAN_MAX_COUNT}"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(hscan_key=key,
                                    hscan_cursor=cursor,
                                    hscan_match=match,
                                    hscan_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zrange":
            # The members of a sorted set in a range, Redis's
            # unified ZRANGE: by rank by default (``start`` /
            # ``stop`` indexes into score order — score first,
            # member name second), by score with ``by`` SCORE /
            # BYSCORE (score bounds, numbers or Redis bound
            # strings), or by lex with ``by`` LEX / BYLEX (Redis
            # lex bound strings). ``rev`` reads in reverse and,
            # like Redis, swaps the bound order for score / lex
            # (max first); ``offset`` / ``count`` are LIMIT,
            # legal only by score or lex; ``withscores`` rides
            # [member, score] pairs, never by lex. Bounds left
            # out mean the whole range in the order read (rank
            # 0..-1, score -inf..+inf, lex "-".."+", swapped
            # under REV). It rides the same ReadIndex/lease path
            # as a ``get`` — one leadership confirmation, one
            # apply wait — so the members reflect the committed
            # state as of the read index it names, exactly as
            # linearizable, a session read carries the same
            # watermark a get would, and a stale zrange is served
            # from a follower lease exactly like a stale ``get``.
            # A string key is a client error, not a list: the
            # payload carries its own "status": "error" (see
            # _serve_read), like hget's wrongtype. The option
            # shapes are checked here so a malformed range is a
            # client error, not a list of nonsense; the store
            # validates everything itself too (bound parsing
            # included), so a hand-built request is an error
            # there as well.
            by = msg.get("by", "RANK")
            if not isinstance(by, str) or by.upper() not in (
                    "RANK", "SCORE", "LEX", "BYSCORE", "BYLEX"):
                return {"type": "client_response", "status": "error",
                        "error": "zrange by must be RANK, SCORE, "
                                 "or LEX"}
            by = {"BYSCORE": "SCORE", "BYLEX": "LEX"}.get(
                by.upper(), by.upper())
            rev = msg.get("rev", False)
            if not isinstance(rev, bool):
                return {"type": "client_response", "status": "error",
                        "error": "zrange rev must be a bool"}
            withscores = msg.get("withscores", False)
            if not isinstance(withscores, bool):
                return {"type": "client_response", "status": "error",
                        "error": "zrange withscores must be a bool"}
            offset = msg.get("offset")
            count = msg.get("count")
            if offset is not None and (
                    not isinstance(offset, int)
                    or isinstance(offset, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrange offset must be an integer"}
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrange count must be an integer"}
            if by == "RANK" and (offset is not None
                                 or count is not None):
                return {"type": "client_response", "status": "error",
                        "error": "zrange LIMIT is only valid with "
                                 "BYSCORE or BYLEX"}
            if by == "LEX" and withscores:
                return {"type": "client_response", "status": "error",
                        "error": "zrange WITHSCORES is not valid "
                                 "with BYLEX"}
            defaults = {"RANK": (0, -1),
                        "SCORE": (("-inf", "+inf") if not rev
                                  else ("+inf", "-inf")),
                        "LEX": (("-", "+") if not rev
                                else ("+", "-"))}[by]
            start = msg.get("start", defaults[0])
            stop = msg.get("stop", defaults[1])
            if by == "RANK" and (
                    not isinstance(start, int)
                    or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrange start and stop must be "
                                 "integers"}
            if by == "SCORE" and any(
                    isinstance(b, bool)
                    or not isinstance(b, (str, int, float))
                    for b in (start, stop)):
                return {"type": "client_response", "status": "error",
                        "error": "zrange BYSCORE bounds must be "
                                 "numbers or strings"}
            if by == "LEX" and any(
                    not isinstance(b, str)
                    for b in (start, stop)):
                return {"type": "client_response", "status": "error",
                        "error": "zrange BYLEX bounds must be "
                                 "strings"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zrange_key=key,
                                    zrange_start=start,
                                    zrange_stop=stop,
                                    zrange_withscores=withscores,
                                    zrange_by=by,
                                    zrange_rev=rev,
                                    zrange_offset=offset,
                                    zrange_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zrevrange":
            # The members of a sorted set in a reverse score-order
            # range: the members from ``start`` to ``stop``
            # inclusive, highest score first — Redis ZREVRANGE.
            # It rides the same ReadIndex/lease path as a ``get``
            # — one leadership confirmation, one apply wait — so
            # the members reflect the committed state as of the
            # read index it names, exactly as linearizable, and a
            # session read carries the same watermark a get
            # would. A string key is a client error, not a list:
            # the payload carries its own "status": "error" (see
            # _serve_read), like zrange's wrongtype. The bounds
            # must be integers (a bool is not one) — negative
            # counts back from the end of the reversed order,
            # out-of-range bounds are clamped at serve time —
            # and ``withscores`` must be a bool when one is
            # given, so a malformed range is a client error, not
            # a list of nonsense; the store validates the bounds
            # itself too, so a hand-built request is an error
            # there as well.
            start = msg.get("start", 0)
            stop = msg.get("stop", -1)
            withscores = msg.get("withscores", False)
            if (not isinstance(start, int) or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrevrange start and stop must be "
                                 "integers"}
            if not isinstance(withscores, bool):
                return {"type": "client_response", "status": "error",
                        "error": "zrevrange withscores must be a bool"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zrevrange_key=key,
                                    zrevrange_start=start,
                                    zrevrange_stop=stop,
                                    zrevrange_withscores=withscores,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zscore":
            # One member's score: the score of ``member`` in the
            # sorted set at this key — None when the key does not
            # exist or the member is not in the set, Redis ZSCORE.
            # It rides the same ReadIndex/lease path as a ``get``
            # — one leadership confirmation, one apply wait — so
            # the score reflects the committed state as of the
            # read index it names, exactly as linearizable, and a
            # session read carries the same watermark a get would.
            # A string key is a client error, not a score: the
            # payload carries its own "status": "error" (see
            # _serve_read), like hget's wrongtype. The member must
            # be a string — an empty one names a real member, like
            # Redis — so only a non-string is rejected here.
            member = msg.get("member")
            if not isinstance(member, str):
                return {"type": "client_response", "status": "error",
                        "error": "zscore member must be a string"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zscore_key=key,
                                    zscore_member=member,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op in ("zrank", "zrevrank"):
            # One member's rank: the 0-based position of ``member``
            # in the sorted set at this key — in score order for
            # a zrank (score first, member name second, Redis
            # ZRANK), in reverse score order for a zrevrank
            # (highest score first, ties in reverse lexicographic
            # order, Redis ZREVRANK) — None when the key does not
            # exist or the member is not in the set. With
            # ``withscore`` (Redis's WITHSCORE) the reply also
            # carries the member's ``score`` beside the rank, so
            # one read answers both; a missing member answers
            # rank and score both None. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the rank reflects
            # the committed state as of the read index it names,
            # exactly as linearizable, and a session read carries
            # the same watermark a get would. A string key is a
            # client error, not a rank: the payload carries its
            # own "status": "error" (see _serve_read), like
            # zscore's wrongtype. The member must be a string —
            # an empty one names a real member, like Redis — so
            # only a non-string is rejected here, and a non-bool
            # withscore is rejected here too, before any read is
            # served, like a zrange's options.
            member = msg.get("member")
            if not isinstance(member, str):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} member must be a string"}
            withscore = msg.get("withscore", False)
            if not isinstance(withscore, bool):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} withscore must be a bool"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            if op == "zrank":
                return self._serve_read(
                    zrank_key=key, zrank_member=member,
                    zrank_withscore=withscore,
                    min_index=min_index,
                    session_term=session_term,
                    stale_ok=bool(msg.get("stale_ok")))
            return self._serve_read(
                zrevrank_key=key, zrevrank_member=member,
                zrevrank_withscore=withscore,
                min_index=min_index,
                session_term=session_term,
                stale_ok=bool(msg.get("stale_ok")))
        if op == "zcard":
            # The size of a sorted set: the number of members at
            # this key — 0 when the key does not exist, Redis
            # ZCARD. It rides the same ReadIndex/lease path as a
            # ``get`` — one leadership confirmation, one apply
            # wait — so the count reflects the committed state as
            # of the read index it names, exactly as linearizable,
            # and a session read carries the same watermark a get
            # would. A string key is a client error, not a count:
            # the payload carries its own "status": "error" (see
            # _serve_read), like hlen's wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zcard_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zrangebyscore":
            # The members of a sorted set whose scores fall in a
            # range: the members from ``min`` to ``max``
            # inclusive, in score order — score first, member
            # name second — Redis ZRANGEBYSCORE. It rides the
            # same ReadIndex/lease path as a ``get`` — one
            # leadership confirmation, one apply wait — so the
            # members reflect the committed state as of the read
            # index it names, exactly as linearizable, and a
            # session read carries the same watermark a get
            # would. A string key is a client error, not a list:
            # the payload carries its own "status": "error" (see
            # _serve_read), like zrange's wrongtype. The bounds
            # must be numbers or Redis bound strings ("-inf" /
            # "+inf" for the ends, "(N" for an exclusive bound),
            # ``withscores`` a bool when one is given, and the
            # LIMIT an integer offset and an integer-or-absent
            # count — so a malformed range is a client error,
            # not a list of nonsense; the store parses the bounds
            # itself too, so a hand-built request is an error
            # there as well.
            low = msg.get("min", "-inf")
            high = msg.get("max", "+inf")
            withscores = msg.get("withscores", False)
            offset = msg.get("offset", 0)
            count = msg.get("count")
            for field, bound in (("min", low), ("max", high)):
                if (isinstance(bound, bool)
                        or not isinstance(bound, (str, int, float))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zrangebyscore {field} must be "
                                     "a number or a bound string"}
            if not isinstance(withscores, bool):
                return {"type": "client_response", "status": "error",
                        "error": "zrangebyscore withscores must be "
                                 "a bool"}
            if (not isinstance(offset, int)
                    or isinstance(offset, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrangebyscore offset must be an "
                                 "integer"}
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                return {"type": "client_response", "status": "error",
                        "error": "zrangebyscore count must be an "
                                 "integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zrangebyscore_key=key,
                                    zrangebyscore_min=low,
                                    zrangebyscore_max=high,
                                    zrangebyscore_withscores=withscores,
                                    zrangebyscore_offset=offset,
                                    zrangebyscore_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zrevrangebyscore":
            # The members of a sorted set whose scores fall in a
            # range, highest-scored first: the members from
            # ``max`` down to ``min``, in reverse score order —
            # Redis ZREVRANGEBYSCORE, whose bounds ride max
            # first. It rides the same ReadIndex/lease path as
            # a ``get`` — one leadership confirmation, one apply
            # wait — so the members reflect the committed state
            # as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A string key is a client
            # error, not a list: the payload carries its own
            # "status": "error" (see _serve_read), like
            # zrangebyscore's wrongtype. The bounds, withscores,
            # and LIMIT are validated the same way as
            # zrangebyscore's, so a malformed range is a client
            # error, not a list of nonsense; the store parses
            # the bounds itself too, so a hand-built request is
            # an error there as well.
            high = msg.get("max", "+inf")
            low = msg.get("min", "-inf")
            withscores = msg.get("withscores", False)
            offset = msg.get("offset", 0)
            count = msg.get("count")
            for field, bound in (("max", high), ("min", low)):
                if (isinstance(bound, bool)
                        or not isinstance(bound, (str, int, float))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zrevrangebyscore {field} must "
                                     "be a number or a bound string"}
            if not isinstance(withscores, bool):
                return {"type": "client_response", "status": "error",
                        "error": "zrevrangebyscore withscores must "
                                 "be a bool"}
            if (not isinstance(offset, int)
                    or isinstance(offset, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrevrangebyscore offset must be "
                                 "an integer"}
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                return {"type": "client_response", "status": "error",
                        "error": "zrevrangebyscore count must be "
                                 "an integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zrevrangebyscore_key=key,
                                    zrevrangebyscore_max=high,
                                    zrevrangebyscore_min=low,
                                    zrevrangebyscore_withscores=withscores,
                                    zrevrangebyscore_offset=offset,
                                    zrevrangebyscore_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zcount":
            # The number of members of a sorted set whose scores
            # fall in a range: how many members sit in [``min``,
            # ``max``] — 0 when the key does not exist, Redis
            # ZCOUNT. It rides the same ReadIndex/lease path as
            # a ``get`` — one leadership confirmation, one apply
            # wait — so the count reflects the committed state
            # as of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A string key is a client
            # error, not a count: the payload carries its own
            # "status": "error" (see _serve_read), like zcard's
            # wrongtype. The bounds are validated the same way
            # as zrangebyscore's, so a malformed range is a
            # client error, not a count of nonsense; the store
            # parses the bounds itself too, so a hand-built
            # request is an error there as well.
            low = msg.get("min", "-inf")
            high = msg.get("max", "+inf")
            for field, bound in (("min", low), ("max", high)):
                if (isinstance(bound, bool)
                        or not isinstance(bound, (str, int, float))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zcount {field} must be a "
                                     "number or a bound string"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zcount_key=key,
                                    zcount_min=low,
                                    zcount_max=high,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zmscore":
            # The scores of several members of a sorted set, in
            # one call — one score per requested member, aligned
            # with the request, None where a member is not in
            # the set and None everywhere when the key does not
            # exist, Redis ZMSCORE. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the scores
            # reflect the committed state as of the read index
            # it names, exactly as linearizable, and a session
            # read carries the same watermark a get would. A
            # string key is a client error, not a list: the
            # payload carries its own "status": "error" (see
            # _serve_read), like zscore's wrongtype. The members
            # must be a non-empty list of at most
            # ZMSCORE_MAX_MEMBERS strings — an empty list names
            # nothing to read, and a longer one would ride in
            # one frame without bound — the same cap rationale
            # as hmget's.
            members = msg.get("members")
            if (not isinstance(members, list) or not members
                    or len(members) > ZMSCORE_MAX_MEMBERS
                    or any(not isinstance(m, str)
                           for m in members)):
                return {"type": "client_response", "status": "error",
                        "error": "zmscore members must be a list of 1 "
                                 f"to {ZMSCORE_MAX_MEMBERS} strings"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zmscore_key=key,
                                    zmscore_members=list(members),
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zrangebylex":
            # The members of a sorted set whose names fall in a
            # lex range: the members from ``min`` to ``max`` in
            # lexicographic order — "-" / "+" for the ends,
            # "[name" for an inclusive bound, "(name" for an
            # exclusive bound just past it — Redis ZRANGEBYLEX.
            # It rides the same ReadIndex/lease path as a ``get``
            # — one leadership confirmation, one apply wait —
            # so the members reflect the committed state as of
            # the read index it names, exactly as linearizable,
            # and a session read carries the same watermark a
            # get would. A string key is a client error, not a
            # list: the payload carries its own "status":
            # "error" (see _serve_read), like zrange's
            # wrongtype. The bounds must be strings and the
            # LIMIT an integer offset and an integer-or-absent
            # count — so a malformed range is a client error,
            # not a list of nonsense; the store parses the
            # bounds itself too, so a hand-built request is an
            # error there as well.
            low = msg.get("min", "-")
            high = msg.get("max", "+")
            offset = msg.get("offset", 0)
            count = msg.get("count")
            for field, bound in (("min", low), ("max", high)):
                if not isinstance(bound, str):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zrangebylex {field} must be "
                                     "a bound string"}
            if (not isinstance(offset, int)
                    or isinstance(offset, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrangebylex offset must be an "
                                 "integer"}
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                return {"type": "client_response", "status": "error",
                        "error": "zrangebylex count must be an "
                                 "integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zrangebylex_key=key,
                                    zrangebylex_min=low,
                                    zrangebylex_max=high,
                                    zrangebylex_offset=offset,
                                    zrangebylex_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zrevrangebylex":
            # The members of a sorted set whose names fall in a
            # lex range, highest first: the members from ``max``
            # down to ``min`` in reverse lexicographic order —
            # "-" / "+" for the ends, "[name" for an inclusive
            # bound, "(name" for an exclusive bound just past
            # it — Redis ZREVRANGEBYLEX, the bounds riding max
            # first like Redis. It rides the same ReadIndex/lease
            # path as a ``get`` — one leadership confirmation,
            # one apply wait — so the members reflect the
            # committed state as of the read index it names,
            # exactly as linearizable, and a session read
            # carries the same watermark a get would. A string
            # key is a client error, not a list: the payload
            # carries its own "status": "error" (see
            # _serve_read), like zrangebylex's wrongtype. The
            # bounds must be strings and the LIMIT an integer
            # offset and an integer-or-absent count — so a
            # malformed range is a client error, not a list of
            # nonsense; the store parses the bounds itself too,
            # so a hand-built request is an error there as well.
            high = msg.get("max", "+")
            low = msg.get("min", "-")
            offset = msg.get("offset", 0)
            count = msg.get("count")
            for field, bound in (("max", high), ("min", low)):
                if not isinstance(bound, str):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zrevrangebylex {field} must "
                                     "be a bound string"}
            if (not isinstance(offset, int)
                    or isinstance(offset, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrevrangebylex offset must be an "
                                 "integer"}
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                return {"type": "client_response", "status": "error",
                        "error": "zrevrangebylex count must be an "
                                 "integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zrevrangebylex_key=key,
                                    zrevrangebylex_max=high,
                                    zrevrangebylex_min=low,
                                    zrevrangebylex_offset=offset,
                                    zrevrangebylex_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zlexcount":
            # The number of members of a sorted set whose names
            # fall in a lex range: how many members sit in [min,
            # max] — 0 for a missing key, Redis ZLEXCOUNT — with
            # the same bound strings as zrangebylex: "-" / "+"
            # for the ends, "[name" for an inclusive bound,
            # "(name" for an exclusive bound just past it. It
            # rides the same ReadIndex/lease path as a ``get`` —
            # one leadership confirmation, one apply wait — so
            # the count reflects the committed state as of the
            # read index it names, exactly as linearizable, and
            # a session read carries the same watermark a get
            # would. A string key is a client error, not a
            # count: the payload carries its own "status":
            # "error" (see _serve_read), like zcount's
            # wrongtype. The bounds must be strings, so a
            # malformed range is a client error, not a count of
            # nonsense; the store parses the bounds itself too,
            # so a hand-built request is an error there as well.
            low = msg.get("min", "-")
            high = msg.get("max", "+")
            for field, bound in (("min", low), ("max", high)):
                if not isinstance(bound, str):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zlexcount {field} must be "
                                     "a bound string"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zlexcount_key=key,
                                    zlexcount_min=low,
                                    zlexcount_max=high,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zrandmember":
            # Random member(s) of a sorted set: one member with
            # no count — None when the key does not exist or the
            # set is empty, Redis ZRANDMEMBER — or a list with
            # one: a positive count draws distinct members, at
            # most the size of the set, a negative count draws
            # with replacement, and 0 draws []; WITHSCORES
            # rides each drawn member along with its score as a
            # [member, score] pair. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the draw reflects
            # the committed state as of the read index it names,
            # exactly as linearizable, and a session read carries
            # the same watermark a get would. The draw itself
            # happens at serve time, so two identical calls may
            # answer different members, exactly as in Redis —
            # the randomness is in the read, not in the log, so
            # no entry is appended and replicas never diverge.
            # A string key is a client error, not a member: the
            # payload carries its own "status": "error" (see
            # _serve_read), like zlexcount's wrongtype. The
            # count must be an integer when one is given, and
            # withscores needs a count, so a malformed draw is a
            # client error, not a member of nonsense; the store
            # validates the same way, so a hand-built request is
            # an error there as well.
            count = msg.get("count")
            withscores = bool(msg.get("withscores", False))
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                return {"type": "client_response",
                        "status": "error",
                        "error": "zrandmember count must be an "
                                 "integer"}
            if withscores and count is None:
                return {"type": "client_response",
                        "status": "error",
                        "error": "zrandmember withscores needs a "
                                 "count"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zrandmember_key=key,
                                    zrandmember_count=count,
                                    zrandmember_withscores=withscores,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "zscan":
            # One page of a sorted set: the [member, score]
            # pairs from the cursor on, in score order — score
            # first, member name second, the same order zrange
            # reads them in — Redis ZSCAN. It rides the same
            # ReadIndex/lease path as a ``get`` — one leadership
            # confirmation, one apply wait — so the page reflects
            # the committed state as of the read index it names,
            # exactly as linearizable, and a session read carries
            # the same watermark a get would. A string key is a
            # client error, not a page: the payload carries its
            # own "status": "error" (see _serve_read), like
            # hscan's wrongtype. The cursor must be a
            # non-negative integer (a bool is not one) — it is an
            # offset into the score-ordered member list, so 0
            # starts the scan and a reply's cursor of 0 ends it;
            # the match must be a string glob when one is given;
            # the count is a hint for how many members one call
            # examines, default 10, at most HSCAN_MAX_COUNT —
            # all validated here, on the leader, before anything
            # is served, so a malformed scan is a client error,
            # not a page of nonsense.
            cursor = msg.get("cursor", 0)
            if (not isinstance(cursor, int)
                    or isinstance(cursor, bool) or cursor < 0):
                return {"type": "client_response", "status": "error",
                        "error": "zscan cursor must be a "
                                 "non-negative integer"}
            match = msg.get("match")
            if match is not None and not isinstance(match, str):
                return {"type": "client_response", "status": "error",
                        "error": "zscan match must be a string"}
            count = msg.get("count")
            if count is None:
                count = HSCAN_DEFAULT_COUNT
            if (not isinstance(count, int) or isinstance(count, bool)
                    or count < 1 or count > HSCAN_MAX_COUNT):
                return {"type": "client_response", "status": "error",
                        "error": "zscan count must be an integer "
                                 f"between 1 and {HSCAN_MAX_COUNT}"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(zscan_key=key,
                                    zscan_cursor=cursor,
                                    zscan_match=match,
                                    zscan_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "xlen":
            # The size of a stream: the number of entries at this
            # key — 0 when the key does not exist, Redis XLEN.
            # It rides the same ReadIndex/lease path as a
            # ``get`` — one leadership confirmation, one apply
            # wait — so the count reflects the committed state as
            # of the read index it names, exactly as
            # linearizable, and a session read carries the same
            # watermark a get would. A string key is a client
            # error, not a count: the payload carries its own
            # "status": "error" (see _serve_read), like hlen's
            # wrongtype.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(xlen_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "xrange":
            # The entries in a stream in an ID range: the [id,
            # {field: value}] pairs whose IDs fall in [start,
            # end], in ID order — Redis XRANGE. It rides the
            # same ReadIndex/lease path as a ``get`` — one
            # leadership confirmation, one apply wait — so the
            # entries reflect the committed state as of the read
            # index it names, exactly as linearizable, and a
            # session read carries the same watermark a get
            # would. A string key is a client error, not a list:
            # the payload carries its own "status": "error" (see
            # _serve_read), like xlen's wrongtype. The bounds
            # must be strings — "-" , "+", a bare millisecond,
            # or "ms-seq" — and the count, when one is given, a
            # non-negative integer (a bool is not one): a bad
            # bound or count is a client error, not a list of
            # nonsense, and the store parses the bounds itself,
            # so a malformed bound is an error there too. The
            # count caps how many entries one call returns, like
            # Redis's COUNT — 0 answers an empty list, and no
            # count means no cap.
            start = msg.get("start", "-")
            end = msg.get("end", "+")
            if not isinstance(start, str):
                return {"type": "client_response", "status": "error",
                        "error": "xrange start must be a string"}
            if not isinstance(end, str):
                return {"type": "client_response", "status": "error",
                        "error": "xrange end must be a string"}
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xrange count must be a "
                                 "non-negative integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(xrange_key=key,
                                    xrange_start=start,
                                    xrange_end=end,
                                    xrange_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "xrevrange":
            # The entries in a stream in an ID range, newest
            # first: the [id, {field: value}] pairs whose IDs fall
            # in [start, end], in reverse ID order — Redis
            # XREVRANGE. The message names the range the way
            # Redis spells it: ``end`` first, then ``start``. It
            # rides the same ReadIndex/lease path as a ``get`` —
            # one leadership confirmation, one apply wait — so
            # the entries reflect the committed state as of the
            # read index it names, exactly as linearizable, and a
            # session read carries the same watermark a get
            # would. A string key is a client error, not a list:
            # the payload carries its own "status": "error" (see
            # _serve_read), like xrange's wrongtype. The bounds
            # must be strings — "-", "+", a bare millisecond,
            # or "ms-seq" — and the count, when one is given, a
            # non-negative integer (a bool is not one): a bad
            # bound or count is a client error, not a list of
            # nonsense, and the store parses the bounds itself,
            # so a malformed bound is an error there too. The
            # count caps how many entries one call returns, like
            # Redis's COUNT — 0 answers an empty list, and no
            # count means no cap — taken from the newest end.
            end = msg.get("end", "+")
            start = msg.get("start", "-")
            if not isinstance(end, str):
                return {"type": "client_response", "status": "error",
                        "error": "xrevrange end must be a string"}
            if not isinstance(start, str):
                return {"type": "client_response", "status": "error",
                        "error": "xrevrange start must be a string"}
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xrevrange count must be a "
                                 "non-negative integer"}
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(xrevrange_key=key,
                                    xrevrange_end=end,
                                    xrevrange_start=start,
                                    xrevrange_count=count,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op in ("expiretime", "pexpiretime"):
            # An absolute-deadline query: when this key dies,
            # in Unix seconds (expiretime) or milliseconds
            # (pexpiretime), Redis EXPIRETIME / PEXPIRETIME —
            # -2 the key does not exist, -1 it exists with no
            # wall-clock deadline. It rides the same
            # ReadIndex/lease path as a ``get``, so the answer
            # reflects the committed state as of the read index
            # it names, exactly as linearizable, and a session
            # read carries the same watermark a get would. The
            # reply also carries ``wall_deadline`` (the exact
            # deadline, or None) and ``deadline`` (the key's
            # log-entry deadline index, or None), so a key
            # expiring by log position — which has no Unix
            # time to report and answers -1 — still names the
            # index at which it is purged.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(
                expiretime_key=key,
                expiretime_ms=(op == "pexpiretime"),
                min_index=min_index, session_term=session_term,
                stale_ok=bool(msg.get("stale_ok")))
        if op == "pttl":
            # A remaining-wall-time query: how many more
            # wall-clock milliseconds this key has left, Redis
            # PTTL — -2 the key does not exist, -1 it exists
            # with no wall-clock deadline. It rides the same
            # ReadIndex/lease path as a ``get``, so the answer
            # reflects the committed state as of the read index
            # it names, exactly as linearizable, and a session
            # read carries the same watermark a get would. The
            # reply also carries ``wall_deadline`` (the exact
            # deadline, or None) and ``deadline`` (the key's
            # log-entry deadline index, or None), so a key
            # expiring by log position — which has no
            # wall-clock duration to report and answers -1 —
            # still names the index at which it is purged.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(pttl_key=key,
                                    min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "ttl":
            # A TTL query: how many more log entries this key has
            # left, in Redis's -2/-1 convention, plus the deadline
            # itself. It rides the same ReadIndex/lease path as a
            # ``get`` — one leadership confirmation, one apply
            # wait — so the number reflects the committed state as
            # of the read index it names, exactly as linearizable,
            # and a session read carries the same watermark a get
            # would.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            return self._serve_read(ttl_key=key, min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        if op == "get":
            # A read-your-writes session read carries the index (and
            # term) of the client's last acknowledged write; the
            # serving node waits until it has applied that far, so the
            # client never sees its own write missing — including
            # after a failover to a new leader. Plain reads send
            # neither field and behave exactly as before.
            min_index, session_term, error = self._parse_read_params(msg)
            if error is not None:
                return error
            # An explicit stale read asks to be served from any node
            # holding a fresh leader lease (see _serve_read): bounded
            # staleness, no redirect hop. Off by default — a plain
            # read stays linearizable through the leader.
            return self._serve_read(key, min_index=min_index,
                                    session_term=session_term,
                                    stale_ok=bool(msg.get("stale_ok")))
        command = {"op": op, "key": key}
        # A blocking xreadgroup's wait, when one is given: the
        # milliseconds to wait and the ID it waits on. Only a ">"
        # read can block (see the xreadgroup branch below); both
        # stay unset for every other op. A blocking multi-stream
        # readgroup waits the same way, on every ">" stream at
        # once (see the xreadgroup_multi branch below).
        xreadgroup_block_ms: int | None = None
        xreadgroup_id = ">"
        xreadgroup_multi_block_ms: int | None = None
        bzpop_timeout_s: float | None = None
        blmpop_timeout_s: float | None = None
        blpop_timeout_s: float | None = None
        blmove_timeout_s: float | None = None
        if op in ("set", "setnx", "getset", "append", "setrange",
                  "setex", "psetex"):
            command["value"] = msg.get("value")
        if op == "setnx":
            # Set-if-not-exists: the value is required, like a
            # set's — a setnx with no value names nothing to
            # write, so it is a client error and appends no log
            # entry. Whether the key already exists is decided
            # at apply time, like a CAS, not here.
            if msg.get("value") is None:
                return {"type": "client_response", "status": "error",
                        "error": "setnx requires value"}
        if op == "getset":
            # Atomically set and return the old value: the value
            # is required, like a set's — a getset with no value
            # names nothing to write, so it is a client error
            # and appends no log entry. What the old value was
            # is decided at apply time, like a CAS, not here.
            if msg.get("value") is None:
                return {"type": "client_response", "status": "error",
                        "error": "getset requires value"}
        if op == "append":
            # Append to a string value: the value is required,
            # like a set's — an append with no value names
            # nothing to append, so it is a client error and
            # appends no log entry. Whether the key holds a
            # string (and what the new length is) is decided at
            # apply time, like a CAS, not here.
            if msg.get("value") is None:
                return {"type": "client_response", "status": "error",
                        "error": "append requires value"}
        if op in ("rename", "renamenx", "copy"):
            # Move or copy a key to a new name: ``newkey`` must be a
            # string, and naming the source itself is a client
            # error — Redis answers "source and destination
            # objects are the same", not a successful no-op —
            # decided here, before anything logs, since it
            # depends only on the names. Whether the source
            # exists (and, for renamenx / copy without
            # REPLACE, whether the destination does) is decided
            # at apply time, like a CAS, not here. A copy's
            # ``replace`` is a bare flag when present — anything
            # but a boolean is a client error, like a set flag.
            newkey = msg.get("newkey")
            if not isinstance(key, str) \
                    or not isinstance(newkey, str):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} requires a string key "
                                 "and newkey"}
            if newkey == key:
                return {"type": "client_response", "status": "error",
                        "error": f"{op} source and destination "
                                 "are the same"}
            command["newkey"] = newkey
            if op == "copy" and "replace" in msg:
                if not isinstance(msg["replace"], bool):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "copy replace must be a "
                                     "boolean"}
                if msg["replace"]:
                    command["replace"] = True
        if op == "sort":
            # SORT ... STORE, the write form: the options were
            # validated in the sort branch above, before the
            # read/write split, so they ride into the command
            # as they stood — only the ones the client actually
            # gave, so the log entry names exactly the ordering
            # asked for. Whether the source holds a list /
            # sorted set
            # (and what the ordering stores) is decided at
            # apply time, like a zrangestore, not here.
            command["store"] = store_key
            if by is not None:
                command["by"] = by
            if limit_offset is not None:
                command["limit_offset"] = limit_offset
                command["limit_count"] = limit_count
            if get is not None:
                command["get"] = list(get)
            if msg.get("desc"):
                command["desc"] = True
            if msg.get("alpha"):
                command["alpha"] = True
        if op == "restore":
            # Create a key from a DUMP payload, Redis RESTORE:
            # ``serialized`` must be a payload this store minted
            # intact and ``ttl`` a count of log entries from 0
            # (no deadline) to TTL_MAX_ENTRIES — both decided
            # here, before anything logs, since they depend only
            # on the arguments; a corrupt payload is a client
            # error, never a log entry. ``replace`` is a bare
            # flag when present, like copy's. Whether the key
            # already exists (BUSYKEY without REPLACE) is
            # decided at apply time, like a CAS, not here.
            if not isinstance(key, str):
                return {"type": "client_response", "status": "error",
                        "error": "restore requires a string key"}
            serialized = msg.get("serialized")
            try:
                deserialize_value(serialized)
            except ValueError:
                return {"type": "client_response", "status": "error",
                        "error": "restore serialized is not a "
                                 "valid dump payload"}
            ttl = msg.get("ttl", 0)
            if (not isinstance(ttl, int) or isinstance(ttl, bool)
                    or ttl < 0 or ttl > TTL_MAX_ENTRIES):
                return {"type": "client_response", "status": "error",
                        "error": "restore ttl must be an integer "
                                 f"between 0 and {TTL_MAX_ENTRIES}"}
            if "replace" in msg and not isinstance(msg["replace"],
                                                   bool):
                return {"type": "client_response", "status": "error",
                        "error": "restore replace must be a boolean"}
            command["serialized"] = serialized
            command["ttl"] = ttl
            if msg.get("replace"):
                command["replace"] = True
        if op == "setrange":
            # Overwrite part of a string value: the value is
            # required, like a set's — a setrange with no value
            # names nothing to write, so it is a client error
            # and appends no log entry. The offset must be an
            # integer from 0 to SETRANGE_MAX_OFFSET: negative
            # offsets are an error (Redis rejects them), and
            # past the cap the op would pad an absurdly long
            # string with zero bytes — the cap is the same
            # scale as the TTL cap, for the same reason. Whether
            # the key holds a string (and what the new value
            # and length are) is decided at apply time, like a
            # CAS, not here.
            if msg.get("value") is None:
                return {"type": "client_response", "status": "error",
                        "error": "setrange requires value"}
            offset = msg.get("offset")
            if (not isinstance(offset, int) or isinstance(offset, bool)
                    or offset < 0 or offset > SETRANGE_MAX_OFFSET):
                return {"type": "client_response", "status": "error",
                        "error": "setrange offset must be an integer "
                                 f"between 0 and {SETRANGE_MAX_OFFSET}"}
            command["offset"] = offset
        if op == "setbit":
            # Set one bit in a string value: the bit to set must
            # be 0 or 1 — anything else names no bit — and the
            # offset must be an integer from 0 to
            # SETBIT_MAX_OFFSET: negative offsets are an error
            # (Redis rejects them), and past the cap the op
            # would pad an absurdly long string with zero bytes
            # — the cap is the same scale as the setrange cap,
            # for the same reason. Whether the key holds a byte
            # string (and what the old bit was) is decided at
            # apply time, like a CAS, not here.
            bit = msg.get("bit")
            if (not isinstance(bit, int) or isinstance(bit, bool)
                    or bit not in (0, 1)):
                return {"type": "client_response", "status": "error",
                        "error": "setbit bit must be 0 or 1"}
            offset = msg.get("offset")
            if (not isinstance(offset, int) or isinstance(offset, bool)
                    or offset < 0 or offset > SETBIT_MAX_OFFSET):
                return {"type": "client_response", "status": "error",
                        "error": "setbit offset must be an integer "
                                 f"between 0 and {SETBIT_MAX_OFFSET}"}
            command["offset"] = offset
            command["bit"] = bit
        if op == "bitop":
            # Bitwise AND / OR / XOR / NOT across string keys,
            # Redis BITOP: the destination is ``key`` (this
            # message's key), the sources ride in ``keys``. The
            # operation must be one of the four — matched
            # case-insensitively, since a client may send "and"
            # and mean AND — and is normalized to upper case
            # before it is logged, so every node applies the same
            # spelling; NOT takes exactly one source key, the
            # others one to BITOP_MAX_KEYS, so one entry never
            # carries an unbounded key list. Whether each source
            # holds a byte string (and what the result is) is
            # decided at apply time, like a CAS, not here.
            operation = msg.get("operation")
            if (not isinstance(operation, str)
                    or operation.upper()
                    not in ("AND", "OR", "XOR", "NOT")):
                return {"type": "client_response", "status": "error",
                        "error": "bitop operation must be AND, OR, "
                                 "XOR, or NOT"}
            operation = operation.upper()
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > BITOP_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                return {"type": "client_response", "status": "error",
                        "error": "bitop keys must be a list of 1 to "
                                 f"{BITOP_MAX_KEYS} strings"}
            if operation == "NOT" and len(keys) != 1:
                return {"type": "client_response", "status": "error",
                        "error": "bitop NOT takes exactly one "
                                 "source key"}
            command["operation"] = operation
            command["keys"] = list(keys)
        if op == "pfadd":
            # Add elements to a HyperLogLog: the elements must be a
            # non-empty list of at most PFADD_MAX_ELEMENTS strings
            # — an empty list names nothing to add, and a longer
            # one would ride in one frame and one log entry without
            # bound. Whether the key holds an HLL (and what the
            # estimate becomes) is decided at apply time, like a
            # CAS, not here.
            elements = msg.get("elements")
            if (not isinstance(elements, list) or not elements
                    or len(elements) > PFADD_MAX_ELEMENTS
                    or any(not isinstance(e, str) for e in elements)):
                return {"type": "client_response", "status": "error",
                        "error": "pfadd elements must be a list of "
                                 "1 to "
                                 f"{PFADD_MAX_ELEMENTS} strings"}
            command["elements"] = list(elements)
        if op == "hset":
            # Set fields in a hash: the pairs must be a non-empty
            # list of at most HSET_MAX_PAIRS [field, value] string
            # pairs — an empty list names nothing to set, and a
            # longer one would ride in one frame and one log entry
            # without bound. Whether the key holds a hash (and how
            # many fields are new) is decided at apply time, like
            # a CAS, not here.
            pairs = msg.get("pairs")
            if (not isinstance(pairs, list) or not pairs
                    or len(pairs) > HSET_MAX_PAIRS
                    or any(not isinstance(p, (list, tuple))
                           or len(p) != 2
                           or not isinstance(p[0], str)
                           or not isinstance(p[1], str)
                           for p in pairs)):
                return {"type": "client_response", "status": "error",
                        "error": "hset pairs must be a list of 1 to "
                                 f"{HSET_MAX_PAIRS} [field, value] "
                                 "string pairs"}
            command["pairs"] = [[f, v] for f, v in pairs]
        if op == "lpush":
            # Prepend elements to a list: the elements must be
            # a non-empty list of at most LPUSH_MAX_ELEMENTS
            # strings — an empty list names nothing to push,
            # and a longer one would ride in one frame and one
            # log entry without bound. Whether the key holds a
            # list (and what the new length is) is decided at
            # apply time, like a CAS, not here.
            elements = msg.get("elements")
            if (not isinstance(elements, list) or not elements
                    or len(elements) > LPUSH_MAX_ELEMENTS
                    or any(not isinstance(e, str)
                           for e in elements)):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lpush elements must be a list "
                                 "of 1 to "
                                 f"{LPUSH_MAX_ELEMENTS} strings"}
            command["elements"] = list(elements)
        if op == "sadd":
            # Add members to a set: a non-empty list of at most
            # SADD_MAX_MEMBERS strings. Whether the key holds
            # a set (and how many are new) is decided at apply
            # time, like a CAS, not here.
            members = msg.get("members")
            if (not isinstance(members, list) or not members
                    or len(members) > SADD_MAX_MEMBERS
                    or any(not isinstance(m, str)
                           for m in members)):
                return {"type": "client_response", "status": "error",
                        "error": "sadd members must be a list "
                                 "of 1 to "
                                 f"{SADD_MAX_MEMBERS} strings"}
            command["members"] = list(members)
        if op == "srem":
            # Remove members from a set: the sadd shape and cap
            # mirrored. Whether the key holds a set (and how
            # many are present) is decided at apply time.
            members = msg.get("members")
            if (not isinstance(members, list) or not members
                    or len(members) > SREM_MAX_MEMBERS
                    or any(not isinstance(m, str)
                           for m in members)):
                return {"type": "client_response", "status": "error",
                        "error": "srem members must be a list "
                                 "of 1 to "
                                 f"{SREM_MAX_MEMBERS} strings"}
            command["members"] = list(members)
        if op == "spop":
            # Remove and return random member(s) of a set: the
            # optional count must be a non-negative integer (a
            # bool is not one) — Redis rejects a negative
            # count, and a count of 0 pops nothing and answers
            # an empty list. The seed the draw will use is
            # fixed here, before the entry is logged, and rides
            # in the command itself, so every replica's apply
            # draws the same members from the set as of the
            # entry's log position — fixing it at log time
            # (rather than drawing at apply time, when
            # followers would each roll their own) is what
            # keeps the pop identical across nodes, the same
            # fix-at-log-time as a setex deadline. A retry
            # whose first attempt already applied never logs
            # again, so its fresh seed is harmless there.
            # Whether the key holds a set, and what pops, is
            # decided at apply time.
            count = msg.get("count")
            if count is not None:
                if (not isinstance(count, int)
                        or isinstance(count, bool) or count < 0):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "spop count must be a "
                                     "non-negative integer"}
                command["count"] = count
            command["seed"] = random.getrandbits(64)
        if op == "smove":
            # Move one member between sets: ``destination`` and
            # ``member`` must be strings (an empty member names
            # a real member, like a sismember's). Naming the
            # source itself is allowed — Redis answers 1 for a
            # member that is there — unlike a rename. Whether
            # either key holds a set, and whether the member is
            # present, is decided at apply time, like a CAS.
            destination = msg.get("destination")
            if not isinstance(destination, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "smove destination must be a "
                                 "string"}
            member = msg.get("member")
            if not isinstance(member, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "smove member must be a string"}
            command["destination"] = destination
            command["member"] = member
        if op in ("sinterstore", "sunionstore", "sdiffstore"):
            # Store set algebra at the destination (this
            # message's key): the sources must be a non-empty
            # list of at most SET_ALGEBRA_MAX_KEYS string keys
            # — the read forms' cap, for the same reason.
            # Whether each source holds a set (and what the
            # result holds) is decided at apply time.
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > SET_ALGEBRA_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} keys must be a list of 1 to "
                                 f"{SET_ALGEBRA_MAX_KEYS} strings"}
            command["keys"] = list(keys)
        if op == "rpush":
            # Append elements to a list: the lpush shape and cap
            # mirrored — a non-empty list of at most
            # RPUSH_MAX_ELEMENTS strings. Whether the key holds
            # a list is decided at apply time, like a CAS.
            elements = msg.get("elements")
            if (not isinstance(elements, list) or not elements
                    or len(elements) > RPUSH_MAX_ELEMENTS
                    or any(not isinstance(e, str)
                           for e in elements)):
                return {"type": "client_response",
                        "status": "error",
                        "error": "rpush elements must be a list "
                                 "of 1 to "
                                 f"{RPUSH_MAX_ELEMENTS} strings"}
            command["elements"] = list(elements)
        if op == "lpop":
            # Remove head element(s): the optional count must be
            # a non-negative integer (a bool is not one) — Redis
            # rejects a negative count, and a count of 0 pops
            # nothing and answers an empty list. Whether the key
            # holds a list, and what pops, is decided at apply
            # time, like a CAS, not here.
            count = msg.get("count")
            if count is not None:
                if (not isinstance(count, int)
                        or isinstance(count, bool) or count < 0):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "lpop count must be a "
                                     "non-negative integer"}
                command["count"] = count
        if op == "rpop":
            # Remove tail element(s): the lpop shape mirrored —
            # the optional count must be a non-negative integer
            # (a bool is not one). Whether the key holds a list,
            # and what pops, is decided at apply time, like a
            # CAS, not here.
            count = msg.get("count")
            if count is not None:
                if (not isinstance(count, int)
                        or isinstance(count, bool) or count < 0):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "rpop count must be a "
                                     "non-negative integer"}
                command["count"] = count

        if op in ("lmpop", "blmpop"):
            # Pop from the first non-empty list among several
            # keys, Redis LMPOP (BLMPOP is its blocking form,
            # v0.150.0): the keys must be a list of 1 to
            # ZUNIONSTORE_MAX_KEYS strings (the zmpop cap, so one
            # frame and one log entry stay bounded), ``where``
            # LEFT or RIGHT — matched case-insensitively and
            # normalized before logging — and the count a
            # positive integer (a bool is not one), default 1.
            # Which key pops, and whether it holds a list, is
            # decided at apply time, like a CAS. No single
            # "key": candidates ride in "keys", reply names it.
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > ZUNIONSTORE_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} takes a list of 1-"
                                 f"{ZUNIONSTORE_MAX_KEYS} keys"}
            where = msg.get("where", "LEFT")
            if (not isinstance(where, str)
                    or where.upper() not in ("LEFT", "RIGHT")):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} where must be LEFT or RIGHT"}
            count = msg.get("count", 1)
            if (not isinstance(count, int)
                    or isinstance(count, bool) or count < 1):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} count must be a positive "
                                 "integer"}
            command.pop("key", None)
            command["keys"] = list(keys)
            command["where"] = where.upper()
            command["count"] = count
            if op == "blmpop":
                # The blocking pop's timeout (seconds, Redis's
                # spelling; 0 waits up to the WATCH_MAX_TIMEOUT
                # cap) rides in the message, not the log entry:
                # it is a wait instruction for this leader, not
                # part of the deterministic apply, exactly as
                # bzmpop's does. Default 0 when omitted.
                timeout = msg.get("timeout", 0)
                if (not isinstance(timeout, (int, float))
                        or isinstance(timeout, bool)
                        or not math.isfinite(timeout)
                        or timeout < 0):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "blmpop timeout must be a "
                                     "non-negative number of "
                                     "seconds"}
                blmpop_timeout_s = float(timeout)
        if op in ("blpop", "brpop"):
            # Blocking single-element pop from the first
            # non-empty list among several keys, Redis BLPOP /
            # BRPOP (v0.153.0): the blmpop shape minus where
            # and count — the direction is fixed by the op
            # (head for blpop, tail for brpop) and exactly one
            # element pops. Keys are a list of 1 to
            # ZUNIONSTORE_MAX_KEYS strings; the timeout
            # (seconds, 0 waits up to the WATCH_MAX_TIMEOUT
            # cap) rides in the message, not the log entry,
            # exactly as blmpop's does. Which key pops, and
            # whether it holds a list, is decided at apply
            # time, like a CAS. No single "key": candidates
            # ride in "keys", reply names it.
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > ZUNIONSTORE_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} takes a list of 1-"
                                 f"{ZUNIONSTORE_MAX_KEYS} keys"}
            timeout = msg.get("timeout", 0)
            if (not isinstance(timeout, (int, float))
                    or isinstance(timeout, bool)
                    or not math.isfinite(timeout)
                    or timeout < 0):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} timeout must be a "
                                 "non-negative number of "
                                 "seconds"}
            command.pop("key", None)
            command["keys"] = list(keys)
            blpop_timeout_s = float(timeout)
        if op in ("lmove", "blmove"):
            # Move one element between lists: ``destination``
            # must be a string and ``wherefrom`` / ``whereto``
            # LEFT or RIGHT — matched case-insensitively and
            # normalized before logging, both defaulting to
            # LEFT. Naming the source itself is allowed — a
            # rotation, unlike a rename. Whether either key
            # holds a list, and which element moves, is decided
            # at apply time, like a CAS. BLMOVE is the blocking
            # form (v0.152.0): its timeout rides in the
            # message, not the log entry, exactly as blmpop's
            # does.
            if op == "blmove" and not isinstance(key, str):
                # The blocking wait peeks at the source by
                # name, so it must be a string before the
                # wait — a non-string source is a client
                # error here, appending nothing.
                return {"type": "client_response",
                        "status": "error",
                        "error": "blmove key must be a string"}
            destination = msg.get("destination")
            if not isinstance(destination, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} destination must be a "
                                 "string"}
            command["destination"] = destination
            for field in ("wherefrom", "whereto"):
                where = msg.get(field, "LEFT")
                if (not isinstance(where, str)
                        or where.upper() not in ("LEFT", "RIGHT")):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"{op} {field} must be "
                                     "LEFT or RIGHT"}
                command[field] = where.upper()
            if op == "blmove":
                # The blocking move's timeout (seconds,
                # Redis's spelling; 0 waits up to the
                # WATCH_MAX_TIMEOUT cap) rides in the message,
                # not the log entry: it is a wait instruction
                # for this leader, not part of the
                # deterministic apply. Default 0 when omitted.
                timeout = msg.get("timeout", 0)
                if (not isinstance(timeout, (int, float))
                        or isinstance(timeout, bool)
                        or not math.isfinite(timeout)
                        or timeout < 0):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "blmove timeout must be a "
                                     "non-negative number of "
                                     "seconds"}
                blmove_timeout_s = float(timeout)
        if op == "lrem":
            # Remove occurrences of an element: count is a
            # required integer of any sign (positive scans
            # from the head, negative from the tail, zero
            # removes all — Redis LREM) and element a string.
            # What is removed is decided at apply time.
            count = msg.get("count")
            if not isinstance(count, int) or isinstance(count, bool):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lrem count must be an integer"}
            element = msg.get("element")
            if not isinstance(element, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lrem element must be a string"}
            command["count"] = count
            command["element"] = element
        if op == "lset":
            # Replace an element by index: index a required
            # integer (negative counts back from the tail)
            # and element a string. Whether the key exists,
            # holds a list, and the index is in range is
            # decided at apply time, like a CAS.
            index = msg.get("index")
            if not isinstance(index, int) or isinstance(index, bool):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lset index must be an integer"}
            element = msg.get("element")
            if not isinstance(element, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "lset element must be a string"}
            command["index"] = index
            command["element"] = element
        if op == "ltrim":
            # Keep only the inclusive start..stop slice: both
            # required integers (negative counts back from the
            # tail, out-of-range clamps — Redis LTRIM). Whether
            # the key exists, holds a list, and what the slice
            # keeps is decided at apply time, like a CAS.
            start = msg.get("start")
            stop = msg.get("stop")
            if (not isinstance(start, int)
                    or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                return {"type": "client_response",
                        "status": "error",
                        "error": "ltrim start and stop must be "
                                 "integers"}
            command["start"] = start
            command["stop"] = stop
        if op == "linsert":
            # Insert before/after a pivot: position BEFORE or
            # AFTER (matched case-insensitively, normalized to
            # upper case before logging so every node applies
            # the same spelling), pivot and element strings.
            # Whether the key exists, holds a list, and contains
            # the pivot is decided at apply time, like a CAS.
            position = msg.get("position")
            if (not isinstance(position, str)
                    or position.upper() not in ("BEFORE", "AFTER")):
                return {"type": "client_response",
                        "status": "error",
                        "error": "linsert position must be "
                                 "BEFORE or AFTER"}
            pivot = msg.get("pivot")
            if not isinstance(pivot, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "linsert pivot must be a string"}
            element = msg.get("element")
            if not isinstance(element, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "linsert element must be a string"}
            command["position"] = position.upper()
            command["pivot"] = pivot
            command["element"] = element
        if op == "hdel":
            # Delete fields from a hash: the fields must be a
            # non-empty list of at most HDEL_MAX_FIELDS strings
            # — an empty list names nothing to delete, and a
            # longer one would ride in one frame and one log
            # entry without bound. Whether the key holds a hash
            # (and how many fields are actually removed, and
            # whether the last one deletes the key) is decided
            # at apply time, like a CAS, not here.
            fields = msg.get("fields")
            if (not isinstance(fields, list) or not fields
                    or len(fields) > HDEL_MAX_FIELDS
                    or any(not isinstance(f, str) for f in fields)):
                return {"type": "client_response", "status": "error",
                        "error": "hdel fields must be a list of 1 to "
                                 f"{HDEL_MAX_FIELDS} strings"}
            command["fields"] = list(fields)
        if op == "geoadd":
            # Add members with positions to a geo set: the members
            # must be a non-empty list of at most GEOADD_MAX_MEMBERS
            # [lon, lat, member] triples — longitude a finite number
            # in -180..180, latitude a finite number in
            # -85.05112878..85.05112878 (Redis's ranges), the member
            # a string — so one entry never carries an unbounded
            # member list and a bad coordinate is a client error,
            # not a log entry. Whether the key holds a geo set (and
            # how many members are new) is decided at apply time,
            # like a CAS, not here.
            members = msg.get("members")
            if (not isinstance(members, list) or not members
                    or len(members) > GEOADD_MAX_MEMBERS
                    or any(not isinstance(m, (list, tuple))
                           or len(m) != 3
                           or not isinstance(m[0], (int, float))
                           or isinstance(m[0], bool)
                           or not math.isfinite(m[0])
                           or m[0] < GEO_LON_MIN or m[0] > GEO_LON_MAX
                           or not isinstance(m[1], (int, float))
                           or isinstance(m[1], bool)
                           or not math.isfinite(m[1])
                           or m[1] < GEO_LAT_MIN or m[1] > GEO_LAT_MAX
                           or not isinstance(m[2], str)
                           for m in members)):
                return {"type": "client_response", "status": "error",
                        "error": "geoadd members must be a list of "
                                 f"1 to {GEOADD_MAX_MEMBERS} "
                                 "[lon, lat, member] triples with "
                                 "lon in -180..180 and lat in "
                                 "-85.05112878..85.05112878"}
            command["members"] = [[float(m[0]), float(m[1]), m[2]]
                                  for m in members]
        if op == "zadd":
            # Add members with scores to a sorted set: the pairs
            # must be a non-empty list of at most ZADD_MAX_MEMBERS
            # [member, score] pairs — the member a string, the
            # score a finite number (a bool is not one) — an empty
            # list names nothing to add, and a longer one would
            # ride in one frame and one log entry without bound.
            # Whether the key holds a sorted set (and how many
            # members are new) is decided at apply time, like a
            # CAS, not here. A score is normalized to float here,
            # on the leader, before the entry is logged, so every
            # node stores the same JSON number for it.
            pairs = msg.get("pairs")
            if (not isinstance(pairs, list) or not pairs
                    or len(pairs) > ZADD_MAX_MEMBERS
                    or any(not isinstance(p, (list, tuple))
                           or len(p) != 2
                           or not isinstance(p[0], str)
                           or not isinstance(p[1], (int, float))
                           or isinstance(p[1], bool)
                           or not math.isfinite(p[1])
                           for p in pairs)):
                return {"type": "client_response", "status": "error",
                        "error": "zadd pairs must be a list of 1 to "
                                 f"{ZADD_MAX_MEMBERS} [member, score] "
                                 "pairs with a finite score"}
            command["pairs"] = [[m, float(s)] for m, s in pairs]
        if op in ("zunionstore", "zinterstore"):
            # Store the union / intersection of several sorted
            # sets at the destination (this message's key): the
            # sources must be a non-empty list of at most
            # ZUNIONSTORE_MAX_KEYS string keys, so one entry
            # never carries an unbounded key list. WEIGHTS, when
            # given, is one finite number per key (a bool is not
            # one) — normalized to float here, on the leader,
            # before the entry is logged, so every node stores
            # the same JSON number for it — and AGGREGATE, when
            # given, is SUM / MIN / MAX, matched
            # case-insensitively and normalized to upper case
            # before it is logged, so every node applies the
            # same spelling. Whether each source holds a sorted
            # set (and what the combined scores are) is decided
            # at apply time, like a CAS, not here.
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > ZUNIONSTORE_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} keys must be a list of 1 to "
                                 f"{ZUNIONSTORE_MAX_KEYS} strings"}
            weights = msg.get("weights")
            if weights is not None:
                if (not isinstance(weights, list)
                        or len(weights) != len(keys)
                        or any(not isinstance(w, (int, float))
                               or isinstance(w, bool)
                               or not math.isfinite(w)
                               for w in weights)):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"{op} weights must be a list "
                                     "of one finite weight per key"}
                weights = [float(w) for w in weights]
            aggregate = msg.get("aggregate", "SUM")
            if (not isinstance(aggregate, str)
                    or aggregate.upper() not in ("SUM", "MIN", "MAX")):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} aggregate must be SUM, MIN, "
                                 "or MAX"}
            command["keys"] = list(keys)
            if weights is not None:
                command["weights"] = weights
            command["aggregate"] = aggregate.upper()
        if op == "zrangestore":
            # Store a range of the sorted set at ``src`` at the
            # destination (this message's key): the source must
            # be a string key, BY — RANK (the default), SCORE, or
            # LEX, matched case-insensitively and normalized to
            # upper case before it is logged, so every node
            # applies the same spelling — and REV a bool. The
            # bounds parse by mode — RANK takes integer min /
            # max, SCORE numbers or Redis bound strings ("-inf"
            # / "+inf" for the ends, "(N" for an exclusive bound
            # just past N), LEX Redis bound strings ("-" / "+"
            # for the ends, "[name" / "(name") — parsed here too,
            # on the leader, before the entry is logged, with
            # the store's own parsers, so a bound that does not
            # parse is a client error, not a log entry that would
            # raise at apply time. LIMIT rides as an integer
            # offset (default 0) and an integer-or-absent count,
            # like a zrangebyscore LIMIT. Whether the source
            # holds a sorted set (and which members the range
            # holds) is decided at apply time, like a CAS, not
            # here.
            src = msg.get("src")
            if not isinstance(src, str):
                return {"type": "client_response", "status": "error",
                        "error": "zrangestore src must be a string"}
            by = msg.get("by", "RANK")
            if (not isinstance(by, str)
                    or by.upper() not in ("RANK", "SCORE", "LEX")):
                return {"type": "client_response", "status": "error",
                        "error": "zrangestore by must be RANK, "
                                 "SCORE, or LEX"}
            by = by.upper()
            rev = msg.get("rev", False)
            if not isinstance(rev, bool):
                return {"type": "client_response", "status": "error",
                        "error": "zrangestore rev must be a bool"}
            offset = msg.get("offset", 0)
            if (not isinstance(offset, int)
                    or isinstance(offset, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zrangestore offset must be an "
                                 "integer"}
            count = msg.get("count")
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                return {"type": "client_response", "status": "error",
                        "error": "zrangestore count must be an "
                                 "integer"}
            low = msg.get("min", 0 if by == "RANK" else
                          "-inf" if by == "SCORE" else "-")
            high = msg.get("max", -1 if by == "RANK" else
                           "+inf" if by == "SCORE" else "+")
            if by == "RANK":
                if (not isinstance(low, int)
                        or isinstance(low, bool)
                        or not isinstance(high, int)
                        or isinstance(high, bool)):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "zrangestore min and max must "
                                     "be integers"}
            elif by == "SCORE":
                for field, bound in (("min", low), ("max", high)):
                    if (isinstance(bound, bool)
                            or not isinstance(bound, (str, int, float))):
                        return {"type": "client_response",
                                "status": "error",
                                "error": f"zrangestore {field} must "
                                         "be a number or a bound "
                                         "string"}
                    try:
                        _parse_zscore_bound(bound)
                    except ValueError:
                        return {"type": "client_response",
                                "status": "error",
                                "error": f"zrangestore {field} is "
                                         "not a number or a bound "
                                         "string"}
            else:
                for field, bound in (("min", low), ("max", high)):
                    if not isinstance(bound, str):
                        return {"type": "client_response",
                                "status": "error",
                                "error": f"zrangestore {field} must "
                                         "be a bound string"}
                    try:
                        _parse_zlex_bound(bound)
                    except ValueError:
                        return {"type": "client_response",
                                "status": "error",
                                "error": f"zrangestore {field} is "
                                         "not a bound string"}
            command["src"] = src
            command["min"] = low
            command["max"] = high
            command["by"] = by
            command["rev"] = rev
            command["offset"] = offset
            if count is not None:
                command["count"] = count
        if op == "zdiffstore":
            # Store the difference of several sorted sets at the
            # destination (this message's key): the sources must
            # be a non-empty list of at most
            # ZUNIONSTORE_MAX_KEYS string keys — the same cap as
            # a zunionstore, for the same reason — so one entry
            # never carries an unbounded key list. Whether each
            # source holds a sorted set (and which members the
            # difference holds) is decided at apply time, like a
            # CAS, not here.
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > ZUNIONSTORE_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} keys must be a list of 1 to "
                                 f"{ZUNIONSTORE_MAX_KEYS} strings"}
            command["keys"] = list(keys)
        if op == "zrem":
            # Delete members from a sorted set: the members must
            # be a non-empty list of at most ZREM_MAX_MEMBERS
            # strings — an empty list names nothing to delete,
            # and a longer one would ride in one frame and one
            # log entry without bound. Whether the key holds a
            # sorted set (and how many members are actually
            # removed, and whether the last one deletes the key)
            # is decided at apply time, like a CAS, not here.
            members = msg.get("members")
            if (not isinstance(members, list) or not members
                    or len(members) > ZREM_MAX_MEMBERS
                    or any(not isinstance(m, str) for m in members)):
                return {"type": "client_response", "status": "error",
                        "error": "zrem members must be a list of 1 to "
                                 f"{ZREM_MAX_MEMBERS} strings"}
            command["members"] = list(members)
        if op == "zremrangebyscore":
            # Delete the members of a sorted set whose scores fall
            # in [min, max]: the bounds must be numbers or Redis
            # bound strings ("-inf" / "+inf" for the ends, "(N"
            # for an exclusive bound just past N) — the store
            # parses them itself at apply time, so they are parsed
            # here too, on the leader, before the entry is logged:
            # a bound that does not parse is a client error, not
            # a log entry that would raise at apply time. Whether
            # the key holds a sorted set (and how many members
            # are actually removed, and whether the last one
            # deletes the key) is decided at apply time, like a
            # CAS, not here.
            low = msg.get("min", "-inf")
            high = msg.get("max", "+inf")
            for field, bound in (("min", low), ("max", high)):
                if (isinstance(bound, bool)
                        or not isinstance(bound, (str, int, float))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zremrangebyscore {field} must "
                                     "be a number or a bound string"}
                try:
                    _parse_zscore_bound(bound)
                except ValueError:
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zremrangebyscore {field} is "
                                     "not a number or a bound string"}
            command["min"] = low
            command["max"] = high
        if op == "zremrangebyrank":
            # Delete the members of a sorted set from ``start``
            # to ``stop`` inclusive, in score order: both must be
            # integers (a bool is not one) — a negative index
            # counts back from the end, like zrange — and the
            # clamping is decided at apply time, like a CAS, not
            # here. Whether the key holds a sorted set (and how
            # many members are actually removed, and whether the
            # last one deletes the key) is decided at apply time,
            # like a CAS, not here.
            start = msg.get("start", 0)
            stop = msg.get("stop", -1)
            if (not isinstance(start, int) or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                return {"type": "client_response", "status": "error",
                        "error": "zremrangebyrank start and stop "
                                 "must be integers"}
            command["start"] = start
            command["stop"] = stop
        if op == "zremrangebylex":
            # Delete the members of a sorted set whose names fall
            # in [min, max]: the bounds must be Redis bound
            # strings ("-" / "+" for the ends, "[name" for an
            # inclusive bound, "(name" for an exclusive bound
            # just past it) — the store parses them itself at
            # apply time, so they are parsed here too, on the
            # leader, before the entry is logged: a bound that
            # does not parse is a client error, not a log entry
            # that would raise at apply time. Whether the key
            # holds a sorted set (and how many members are
            # actually removed, and whether the last one deletes
            # the key) is decided at apply time, like a CAS,
            # not here.
            low = msg.get("min", "-")
            high = msg.get("max", "+")
            for field, bound in (("min", low), ("max", high)):
                if not isinstance(bound, str):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zremrangebylex {field} must "
                                     "be a bound string"}
                try:
                    _parse_zlex_bound(bound)
                except ValueError:
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"zremrangebylex {field} is "
                                     "not a bound string"}
            command["min"] = low
            command["max"] = high
        if op == "zincrby":
            # Add to one member's score: the member must be a
            # string and the increment a finite number (an int
            # counts, a bool is not one) — a missing member
            # starts at 0 and a missing key is created, both
            # decided at apply time, like a CAS, not here. The
            # increment is normalized to float here, on the
            # leader, before the entry is logged, so every node
            # stores the same JSON number for it — the same
            # fix-at-log-time as a zadd score.
            member = msg.get("member")
            increment = msg.get("increment", 1.0)
            if not isinstance(member, str):
                return {"type": "client_response",
                        "status": "error",
                        "error": "zincrby member must be a string"}
            if (not isinstance(increment, (int, float))
                    or isinstance(increment, bool)
                    or not math.isfinite(increment)):
                return {"type": "client_response", "status": "error",
                        "error": "zincrby increment must be a "
                                 "finite number"}
            command["member"] = member
            command["increment"] = float(increment)
        if op in ("zpopmin", "zpopmax"):
            # Remove and return the lowest- / highest-scored
            # members: the count must be a positive integer (a
            # bool is not one), default 1 — at most that many
            # members go, fewer when the set holds fewer, and
            # which members those are is decided at apply time,
            # like a CAS, not here.
            count = msg.get("count", 1)
            if (not isinstance(count, int) or isinstance(count, bool)
                    or count < 1):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} count must be a positive "
                                 "integer"}
            command["count"] = count
        if op in ("zmpop", "bzmpop", "bzpopmin", "bzpopmax"):
            # Pop from the first non-empty sorted set among
            # several keys, Redis ZMPOP: the keys must be a
            # list of 1 to ZUNIONSTORE_MAX_KEYS strings (the
            # same cap as a zunionstore, so one frame and one
            # log entry stay bounded), ``where`` must be MIN or
            # MAX — matched case-insensitively and normalized
            # to upper case before it is logged, so every node
            # applies the same spelling — and the count must be
            # a positive integer (a bool is not one), default
            # 1. Which key is the first non-empty one (and
            # whether it holds a sorted set at all) is decided
            # at apply time, like a CAS, not here. The command
            # carries no single "key": the candidates ride in
            # "keys" and the reply names the one popped from.
            # A bzpopmin / bzpopmax (Redis BZPOPMIN / BZPOPMAX)
            # is the same pop with the direction in the op and
            # exactly one member, so it carries no where/count.
            keys = msg.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > ZUNIONSTORE_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} takes a list of 1-"
                                 f"{ZUNIONSTORE_MAX_KEYS} keys"}
            command.pop("key", None)
            command["keys"] = list(keys)
            if op in ("zmpop", "bzmpop"):
                where = msg.get("where", "MIN")
                if (not isinstance(where, str)
                        or where.upper() not in ("MIN", "MAX")):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"{op} where must be MIN or MAX"}
                count = msg.get("count", 1)
                if (not isinstance(count, int)
                        or isinstance(count, bool) or count < 1):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"{op} count must be a positive "
                                     "integer"}
                command["where"] = where.upper()
                command["count"] = count
            if op in ("bzmpop", "bzpopmin", "bzpopmax"):
                # The blocking pop's timeout (seconds, Redis's
                # spelling; 0
                # waits up to the WATCH_MAX_TIMEOUT cap) rides in
                # the message, not the log entry: it is a wait
                # instruction for this leader, not part of the
                # deterministic apply. Default 0 when omitted.
                timeout = msg.get("timeout", 0)
                if (not isinstance(timeout, (int, float))
                        or isinstance(timeout, bool)
                        or not math.isfinite(timeout)
                        or timeout < 0):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"{op} timeout must be a "
                                     "non-negative number of "
                                     "seconds"}
                bzpop_timeout_s = float(timeout)
        if op == "xadd":
            # Append one entry to a stream, Redis XADD: the pairs
            # must be a non-empty list of at most XADD_MAX_FIELDS
            # [field, value] string pairs — an empty list names
            # nothing to append, and a longer one would ride in
            # one frame and one log entry without bound — and the
            # ID must be "*" (auto-generate), "ms-seq" (explicit),
            # or "ms-*" (auto sequence), with 64-bit halves and
            # never 0-0, so a malformed ID is a client error, not
            # a log entry. Whether the key holds a stream (and
            # whether an explicit ID beats the top one) is decided
            # at apply time, like a CAS, not here. An auto ID's
            # millisecond is fixed here, on the leader, before the
            # command is ever logged — time.time() * 1000, stored
            # in the command itself, so every replica resolves the
            # same ID and a replay or a snapshot restores it
            # exactly: fixing it at log time (rather than at apply
            # time, when followers would each read their own
            # clock) is what keeps the ID identical across nodes,
            # the same fix-at-log-time as a ``setex`` deadline.
            # NOMKSTREAM rides along when present — it must be a
            # bool, True meaning refuse to create the stream — so
            # a malformed one is a client error, not a log entry.
            nomkstream = msg.get("nomkstream", False)
            if not isinstance(nomkstream, bool):
                return {"type": "client_response", "status": "error",
                        "error": "xadd nomkstream must be a bool"}
            if nomkstream:
                command["nomkstream"] = True
            # An inline trim rides along when present — MAXLEN or
            # MINID, the same trim XTRIM does, applied after the
            # entry is appended: the strategy is normalized to
            # upper case, the threshold is a non-negative integer
            # for MAXLEN and a bound a range bound can parse for
            # MINID, "approximate" ("~") is recorded and ignored
            # like xtrim's, and the mode is KEEPREF, DELREF, or
            # ACKED when one is given — a malformed trim is a
            # client error, not a log entry, and a threshold,
            # approximate flag, or mode without a strategy is one
            # too, since there is nothing for it to trim.
            trim_strategy = msg.get("trim_strategy")
            trim_threshold = msg.get("trim_threshold")
            trim_approximate = msg.get("trim_approximate")
            trim_mode = msg.get("trim_mode")
            if trim_strategy is not None:
                if (not isinstance(trim_strategy, str)
                        or trim_strategy.upper()
                        not in ("MAXLEN", "MINID")):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xadd trim_strategy must be "
                                     "\"MAXLEN\" or \"MINID\""}
                trim_strategy = trim_strategy.upper()
                command["trim_strategy"] = trim_strategy
                if trim_threshold is None:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xadd trim needs a threshold"}
                if trim_strategy == "MAXLEN":
                    if (not isinstance(trim_threshold, int)
                            or isinstance(trim_threshold, bool)
                            or trim_threshold < 0):
                        return {"type": "client_response",
                                "status": "error",
                                "error": "xadd MAXLEN trim threshold "
                                         "must be a non-negative "
                                         "integer"}
                else:
                    if not isinstance(trim_threshold, str):
                        return {"type": "client_response",
                                "status": "error",
                                "error": "xadd MINID trim threshold "
                                         "must be a string"}
                    parts = trim_threshold.split("-")
                    if (trim_threshold in ("-", "+")
                            or (len(parts) in (1, 2)
                                and parts[0].isdigit()
                                and int(parts[0]) <= STREAM_ID_MAX
                                and (len(parts) == 1
                                     or parts[1].isdigit()
                                     and int(parts[1])
                                     <= STREAM_ID_MAX))):
                        pass
                    else:
                        return {"type": "client_response",
                                "status": "error",
                                "error": "xadd MINID trim threshold "
                                         "must be \"-\", \"+\", "
                                         "\"ms\", or \"ms-seq\""}
                command["trim_threshold"] = trim_threshold
            elif (trim_threshold is not None
                    or trim_approximate is not None
                    or trim_mode is not None):
                return {"type": "client_response", "status": "error",
                        "error": "xadd trim threshold, approximate, "
                                 "or mode needs a trim strategy"}
            if trim_approximate is not None:
                if trim_approximate is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xadd trim_approximate takes no "
                                     "argument"}
                command["trim_approximate"] = True
            if trim_mode is not None:
                if (not isinstance(trim_mode, str)
                        or trim_mode.upper()
                        not in ("KEEPREF", "DELREF", "ACKED")):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xadd trim_mode must be "
                                     "\"KEEPREF\", \"DELREF\", or "
                                     "\"ACKED\""}
                command["trim_mode"] = trim_mode.upper()
            pairs = msg.get("pairs")
            if (not isinstance(pairs, list) or not pairs
                    or len(pairs) > XADD_MAX_FIELDS
                    or any(not isinstance(p, (list, tuple))
                           or len(p) != 2
                           or not isinstance(p[0], str)
                           or not isinstance(p[1], str)
                           for p in pairs)):
                return {"type": "client_response", "status": "error",
                        "error": "xadd pairs must be a list of 1 to "
                                 f"{XADD_MAX_FIELDS} [field, value] "
                                 "string pairs"}
            command["pairs"] = [[f, v] for f, v in pairs]
            id_str = msg.get("id", "*")
            if not isinstance(id_str, str):
                return {"type": "client_response", "status": "error",
                        "error": "xadd id must be a string"}
            if id_str == "*":
                command["id"] = "*"
                command["auto_ms"] = int(time.time() * 1000)
            else:
                parts = id_str.split("-")
                if (len(parts) != 2 or not parts[0].isdigit()
                        or (parts[1] != "*"
                            and not parts[1].isdigit())):
                    return {"type": "client_response", "status": "error",
                            "error": "xadd id must be \"*\", \"ms-seq\", "
                                     "or \"ms-*\""}
                ms = int(parts[0])
                seq = parts[1]
                if (ms > STREAM_ID_MAX
                        or (seq != "*" and int(seq) > STREAM_ID_MAX)):
                    return {"type": "client_response", "status": "error",
                            "error": "xadd id halves must be at most "
                                     "2**64 - 1"}
                if seq != "*" and ms == 0 and int(seq) == 0:
                    return {"type": "client_response", "status": "error",
                            "error": "xadd id must be greater than 0-0"}
                command["id"] = id_str
        if op == "xtrim":
            # Trim a stream from the front, Redis XTRIM: the
            # strategy is MAXLEN (keep at most ``threshold``
            # entries, the newest ones) or MINID (drop every entry
            # with an ID below ``threshold``), and the threshold
            # is a non-negative integer for MAXLEN, a bound a
            # range bound can parse ("-", "+", a bare millisecond,
            # or "ms-seq") for MINID — a malformed strategy or
            # threshold is a client error, not a log entry.
            # Whether the key holds a stream (and how many entries
            # go) is decided at apply time, like a CAS, not here.
            # ``approximate`` ("~" in Redis) asks for approximate
            # trimming: this store trims exactly, so the flag is
            # recorded and ignored — accepting it keeps a client
            # that passes "~" working instead of failing on a
            # distinction the store does not make. ``mode`` is
            # KEEPREF, DELREF, or ACKED when one is given: those
            # govern consumer-group references, and there are
            # consumer groups now — DELREF (and no mode at all)
            # drops the pending reference of a trimmed entry,
            # KEEPREF keeps it, and ACKED (since v0.86.0) drops
            # only entries already acked by every group — so the
            # mode is recorded and honoured at apply time.
            strategy = msg.get("strategy")
            if (not isinstance(strategy, str)
                    or strategy.upper() not in ("MAXLEN", "MINID")):
                return {"type": "client_response", "status": "error",
                        "error": "xtrim strategy must be \"MAXLEN\" "
                                 "or \"MINID\""}
            strategy = strategy.upper()
            command["strategy"] = strategy
            threshold = msg.get("threshold")
            if strategy == "MAXLEN":
                if (not isinstance(threshold, int)
                        or isinstance(threshold, bool)
                        or threshold < 0):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xtrim MAXLEN threshold must be "
                                     "a non-negative integer"}
            else:
                if not isinstance(threshold, str):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xtrim MINID threshold must be "
                                     "a string"}
                parts = threshold.split("-")
                if (threshold in ("-", "+")
                        or (len(parts) in (1, 2)
                            and parts[0].isdigit()
                            and int(parts[0]) <= STREAM_ID_MAX
                            and (len(parts) == 1
                                 or parts[1].isdigit()
                                 and int(parts[1]) <= STREAM_ID_MAX))):
                    pass
                else:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xtrim MINID threshold must be "
                                     "\"-\", \"+\", \"ms\", or \"ms-seq\""}
            command["threshold"] = threshold
            approximate = msg.get("approximate")
            if approximate is not None and approximate is not True:
                return {"type": "client_response", "status": "error",
                        "error": "xtrim approximate takes no argument"}
            if approximate:
                command["approximate"] = True
            mode = msg.get("mode")
            if mode is not None:
                if (not isinstance(mode, str)
                        or mode.upper() not in ("KEEPREF", "DELREF",
                                                "ACKED")):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xtrim mode must be \"KEEPREF\", "
                                     "\"DELREF\", or \"ACKED\""}
                command["mode"] = mode.upper()
        if op == "xdel":
            # Delete named entries from a stream, Redis XDEL: the
            # IDs are a non-empty list of at most 1000 explicit
            # "ms-seq" IDs greater than 0-0 — a malformed ID list is
            # a client error, not a log entry. Whether the key holds
            # a stream (and how many of the IDs are in it) is decided
            # at apply time, like a CAS, not here.
            ids = msg.get("ids")
            if (not isinstance(ids, list) or not ids
                    or len(ids) > 1000
                    or any(not isinstance(i, str) for i in ids)):
                return {"type": "client_response", "status": "error",
                        "error": "xdel ids must be a list of 1 to "
                                 "1000 stream IDs"}
            for entry_id in ids:
                parts = entry_id.split("-")
                if (len(parts) != 2 or not parts[0].isdigit()
                        or not parts[1].isdigit()
                        or int(parts[0]) > STREAM_ID_MAX
                        or int(parts[1]) > STREAM_ID_MAX
                        or (int(parts[0]) == 0
                            and int(parts[1]) == 0)):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xdel ids must be explicit "
                                     "\"ms-seq\" stream IDs greater "
                                     "than 0-0"}
            command["ids"] = list(ids)
        if op == "xgroup_create":
            # Create a consumer group on a stream, Redis XGROUP
            # CREATE: the group name must be a non-empty string,
            # and the start ID "$" (only entries appended after
            # the group is created), "0" (from the very first
            # entry), a bare millisecond, or a full "ms-seq" — a
            # malformed name or ID is a client error, not a log
            # entry. An optional ``entries_read`` is a
            # non-negative integer — Redis's ENTRIESREAD option —
            # and rides in the command so every replica stores
            # the same count. Whether the key holds a stream (and
            # whether the group already exists) is decided at
            # apply time, like a CAS, not here. ``mkstream``
            # creates the stream when the key does not exist yet,
            # like an xadd creating its key; it is a bare flag, so
            # any other value is a client error too.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_create group must be a "
                                 "non-empty string"}
            command["group"] = group
            start_id = msg.get("start_id", "$")
            if not isinstance(start_id, str):
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_create start_id must be a "
                                 "string"}
            if start_id != "$":
                parts = start_id.split("-")
                if (start_id in ("-", "+")
                        or len(parts) not in (1, 2)
                        or not parts[0].isdigit()
                        or int(parts[0]) > STREAM_ID_MAX
                        or (len(parts) == 2
                            and (not parts[1].isdigit()
                                 or int(parts[1]) > STREAM_ID_MAX))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xgroup_create start_id must be "
                                     "\"$\", \"0\", \"ms\", or "
                                     "\"ms-seq\""}
            command["start_id"] = start_id
            if msg.get("mkstream") is not None:
                if msg.get("mkstream") is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xgroup_create MKSTREAM takes "
                                     "no argument"}
                command["mkstream"] = True
            entries_read = msg.get("entries_read")
            if entries_read is not None and (
                    not isinstance(entries_read, int)
                    or isinstance(entries_read, bool)
                    or entries_read < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_create entries_read must "
                                 "be a non-negative integer"}
            if entries_read is not None:
                command["entries_read"] = entries_read
        if op == "xreadgroup":
            # Read entries for one consumer of one group, Redis
            # XREADGROUP: the group and the consumer must be
            # non-empty strings, and the ID ">" (new entries, past
            # the group's last delivery) or a bound a range bound
            # can parse — "0" (the group's pending entries from
            # the start), a bare millisecond, or a full "ms-seq" —
            # so a malformed name, consumer, or ID is a client
            # error, not a log entry. "$" is not an ID here: ">"
            # is the marker for new entries, and a "$" would mean
            # nothing to re-read. The count, when one is given, is
            # a non-negative integer (a bool is not one), and
            # ``noack`` is a bare flag: deliver without recording
            # the entries pending. ``claim`` is a non-negative
            # integer number of milliseconds: a ">" read first
            # claims the pending entries idle at least that long
            # — Redis 8.4's XREADGROUP CLAIM — and with any other
            # ID it is validated here and then ignored, like
            # Redis. ``block`` waits that many
            # milliseconds for a new entry when the group has
            # nothing to hand out yet — 0 waits up to the server's
            # WATCH_MAX_TIMEOUT cap, like a watch — and is only
            # honoured for a ">" read: an explicit-ID read re-reads
            # pending entries that already exist, so there is
            # nothing new to wait for and it answers at once, like
            # Redis. Whether the key or the group exists is decided
            # at apply time, like a CAS, not here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup group must be a "
                                 "non-empty string"}
            command["group"] = group
            consumer = msg.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup consumer must be a "
                                 "non-empty string"}
            command["consumer"] = consumer
            id_str = msg.get("id", ">")
            if not isinstance(id_str, str):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup id must be a string"}
            if id_str != ">":
                parts = id_str.split("-")
                if (id_str in ("-", "+", "$")
                        or len(parts) not in (1, 2)
                        or not parts[0].isdigit()
                        or int(parts[0]) > STREAM_ID_MAX
                        or (len(parts) == 2
                            and (not parts[1].isdigit()
                                 or int(parts[1]) > STREAM_ID_MAX))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xreadgroup id must be \">\", "
                                     "\"0\", \"ms\", or \"ms-seq\""}
            command["id"] = id_str
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup count must be a "
                                 "non-negative integer"}
            if count is not None:
                command["count"] = count
            if msg.get("noack") is not None:
                if msg.get("noack") is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xreadgroup NOACK takes no "
                                     "argument"}
                command["noack"] = True
            claim_min_idle_ms = msg.get("claim_min_idle_ms")
            if claim_min_idle_ms is not None and (
                    not isinstance(claim_min_idle_ms, int)
                    or isinstance(claim_min_idle_ms, bool)
                    or claim_min_idle_ms < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup claim must be a "
                                 "non-negative integer number of "
                                 "milliseconds"}
            if claim_min_idle_ms is not None:
                command["claim_min_idle_ms"] = claim_min_idle_ms
            block = msg.get("block")
            if block is not None and (
                    not isinstance(block, int)
                    or isinstance(block, bool) or block < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup block must be a "
                                 "non-negative integer number of "
                                 "milliseconds"}
            if block is not None:
                # BLOCK rides in the message, not in the log entry:
                # it is a wait instruction for this leader, not
                # part of the deterministic apply — every replica
                # applies the same delivery without ever knowing
                # how long the leader waited for it. It is only
                # honoured for a ">" read (see the wait below);
                # with any other ID it is validated here and then
                # ignored, so the read still answers at once.
                xreadgroup_block_ms = block
                xreadgroup_id = id_str
        if op == "xreadgroup_multi":
            # Read entries for one consumer of one group across
            # several streams in a single call, Redis XREADGROUP
            # with STREAMS: the group and the consumer must be
            # non-empty strings, and ``streams`` a non-empty list
            # of at most XREADGROUP_MULTI_MAX_STREAMS [key, id]
            # pairs — a non-empty string key and an ID of ">" (new
            # entries, past the group's last delivery on that
            # stream), "0", a bare millisecond, or a full
            # "ms-seq" — so a malformed name, stream, or ID is a
            # client error, not a log entry. "$" is not an ID here:
            # ">" is the marker for new entries, and a "$" would
            # mean nothing to re-read. The count, when one is
            # given, is a non-negative integer (a bool is not
            # one) and is one shared budget across all the
            # streams, and ``noack`` is a bare flag: deliver
            # without recording the entries pending. Whether the
            # keys or the group exist is decided at apply time,
            # like a CAS, not here. ``block`` waits that many
            # milliseconds for a new entry on any of the call's
            # ">" streams when no stream has anything to hand out
            # yet — 0 waits up to the server's WATCH_MAX_TIMEOUT
            # cap, like a watch — and is only honoured when at
            # least one stream reads ">": a call with explicit
            # IDs only re-reads pending entries that already
            # exist, so there is nothing new to wait for and it
            # answers at once, like a single-stream explicit-ID
            # read. ``claim`` is a non-negative integer number of
            # milliseconds: a \">\" read on each stream first claims
            # the pending entries idle at least that long — Redis
            # 8.4's XREADGROUP CLAIM — and on an explicit-ID stream
            # it is validated here and then ignored, like Redis. A
            # blocked CLAIM read answers at once when idle entries
            # are already there to claim, like a single-stream one.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup_multi group must be a "
                                 "non-empty string"}
            command["group"] = group
            consumer = msg.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup_multi consumer must be "
                                 "a non-empty string"}
            command["consumer"] = consumer
            streams = msg.get("streams")
            if (not isinstance(streams, list) or not streams
                    or len(streams) > XREADGROUP_MULTI_MAX_STREAMS
                    or any(not isinstance(pair, (list, tuple))
                           or len(pair) != 2
                           or not isinstance(pair[0], str)
                           or not pair[0]
                           or not isinstance(pair[1], str)
                           for pair in streams)):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup_multi streams must be "
                                 "a non-empty list of at most "
                                 f"{XREADGROUP_MULTI_MAX_STREAMS} "
                                 "[key, id] pairs of non-empty "
                                 "string key and string id"}
            for _skey, sid in streams:
                if sid != ">":
                    parts = sid.split("-")
                    if (sid in ("-", "+", "$")
                            or len(parts) not in (1, 2)
                            or not parts[0].isdigit()
                            or int(parts[0]) > STREAM_ID_MAX
                            or (len(parts) == 2
                                and (not parts[1].isdigit()
                                     or int(parts[1]) > STREAM_ID_MAX))):
                        return {"type": "client_response",
                                "status": "error",
                                "error": "xreadgroup_multi id must "
                                         "be \">\", \"0\", \"ms\", or "
                                         "\"ms-seq\""}
            command["streams"] = [[k, i] for k, i in streams]
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup_multi count must be a "
                                 "non-negative integer"}
            if count is not None:
                command["count"] = count
            if msg.get("noack") is not None:
                if msg.get("noack") is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xreadgroup_multi NOACK takes "
                                     "no argument"}
                command["noack"] = True
            claim_min_idle_ms = msg.get("claim_min_idle_ms")
            if claim_min_idle_ms is not None and (
                    not isinstance(claim_min_idle_ms, int)
                    or isinstance(claim_min_idle_ms, bool)
                    or claim_min_idle_ms < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup_multi claim must be a "
                                 "non-negative integer number of "
                                 "milliseconds"}
            if claim_min_idle_ms is not None:
                command["claim_min_idle_ms"] = claim_min_idle_ms
            block = msg.get("block")
            if block is not None and (
                    not isinstance(block, int)
                    or isinstance(block, bool) or block < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xreadgroup_multi block must be a "
                                 "non-negative integer number of "
                                 "milliseconds"}
            if block is not None:
                # BLOCK rides in the message, not in the log entry:
                # it is a wait instruction for this leader, not
                # part of the deterministic apply — every replica
                # applies the same delivery without ever knowing
                # how long the leader waited for it. It is only
                # honoured when at least one stream reads ">"
                # (see the wait below); with explicit IDs only it
                # is validated here and then ignored, so the read
                # still answers at once.
                xreadgroup_multi_block_ms = block
        if op == "xack":
            # Acknowledge entries for a consumer group, Redis
            # XACK: the group must be a non-empty string, and the
            # IDs a non-empty list of at most XACK_MAX_IDS explicit
            # "ms-seq" IDs — an empty list names nothing to ack,
            # and a longer one would ride in one frame and one log
            # entry without bound — so a malformed group or ID
            # list is a client error, not a log entry. Whether the
            # key or the group exists (and which IDs are actually
            # pending) is decided at apply time, like a CAS, not
            # here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xack group must be a non-empty "
                                 "string"}
            command["group"] = group
            ids = msg.get("ids")
            if (not isinstance(ids, list) or not ids
                    or len(ids) > XACK_MAX_IDS
                    or any(not isinstance(i, str) for i in ids)):
                return {"type": "client_response", "status": "error",
                        "error": "xack ids must be a list of 1 to "
                                 f"{XACK_MAX_IDS} stream IDs"}
            for entry_id in ids:
                parts = entry_id.split("-")
                if (len(parts) != 2 or not parts[0].isdigit()
                        or not parts[1].isdigit()
                        or int(parts[0]) > STREAM_ID_MAX
                        or int(parts[1]) > STREAM_ID_MAX
                        or (int(parts[0]) == 0
                            and int(parts[1]) == 0)):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xack ids must be explicit "
                                     "\"ms-seq\" stream IDs greater "
                                     "than 0-0"}
            command["ids"] = list(ids)
        if op == "xclaim":
            # Claim pending entries for a new consumer, Redis
            # XCLAIM: the group and the consumer must be non-empty
            # strings, the IDs a non-empty list of at most
            # XACK_MAX_IDS explicit "ms-seq" IDs — the same cap as
            # an xack, for the same reason — and ``min_idle_ms``
            # a non-negative integer number of milliseconds, the
            # idle an entry must have reached before it can be
            # taken over. ``justid`` and ``force`` are bare flags:
            # JUSTID answers only the claimed IDs, FORCE claims
            # regardless of idle. ``retrycount`` is a non-negative
            # integer that sets the claimed entries' delivery
            # count instead of raising it by one. A malformed
            # group, consumer, ID list, minimum idle, or option is
            # a client error, not a log entry. Whether the key or
            # the group exists (and which IDs are actually pending
            # and idle enough) is decided at apply time, like a
            # CAS, not here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xclaim group must be a non-empty "
                                 "string"}
            command["group"] = group
            consumer = msg.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                return {"type": "client_response", "status": "error",
                        "error": "xclaim consumer must be a "
                                 "non-empty string"}
            command["consumer"] = consumer
            ids = msg.get("ids")
            if (not isinstance(ids, list) or not ids
                    or len(ids) > XACK_MAX_IDS
                    or any(not isinstance(i, str) for i in ids)):
                return {"type": "client_response", "status": "error",
                        "error": "xclaim ids must be a list of 1 to "
                                 f"{XACK_MAX_IDS} stream IDs"}
            for entry_id in ids:
                parts = entry_id.split("-")
                if (len(parts) != 2 or not parts[0].isdigit()
                        or not parts[1].isdigit()
                        or int(parts[0]) > STREAM_ID_MAX
                        or int(parts[1]) > STREAM_ID_MAX
                        or (int(parts[0]) == 0
                            and int(parts[1]) == 0)):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xclaim ids must be explicit "
                                     "\"ms-seq\" stream IDs greater "
                                     "than 0-0"}
            command["ids"] = list(ids)
            min_idle_ms = msg.get("min_idle_ms")
            if (not isinstance(min_idle_ms, int)
                    or isinstance(min_idle_ms, bool)
                    or min_idle_ms < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xclaim min_idle_ms must be a "
                                 "non-negative integer number of "
                                 "milliseconds"}
            command["min_idle_ms"] = min_idle_ms
            if msg.get("justid") is not None:
                if msg.get("justid") is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xclaim JUSTID takes no "
                                     "argument"}
                command["justid"] = True
            if msg.get("force") is not None:
                if msg.get("force") is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xclaim FORCE takes no argument"}
                command["force"] = True
            retrycount = msg.get("retrycount")
            if retrycount is not None and (
                    not isinstance(retrycount, int)
                    or isinstance(retrycount, bool)
                    or retrycount < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xclaim retrycount must be a "
                                 "non-negative integer"}
            if retrycount is not None:
                command["retrycount"] = retrycount
        if op == "xautoclaim":
            # Claim pending entries in bulk, Redis XAUTOCLAIM:
            # the group and the consumer must be non-empty
            # strings, ``start`` the ID to resume after — "0-0"
            # or "0" from the very first pending entry, a bare
            # millisecond, or a full "ms-seq" — ``min_idle_ms``
            # a non-negative integer number of milliseconds, the
            # idle an entry must have reached before it can be
            # taken over. COUNT caps how many pending entries one
            # call examines (default 100, fixed in the store), a
            # non-negative integer when given, and ``justid`` is
            # a bare flag: JUSTID answers only the claimed IDs.
            # A malformed group, consumer, start, minimum idle,
            # count, or option is a client error, not a log entry.
            # Whether the key or the group exists (and which
            # entries are actually pending and idle enough) is
            # decided at apply time, like a CAS, not here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xautoclaim group must be a "
                                 "non-empty string"}
            command["group"] = group
            consumer = msg.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                return {"type": "client_response", "status": "error",
                        "error": "xautoclaim consumer must be a "
                                 "non-empty string"}
            command["consumer"] = consumer
            start = msg.get("start")
            if not isinstance(start, str):
                return {"type": "client_response", "status": "error",
                        "error": "xautoclaim start must be a stream "
                                 "ID string"}
            parts = start.split("-")
            if (start in ("-", "+")
                    or (len(parts) in (1, 2)
                        and parts[0].isdigit()
                        and int(parts[0]) <= STREAM_ID_MAX
                        and (len(parts) == 1
                             or parts[1].isdigit()
                             and int(parts[1]) <= STREAM_ID_MAX))):
                pass
            else:
                return {"type": "client_response", "status": "error",
                        "error": "xautoclaim start must be \"0-0\", "
                                 "\"0\", a bare millisecond, or a "
                                 "full \"ms-seq\" stream ID"}
            command["start"] = start
            min_idle_ms = msg.get("min_idle_ms")
            if (not isinstance(min_idle_ms, int)
                    or isinstance(min_idle_ms, bool)
                    or min_idle_ms < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xautoclaim min_idle_ms must be a "
                                 "non-negative integer number of "
                                 "milliseconds"}
            command["min_idle_ms"] = min_idle_ms
            count = msg.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xautoclaim count must be a "
                                 "non-negative integer"}
            if count is not None:
                command["count"] = count
            if msg.get("justid") is not None:
                if msg.get("justid") is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xautoclaim JUSTID takes no "
                                     "argument"}
                command["justid"] = True
        if op == "xgroup_setid":
            # Set a consumer group's last-delivered ID, Redis
            # XGROUP SETID: the group must be a non-empty string,
            # and the ID "$" (the stream's top at apply time), "0"
            # (from the very first entry), a bare millisecond, or
            # a full "ms-seq" — "-" and "+" are range bounds, not
            # IDs, so they are client errors here, like a bad
            # start ID on a create. An optional ``entries_read``
            # is a non-negative integer — Redis's ENTRIESREAD
            # option — and rides in the command so every replica
            # stores the same count. Whether the key or the group
            # exists is decided at apply time, like a CAS, not
            # here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_setid group must be a "
                                 "non-empty string"}
            command["group"] = group
            id_str = msg.get("id", "$")
            if not isinstance(id_str, str):
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_setid id must be a string"}
            if id_str != "$":
                parts = id_str.split("-")
                if (id_str in ("-", "+")
                        or len(parts) not in (1, 2)
                        or not parts[0].isdigit()
                        or int(parts[0]) > STREAM_ID_MAX
                        or (len(parts) == 2
                            and (not parts[1].isdigit()
                                 or int(parts[1]) > STREAM_ID_MAX))):
                    return {"type": "client_response",
                            "status": "error",
                            "error": "xgroup_setid id must be "
                                     "\"$\", \"0\", \"ms\", or "
                                     "\"ms-seq\""}
            command["id"] = id_str
            entries_read = msg.get("entries_read")
            if entries_read is not None and (
                    not isinstance(entries_read, int)
                    or isinstance(entries_read, bool)
                    or entries_read < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_setid entries_read must be "
                                 "a non-negative integer"}
            if entries_read is not None:
                command["entries_read"] = entries_read
        if op == "xgroup_destroy":
            # Destroy a consumer group, Redis XGROUP DESTROY: the
            # group must be a non-empty string, so a malformed
            # group is a client error, not a log entry. Whether
            # the key holds a stream, and whether the group exists
            # on it, is decided at apply time, like a CAS, not
            # here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_destroy group must be a "
                                 "non-empty string"}
            command["group"] = group
        if op == "xgroup_delconsumer":
            # Delete one consumer from a consumer group, Redis
            # XGROUP DELCONSUMER: the group and the consumer must
            # both be non-empty strings, so a malformed name is a
            # client error, not a log entry. Whether the key or
            # the group exists (and how many pending entries the
            # consumer held) is decided at apply time, like a CAS,
            # not here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_delconsumer group must be "
                                 "a non-empty string"}
            command["group"] = group
            consumer = msg.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_delconsumer consumer must "
                                 "be a non-empty string"}
            command["consumer"] = consumer
        if op == "xgroup_createconsumer":
            # Create a consumer in a consumer group without handing
            # it anything, Redis XGROUP CREATECONSUMER: the group
            # and the consumer must both be non-empty strings, so
            # a malformed name is a client error, not a log entry.
            # Whether the key or the group exists (and whether the
            # consumer is already there) is decided at apply time,
            # like a CAS, not here.
            group = msg.get("group")
            if not isinstance(group, str) or not group:
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_createconsumer group must "
                                 "be a non-empty string"}
            command["group"] = group
            consumer = msg.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                return {"type": "client_response", "status": "error",
                        "error": "xgroup_createconsumer consumer "
                                 "must be a non-empty string"}
            command["consumer"] = consumer
        if op == "setex":
            # Set a key with a wall-clock TTL, Redis SETEX: the
            # value is required, like a set's — a setex with no
            # value names nothing to write, so it is a client
            # error and appends no log entry — and ``seconds``
            # must be an integer from 1 to WALL_TTL_MAX_SECONDS.
            # The absolute deadline is fixed here, on the leader,
            # before the command is ever logged: time.time() +
            # seconds, stored in the command itself, so every
            # replica applies the same deadline and a replay or a
            # snapshot restores it exactly. Fixing it at log time
            # (rather than at apply time, when followers would
            # each read their own clock) is what keeps the
            # deadline identical across nodes; the leader's clock
            # is the only one that decides when the key dies.
            if msg.get("value") is None:
                return {"type": "client_response", "status": "error",
                        "error": "setex requires value"}
            seconds = msg.get("seconds")
            if (not isinstance(seconds, int) or isinstance(seconds, bool)
                    or seconds < 1 or seconds > WALL_TTL_MAX_SECONDS):
                return {"type": "client_response", "status": "error",
                        "error": "setex seconds must be an integer "
                                 "between 1 and "
                                 f"{WALL_TTL_MAX_SECONDS}"}
            command["seconds"] = seconds
            command["wall_deadline"] = time.time() + seconds
        if op == "psetex":
            # Set a key with a wall-clock TTL in milliseconds,
            # Redis PSETEX (v0.147.0): the millisecond analogue
            # of ``setex``, for a caller who wants a sub-second
            # (or precisely counted) duration — the value is
            # required, like a set's, and ``milliseconds`` must
            # be an integer from 1 to WALL_TTL_MAX_MS, the same
            # cap SET ... PX and ``pexpire`` carry (the same
            # 1,000,000-second span as setex). The absolute
            # deadline is fixed here, on the leader, before the
            # command is ever logged — time.time() +
            # milliseconds / 1000, stored in the command
            # itself, exactly like a setex — so every replica
            # applies the same deadline and a replay or a
            # snapshot restores it exactly; a follower fixing
            # it at apply time would read its own clock and
            # disagree. A positive count can never already be
            # past, so there is no delete_now path here.
            if msg.get("value") is None:
                return {"type": "client_response", "status": "error",
                        "error": "psetex requires value"}
            ms = msg.get("milliseconds")
            if (not isinstance(ms, int) or isinstance(ms, bool)
                    or ms < 1 or ms > WALL_TTL_MAX_MS):
                return {"type": "client_response", "status": "error",
                        "error": "psetex milliseconds must be an "
                                 "integer between 1 and "
                                 f"{WALL_TTL_MAX_MS}"}
            command["milliseconds"] = ms
            command["wall_deadline"] = time.time() + ms / 1000.0
        if op == "pexpire":
            # Set a relative wall-clock deadline on an existing
            # key, Redis PEXPIRE (v0.146.0): the key dies
            # ``milliseconds`` wall-clock milliseconds after
            # the leader logs the entry — the relative
            # analogue of ``pexpireat``, and the wall-clock
            # analogue of ``expire``'s log-entry count, for a
            # caller who wants a duration, not a timestamp or
            # a log distance. ``milliseconds`` must be an
            # integer from 1 to WALL_TTL_MAX_MS, the same cap
            # SET ... PX carries (the same 1,000,000-second
            # span as setex). The absolute deadline is fixed
            # here, on the leader, before the command is ever
            # logged — time.time() + milliseconds / 1000,
            # stored in the command itself, exactly like a
            # setex — so every replica applies the same
            # deadline and a replay or a snapshot restores it
            # exactly; a follower fixing it at apply time
            # would read its own clock and disagree. A
            # positive count can never already be past, so
            # there is no delete_now path here. Whether the
            # key exists, and whether a condition flag holds,
            # is decided at apply time, like an ``expire``,
            # not here.
            ms = msg.get("milliseconds")
            if (not isinstance(ms, int) or isinstance(ms, bool)
                    or ms < 1 or ms > WALL_TTL_MAX_MS):
                return {"type": "client_response", "status": "error",
                        "error": "pexpire milliseconds must be an "
                                 "integer between 1 and "
                                 f"{WALL_TTL_MAX_MS}"}
            command["milliseconds"] = ms
            command["wall_deadline"] = time.time() + ms / 1000.0
        if op in ("expireat", "pexpireat"):
            # Set an absolute wall-clock deadline on an existing
            # key, Redis EXPIREAT / PEXPIREAT: the wall-clock
            # analogue of ``expire`` — the value is untouched,
            # only the deadline changes. ``expireat`` names the
            # deadline as Unix seconds, ``pexpireat`` as Unix
            # milliseconds; both must be positive integers, and
            # the deadline the replicas apply is the absolute
            # Unix time in seconds, fixed here on the leader
            # before the command is ever logged — the same
            # fix-at-log-time as a ``setex``, so every replica
            # applies the same deadline and a replay or a
            # snapshot restores it exactly. A deadline already
            # past at log time deletes the key outright instead
            # of recording a deadline nobody could honour, so
            # the command carries ``delete_now`` and the store
            # deletes it at apply time, like a ``getex`` whose
            # absolute deadline was already past. Whether the
            # key exists is decided at apply time, like an
            # ``expire``, not here.
            field = ("timestamp" if op == "expireat"
                     else "timestamp_ms")
            ts = msg.get(field)
            if (not isinstance(ts, int) or isinstance(ts, bool)
                    or ts < 1):
                return {"type": "client_response", "status": "error",
                        "error": f"{op} {field} must be a positive "
                                 "integer"}
            deadline = (float(ts) if op == "expireat"
                        else ts / 1000.0)
            command["wall_deadline"] = deadline
            if deadline <= time.time():
                command["delete_now"] = True
        if op in ("set", "expire"):
            # A TTL, in log entries: the key lives until the log
            # reaches this entry's index + ttl_entries, then it is
            # purged on every node at the same log position (see
            # KVStore). For a ``set`` the TTL rides the write; for
            # an ``expire`` it is the whole point — the deadline is
            # set on the key that is already there. Validated here,
            # on the leader, before the command is ever logged — a
            # bad TTL is a client error, not a log entry. An
            # ``expire`` with no TTL names no deadline at all, so
            # it is rejected outright instead of appending an entry
            # that could do nothing.
            ttl = msg.get("ttl_entries")
            if ttl is not None:
                if (not isinstance(ttl, int) or isinstance(ttl, bool)
                        or ttl < 1 or ttl > TTL_MAX_ENTRIES):
                    return {"type": "client_response", "status": "error",
                            "error": "ttl_entries must be an integer "
                                     f"between 1 and {TTL_MAX_ENTRIES}"}
                command["ttl_entries"] = ttl
            elif op == "expire":
                return {"type": "client_response", "status": "error",
                        "error": "expire requires ttl_entries"}
        if op in ("expire", "expireat", "pexpireat", "pexpire"):
            # Redis 7's expiry condition flags (v0.145.0),
            # decided at apply time like a CAS, not here: NX
            # sets only when the key has no deadline, XX only
            # when it has one, GT / LT only when the new
            # deadline is strictly greater / less than the
            # recorded one of the same kind. Validated here, on
            # the leader, before the command is ever logged —
            # each flag is a bare boolean, NX never rides with
            # XX, GT, or LT, and GT and LT never together
            # (Redis rejects both combinations; XX may combine
            # with GT or LT) — so a malformed combination is a
            # client error, not a log entry. Whether the
            # condition holds is the entry's result.
            for field in ("nx", "xx", "gt", "lt"):
                if (msg.get(field) is not None
                        and msg[field] is not True):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"{op} {field.upper()} takes "
                                     "no argument"}
            if msg.get("nx") and (msg.get("xx") or msg.get("gt")
                                  or msg.get("lt")):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} NX and XX, GT or LT "
                                 "options at the same time are "
                                 "not compatible"}
            if msg.get("gt") and msg.get("lt"):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"{op} GT and LT options at the "
                                 "same time are not compatible"}
            for field in ("nx", "xx", "gt", "lt"):
                if msg.get(field):
                    command[field] = True
        if op == "set":
            # Redis SET options, decided at apply time like a
            # CAS, not here: NX sets only when the key does not
            # exist, XX only when it does, KEEPTTL preserves the
            # deadline a plain set would clear, GET answers with
            # the old value alongside ``set`` 1. Validated here,
            # on the leader, before the command is ever logged —
            # NX and XX are mutually exclusive (Redis rejects the
            # combination), KEEPTTL cannot ride with a fresh TTL
            # (Redis rejects that combination too), and each flag
            # is a bare boolean, so a malformed flag is a client
            # error, not a log entry. Whether the key exists, and
            # what the deadline becomes, is the entry's result.
            for field in ("nx", "xx", "keepttl", "get"):
                if (msg.get(field) is not None
                        and msg[field] is not True):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"set {field.upper()} takes no "
                                     "argument"}
            if msg.get("nx") and msg.get("xx"):
                return {"type": "client_response", "status": "error",
                        "error": "set NX and XX are mutually "
                                 "exclusive"}
            if (msg.get("keepttl")
                    and msg.get("ttl_entries") is not None):
                return {"type": "client_response", "status": "error",
                        "error": "set KEEPTTL cannot be combined "
                                 "with ttl_entries"}
            # SET ... EX / PX: an inline wall-clock TTL, Redis's
            # EX seconds / PX milliseconds — the same wall-clock
            # deadline a ``setex`` carries, fixed here on the
            # leader at log time (now + seconds, now +
            # milliseconds / 1000) and stored in the command
            # itself, so every replica applies the same deadline
            # and a replay or a snapshot restores it exactly.
            # EX and PX are mutually exclusive, and neither rides
            # with a log-entry TTL or with KEEPTTL — Redis rejects
            # all three combinations, since a set can name only
            # one way for the key to die (or to keep the one it
            # has). The values are validated here, on the leader,
            # before the command is ever logged — a bad one is a
            # client error, not a log entry.
            #
            # SET ... EXAT / PXAT is the absolute analogue:
            # EXAT names the deadline as Unix seconds, PXAT as
            # Unix milliseconds — the timestamp itself is the
            # deadline, so nothing is added to ``now`` here, it
            # is just recorded (milliseconds divided by 1000)
            # and every replica applies it as-is. A timestamp
            # must be a positive integer — the same validation
            # ``expireat`` / ``pexpireat`` use for the same
            # absolute deadline, since a relative cap like
            # EX's 1..1,000,000 would reject every real Unix
            # time. All four TTL options are mutually exclusive
            # (Redis rejects any two of them), and EXAT / PXAT
            # ride with neither a log-entry TTL nor KEEPTTL.
            # A deadline already past at log time deletes the
            # key outright at apply time instead of recording a
            # deadline nobody could honour, so the command
            # carries ``delete_now`` — like an ``expireat``
            # whose deadline was already past.
            ex = msg.get("ex")
            if (ex is not None
                    and (not isinstance(ex, int)
                         or isinstance(ex, bool)
                         or ex < 1 or ex > WALL_TTL_MAX_SECONDS)):
                return {"type": "client_response", "status": "error",
                        "error": "set EX must be an integer "
                                 "between 1 and "
                                 f"{WALL_TTL_MAX_SECONDS}"}
            px = msg.get("px")
            if (px is not None
                    and (not isinstance(px, int)
                         or isinstance(px, bool)
                         or px < 1 or px > WALL_TTL_MAX_MS)):
                return {"type": "client_response", "status": "error",
                        "error": "set PX must be an integer "
                                 "between 1 and "
                                 f"{WALL_TTL_MAX_MS}"}
            exat = msg.get("exat")
            if (exat is not None
                    and (not isinstance(exat, int)
                         or isinstance(exat, bool)
                         or exat < 1)):
                return {"type": "client_response", "status": "error",
                        "error": "set EXAT must be a positive "
                                 "integer"}
            pxat = msg.get("pxat")
            if (pxat is not None
                    and (not isinstance(pxat, int)
                         or isinstance(pxat, bool)
                         or pxat < 1)):
                return {"type": "client_response", "status": "error",
                        "error": "set PXAT must be a positive "
                                 "integer"}
            if ex is not None and px is not None:
                return {"type": "client_response", "status": "error",
                        "error": "set EX and PX are mutually "
                                 "exclusive"}
            if exat is not None and pxat is not None:
                return {"type": "client_response", "status": "error",
                        "error": "set EXAT and PXAT are mutually "
                                 "exclusive"}
            if ((exat is not None or pxat is not None)
                    and (ex is not None or px is not None)):
                return {"type": "client_response", "status": "error",
                        "error": "set EXAT/PXAT cannot be combined "
                                 "with EX/PX"}
            if ((ex is not None or px is not None)
                    and msg.get("ttl_entries") is not None):
                return {"type": "client_response", "status": "error",
                        "error": "set EX/PX cannot be combined "
                                 "with ttl_entries"}
            if ((exat is not None or pxat is not None)
                    and msg.get("ttl_entries") is not None):
                return {"type": "client_response", "status": "error",
                        "error": "set EXAT/PXAT cannot be combined "
                                 "with ttl_entries"}
            if (ex is not None or px is not None) and msg.get("keepttl"):
                return {"type": "client_response", "status": "error",
                        "error": "set EX/PX cannot be combined "
                                 "with KEEPTTL"}
            if ((exat is not None or pxat is not None)
                    and msg.get("keepttl")):
                return {"type": "client_response", "status": "error",
                        "error": "set EXAT/PXAT cannot be combined "
                                 "with KEEPTTL"}
            if ex is not None:
                command["ex"] = ex
                command["wall_deadline"] = time.time() + ex
            elif px is not None:
                command["px"] = px
                command["wall_deadline"] = time.time() + px / 1000.0
            elif exat is not None:
                command["exat"] = exat
                command["wall_deadline"] = float(exat)
                if command["wall_deadline"] <= time.time():
                    command["delete_now"] = True
            elif pxat is not None:
                command["pxat"] = pxat
                command["wall_deadline"] = pxat / 1000.0
                if command["wall_deadline"] <= time.time():
                    command["delete_now"] = True
            for field in ("nx", "xx", "keepttl", "get"):
                if msg.get(field):
                    command[field] = True
        if op == "getex":
            # Get the value and optionally set, refresh, or clear
            # its expiry in the same atomic operation, Redis
            # GETEX. At most one expiry option: EX / PX set a
            # relative deadline — this entry's index + N, in the
            # store's log-entry units, like ttl_entries (this
            # store has no wall clock, so the Redis seconds /
            # milliseconds are read as log entries); EXAT / PXAT
            # name the absolute log index of the deadline, not a
            # Unix time; PERSIST clears the deadline. No option
            # at all is a plain read-with-no-side-effect: the
            # value and the deadline are both left alone.
            # Validated here, on the leader, before the command
            # is ever logged — a bad option is a client error,
            # not a log entry. What the option does is decided
            # at apply time, like a CAS, not here: whether the
            # key exists, and what its deadline becomes, is the
            # entry's result. The message envelope for a write is
            # type / op / key plus the session id — anything else
            # on a getex must be one of the five expiry options,
            # so an unknown field (a typo like "expx") is a
            # client error, not a silently ignored option.
            options = [f for f in ("ex", "px", "exat", "pxat",
                                   "persist")
                       if msg.get(f) is not None]
            extra = [f for f in msg
                     if f not in ("type", "op", "key", "client_id",
                                  "request_id", "ex", "px", "exat",
                                  "pxat", "persist")
                     and msg.get(f) is not None]
            if extra:
                return {"type": "client_response", "status": "error",
                        "error": f"unknown getex option: {extra[0]}"}
            if len(options) > 1:
                return {"type": "client_response", "status": "error",
                        "error": "getex takes at most one of EX, PX, "
                                 "EXAT, PXAT, PERSIST"}
            if "ex" in options or "px" in options:
                field = "ex" if "ex" in options else "px"
                n = msg[field]
                if (not isinstance(n, int) or isinstance(n, bool)
                        or n < 1 or n > TTL_MAX_ENTRIES):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"getex {field.upper()} must be "
                                     "an integer between 1 and "
                                     f"{TTL_MAX_ENTRIES}"}
                command[field] = n
            elif "exat" in options or "pxat" in options:
                field = "exat" if "exat" in options else "pxat"
                t = msg[field]
                if (not isinstance(t, int) or isinstance(t, bool)
                        or t < 1):
                    return {"type": "client_response",
                            "status": "error",
                            "error": f"getex {field.upper()} must be "
                                     "a positive integer"}
                command[field] = t
            elif "persist" in options:
                if msg["persist"] is not True:
                    return {"type": "client_response",
                            "status": "error",
                            "error": "getex PERSIST takes no argument"}
                command["persist"] = True
        if op == "cas":
            # A conditional write: set key to value only if its current
            # value equals expected. The comparison happens at apply
            # time (see KVStore.apply), so the outcome is decided by
            # the entry's position in the log, like any other write —
            # and a missing key fails distinctly from a mismatch.
            if msg.get("expected") is None:
                return {"type": "client_response", "status": "error",
                        "error": "cas requires expected"}
            if msg.get("value") is None:
                return {"type": "client_response", "status": "error",
                        "error": "cas requires value"}
            command["expected"] = msg["expected"]
            command["value"] = msg["value"]
        if op == "incr":
            # An atomic counter increment: add ``by`` (default 1)
            # to the key's integer value, decided at apply time
            # like a CAS — a missing key counts as 0, a
            # non-integer value and a 64-bit overflow fail there,
            # not here. Validated here only for shape: ``by`` must
            # be an integer (a bool is not one), so a malformed
            # incr is a client error and appends no log entry.
            by = msg.get("by", 1)
            if not isinstance(by, int) or isinstance(by, bool):
                return {"type": "client_response", "status": "error",
                        "error": "incr by must be an integer"}
            command["by"] = by
        if op == "incrbyfloat":
            # An atomic float increment: add ``by`` (default 1.0)
            # to the key's float value, decided at apply time
            # like an incr — a missing key counts as 0, a
            # non-float value and a non-finite result fail there,
            # not here. Validated here only for shape: ``by`` must
            # be a finite number (an int counts, a bool is not
            # one), so a malformed incrbyfloat is a client error
            # and appends no log entry.
            by = msg.get("by", 1.0)
            if (not isinstance(by, (int, float))
                    or isinstance(by, bool)
                    or not math.isfinite(by)):
                return {"type": "client_response", "status": "error",
                        "error": "incrbyfloat by must be a finite "
                                 "number"}
            command["by"] = by
        # Client session id, when the client sent one: it rides in the
        # log entry so every node records the same dedup key on apply.
        for field in ("client_id", "request_id"):
            if msg.get(field):
                command[field] = msg[field]
        timed_out: bool | None = None
        if (op == "xreadgroup" and xreadgroup_block_ms is not None
                and xreadgroup_id == ">"):
            # A blocking ">" readgroup with nothing to hand out yet
            # waits for a new entry before the delivery is logged:
            # the wait happens here, on the leader, before the entry
            # is appended — the delivery itself is still decided at
            # apply time, at the entry's exact position in the log,
            # like any other xreadgroup, so every node still agrees
            # on who holds what. A retry whose first attempt already
            # applied (or is still in flight) skips the wait: the
            # submit below returns the first attempt's result
            # instead of waiting out a block for an answer that is
            # already known.
            dedup_key = _dedup_key(command)
            with self.lock:
                already = (dedup_key is not None
                           and (dedup_key in self._dedup
                                or dedup_key in self._dedup_inflight))
            if not already:
                timed_out = self._wait_for_xreadgroup_block(
                    key, group, count, xreadgroup_block_ms,
                    command.get("claim_min_idle_ms"))
                if timed_out is None:
                    return self._redirect()
        if (op == "xreadgroup_multi"
                and xreadgroup_multi_block_ms is not None
                and any(id_str == ">"
                        for _key, id_str in command["streams"])):
            # A blocking multi-stream readgroup with nothing to
            # hand out yet waits for a new entry on any of its
            # ">" streams before the delivery is logged: the wait
            # happens here, on the leader, before the entry is
            # appended — the delivery itself is still decided at
            # apply time, at the entry's exact position in the
            # log, like any other xreadgroup_multi, so every node
            # still agrees on who holds what. A retry whose first
            # attempt already applied (or is still in flight)
            # skips the wait: the submit below returns the first
            # attempt's result instead of waiting out a block for
            # an answer that is already known.
            dedup_key = _dedup_key(command)
            with self.lock:
                already = (dedup_key is not None
                           and (dedup_key in self._dedup
                                or dedup_key in self._dedup_inflight))
            if not already:
                timed_out = self._wait_for_xreadgroup_multi_block(
                    command["streams"], group, consumer,
                    command.get("count"),
                    xreadgroup_multi_block_ms,
                    command.get("noack", False),
                    command.get("claim_min_idle_ms"))
                if timed_out is None:
                    return self._redirect()
        if ((op in ("bzmpop", "bzpopmin", "bzpopmax")
                and bzpop_timeout_s is not None)
                or (op == "blmpop"
                    and blmpop_timeout_s is not None)
                or (op in ("blpop", "brpop")
                    and blpop_timeout_s is not None)
                or (op == "blmove"
                    and blmove_timeout_s is not None)):
            # A blocking multi-key pop with nothing to pop yet
            # waits on the leader before the pop is logged; the
            # pop itself is still decided at apply time. A
            # blocking move (BLMOVE) waits the same way, on its
            # one source key. A retry whose first attempt
            # already applied (or is in flight) skips the wait,
            # like a blocking readgroup.
            dedup_key = _dedup_key(command)
            with self.lock:
                already = (dedup_key is not None
                           and (dedup_key in self._dedup
                                or dedup_key in self._dedup_inflight))
            if not already:
                if op == "blmove":
                    timed_out = self._wait_for_bzpop(
                        [command["key"]], blmove_timeout_s,
                        list_move=True)
                else:
                    timed_out = self._wait_for_bzpop(
                        command["keys"],
                        blmpop_timeout_s if op == "blmpop"
                        else blpop_timeout_s
                        if op in ("blpop", "brpop")
                        else bzpop_timeout_s,
                        list_pop=(op if op in ("blmpop", "blpop",
                                               "brpop")
                                  else False))
                if timed_out is None:
                    return self._redirect()
        if op in ("xreadgroup", "xreadgroup_multi", "xclaim",
                  "xautoclaim", "xgroup_createconsumer"):
            # The wall-clock millisecond this delivery — or this
            # claim, or this consumer creation — is stamped with,
            # fixed here on the leader just before the entry is
            # appended — after any BLOCK wait, so the stamp is the
            # delivery's time, not the time the wait started — and
            # stored in the command itself, so every replica
            # records the same last-seen time and a replay or a
            # snapshot restores it exactly: fixing it at log time
            # (rather than at apply time, when followers would
            # each read their own clock) is what keeps the stamp
            # identical across nodes, the same fix-at-log-time as
            # an xadd auto ID. A retry whose first attempt already
            # applied never logs again, so the stamp is harmless
            # there. For an xclaim — or an xautoclaim — the same
            # stamp is the now the idle check measures against, so
            # every replica agrees on which entries were idle
            # enough to take over. For an xgroup_createconsumer
            # it is the consumer's creation time, so every replica
            # agrees on how long the new consumer has been idle.
            # The stamp must be fixed after the wait, not before
            # it: a blocked CLAIM read that woke on a threshold
            # crossing measures the idle against the moment it
            # woke, or the entry it woke for would not be
            # claimable at apply time.
            command["seen_ms"] = int(time.time() * 1000)
        result = self._submit_write(command)
        if timed_out is not None and result.get("status") == "ok":
            # A copy, not a mutation: the result may be the cached
            # first attempt's dict, shared with the dedup table.
            result = {**result, "timed_out": timed_out}
        return result

    def _wait_for_xreadgroup_block(self, key: str, group: str,
                                   count: int | None,
                                   block_ms: int,
                                   claim_min_idle_ms: int | None = None
                                   ) -> bool | None:
        """Wait for a ``">"`` xreadgroup to have something to hand
        out — the entries appended after the group's last delivery,
        or, with a claim, the pending entries idle long enough to
        claim — so a blocked CLAIM read answers at once when idle
        entries are already there. Since v0.91.0 the wait also
        wakes the moment a pending entry crosses the idle
        threshold mid-BLOCK: the sleep is capped at the next
        threshold crossing, Redis 8.4's wakeup, so a blocked CLAIM
        read in a quiet stream claims the entry as soon as it
        becomes claimable instead of waiting out its block and
        then claiming whatever is idle at apply time.

        Returns True when the wait expired with no change to the
        stream (the caller still submits the write, which answers
        empty), False when a change arrived, when entries were
        already there, or when the key or group does not exist at
        all — no entry can ever make a missing group deliverable,
        so the caller submits at once and the write itself answers
        the error at apply time — and None when this node stopped
        being the leader mid-wait (the caller redirects instead of
        submitting). The wait holds no lock: it long-polls the
        watched stream key, the same watch/condition pattern a
        watch RPC and a blocking XREAD use, so it cannot stall the
        apply path — and the watch is cancelled before returning
        either way, so a timed-out wait leaves nothing registered
        behind. BLOCK 0 (wait forever) is capped at
        WATCH_MAX_TIMEOUT, like a watch: the transport socket
        times out at 30s, so no reply could be sent after that
        anyway.
        """
        wait_s = (WATCH_MAX_TIMEOUT if block_ms == 0
                  else min(block_ms / 1000.0, WATCH_MAX_TIMEOUT))
        with self.lock:
            term = self.current_term
            if self.role != "leader":
                return None
            peeked = self.sm.xreadgroup_peek(
                key, group, count, claim_min_idle_ms,
                int(time.time() * 1000))
            if peeked is None or peeked:
                # No such key or group (or a plain string): no entry
                # can ever make this group deliverable — the write
                # itself answers the error at apply time — and
                # entries already there need no wait at all.
                return False
        cond = threading.Condition()
        arrived: list[dict] = []

        def _wake(event: dict) -> None:
            with cond:
                arrived.append(event)
                cond.notify_all()

        watch_id = self.watch.watch(key, _wake)
        try:
            # Re-check under the lock before waiting: an entry may
            # have committed between the peek above and the watch
            # registration, and the watch only fires on changes
            # after it. The wait then sleeps in slices, re-peeking
            # at the top of each one: a slice ends on a watch event,
            # on the block deadline, or on the next claim threshold
            # — the sleep is capped at the earliest pending entry's
            # crossing, so a blocked CLAIM read wakes the moment an
            # entry becomes claimable. The peek and the threshold
            # read happen outside the condition wait, so the watch
            # callback — which takes only the condition — can never
            # deadlock against the node's lock.
            deadline = time.monotonic() + wait_s
            timed_out = True
            while True:
                with self.lock:
                    if self.role != "leader" or self.current_term != term:
                        return None
                    peeked = self.sm.xreadgroup_peek(
                        key, group, count, claim_min_idle_ms,
                        int(time.time() * 1000))
                    if peeked is None or peeked:
                        return False
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    wait_for = remaining
                    if claim_min_idle_ms is not None:
                        now_ms = int(time.time() * 1000)
                        next_claim = self.sm.xreadgroup_next_claim_ms(
                            key, group, claim_min_idle_ms, now_ms)
                        if next_claim is not None:
                            until_claim = (next_claim - now_ms) / 1000.0
                            # A threshold crossed in the microseconds
                            # since the peek still wakes on the next
                            # slice: sleep a tick, never zero, so the
                            # loop can never spin without waiting.
                            wait_for = min(remaining,
                                           max(until_claim, 0.05))
                with cond:
                    if arrived:
                        timed_out = False
                        break
                    cond.wait(wait_for)
                    if arrived:
                        timed_out = False
                        break
            with self.lock:
                if self.role != "leader" or self.current_term != term:
                    return None
            return timed_out
        finally:
            self.watch.cancel(watch_id)

    def _wait_for_xreadgroup_multi_block(
            self, streams: list, group: str, consumer: str,
            count: int | None, block_ms: int,
            noack: bool = False,
            claim_min_idle_ms: int | None = None) -> bool | None:
        """Wait for a multi-stream ``">"`` xreadgroup to have
        something to hand out — the entries appended after the
        group's last delivery on any of its streams, the
        consumer's own pending entries an explicit-ID stream
        would re-read, or, with a claim, the pending entries idle
        long enough to claim on any ">" stream — so a blocked
        multi-stream read answers
        at once when any stream already has something, and waits
        for a new entry on any ">" stream when none does. Only
        the ">" streams are watched: a new entry on an
        explicit-ID stream cannot make its re-read deliverable —
        a re-read only returns pending entries, which a new entry
        never creates — so a change there is not something to
        wake for. (A pending entry claimed over to this consumer
        mid-BLOCK on an explicit-ID stream does not wake the wait
        either; the next call sees it.) Since v0.91.0 the wait
        also wakes the moment a pending entry on any ">" stream
        crosses the idle threshold mid-BLOCK: the sleep is capped
        at the next threshold crossing, Redis 8.4's wakeup, so a
        blocked CLAIM read in a quiet stream claims the entry as
        soon as it becomes claimable instead of waiting out its
        block.

        Returns True when the wait expired with no change to any
        ">" stream (the caller still submits the write, which
        answers empty), False when a change arrived, when entries
        were already there, or when a key or group does not exist
        on some stream at all — no entry can ever make a missing
        group deliverable, so the caller submits at once and the
        write itself answers the error at apply time — and None
        when this node stopped being the leader mid-wait (the
        caller redirects instead of submitting). The wait holds
        no lock: it long-polls the watched stream keys, the same
        watch/condition pattern a watch RPC and a blocking
        single-stream readgroup use, so it cannot stall the apply
        path — and every watch is cancelled before returning
        either way, so a timed-out wait leaves nothing registered
        behind. BLOCK 0 (wait forever) is capped at
        WATCH_MAX_TIMEOUT, like a watch: the transport socket
        times out at 30s, so no reply could be sent after that
        anyway.
        """
        wait_s = (WATCH_MAX_TIMEOUT if block_ms == 0
                  else min(block_ms / 1000.0, WATCH_MAX_TIMEOUT))
        gt_keys = [key for key, id_str in streams
                   if id_str == ">"]
        with self.lock:
            term = self.current_term
            if self.role != "leader":
                return None
            peeked = self.sm.xreadgroup_multi_peek(
                streams, group, consumer, count, noack,
                claim_min_idle_ms, int(time.time() * 1000))
            if peeked is None or peeked:
                # No such key or group on some stream (or a plain
                # string): no entry can ever make this group
                # deliverable — the write itself answers the
                # error at apply time — and entries already there
                # need no wait at all.
                return False
        cond = threading.Condition()
        arrived: list[dict] = []

        def _wake(event: dict) -> None:
            with cond:
                arrived.append(event)
                cond.notify_all()

        watch_ids = [self.watch.watch(key, _wake) for key in gt_keys]
        try:
            # Re-check under the lock before waiting: an entry may
            # have committed between the peek above and the watch
            # registration, and the watches only fire on changes
            # after they were registered. The wait then sleeps in
            # slices, re-peeking at the top of each one: a slice
            # ends on a watch event, on the block deadline, or on
            # the next claim threshold on any ">" stream — the
            # sleep is capped at the earliest pending entry's
            # crossing, so a blocked CLAIM read wakes the moment
            # an entry becomes claimable. The peek and the
            # threshold read happen outside the condition wait, so
            # the watch callback — which takes only the condition
            # — can never deadlock against the node's lock.
            deadline = time.monotonic() + wait_s
            timed_out = True
            while True:
                with self.lock:
                    if self.role != "leader" or self.current_term != term:
                        return None
                    peeked = self.sm.xreadgroup_multi_peek(
                        streams, group, consumer, count, noack,
                        claim_min_idle_ms, int(time.time() * 1000))
                    if peeked is None or peeked:
                        return False
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    wait_for = remaining
                    if claim_min_idle_ms is not None:
                        now_ms = int(time.time() * 1000)
                        next_claim = self.sm.xreadgroup_multi_next_claim_ms(
                            streams, group, claim_min_idle_ms, now_ms)
                        if next_claim is not None:
                            until_claim = (next_claim - now_ms) / 1000.0
                            # A threshold crossed in the microseconds
                            # since the peek still wakes on the next
                            # slice: sleep a tick, never zero, so the
                            # loop can never spin without waiting.
                            wait_for = min(remaining,
                                           max(until_claim, 0.05))
                with cond:
                    if arrived:
                        timed_out = False
                        break
                    cond.wait(wait_for)
                    if arrived:
                        timed_out = False
                        break
            with self.lock:
                if self.role != "leader" or self.current_term != term:
                    return None
            return timed_out
        finally:
            for watch_id in watch_ids:
                self.watch.cancel(watch_id)

    def _wait_for_bzpop(self, keys: list,
                         timeout_s: float,
                         list_pop: bool = False,
                         list_move: bool = False) -> bool | None:
        """Wait until a blocking pop over ``keys`` has something to pop
        (or a WRONGTYPE to answer), so a blocked pop wakes when a
        member lands on any candidate key — or, with
        ``list_pop`` naming the op (BLMPOP, v0.150.0;
        BLPOP / BRPOP, v0.153.0), when an element lands
        on any candidate list, or, with ``list_move``
        (BLMOVE, v0.152.0, ``keys`` holding the one source),
        when an element lands on the source list.

        Returns True when the wait expired with every key still
        missing/empty (the caller still submits, which answers
        nil), False when a key is ready — members present, or the
        first existing key is a plain string, which waiting could
        never fix — and None when this node stopped being leader
        mid-wait (the caller redirects). Holds no lock while
        waiting: it long-polls every candidate key, the same
        watch/condition pattern a blocking XREADGROUP uses, and
        re-peeks after each wake, so a change that does not make
        the pop ready (a member added then removed, a later key
        filled while an earlier string still decides) keeps
        waiting instead of submitting a nil early. Slices cap at
        0.5s so leader loss is noticed even in silence. Timeout 0
        (wait forever) is capped at WATCH_MAX_TIMEOUT, like a
        watch."""
        wait_s = (WATCH_MAX_TIMEOUT if timeout_s == 0
                  else min(timeout_s, WATCH_MAX_TIMEOUT))

        def _ready() -> bool:
            if list_move:
                return self.sm.blmove_ready(keys[0])
            if list_pop:
                return getattr(self.sm,
                               f"{list_pop}_ready")(keys)
            return self.sm.bzpop_ready(keys)

        with self.lock:
            term = self.current_term
            if self.role != "leader":
                return None
            if _ready():
                return False
        cond = threading.Condition()
        arrived: list[dict] = []

        def _wake(event: dict) -> None:
            with cond:
                arrived.append(event)
                cond.notify_all()

        watch_ids = [self.watch.watch(key, _wake) for key in keys]
        try:
            deadline = time.monotonic() + wait_s
            while True:
                with self.lock:
                    if self.role != "leader" or self.current_term != term:
                        return None
                    if _ready():
                        return False
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return True
                with cond:
                    arrived.clear()
                    cond.wait(min(remaining, 0.5))
        finally:
            for watch_id in watch_ids:
                self.watch.cancel(watch_id)

    def _on_watch(self, msg: dict) -> dict:
        """Serve a watch RPC by long-polling the local WatchManager.

        ``{"type": "watch", "key": ..., "prefix": ..., "timeout": ...}``
        registers a callback, waits up to ``timeout`` seconds for the
        first committed change to the key (or prefix), and replies
        with every event that arrived in that window. Any node can
        serve a watch — the apply path fires on leader and followers
        alike — so there is no leader redirect and no read-index
        round: a watch on a lagging follower simply fires later, once
        that node applies the entry. The wait happens on this handler
        thread with no lock held (the callback only appends to a list
        under its own condition), so it cannot stall the apply path
        or the node's lock; a raising or slow watcher is impossible
        here because the callback does no work beyond recording the
        event. The watch is cancelled before replying either way, so
        a timed-out watch leaves nothing registered behind.
        """
        key = msg.get("key")
        if not isinstance(key, str) or not key:
            return {"type": "watch_response", "status": "error",
                    "error": "watch needs a non-empty key"}
        try:
            timeout = float(msg.get("timeout") or 0.0)
        except (TypeError, ValueError):
            return {"type": "watch_response", "status": "error",
                    "error": "timeout must be a number of seconds"}
        timeout = max(0.0, min(timeout, WATCH_MAX_TIMEOUT))
        prefix = bool(msg.get("prefix", False))
        events: list[dict] = []
        cond = threading.Condition()

        def _record(event: dict) -> None:
            with cond:
                events.append(event)
                cond.notify_all()

        watch_id = self.watch.watch(key, _record, prefix=prefix)
        try:
            deadline = time.monotonic() + timeout
            with cond:
                while not events:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    cond.wait(remaining)
                # Any further events that landed while we were waking
                # ride along too; the client re-issues to keep
                # watching either way.
                seen = list(events)
        finally:
            self.watch.cancel(watch_id)
        return {"type": "watch_response",
                "status": "ok" if seen else "timeout",
                "events": seen}

    # ------------------------------------------------------------------
    # Membership changes (Raft §6, single-server)
    # ------------------------------------------------------------------
    def _on_membership_request(self, msg: dict) -> dict:
        """Handle a client add_server / remove_server / add_learner /
        remove_learner / promote_learner request.

        Only the leader drives a change, and only one voting change at
        a time (see _membership_change_in_progress). An add first
        replicates the log to the new server as a non-voting peer and
        waits for it to catch up; only then is the change submitted,
        in two phases for a voter (see _submit_joint_change): a
        joint_config entry (C-old,new), then a final_config entry
        (C-new). A learner add is simpler — a learner is not a voting
        change, so it needs no joint consensus and no in-flight flag:
        catch it up, then commit one add_learner entry. A promotion
        is a voting change with the catch-up already done: the learner
        has been replicating all along, so the leader only waits for
        its match_index to reach the log end and then runs the same
        two-phase change, with no remove-learner and no second
        catch-up (see _promote_learner). A leader that removes
        itself steps down as soon as the final entry commits (in
        _apply_config_entry). Runs on a connection thread; the
        catch-up and commit waits happen outside the lock.
        """
        op = msg.get("op")
        server_id = msg.get("server_id")
        if not server_id:
            return {"type": "client_response", "status": "error",
                    "error": "server_id is required"}
        with self.lock:
            if self._is_removed():
                return {"type": "client_response", "status": "error",
                        "error": "this node was removed from the cluster"}
            if self.role != "leader":
                return self._redirect()
            if op == "add_learner":
                addr = msg.get("addr")
                if not addr or len(addr) != 2:
                    return {"type": "client_response", "status": "error",
                            "error": "addr [host, port] is required"}
                if server_id in self.config:
                    return {"type": "client_response", "status": "error",
                            "error": f"{server_id} is already a member"}
                if server_id in self.learners:
                    return {"type": "client_response", "status": "error",
                            "error": f"{server_id} is already a learner"}
                if any(a == (addr[0], int(addr[1]))
                       for a in self.peers.values()) or (
                        self._self_addr is not None
                        and self._self_addr == (addr[0], int(addr[1]))):
                    return {"type": "client_response", "status": "error",
                            "error": f"address {addr} is already in use"}
            elif op == "remove_learner":
                if server_id not in self.learners:
                    return {"type": "client_response", "status": "error",
                            "error": f"{server_id} is not a learner"}
            elif op == "promote_learner":
                if self._membership_change_in_progress():
                    return {"type": "client_response", "status": "error",
                            "error": "a membership change is already in progress"}
                if server_id in self.config:
                    return {"type": "client_response", "status": "error",
                            "error": f"{server_id} is already a member"}
                if server_id not in self.learners:
                    return {"type": "client_response", "status": "error",
                            "error": f"{server_id} is not a learner"}
                self._membership_change = {
                    "op": op, "server_id": server_id, "index": None}
            else:
                if self._membership_change_in_progress():
                    return {"type": "client_response", "status": "error",
                            "error": "a membership change is already in progress"}
                if op == "add_server":
                    addr = msg.get("addr")
                    if not addr or len(addr) != 2:
                        return {"type": "client_response", "status": "error",
                                "error": "addr [host, port] is required"}
                    if server_id in self.config:
                        return {"type": "client_response", "status": "error",
                                "error": f"{server_id} is already a member"}
                    if server_id in self.learners:
                        return {"type": "client_response", "status": "error",
                                "error": f"{server_id} is a learner; remove "
                                         "it as a learner first"}
                    if any(a == (addr[0], int(addr[1]))
                           for a in self.peers.values()) or (
                            self._self_addr is not None
                            and self._self_addr == (addr[0], int(addr[1]))):
                        return {"type": "client_response", "status": "error",
                                "error": f"address {addr} is already in use"}
                    self._membership_change = {
                        "op": op, "server_id": server_id, "index": None}
                else:  # remove_server
                    if server_id not in self.config:
                        return {"type": "client_response", "status": "error",
                                "error": f"{server_id} is not a member"}
                    if len(self.config) <= 1:
                        return {"type": "client_response", "status": "error",
                                "error": "cannot remove the last member"}
                    self._membership_change = {
                        "op": op, "server_id": server_id, "index": None}
        try:
            if op == "add_server":
                return self._add_server(server_id, (addr[0], int(addr[1])))
            if op == "add_learner":
                return self._add_learner(server_id, (addr[0], int(addr[1])))
            if op == "remove_learner":
                return self._remove_learner(server_id)
            if op == "promote_learner":
                return self._promote_learner(server_id)
            return self._remove_server(server_id)
        finally:
            with self.lock:
                # The change is over (committed, timed out, or failed):
                # clear the flag so the next change can start. The
                # in-progress check also clears a flag whose entry has
                # committed, so a stale flag can never wedge the
                # cluster if this finally block is somehow skipped.
                if (self._membership_change is not None
                        and self._membership_change.get("server_id") == server_id
                        and self._membership_change.get("op") == op):
                    self._membership_change = None

    def _add_server(self, server_id: str, addr: tuple[str, int]) -> dict:
        """Add one server: catch it up as a non-voting peer, then commit
        the config entry that makes it a voter. Caller holds no lock
        (the flag is already set)."""
        with self.lock:
            target = self._last_log_index()
            self.peers[server_id] = addr
            self._non_voting.add(server_id)
            self._init_peer_state(server_id, 1)
        # Drive replication to the new peer right away instead of
        # waiting for the next heartbeat; heartbeats keep driving it
        # afterwards through _send_heartbeats.
        threading.Thread(target=self._replicate_to_peer, args=(server_id,),
                         daemon=True).start()
        deadline = time.monotonic() + self.membership_catchup_timeout
        while time.monotonic() < deadline:
            with self.lock:
                if self.role != "leader":
                    self._drop_catchup_peer(server_id)
                    return {"type": "client_response", "status": "error",
                            "error": "lost leadership while adding server"}
                if self.match_index.get(server_id, 0) >= target:
                    break
            time.sleep(0.02)
        else:
            with self.lock:
                self._drop_catchup_peer(server_id)
            return {"type": "client_response", "status": "error",
                    "error": f"{server_id} did not catch up in time"}
        # Caught up: the two-phase change (joint entry, then final).
        return self._submit_joint_change("add_server", server_id, addr)

    def _drop_catchup_peer(self, server_id: str) -> None:
        """Forget a server whose add failed before its config entry was
        appended: it never became a member, so remove it from the
        address book and the leader state. Lock held."""
        self.peers.pop(server_id, None)
        self._non_voting.discard(server_id)
        for table in (self.next_index, self.match_index):
            table.pop(server_id, None)
        self._in_flight.pop(server_id, None)
        self._next_to_send.pop(server_id, None)
        self._pipeline_epoch.pop(server_id, None)
        self._pipeline_acks.pop(server_id, None)
        self._max_in_flight.pop(server_id, None)
        self._peer_retry_after.pop(server_id, None)
        self._pipeline_failures.pop(server_id, None)
        self._replicating.discard(server_id)

    def _add_learner(self, server_id: str, addr: tuple[str, int]) -> dict:
        """Add one learner: catch it up as a peer, then commit the
        config entry that records it as a learner. Caller holds no
        lock (no flag is set for a learner add).

        Unlike _add_server there is no joint consensus: a learner is
        not a voting change, so one add_learner entry is the whole
        change, and it commits on a majority of the voting config
        alone — the learner's own ack never counts toward it. The
        catch-up wait is the same shape as a voter's: the server must
        hold the log before it is recorded, so a learner never joins
        with a stale state machine and its first stale read is a real
        one."""
        with self.lock:
            target = self._last_log_index()
            self.peers[server_id] = addr
            self._init_peer_state(server_id, 1)
        # Drive replication to the new peer right away instead of
        # waiting for the next heartbeat; heartbeats keep driving it
        # afterwards through _send_heartbeats.
        threading.Thread(target=self._replicate_to_peer, args=(server_id,),
                         daemon=True).start()
        deadline = time.monotonic() + self.membership_catchup_timeout
        while time.monotonic() < deadline:
            with self.lock:
                if self.role != "leader":
                    self._drop_catchup_peer(server_id)
                    return {"type": "client_response", "status": "error",
                            "error": "lost leadership while adding learner"}
                if self.match_index.get(server_id, 0) >= target:
                    break
            time.sleep(0.02)
        else:
            with self.lock:
                self._drop_catchup_peer(server_id)
            return {"type": "client_response", "status": "error",
                    "error": f"{server_id} did not catch up in time"}
        # Caught up: the one learner entry (see _apply_config_entry).
        return self._submit_config_entry(
            {"op": "add_learner", "server_id": server_id,
             "addr": [addr[0], addr[1]]})

    def _remove_learner(self, server_id: str) -> dict:
        """Remove one learner: commit the config entry that drops it
        from the learner set. The leader keeps replicating to it
        until it has applied the entry (see _apply_learner_removal),
        so it learns it is out. Caller holds no lock."""
        return self._submit_config_entry(
            {"op": "remove_learner", "server_id": server_id})

    def _promote_learner(self, server_id: str) -> dict:
        """Promote a caught-up learner to a voter, in one joint
        transition. Caller holds no lock (the flag is already set).

        The learner has been replicating all along, so there is no
        second catch-up from index 1 and no remove-learner first:
        wait only until its match_index reaches the log end, then run
        the same two-phase change an add_server runs
        (_submit_joint_change with change_op "promote_learner"), and
        the final_config entry moves it out of the learner set and
        into the voting config atomically (see _apply_config_entry).
        A learner that never catches up — it is down, or partitioned
        — fails here and stays a learner: its peer state is left
        alone, so replication to it resumes on its own and the
        promotion can be retried. A remove_learner that lands while
        the wait runs is re-checked just before the joint entry is
        submitted, so the promotion does not resurrect a learner
        that was just removed.
        """
        with self.lock:
            target = self._last_log_index()
            if server_id not in self.learners:
                return {"type": "client_response", "status": "error",
                        "error": f"{server_id} is not a learner"}
            if self.learners[server_id] is None:
                # A learner with no recorded address cannot join the
                # voting config: C-new needs an address to replicate
                # to. Only a hand-built entry can produce this; the
                # wire path always records one.
                return {"type": "client_response", "status": "error",
                        "error": f"{server_id} has no recorded address"}
            if server_id not in self.next_index:
                # A leader that inherited this learner (e.g. through
                # a restart) has no replication state for it yet:
                # start it from 1 like a fresh catch-up peer instead
                # of assuming it is caught up. A learner that already
                # has state keeps it — this never clobbers progress.
                self._init_peer_state(server_id, 1)
        # Drive replication to the learner right away instead of
        # waiting for the next heartbeat; heartbeats keep driving it
        # afterwards through _send_heartbeats.
        threading.Thread(target=self._replicate_to_peer, args=(server_id,),
                         daemon=True).start()
        deadline = time.monotonic() + self.membership_catchup_timeout
        while time.monotonic() < deadline:
            with self.lock:
                if self.role != "leader":
                    return {"type": "client_response", "status": "error",
                            "error": "lost leadership while promoting learner"}
                if self.match_index.get(server_id, 0) >= target:
                    break
            time.sleep(0.02)
        else:
            return {"type": "client_response", "status": "error",
                    "error": f"{server_id} did not catch up in time"}
        # Still a learner? A remove_learner that committed during the
        # wait took it out of the set; promoting it now would undo a
        # removal the cluster already agreed on.
        with self.lock:
            if server_id not in self.learners:
                return {"type": "client_response", "status": "error",
                        "error": f"{server_id} is not a learner"}
            addr = self.learners[server_id]
        # Caught up and still a learner: the two-phase change (joint
        # entry, then final). The final entry pops it from the learner
        # set as it adopts C-new, so the move is atomic.
        return self._submit_joint_change("promote_learner", server_id, addr)

    def _remove_server(self, server_id: str) -> dict:
        """Remove one server: the two-phase change (joint entry, then
        final). The entry is replicated to the removed server too (it
        is still a peer until the entry is applied), so it learns of
        its own removal and stops participating. Caller holds no lock."""
        return self._submit_joint_change("remove_server", server_id, None)

    def _submit_config_entry(self, command: dict) -> dict:
        """Append a membership command to the log, replicate it, wait
        for commit — like _submit_write, except success is judged by
        the commit alone: a leader that removes itself steps down as
        soon as the entry commits, and that must still report success
        to the client (the removal did happen)."""
        with self.lock:
            if self.role != "leader":
                return self._redirect()
            entry = {"term": self.current_term, "command": command}
            index = self._append_entry(entry)
            # Only a voting change carries the in-flight flag: a
            # learner entry must not stamp a voting change's index —
            # the flag's index is how _membership_change_in_progress
            # knows whether the voting change's entry committed.
            if (command.get("op") in ("joint_config", "final_config")
                    and self._membership_change is not None):
                self._membership_change["index"] = index
            peers = list(self.peers)

        threads = [
            threading.Thread(target=self._replicate_to_peer, args=(p,), daemon=True)
            for p in peers
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=RPC_TIMEOUT * 4)

        deadline = time.monotonic() + CLIENT_COMMIT_TIMEOUT
        with self.commit_cond:
            while self.commit_index < index:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {"type": "client_response", "status": "timeout",
                            "error": "membership change did not commit in time"}
                self.commit_cond.wait(timeout=remaining)
        return {"type": "client_response", "status": "ok"}

    def _final_config_command(self) -> dict | None:
        """The final_config entry that closes the joint transition in
        progress: adopt C-new. Lock held; None when no transition is
        open."""
        if self._joint_new is None:
            return None
        return {"op": "final_config",
                "new": _config_list_of(self._joint_new)}

    def _complete_joint_transition(self) -> dict:
        """Drive the open joint transition to its end: append the
        final_config entry and wait for it to commit. Caller holds no
        lock.

        Exactly one thread drives: if another thread is already
        driving, wait for it and report its outcome instead of
        appending a second final entry. The driver can be the client
        thread that submitted the joint entry, the thread
        _apply_config_entry spawned when this leader applied it, or
        the thread _become_leader spawned when a new leader inherited
        it — all three funnel here. A driver that loses leadership
        reports the failure; the next leader picks the transition up
        again from _become_leader.
        """
        with self.lock:
            if self._joint_new is None:
                return {"type": "client_response", "status": "ok"}
            if self._joint_completion_running:
                driver = False
            else:
                self._joint_completion_running = True
                driver = True
        if not driver:
            deadline = time.monotonic() + CLIENT_COMMIT_TIMEOUT
            while time.monotonic() < deadline:
                with self.lock:
                    if self._joint_new is None:
                        return {"type": "client_response", "status": "ok"}
                    if not self._joint_completion_running:
                        break
                time.sleep(0.02)
            with self.lock:
                if self._joint_new is None:
                    return {"type": "client_response", "status": "ok"}
            return {"type": "client_response", "status": "timeout",
                    "error": "joint transition did not complete in time"}
        try:
            with self.lock:
                command = self._final_config_command()
            if command is None:
                return {"type": "client_response", "status": "ok"}
            return self._submit_config_entry(command)
        finally:
            with self.lock:
                self._joint_completion_running = False

    def _submit_joint_change(self, change_op: str, server_id: str,
                             addr: tuple[str, int] | None) -> dict:
        """Two-phase membership change (Raft dissertation §6).

        Phase one appends a joint_config entry (C-old,new): from the
        moment it commits, every quorum — commit, election, lease —
        needs a majority of BOTH configs, so an old-majority-only
        quorum cannot commit anything and two leaders in one term
        stay impossible while the configs differ. Phase two appends
        the final_config entry (C-new) and waits for it to commit;
        only then is the change done. If the leader dies between the
        phases, the next leader completes the transition from
        _become_leader, and a client that sees an error can retry:
        the change is either already done (the final entry committed)
        or still open (a new leader finishes it). Caller holds no lock.
        """
        with self.lock:
            if self.role != "leader":
                return self._redirect()
            new_config = dict(self.config)
            if change_op in ("add_server", "promote_learner"):
                new_config[server_id] = tuple(addr) if addr else None
            else:  # remove_server
                new_config.pop(server_id, None)
            joint = {"op": "joint_config", "change_op": change_op,
                     "server_id": server_id,
                     "addr": [addr[0], addr[1]] if addr else None,
                     "old": _config_list_of(self.config),
                     "new": _config_list_of(new_config)}
        result = self._submit_config_entry(joint)
        if result.get("status") != "ok":
            return result
        return self._complete_joint_transition()

    def _redirect(self) -> dict:
        leader_id, addr = self.leader_info()
        return {"type": "client_response", "status": "not_leader",
                "leader": leader_id,
                "leader_addr": list(addr) if addr else None}

    def _submit_write(self, command: dict) -> dict:
        """Append a command to the log, replicate it, wait for commit.

        Leader-side group commit: a write does not append on its own.
        It joins the currently open batch (or opens one, becoming its
        flusher), and the flusher appends the whole batch with a single
        fsync once the batch window closes — or as soon as the batch
        fills up to group_commit_max_batch, if one is set. Concurrent
        client writes in the same window therefore share one fsync
        instead of paying one each; a lone sequential write just pays
        the window. With group_commit_window_ms=0 the flusher does not
        wait at all, so every write pays its own fsync exactly as
        before group commit. A writer arriving at a full batch waits
        for the flusher to take it, then opens the next batch, so no
        batch ever exceeds the cap. Membership entries bypass this —
        they are rare, and their caller tracks the entry's index
        directly.

        Deduplication: a write carrying a (client_id, request_id) that
        is already applied returns the cached result without appending
        anything, and one whose first attempt is still in flight joins
        that attempt's waiter instead of appending a duplicate — so a
        client that retries after a lost response gets at-most-once
        semantics.
        """
        join_waiter: dict | None = None
        key: tuple[str, str] | None = None
        flush_batch = False
        with self.lock:
            if self.role != "leader":
                return self._redirect()
            key = _dedup_key(command)
            if key is not None:
                if key in self._dedup:
                    # Already applied: the retry is a no-op.
                    return dict(self._dedup[key])
                join_waiter = self._dedup_inflight.get(key)
            if join_waiter is None:
                waiter = {"command": command, "index": None,
                          "event": threading.Event(), "result": None}
                if key is not None:
                    self._dedup_inflight[key] = waiter
            else:
                waiter = join_waiter
        if join_waiter is None:
            # Place the waiter in a batch, outside the lock when we
            # have to wait for a full batch to be taken. The flusher
            # sets _batch_taken when it takes the batch; if it never
            # does (it lost leadership without flushing, say) the wait
            # times out and we join whatever batch is open instead of
            # waiting forever — the cap is a batching knob, not a
            # correctness gate.
            place_deadline = time.monotonic() + CLIENT_COMMIT_TIMEOUT
            while True:
                with self.lock:
                    if self._write_batch is None:
                        self._write_batch = [waiter]
                        self._batch_ready.clear()
                        self._batch_taken.clear()
                        flush_batch = True
                        break
                    full = (self.group_commit_max_batch > 0
                            and len(self._write_batch)
                            >= self.group_commit_max_batch)
                    # With the window disabled there is no batching at
                    # all: a writer never joins an open batch, it waits
                    # for the flusher to take it and opens its own, so
                    # every write is a batch of one and pays its own
                    # fsync exactly as before group commit.
                    if not full and self.group_commit_window > 0:
                        self._write_batch.append(waiter)
                        if (self.group_commit_max_batch > 0
                                and len(self._write_batch)
                                >= self.group_commit_max_batch):
                            self._batch_ready.set()
                        break
                    if time.monotonic() >= place_deadline:
                        # Stuck flusher: join anyway rather than wait
                        # forever — the cap is a batching knob, not a
                        # correctness gate.
                        self._write_batch.append(waiter)
                        break
                    taken = self._batch_taken
                taken.wait(timeout=1.0)
        if flush_batch:
            # Wait outside the lock so concurrent writes can join the
            # batch, then flush it: one append (one fsync) for all of
            # them, and one commit wait for the batch's last index.
            # The wait ends early when the batch fills up
            # (_batch_ready), and immediately when the window is 0.
            self._batch_ready.wait(timeout=self.group_commit_window)
            self._flush_write_batch()
        waiter["event"].wait(timeout=CLIENT_COMMIT_TIMEOUT)
        result = waiter["result"]
        if result is None:
            # The flusher never woke us (it crashed or lost leadership
            # without failing the batch): drop our inflight claim so a
            # retry with the same id can proceed, then report a timeout
            # rather than hanging the client past its deadline.
            with self.lock:
                if (key is not None
                        and self._dedup_inflight.get(key) is waiter):
                    del self._dedup_inflight[key]
            return {"type": "client_response", "status": "timeout",
                    "error": "write did not commit in time"}
        return result

    def _flush_write_batch(self) -> None:
        """Flush the open client-write batch: append every entry with
        one fsync, replicate, wait for the batch's last index to
        commit, then wake every waiter with the shared result. Runs
        on the thread of the first writer in the batch."""
        with self.lock:
            batch = self._write_batch
            self._write_batch = None
            if not batch:
                return
            # The batch is taken: a writer waiting at a full batch may
            # open the next one now (see _submit_write).
            self._batch_taken.set()
            if self.role != "leader":
                # Leadership was lost while the batch was forming: fail
                # every waiter so it redirects instead of hanging.
                for w in batch:
                    self._clear_inflight(w)
                    w["result"] = {"type": "client_response",
                                   "status": "error",
                                   "error": "lost leadership while committing"}
                    w["event"].set()
                return
            entries = [{"term": self.current_term, "command": w["command"]}
                       for w in batch]
            last_index = self._append_entries(entries)
            for i, w in enumerate(batch):
                w["index"] = last_index - len(batch) + 1 + i
                # The term of the entry itself, not the term when the
                # waiter is woken: leadership may have changed hands
                # in between, and the session token must name the
                # entry's own term.
                w["term"] = self.current_term
            peers = list(self.peers)

        # Replicate in parallel; each thread updates match/next and may
        # advance the commit index.
        threads = [
            threading.Thread(target=self._replicate_to_peer, args=(p,), daemon=True)
            for p in peers
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=RPC_TIMEOUT * 4)

        deadline = time.monotonic() + CLIENT_COMMIT_TIMEOUT
        with self.commit_cond:
            while self.commit_index < last_index:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self.commit_cond.wait(timeout=remaining)
            if self.commit_index >= last_index:
                if self.role != "leader":
                    result: dict = {"type": "client_response",
                                    "status": "error",
                                    "error": "lost leadership while committing"}
                else:
                    result = {"type": "client_response", "status": "ok"}
            else:
                result = {"type": "client_response", "status": "timeout",
                          "error": "write did not commit in time"}
        # Wake every waiter — and only now drop their inflight claims:
        # by the time a waiter is woken the entry is committed (so the
        # dedup table already holds it via _apply_committed) or the
        # batch failed (so nothing was appended), and a retry arriving
        # after this point takes the _dedup path or appends fresh.
        # A waiter whose entry has an apply-time result (a set, a CAS,
        # an expire, an expireat / pexpireat, or a getex) gets that
        # result, not the shared ok: the outcome was
        # decided when the entry applied, and the waiter must learn it,
        # not just that the entry committed. Apply results for this
        # batch are pruned here, once every waiter has its own — and
        # only this batch's: batches flush concurrently, so pruning
        # every result up to last_index could delete another batch's
        # CAS outcome before its flusher read it, and that waiter
        # would then get the shared "ok" for a CAS that actually
        # failed.
        with self.lock:
            for w in batch:
                own = (self._apply_results.get(w["index"])
                       if result.get("status") == "ok" else None)
                w["result"] = dict(own) if own is not None else dict(result)
                # Every committed write reports the log index (and term)
                # of its own entry: the client session uses it as its
                # read-your-writes watermark, and a retried write
                # reports the same index as the first attempt.
                if w["index"] is not None:
                    w["result"]["index"] = w["index"]
                    w["result"]["term"] = w.get("term")
                w["event"].set()
                self._clear_inflight(w)
            for w in batch:
                if w["index"] is not None:
                    self._apply_results.pop(w["index"], None)

    # ------------------------------------------------------------------
    # ReadIndex pending reads
    # ------------------------------------------------------------------
    def _register_pending_read(self, read_index: int, term: int) -> threading.Event:
        """Register a read waiting for the state machine to apply up to
        ``read_index``. Lock held. Returns an event that is set once the
        read can be served (apply caught up) or the node loses
        leadership — the waiter re-checks both itself after waking."""
        event = threading.Event()
        self._pending_reads.append(
            {"read_index": read_index, "term": term, "event": event})
        return event

    def _unregister_pending_read(self, event: threading.Event) -> None:
        """Drop a pending read (timed out, or served after its event was
        set). Lock held. A no-op if the read was already resolved or
        failed, since those paths remove it from the list themselves."""
        self._pending_reads = [p for p in self._pending_reads
                               if p["event"] is not event]

    def _resolve_pending_reads(self) -> None:
        """Wake every pending read whose index the state machine has now
        applied. Lock held; called from _apply_committed after
        last_applied advances. Reads still ahead of the applied prefix
        stay registered and keep waiting."""
        ready, waiting = [], []
        for p in self._pending_reads:
            (ready if p["read_index"] <= self.last_applied else waiting).append(p)
        self._pending_reads = waiting
        for p in ready:
            p["event"].set()

    def _fail_pending_reads(self) -> None:
        """Wake all pending reads because leadership changed. Lock held.
        Waiters re-check role/term after waking and return a redirect
        instead of serving from a deposed leader."""
        for p in self._pending_reads:
            p["event"].set()
        self._pending_reads = []

    def _serve_read(self, key: str | None = None,
                    min_index: int = 0,
                    session_term: int | None = None,
                    keys: list[str] | None = None,
                    stale_ok: bool = False,
                    ttl_key: str | None = None,
                    pttl_key: str | None = None,
                    expiretime_key: str | None = None,
                    expiretime_ms: bool = False,
                    strlen_key: str | None = None,
                    exists_keys: list[str] | None = None,
                    dbsize: bool = False,
                    bigkeys: bool = False,
                    memkeys: bool = False,
                    hotkeys: bool = False,
                    keyscan: bool = False,
                    keyscan_cursor: int = 0,
                    keyscan_match: str | None = None,
                    keyscan_count: int = 10,
                    keyscan_type: str | None = None,
                    randomkey: bool = False,
                    touch_keys: list[str] | None = None,
                    type_key: str | None = None,
                    object_key: str | None = None,
                    object_sub: str | None = None,
                    memory_key: str | None = None,
                    memory_samples: int = 5,
                    memory_stats: bool = False,
                    memory_doctor: bool = False,
                    dump_key: str | None = None,
                    sort_key: str | None = None,
                    sort_by: str | None = None,
                    sort_limit_offset: int | None = None,
                    sort_limit_count: int | None = None,
                    sort_get: list[str] | None = None,
                    sort_desc: bool = False,
                    sort_alpha: bool = False,
                    getrange_key: str | None = None,
                    getrange_start: int | None = None,
                    getrange_end: int | None = None,
                    getbit_key: str | None = None,
                    getbit_offset: int | None = None,
                    bitcount_key: str | None = None,
                    bitcount_start: int | None = None,
                    bitcount_end: int | None = None,
                    bitcount_mode: str = "BYTE",
                    pfcount_key: str | None = None,
                    geodist_key: str | None = None,
                    geodist_member1: str | None = None,
                    geodist_member2: str | None = None,
                    geodist_unit: str = "m",
                    lrange_key: str | None = None,
                    lrange_start: int = 0,
                    lrange_stop: int = -1,
                    llen_key: str | None = None,
                    smembers_key: str | None = None,
                    scard_key: str | None = None,
                    sismember_key: str | None = None,
                    sismember_member: str | None = None,
                    srandmember_key: str | None = None,
                    srandmember_count: int | None = None,
                    set_algebra_op: str | None = None,
                    set_algebra_keys: list[str] | None = None,
                    lindex_key: str | None = None,
                    lindex_index: int = 0,
                    lpos_key: str | None = None,
                    lpos_element: str | None = None,
                    lpos_rank: int = 1,
                    lpos_count: int | None = None,
                    lpos_maxlen: int = 0,
                    hget_key: str | None = None,
                    hget_field: str | None = None,
                    hgetall_key: str | None = None,
                    hlen_key: str | None = None,
                    hexists_key: str | None = None,
                    hexists_field: str | None = None,
                    hkeys_key: str | None = None,
                    hvals_key: str | None = None,
                    hmget_key: str | None = None,
                    hmget_fields: list[str] | None = None,
                    hscan_key: str | None = None,
                    hscan_cursor: int = 0,
                    hscan_match: str | None = None,
                    hscan_count: int = 10,
                    zrange_key: str | None = None,
                    zrange_start=0,
                    zrange_stop=-1,
                    zrange_withscores: bool = False,
                    zrange_by: str = "RANK",
                    zrange_rev: bool = False,
                    zrange_offset: int | None = None,
                    zrange_count: int | None = None,
                    zscore_key: str | None = None,
                    zscore_member: str | None = None,
                    zcard_key: str | None = None,
                    zrevrange_key: str | None = None,
                    zrevrange_start: int = 0,
                    zrevrange_stop: int = -1,
                    zrevrange_withscores: bool = False,
                    zrank_key: str | None = None,
                    zrank_member: str | None = None,
                    zrank_withscore: bool = False,
                    zrevrank_key: str | None = None,
                    zrevrank_member: str | None = None,
                    zrevrank_withscore: bool = False,
                    zrangebyscore_key: str | None = None,
                    zrangebyscore_min: str | int | float = "-inf",
                    zrangebyscore_max: str | int | float = "+inf",
                    zrangebyscore_withscores: bool = False,
                    zrangebyscore_offset: int = 0,
                    zrangebyscore_count: int | None = None,
                    zrevrangebyscore_key: str | None = None,
                    zrevrangebyscore_max: str | int | float = "+inf",
                    zrevrangebyscore_min: str | int | float = "-inf",
                    zrevrangebyscore_withscores: bool = False,
                    zrevrangebyscore_offset: int = 0,
                    zrevrangebyscore_count: int | None = None,
                    zcount_key: str | None = None,
                    zcount_min: str | int | float = "-inf",
                    zcount_max: str | int | float = "+inf",
                    zmscore_key: str | None = None,
                    zmscore_members: list[str] | None = None,
                    zrangebylex_key: str | None = None,
                    zrangebylex_min: str = "-",
                    zrangebylex_max: str = "+",
                    zrangebylex_offset: int = 0,
                    zrangebylex_count: int | None = None,
                    zrevrangebylex_key: str | None = None,
                    zrevrangebylex_max: str = "+",
                    zrevrangebylex_min: str = "-",
                    zrevrangebylex_offset: int = 0,
                    zrevrangebylex_count: int | None = None,
                    zlexcount_key: str | None = None,
                    zlexcount_min: str = "-",
                    zlexcount_max: str = "+",
                    zrandmember_key: str | None = None,
                    zrandmember_count: int | None = None,
                    zrandmember_withscores: bool = False,
                    zscan_key: str | None = None,
                    zscan_cursor: int = 0,
                    zscan_match: str | None = None,
                    zscan_count: int = 10,
                    zdiff_keys: list[str] | None = None,
                    zdiff_withscores: bool = False,
                    zcombine_op: str | None = None,
                    zcombine_keys: list[str] | None = None,
                    zcombine_weights: list[float] | None = None,
                    zcombine_aggregate: str = "SUM",
                    zcombine_withscores: bool = False,
                    zintercard_keys: list[str] | None = None,
                    zintercard_limit: int = 0,
                    xlen_key: str | None = None,
                    xrange_key: str | None = None,
                    xrange_start: str = "-",
                    xrange_end: str = "+",
                    xrange_count: int | None = None,
                    xrevrange_key: str | None = None,
                    xrevrange_end: str = "+",
                    xrevrange_start: str = "-",
                    xrevrange_count: int | None = None,
                    xread_keys: list[str] | None = None,
                    xread_ids: list[str] | None = None,
                    xread_count: int | None = None,
                    xread_block_ms: int | None = None,
                    xpending_key: str | None = None,
                    xpending_group: str | None = None,
                    xpending_entries_key: str | None = None,
                    xpending_entries_group: str | None = None,
                    xpending_entries_start: str = "-",
                    xpending_entries_end: str = "+",
                    xpending_entries_count: int | None = None,
                    xpending_entries_consumer: str | None = None,
                    xpending_entries_min_idle_ms: int | None = None,
                    xinfo_key: str | None = None,
                    xinfo_sub: str = "STREAM",
                    xinfo_group: str | None = None,
                    xinfo_full: bool = False,
                    xinfo_count: int | None = None,
                    scan_prefix: str | None = None,
                    scan_limit: int = MAX_KEYS_SCAN,
                    scan_start_after: str | None = None) -> dict:
        """ReadIndex read (Raft dissertation §6.4).

        ``key`` serves one key; ``keys`` serves a multi-get instead —
        the same leadership confirmation and apply wait for the whole
        batch, and the reply carries ``values`` aligned with
        ``keys`` instead of ``value``. ``ttl_key`` serves a TTL
        query instead — how many more log entries that key has
        left, in Redis's -2/-1 convention, plus the deadline
        itself — read off the applied state machine like any other
        read, so it is exactly as linearizable as a ``get``.
        ``expiretime_key`` serves an absolute-deadline query
        instead — the key's wall-clock deadline in Unix seconds
        (or milliseconds with ``expiretime_ms``), Redis
        EXPIRETIME / PEXPIRETIME, in the ``expiretime`` /
        ``pexpiretime`` field, -2 for a missing key and -1 for
        a key with no wall-clock deadline — plus
        ``wall_deadline`` and the log-entry ``deadline``, so a
        log-entry key's -1 still names its purge index; read
        off the applied state machine the same way.
        ``pttl_key`` serves a remaining-wall-time query
        instead — the wall-clock milliseconds that key has
        left, Redis PTTL, in the ``pttl`` field, -2 for a
        missing key and -1 for a key with no wall-clock
        deadline — plus ``wall_deadline`` and the log-entry
        ``deadline``, so a log-entry key's -1 still names its
        purge index; measured against this node's clock at
        the read index the reply names.
        ``strlen_key`` serves a length query instead — the length
        of the string value at that key, 0 for a missing key,
        Redis STRLEN — read off the applied state machine the
        same way, so it is exactly as linearizable as a ``get``.
        ``exists_keys`` serves a presence count instead — how
        many of those keys exist, a key named twice counting
        twice, Redis EXISTS — read off the applied state
        machine the same way, so it is exactly as
        linearizable as a ``get``. ``dbsize`` serves a key
        count instead — how many keys
        the applied state machine holds, Redis DBSIZE — read
        off the applied state machine the same way, so it is
        exactly as linearizable as a ``get``. ``bigkeys``
        serves the largest key of each type instead —
        redis-cli ``--bigkeys``, in the reply's ``bigkeys``
        field — measured off the applied state machine the
        same way, so the keyspace measured is the committed
        one at the read index the reply names; the scan
        notes no access on any key. ``memkeys`` serves
        the largest key of each type by MEMORY USAGE
        estimate instead — redis-cli ``--memkeys``, in the
        reply's ``memkeys`` field — measured off the
        applied state machine the same way, so the
        keyspace measured is the committed one at the read
        index the reply names; the scan notes no access on
        any key. ``hotkeys`` serves the most-accessed keys
        by LFU frequency instead — redis-cli ``--hotkeys``,
        in the reply's ``hotkeys`` field — ranked off the
        applied state machine the same way, so the
        keyspace ranked is the committed one at the read
        index the reply names, while the counters
        themselves are this node's local access metadata;
        the scan notes no access on any key. ``keyscan``
        serves one page of the keyspace instead — the keys
        from ``keyscan_cursor`` on, at most ``keyscan_count``
        keys examined, filtered by the glob in
        ``keyscan_match`` and the type name in
        ``keyscan_type`` when given, plus the next cursor, 0
        when the scan is done, Redis SCAN — read off the
        applied state machine the same way, so it is exactly
        as linearizable as a ``get``; enumerating the keyspace
        notes no access on any key in it. ``randomkey``
        serves one key picked uniformly from the keyspace
        instead — None when it is empty, Redis RANDOMKEY —
        drawn off the applied state machine the same way, so
        the named key existed at the read index the reply
        names; the draw itself is serving-node randomness,
        never replicated, and notes no access on the pick.
        ``touch_keys`` serves a touch count instead — how
        many of those keys exist, a key named twice counting
        twice, Redis TOUCH — read off the applied state
        machine the same way, so it is exactly as
        linearizable as a ``get``; the touch also notes the
        access in this node's local access metadata (see
        ``KVStore.touch``), which is never replicated, so no
        log entry is appended. ``type_key`` serves a type
        query instead — "none" for a missing key, else the
        value's type name, Redis TYPE, carried in the reply's
        ``key_type`` field (``type`` names the frame kind) —
        read off the applied state machine the same way.
        ``object_key`` with ``object_sub`` serves an
        object query instead — OBJECT IDLETIME in the
        ``idletime`` field, OBJECT FREQ in the ``freq``
        field, OBJECT ENCODING in the ``encoding`` field,
        or OBJECT REFCOUNT in the ``refcount`` field, None
        for a missing key — the first two
        measured against this node's local clock at the
        read index the reply names, the encoding and
        refcount read off
        the applied state like a type query; the query
        itself notes no access.
        ``memory_key`` serves a memory query instead —
        the approximate bytes that key occupies on this
        node, Redis MEMORY USAGE, None for a missing key,
        in the reply's ``memory_usage`` field — the value
        measured read off the applied state machine the
        same way, so it is exactly as linearizable as a
        ``get``; the byte estimate is this node's own
        representation (see ``KVStore.memory_usage``), and
        the query notes no access. ``memory_samples`` is
        Redis's SAMPLES count, validated by the store; it
        cannot change the figure, since values are flat
        blobs measured whole. ``memory_stats`` serves the
        keyspace-wide roll-up instead — Redis MEMORY STATS,
        in the reply's ``memory_stats`` field — measured
        off the applied state machine the same way, so the
        keyspace totalled is the committed one at the read
        index the reply names; the figures are this node's
        estimates (see ``KVStore.memory_stats``) and the
        query notes no access. ``memory_doctor`` serves
        advice derived from the same estimates instead —
        Redis MEMORY DOCTOR, in the reply's
        ``memory_doctor`` field — measured off the applied
        state machine the same way, so the keyspace advised
        on is the committed one at the read index the reply
        names; the advice is this node's (see
        ``KVStore.memory_doctor``) and the query notes no
        access.
        ``dump_key`` serves a serialization query instead —
        the portable DUMP payload for the value at that key,
        None for a missing key, in the reply's ``serialized``
        field — read off the applied state machine the same
        way, so it is exactly as linearizable as a ``get``.
        ``sort_key`` serves an ordering query instead — the
        elements of the list / members of the sorted set at
        that key, ordered by ``sort_by`` / ``sort_alpha`` / ``sort_desc``, windowed
        by ``sort_limit_offset`` / ``sort_limit_count``, and
        expanded through the ``sort_get`` patterns, Redis
        SORT / SORT_RO (read-only; no STORE — the dispatch
        refuses one for ``sort_ro`` before serving) — read
        off the applied state machine the same way, so it
        is exactly as linearizable as a ``get``; a value that is not a
        list or sorted set is a client error, not a list.
        The reply
        carries ``members`` — the flat ordered list, None
        where a GET lookup missed.
        ``getrange_key`` serves a substring query instead — the
        characters from ``getrange_start`` to ``getrange_end``
        inclusive, negative indexes counting back from the end
        and out-of-range indexes clamped, Redis GETRANGE — read
        off the applied state machine the same way, so it is
        exactly as linearizable as a ``get``; a missing key
        holds the empty string, so any range of it is "".
        ``getbit_key`` serves a single-bit query instead — the
        bit at ``getbit_offset`` in the string value at that
        key, bit 0 the most significant bit of the first byte,
        Redis GETBIT — read off the applied state machine the
        same way, so it is exactly as linearizable as a ``get``;
        a missing key holds no bits, so any offset of it is 0,
        and an offset past the end of the value is 0 too.
        ``bitcount_key`` serves a count of set bits instead —
        how many bits are 1 in the string value at that key,
        0 for a missing key, Redis BITCOUNT — read off the
        applied state machine the same way, so it is exactly
        as linearizable as a ``get``. ``bitcount_start`` /
        ``bitcount_end`` name the slice to count — bytes in
        BYTE mode, bits in BIT mode, negative bounds counting
        back from the end and out-of-range bounds clamped,
        like a getrange — and None for both counts the whole
        value.
        ``pfcount_key`` serves a cardinality estimate instead —
        the HyperLogLog estimate at that key, 0 for a missing
        key, Redis PFCOUNT — read off the applied state machine
        the same way, so it is exactly as linearizable as a
        ``get``; a plain string value is a client error, not an
        estimate.
        ``geodist_key`` serves a distance instead — the haversine
        between ``geodist_member1`` and ``geodist_member2`` in the
        geo set at that key, in ``geodist_unit`` (``m`` by default,
        or ``km``, ``mi``, ``ft``), Redis GEODIST — read off the
        applied state machine the same way, so it is exactly as
        linearizable as a ``get``; a missing key or a member that
        is not in the set answers None, not an error, and a plain
        string value is a client error, not a distance.
        ``lrange_key`` serves a slice of a list instead — the
        elements from ``lrange_start`` to ``lrange_stop``
        inclusive, negative indexes counting back from the tail,
        Redis LRANGE — and ``llen_key`` its size, Redis LLEN,
        both read off the applied state machine the same way,
        so they are exactly as linearizable as a ``get``; a
        non-list value is a client error, not a slice or a
        count. The lrange reply carries ``elements``, head
        first; the llen reply carries ``llen``.
        ``lindex_key`` serves one element of a list instead —
        the element at ``lindex_index`` (0 the head, -1 the
        tail), Redis LINDEX, None for a missing key or an
        out-of-range index, read off the applied state machine
        the same way; a non-list value is a client error, not
        an element. The lindex reply carries ``lindex``.
        ``lpos_key`` serves the position of ``lpos_element``
        in a list instead — the index of the ``lpos_rank``-th
        match (a negative rank searches from the tail), or
        with ``lpos_count`` given a list of up to that many
        indexes in search order (0 for all of them), Redis
        LPOS, None / an empty list for a missing key or no
        match, ``lpos_maxlen`` capping how many elements are
        compared (0 scans the whole list), read off the
        applied state machine the same way; a non-list value
        is a client error, not a position. The lpos reply
        carries ``lpos``.
        ``hget_key`` serves one field of a hash instead — the value
        of ``hget_field`` in the hash at that key, None for a
        missing key or a missing field, Redis HGET — read off the
        applied state machine the same way, so it is exactly as
        linearizable as a ``get``; a plain string value is a client
        error, not a field.
        ``hgetall_key`` serves every field of a hash instead — the
        whole field map at that key, an empty dict for a missing
        key, Redis HGETALL — read off the applied state machine
        the same way, so it is exactly as linearizable as a ``get``;
        a plain string value is a client error, not a field map.
        ``hlen_key`` serves the size of a hash instead — the number
        of fields at that key, 0 for a missing key, Redis HLEN —
        read off the applied state machine the same way, so it is
        exactly as linearizable as a ``get``; a plain string value
        is a client error, not a count.
        ``hexists_key`` serves one field's presence instead — 1
        when ``hexists_field`` is set in the hash at that key, 0
        otherwise, Redis HEXISTS — read off the applied state
        machine the same way, so it is exactly as linearizable
        as a ``get``; a plain string value is a client error,
        not a 0.
        ``hkeys_key`` serves every field name of a hash instead —
        the field names at that key, sorted, an empty list for a
        missing key, Redis HKEYS — read off the applied state
        machine the same way, so it is exactly as linearizable
        as a ``get``; a plain string value is a client error,
        not a list.
        ``hvals_key`` serves every field value of a hash instead —
        the values at that key, in sorted field order, an empty
        list for a missing key, Redis HVALS — read off the applied
        state machine the same way, so it is exactly as
        linearizable as a ``get``; a plain string value is a
        client error, not a list. The values are aligned with
        ``hkeys`` — the value at position i is the value of the
        field at position i in the sorted field list.
        ``hmget_key`` serves the values of named fields of a hash
        instead — one value per field in ``hmget_fields``, aligned
        with the request, None in a position whose field is not
        set, Redis HMGET — read off the applied state machine
        the same way, so it is exactly as linearizable as a
        ``get``; a plain string value is a client error, not a
        list.
        ``hscan_key`` serves one page of a hash instead — the
        [field, value] pairs from ``hscan_cursor`` on, at most
        ``hscan_count`` fields examined, filtered by the glob in
        ``hscan_match`` when one is given, Redis HSCAN — read
        off the applied state machine the same way, so it is
        exactly as linearizable as a ``get``; a plain string
        value is a client error, not a page. The reply carries
        ``cursor`` — the offset to resume from, 0 when the scan
        is done — and ``pairs``, the page in sorted field order.
        ``zrange_key`` serves the members of a sorted set in a
        range instead — Redis's unified ZRANGE: by rank by
        default (``zrange_start`` / ``zrange_stop`` indexes into
        score order — score first, member name second —
        negative counting back from the end, out-of-range
        bounds clamped, like a getrange), by score with
        ``zrange_by`` SCORE, or by lex with LEX, ``zrange_rev``
        reading in reverse (bound order swapped for score /
        lex, like Redis) and ``zrange_offset`` /
        ``zrange_count`` capping the page like LIMIT, legal
        only by score or lex — read off the applied state
        machine the same way, so it is exactly as linearizable
        as a ``get``, stale lease reads included; a plain
        string value is a client error, not a list, and a bad
        bound or option is one too. The reply carries
        ``members`` — the member names, or the [member, score]
        pairs when ``zrange_withscores`` is set (never by lex).
        ``zscore_key`` serves one member's score instead — the
        score of ``zscore_member`` in the sorted set at that key,
        None for a missing key or a missing member, Redis ZSCORE
        — read off the applied state machine the same way, so it
        is exactly as linearizable as a ``get``; a plain string
        value is a client error, not a score.
        ``zcard_key`` serves the size of a sorted set instead —
        the number of members at that key, 0 for a missing key,
        Redis ZCARD — read off the applied state machine the same
        way, so it is exactly as linearizable as a ``get``; a
        plain string value is a client error, not a count.
        ``zrevrange_key`` serves the members of a sorted set in a
        reverse range instead — the members from
        ``zrevrange_start`` to ``zrevrange_stop`` inclusive,
        highest score first, ties broken by member name in
        reverse lexicographic order — Redis ZREVRANGE — read off
        the applied state machine the same way, so it is exactly
        as linearizable as a ``get``; a plain string value is a
        client error, not a list, and a bad bound is one too.
        Negative bounds count back from the end of the reversed
        order and out-of-range bounds are clamped, like a zrange.
        The reply carries ``members`` — the member names, or the
        [member, score] pairs when ``zrevrange_withscores`` is
        set.
        ``zrank_key`` serves one member's rank instead — the
        0-based position of ``zrank_member`` in the sorted set at
        that key, in score order, None for a missing key or a
        missing member, Redis ZRANK — and ``zrevrank_key`` the
        same position in reverse score order, highest score
        first, Redis ZREVRANK — read off the applied state
        machine the same way, so both are exactly as
        linearizable as a ``get``, stale lease reads included;
        a plain string value is a client error, not a rank, and
        a non-bool withscore is one too. The reply carries
        ``rank``, and with ``zrank_withscore`` /
        ``zrevrank_withscore`` (Redis's WITHSCORE) also
        ``score`` — the member's score beside its rank, both
        None when the key or the member is missing.
        ``zrangebyscore_key`` serves the members of a sorted set
        in a score range instead — the members whose scores fall
        in [``zrangebyscore_min``, ``zrangebyscore_max``], in
        score order — score first, member name second — Redis
        ZRANGEBYSCORE — read off the applied state machine the
        same way, so it is exactly as linearizable as a ``get``;
        a plain string value is a client error, not a list, and
        a bad bound or limit is one too. The bounds are numbers
        or Redis bound strings — "-inf" / "+inf" for the ends,
        "(N" for an exclusive bound just past N — and
        ``zrangebyscore_offset`` / ``zrangebyscore_count`` cap
        the page like Redis's LIMIT. The reply carries
        ``members`` — the member names, or the [member, score]
        pairs when ``zrangebyscore_withscores`` is set.
        ``zrevrangebyscore_key`` serves the same members
        highest-scored first instead — the members whose scores
        fall in [``zrevrangebyscore_min``,
        ``zrevrangebyscore_max``], in reverse score order, ties
        broken by member name in reverse lexicographic order —
        Redis ZREVRANGEBYSCORE — read off the applied state
        machine the same way, so it is exactly as linearizable
        as a ``get``; a plain string value is a client error,
        not a list, and a bad bound or limit is one too. The
        reply carries ``members`` — the member names, or the
        [member, score] pairs when
        ``zrevrangebyscore_withscores`` is set.
        ``zcount_key`` serves the number of members of a sorted
        set in a score range instead — how many members sit in
        [``zcount_min``, ``zcount_max``], 0 for a missing key,
        Redis ZCOUNT — read off the applied state machine the
        same way, so it is exactly as linearizable as a ``get``;
        a plain string value is a client error, not a count, and
        a bad bound is one too.
        ``zmscore_key`` serves the scores of several members of
        a sorted set in one call instead — one score per
        requested member, aligned with the request, None where
        a member is not in the set and None everywhere when the
        key does not exist, Redis ZMSCORE — read off the applied
        state machine the same way, so it is exactly as
        linearizable as a ``get``; a plain string value is a
        client error, not a list, and a bad member list is one
        too. The reply carries ``scores`` — the scores in
        request order.
        ``zrangebylex_key`` serves the members of a sorted set
        in a name range instead — the members whose names fall
        in [``zrangebylex_min``, ``zrangebylex_max``], in
        lexicographic order, Redis ZRANGEBYLEX — read off the
        applied state machine the same way, so it is exactly as
        linearizable as a ``get``; a plain string value is a
        client error, not a list, and a bad bound or limit is
        one too. The bounds are Redis bound strings — \"-\" /
        \"+\" for the ends, \"[name\" for an inclusive bound,
        \"(name\" for an exclusive bound just past it — and
        ``zrangebylex_offset`` / ``zrangebylex_count`` cap the
        page like Redis's LIMIT. The reply carries ``members``
        — the member names in lexicographic order.
        ``zrevrangebylex_key`` serves the same members highest
        first instead — the members whose names fall in
        [``zrevrangebylex_min``, ``zrevrangebylex_max``], in
        reverse lexicographic order, Redis ZREVRANGEBYLEX, the
        bounds riding max first like Redis — read off the
        applied state machine the same way, so it is exactly
        as linearizable as a ``get``; a plain string value is
        a client error, not a list, and a bad bound or limit
        is one too. ``zrevrangebylex_offset`` /
        ``zrevrangebylex_count`` cap the page from the highest
        end, like Redis's LIMIT. The reply carries
        ``members`` — the member names in reverse
        lexicographic order.
        ``zlexcount_key`` serves the number of members of a
        sorted set in a name range instead — how many members
        sit in [``zlexcount_min``, ``zlexcount_max``], 0 for a
        missing key, Redis ZLEXCOUNT — read off the applied
        state machine the same way, so it is exactly as
        linearizable as a ``get``; a plain string value is a
        client error, not a count, and a bad bound is one too.
        The reply carries ``zlexcount`` — the count.
        ``zrandmember_key`` serves random member(s) of a sorted
        set instead — one member with no count, None when the
        key does not exist or the set is empty, or a list with
        one: a positive ``zrandmember_count`` draws distinct
        members, at most the size of the set, a negative one
        draws with replacement, and 0 draws [], Redis
        ZRANDMEMBER — read off the applied state machine the
        same way, so it is exactly as linearizable as a ``get``;
        a plain string value is a client error, not a member,
        and a bad count — or withscores without a count — is
        one too. With ``zrandmember_withscores`` each drawn
        member rides along with its score as a [member, score]
        pair. The reply carries ``member`` for the single draw
        and ``members`` for the count form. The draw happens at
        serve time, so two identical calls may answer different
        members, exactly as in Redis.
        ``zscan_key`` serves one page of a sorted set instead —
        the [member, score] pairs from ``zscan_cursor`` on, at
        most ``zscan_count`` members examined, filtered by the
        glob in ``zscan_match`` when one is given, Redis ZSCAN
        — read off the applied state machine the same way, so
        it is exactly as linearizable as a ``get``; a plain
        string value is a client error, not a page. The reply
        carries ``cursor`` — the offset to resume from, 0 when
        the scan is done — and ``pairs``, the page in score
        order, score first, member name second.
        ``xlen_key`` serves the size of a stream instead — the
        number of entries at that key, 0 for a missing key,
        Redis XLEN — read off the applied state machine the same
        way, so it is exactly as linearizable as a ``get``; a
        plain string value is a client error, not a count.
        ``xrange_key`` serves the entries of a stream in an ID
        range instead — the [id, {field: value}] pairs whose IDs
        fall in [``xrange_start``, ``xrange_end``], in ID order,
        at most ``xrange_count`` of them when a count is given,
        Redis XRANGE — read off the applied state machine the
        same way, so it is exactly as linearizable as a ``get``;
        a plain string value is a client error, not a list, and
        a bad bound or count is one too. The reply carries
        ``entries``, the pairs in ID order.
        ``xrevrange_key`` serves the same entries newest first
        instead — the [id, {field: value}] pairs whose IDs fall
        in [``xrevrange_start``, ``xrevrange_end``], in reverse
        ID order, at most ``xrevrange_count`` of them when a
        count is given, taken from the newest end, Redis
        XREVRANGE — read off the applied state machine the same
        way, so it is exactly as linearizable as a ``get``; a
        plain string value is a client error, not a list, and a
        bad bound or count is one too. The reply carries
        ``entries``, the pairs in reverse ID order.
        ``xread_keys`` serves new stream entries instead — the
        [key, [[id, {field: value}], ...]] pairs for every stream
        in ``xread_keys`` that holds an entry after the matching
        ID in ``xread_ids``, in ID order, at most ``xread_count``
        per stream when a count is given, Redis XREAD — read off
        the applied state machine the same way, so it is exactly
        as linearizable as a ``get``; a plain string value is a
        client error, not a list, and a bad id or count is one
        too. An ID of "$" means the stream's top ID at the read
        index — only entries appended after the read started
        count — and it is resolved once, at the read index, so a
        blocking read that wakes on a new entry still measures
        from the top it started with. ``xread_block_ms`` waits
        for new entries when the first read finds none: the
        leader long-polls the watched stream keys until one
        changes or the block expires — BLOCK 0 (wait forever)
        is capped at WATCH_MAX_TIMEOUT, like a watch, since the
        transport socket times out at 30s — and the reply
        carries ``timed_out`` when the wait expired with no new
        entry. A stale (follower-lease) xread answers
        immediately with current data and never blocks. The
        reply carries ``streams``, the pairs in the order the
        keys were given — only streams with entries ride along,
        so a stream with nothing new is simply absent — plus
        ``timed_out`` when a block was given.
        ``xpending_key`` / ``xpending_group`` serve the
        pending-entries summary for one consumer group instead —
        ``pending`` the number of entries handed out and not yet
        acked, ``min_id`` / ``max_id`` the smallest / largest
        pending ID (None when nothing is pending), and
        ``consumers`` the [[consumer, count], ...] pairs sorted by
        consumer name, Redis XPENDING in summary form — read off
        the applied state machine the same way, so it is exactly
        as linearizable as a ``get``; a plain string value is a
        client error, not a summary, and a missing key or group
        is one too — a typo'd group name must not read as
        "nothing pending".
        ``xpending_entries_key`` / ``xpending_entries_group`` serve
        the individual pending entries of one consumer group
        instead — one dict per entry handed out and not yet acked,
        in ID order, with ``id``, ``consumer`` who holds it,
        ``idle`` the milliseconds since it was last delivered
        (None when it was never delivered through a delivery this
        version stamped), and ``deliveries`` how many times it has
        been handed out — Redis XPENDING in per-entry form, with
        ``xpending_entries_start`` / ``xpending_entries_end``
        bounding the IDs, ``xpending_entries_count`` capping the
        list, ``xpending_entries_consumer`` keeping only one
        consumer's entries, and ``xpending_entries_min_idle_ms``
        keeping only the entries idle at least that long — read
        off the applied state machine the same way, so it is
        exactly as linearizable as a ``get``; a plain string value
        is a client error, not a list, and a missing key or group
        — or a bad bound, count, consumer, or minimum idle — is
        one too.
        ``xinfo_key`` serves stream introspection instead —
        ``xinfo_sub`` naming which: STREAM reports the stream
        itself (``length``, ``last_generated_id``, ``groups``
        the group count, ``first_entry`` / ``last_entry``), or
        with ``xinfo_full`` the whole stream — the summary fields
        plus ``entries`` (at most ``xinfo_count`` of them) and
        ``groups`` with their pending lists and consumers —
        GROUPS reports one dict per consumer group
        (``name``, ``last_delivered_id``, ``entries_read``,
        ``lag``, ``pending``), and CONSUMERS reports one dict per
        consumer of ``xinfo_group`` (``name``, ``pending``,
        ``idle`` the milliseconds since that consumer was last
        handed an entry) — Redis XINFO — read off the applied
        state machine the same way, so it is exactly as
        linearizable as a ``get``; a plain string value is a
        client error, not a report, and a missing key — or a
        missing group for CONSUMERS — is one too.
        ``scan_prefix`` serves a key enumeration instead — every key
        in the applied state machine starting with the prefix,
        sorted, at most ``scan_limit`` of them, with ``truncated``
        when more matched — and the reply carries ``keys`` plus the
        same ``read_index`` / ``read_term``. ``scan_start_after``
        resumes a scan past a cursor: only keys strictly after it
        in sorted order are returned, so a client pages by passing
        back the previous page's last key (or the reply's
        ``next_start_after``). Each page is linearizable on its
        own, but the enumeration as a whole is not a snapshot —
        a key written or deleted between pages can be missed, or
        appear in a later page if it sorts ahead of the cursor.
        Everything else — the lease fast path, the pending-read wait,
        the fallback, the redirect on leadership loss — is identical
        for all twenty shapes, so a scan or a TTL query is exactly as
        linearizable as a single ``get``.

        A stale read (``stale_ok``) is the one exception to the
        leader-only rule: a follower holding a fresh leader lease
        serves it from its applied state instead of redirecting.
        Bounded staleness, not linearizability — it reflects the
        leader's committed state as of the follower's last heartbeat
        — and it is opt-in only: a plain read without the flag still
        redirects to the leader and is served linearizably, and a
        stale read that also carries a session watermark redirects
        too, since the follower may not have applied that far.

        1. Record read_index = commit_index while leader in this term —
           or the session's last acknowledged write index, whichever is
           higher: a read-your-writes session must not be served from
           state that predates its own write, so the read waits until
           the state machine has applied at least that far. A new
           leader after a failover holds the committed write in its
           log (Raft's election restriction), so the wait ends as soon
           as it commits its no-op entry and applies the prefix.
        2. Confirm leadership — with a heartbeat round to a majority,
           unless the leader lease is still valid: a majority acked
           within LEADER_LEASE_DURATION, which is shorter than any
           follower's election timeout, so no new leader can have been
           elected since. A partitioned ex-leader holds no lease (its
           acks stopped arriving), so it still falls through to the
           round and is caught there.
        3. Wait until the state machine has applied up to read_index;
           only then is the local state guaranteed to include every
           write committed before the read started, plus the session's
           own writes. The wait registers a pending read, resolved by
           _apply_committed once the apply index catches up — no log
           entry is written for the read. The reply carries the
           applied index (and its term) the returned value reflects,
           so a client can remember how far it has read: its next
           read waits until the serving node has applied at least
           that far, and reads are monotonic — they never go
           backwards to an older state.
        4. If leadership is lost mid-read, redirect (the client follows
           it to the new leader) — never serve from a deposed leader.
           If apply stalls past READ_INDEX_TIMEOUT while we are still
           leader in this term, a plain read falls back to the old
           heartbeat-confirmed read of whatever is applied: on this
           leader apply is synchronous with commit advancement under
           the same lock, so last_applied == commit_index whenever we
           hold leadership, and the fallback is exactly the previous
           behaviour. A session read never takes that fallback — it
           would serve state that predates the session's write — so
           it times out instead and the client retries.
        A session index past the end of this node's log, or a term
        that does not match the entry at that index (while the entry
        is still in the log — past the snapshot it cannot be checked,
        but then it is already applied), is an error, not a wait: the
        token names a write this node cannot have.
        """
        # The "$" IDs of a blocking XREAD, resolved once at the
        # read index: _values caches them here so every re-read
        # in the block wait measures from the same top.
        _xread_resolved: list[list[str] | None] = [None]
        # The BY/GET pattern target keys a SORT read actually
        # looked up, collected by the store so _values can
        # note them once the read succeeds (v0.140.0).
        _sort_accessed: set[str] = set()

        def _values_payload() -> dict:
            """The read payload, from the applied state machine
            (lock held at every call site): ``value`` for one key,
            ``values`` aligned with ``keys`` for a multi-get — None
            in a position whose key is missing, so a batch never
            shifts after a miss — or ``keys`` plus ``truncated``
            and ``next_start_after`` for a scan, the matching keys
            in sorted order capped at the scan limit, resumed past
            ``scan_start_after`` when one is given. A read purges
            wall-expired keys first, so it never returns a key
            whose wall-clock deadline passed between sweeps — the
            sweep retires the key when nobody is reading it, the
            read retires it when somebody is."""
            self._purge_wall_expired()
            if dbsize:
                # A key count: every key in the applied state
                # machine, every value kind counting once —
                # Redis DBSIZE. Wall-expired keys were purged
                # above, so the count never includes a key a
                # get would call missing.
                return {"dbsize": self.sm.dbsize()}
            if bigkeys:
                # The largest key of each type — redis-cli
                # --bigkeys. Wall-expired keys were purged
                # above, so no type names a key a get would
                # call missing. A non-string value is a
                # client error, from the store's own
                # validation, carried the same way the
                # memory queries' are.
                try:
                    return {"bigkeys": self.sm.bigkeys()}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if memkeys:
                # The largest key of each type by memory
                # estimate — redis-cli --memkeys.
                # Wall-expired keys were purged above, so
                # no type names a key a get would call
                # missing. A non-string value is a client
                # error, from the store's own validation,
                # carried the same way the bigkeys scan's
                # is.
                try:
                    return {"memkeys": self.sm.memkeys()}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hotkeys:
                # The most-accessed keys by LFU frequency
                # — redis-cli --hotkeys. Wall-expired keys
                # were purged above, so no entry names a
                # key a get would call missing. A
                # non-string value is a client error, from
                # the store's own validation, carried the
                # same way the memkeys scan's is.
                try:
                    return {"hotkeys": self.sm.hotkeys()}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if keyscan:
                # One page of the keyspace off the sorted index:
                # at most keyscan_count keys examined, filtered
                # by match glob and key_type — Redis SCAN.
                # Wall-expired keys were purged above, so no
                # page names a key a get would call missing.
                next_cursor, page = self.sm.scan(
                    keyscan_cursor, keyscan_match, keyscan_count,
                    keyscan_type)
                return {"cursor": next_cursor, "keys": page}
            if randomkey:
                # One key picked uniformly from the keyspace,
                # None when empty — Redis RANDOMKEY.
                # Wall-expired keys were purged above, so the
                # pick never names a key a get would call
                # missing.
                return {"randomkey": self.sm.randomkey()}
            if scan_prefix is not None:
                # One page off the state machine's sorted index:
                # bisect to the cursor, then walk at most the page
                # — O(page + log n), no sort of the whole keyspace.
                page, truncated = self.sm.keys(scan_prefix,
                                               scan_start_after,
                                               scan_limit)
                return {"keys": page,
                        "truncated": truncated,
                        "next_start_after": page[-1] if truncated
                                            else None}
            if expiretime_key is not None:
                # An absolute-deadline query: the wall-clock
                # deadline in Unix seconds (expiretime) or
                # milliseconds (pexpiretime), -2 missing / -1
                # no wall deadline, plus the exact
                # ``wall_deadline`` and the log-entry
                # ``deadline`` — so a key expiring by log
                # position answers -1 for the wall side (it has
                # no Unix time; inventing one would promise a
                # moment the log may not keep) while still
                # naming the index at which it is purged, the
                # same dual reporting the TTL query does. Like
                # that query it notes no access.
                if expiretime_ms:
                    value, wall_deadline, deadline = \
                        self.sm.pexpiretime(expiretime_key)
                    return {"pexpiretime": value,
                            "wall_deadline": wall_deadline,
                            "deadline": deadline}
                value, wall_deadline, deadline = \
                    self.sm.expiretime(expiretime_key)
                return {"expiretime": value,
                        "wall_deadline": wall_deadline,
                        "deadline": deadline}
            if pttl_key is not None:
                # A remaining-wall-time query: the wall-clock
                # milliseconds left until the deadline, Redis
                # PTTL, -2 missing / -1 no wall deadline, plus
                # the exact ``wall_deadline`` and the log-entry
                # ``deadline`` — so a key expiring by log
                # position answers -1 for the wall side (it has
                # no wall-clock duration; inventing one would
                # promise a moment the log may not keep) while
                # still naming the index at which it is purged,
                # the same dual reporting the TTL query does.
                # Like that query it notes no access.
                value, wall_deadline, deadline = \
                    self.sm.pttl(pttl_key, time.time())
                return {"pttl": value,
                        "wall_deadline": wall_deadline,
                        "deadline": deadline}
            if ttl_key is not None:
                # A TTL query: how many more log entries this key
                # has left, in Redis's -2/-1 convention, plus the
                # deadline itself — measured against the applied
                # index this reply names, so the number and the
                # read index agree with each other. The wall-clock
                # side rides along too: ``wall_ttl`` the whole
                # seconds left until the wall deadline (-2 the key
                # does not exist, -1 it exists with no wall
                # deadline) and ``wall_deadline`` the absolute Unix
                # time it dies at, or None without one — so a
                # client can read back what a setex set, in the
                # same reply as the log-entry TTL.
                remaining, deadline = self.sm.ttl(ttl_key,
                                                  self.last_applied)
                wall_remaining, wall_deadline = self.sm.wall_ttl(
                    ttl_key, time.time())
                return {"ttl": remaining, "deadline": deadline,
                        "wall_ttl": wall_remaining,
                        "wall_deadline": wall_deadline}
            if strlen_key is not None:
                # A length query: the length of the string value
                # at this key, 0 for a missing key — Redis STRLEN.
                # A non-string value is a client error, not a
                # length: the payload carries its own "status":
                # "error", which overrides the "ok" in the
                # response literal _serve_read builds around it
                # (a later key wins in a dict literal), so the
                # reply is an error response that still names the
                # read index it was measured at.
                try:
                    return {"length": self.sm.strlen(strlen_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if exists_keys is not None:
                # A presence count: how many of the named keys
                # exist, a key named twice counting twice —
                # Redis EXISTS. Every value kind counts the
                # same, and an empty string value is present.
                # A malformed key list is a client error, from
                # the store's own validation, carried the same
                # way strlen's wrongtype is.
                try:
                    return {"exists": self.sm.exists(exists_keys)}
                except ValueError as e:
                    return {"status": "error", "error": str(e)}
            if touch_keys is not None:
                # A touch count: how many of the named keys
                # exist, a key named twice counting twice —
                # Redis TOUCH. Every value kind counts the
                # same, and an empty string value is present.
                # The touch notes each present key in this
                # node's local access metadata (see
                # KVStore.touch); nothing is replicated, no
                # log entry is appended, and no watch event
                # fires. A malformed key
                # list is a client error, from the store's own
                # validation, carried the same way exists' is.
                try:
                    return {"touch": self.sm.touch(touch_keys)}
                except ValueError as e:
                    return {"status": "error", "error": str(e)}
            if type_key is not None:
                # A type query: "none" for a missing key, else
                # the value's type name — Redis TYPE, in the
                # ``key_type`` field, since ``type`` names the
                # frame kind. A non-string value is a client
                # error, with the same rule as strlen, carried
                # the same way.
                try:
                    return {"key_type": self.sm.key_type(type_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if object_key is not None:
                # An object query: OBJECT IDLETIME (whole
                # seconds since this node last noted an
                # access), OBJECT FREQ (the LFU counter),
                # OBJECT ENCODING (the value's internal
                # encoding name), or OBJECT REFCOUNT (1 for
                # a present key — each key owns its value
                # outright, nothing is shared), None for a
                # missing key, Redis's nil. The access
                # metadata is this node's local clock, so
                # those answers are the serving node's view
                # at the read index the reply names; the
                # encoding and refcount are pure functions
                # of the applied value, so every node at
                # that index answers them the same. The
                # query notes no access itself. A non-string
                # value is a client error for ENCODING and
                # REFCOUNT, with
                # the same rule as type, carried the same
                # way.
                if object_sub == "FREQ":
                    return {"freq": self.sm.object_freq(
                        object_key)}
                if object_sub == "ENCODING":
                    try:
                        return {"encoding":
                                self.sm.object_encoding(
                                    object_key)}
                    except TypeError as e:
                        return {"status": "error",
                                "error": str(e)}
                if object_sub == "REFCOUNT":
                    try:
                        return {"refcount":
                                self.sm.object_refcount(
                                    object_key)}
                    except TypeError as e:
                        return {"status": "error",
                                "error": str(e)}
                return {"idletime": self.sm.object_idletime(
                    object_key)}
            if memory_doctor:
                # A memory-doctor query: advice derived
                # from the per-key estimates — Redis
                # MEMORY DOCTOR. The keyspace advised on
                # is the applied one at the read index
                # the reply names; the figures behind the
                # advice are this node's estimates (the
                # access-metadata entries are local, so a
                # stale follower-lease overhead share can
                # differ from the leader's). The query
                # notes no access. A non-string value is
                # a client error, from the store's own
                # validation, carried the same way the
                # stats query's is.
                try:
                    return {"memory_doctor":
                            self.sm.memory_doctor()}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if memory_stats:
                # A memory-stats query: the keyspace-wide
                # roll-up of the per-key estimates — Redis
                # MEMORY STATS. The keyspace totalled is
                # the applied one at the read index the
                # reply names; the figures are this node's
                # estimates of its own representation (the
                # access-metadata entries are local, so a
                # stale follower-lease overhead can differ
                # from the leader's by those entries). The
                # query notes no access. A non-string value
                # is a client error, from the store's own
                # validation, carried the same way the
                # usage query's is.
                try:
                    return {"memory_stats":
                            self.sm.memory_stats()}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if memory_key is not None:
                # A memory query: the approximate bytes the
                # key occupies on this node — Redis MEMORY
                # USAGE, None for a missing key. The value
                # measured is the applied one at the read
                # index the reply names; the figure is this
                # node's estimate of its own representation
                # (the access-metadata entry is local, so a
                # stale follower-lease figure can differ
                # from the leader's by that entry). The
                # query notes no access. A bad samples count
                # or a non-string value is a client error,
                # from the store's own validation, carried
                # the same way object's wrongtype is.
                try:
                    return {"memory_usage":
                            self.sm.memory_usage(
                                memory_key, memory_samples)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if dump_key is not None:
                # A serialization query: the DUMP payload for
                # the value at this key, None for a missing key
                # — Redis DUMP. A non-string value is a client
                # error, with the same rule as strlen, carried
                # the same way.
                try:
                    return {"serialized": self.sm.dump(dump_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if sort_key is not None:
                # An ordering query: the elements of the list /
                # members of the sorted set at this key, ordered
                # — Redis SORT, with the same wrongtype rule as
                # dump: a value that is not a list or sorted set
                # is a client error, not a
                # list, carried the same way, overriding the
                # "ok" in the response literal. A non-numeric
                # member under a numeric sort is the same kind
                # of error, from the store's own check.
                _sort_accessed.clear()
                try:
                    return {"members": self.sm.sort(
                        sort_key, by=sort_by,
                        limit_offset=sort_limit_offset,
                        limit_count=sort_limit_count,
                        get=sort_get, desc=sort_desc,
                        alpha=sort_alpha,
                        accessed=_sort_accessed)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if getrange_key is not None:
                # A substring query: the characters from start to
                # end inclusive — Redis GETRANGE — with the same
                # wrongtype rule as strlen: a non-string value is
                # a client error, not a substring, carried the
                # same way, overriding the "ok" in the response
                # literal.
                try:
                    return {"value": self.sm.getrange(
                        getrange_key, getrange_start, getrange_end)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if getbit_key is not None:
                # A single-bit query: the bit at the offset in the
                # string value at this key — Redis GETBIT — with
                # the same wrongtype rule as getrange: a value
                # that is not a byte string is a client error,
                # not a bit, carried the same way, overriding the
                # "ok" in the response literal.
                try:
                    return {"bit": self.sm.getbit(
                        getbit_key, getbit_offset)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if bitcount_key is not None:
                # A count of set bits: how many bits are 1 in the
                # string value at this key — Redis BITCOUNT — with
                # the same wrongtype rule as getbit: a value that
                # is not a byte string is a client error, not a
                # count, carried the same way, overriding the
                # "ok" in the response literal. A bad mode or a
                # non-integer bound is the same kind of error,
                # from the store's own validation.
                try:
                    return {"bitcount": self.sm.bitcount(
                        bitcount_key, bitcount_start, bitcount_end,
                        bitcount_mode)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if pfcount_key is not None:
                # A cardinality estimate: the HyperLogLog estimate
                # at this key — 0 for a missing key, Redis
                # PFCOUNT — with the same wrongtype rule as
                # getbit: a plain string value is a client error,
                # not an estimate, carried the same way,
                # overriding the "ok" in the response literal.
                try:
                    return {"estimate": self.sm.pfcount(pfcount_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if geodist_key is not None:
                # A distance between two members of a geo set: the
                # haversine over the stored coordinates, in the
                # unit the caller named — Redis GEODIST — with the
                # same wrongtype rule as pfcount: a plain string
                # value is a client error, not a distance, carried
                # the same way, overriding the "ok" in the response
                # literal. A missing key or a member that is not
                # in the set answers None, not an error, like a
                # get on a missing key. A bad unit is the same kind
                # of error, from the store's own validation.
                try:
                    return {"distance": self.sm.geodist(
                        geodist_key, geodist_member1, geodist_member2,
                        geodist_unit)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if lrange_key is not None:
                # A slice of a list: the elements between start
                # and stop, both inclusive — Redis LRANGE —
                # with the same wrongtype rule as hget: a
                # non-list value is a client error, not a
                # slice, carried the same way, overriding the
                # "ok" in the response literal. A bad bound is
                # the same kind of error, from the store's own
                # validation.
                try:
                    return {"elements": self.sm.lrange(
                        lrange_key, lrange_start, lrange_stop)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if llen_key is not None:
                # The size of a list: the number of elements at
                # this key — 0 for a missing key, Redis LLEN —
                # with the same wrongtype rule as lrange: a
                # non-list value is a client error, not a count,
                # carried the same way, overriding the "ok" in
                # the response literal.
                try:
                    return {"llen": self.sm.llen(llen_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if smembers_key is not None:
                # Every member of a set, sorted — Redis
                # SMEMBERS — with the same wrongtype rule as
                # llen: a non-set value is a client error, not
                # a member list, carried the same way.
                try:
                    return {"members": self.sm.smembers(
                        smembers_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if scard_key is not None:
                # The size of a set — Redis SCARD — with the
                # same wrongtype rule as smembers.
                try:
                    return {"scard": self.sm.scard(scard_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if sismember_key is not None:
                # One member's presence — Redis SISMEMBER —
                # with the same wrongtype rule as smembers.
                try:
                    return {"sismember": self.sm.sismember(
                        sismember_key, sismember_member)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if srandmember_key is not None:
                # Random member(s) of a set: one member with no
                # count — None when the key does not exist — or
                # a list with one, distinct for a positive
                # count, with replacement for a negative one,
                # Redis SRANDMEMBER — with the same wrongtype
                # rule as smembers: a non-set value is a client
                # error, not a member, carried the same way. A
                # bad count is the same kind of error, from the
                # store's own validation. The draw happens here,
                # at serve time, off the applied state — so the
                # answer is one draw from one read index, and a
                # retry of the read may draw differently.
                try:
                    drawn = self.sm.srandmember(
                        srandmember_key, srandmember_count)
                    if srandmember_count is None:
                        return {"member": drawn}
                    return {"members": drawn}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if set_algebra_op is not None:
                # The intersection / union / difference of
                # several sets, sorted — Redis SINTER / SUNION /
                # SDIFF — with the same wrongtype rule as
                # smembers: a non-set source is a client error,
                # not a member list, carried the same way. A
                # bad key list is the same kind of error, from
                # the store's own validation. A missing source
                # counts as an empty set.
                try:
                    combine = getattr(self.sm, set_algebra_op)
                    return {"members": combine(set_algebra_keys)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if lindex_key is not None:
                # One element of a list by index — None for a
                # missing key or an out-of-range index, Redis
                # LINDEX — with the same wrongtype rule as
                # llen: a non-list value is a client error, not
                # an element, carried the same way, overriding
                # the "ok" in the response literal. A bad index
                # is the same kind of error, from the store's
                # own validation.
                try:
                    return {"lindex": self.sm.lindex(
                        lindex_key, lindex_index)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if lpos_key is not None:
                # The position of an element in a list — one
                # index, or a list of them in the count form,
                # Redis LPOS — with the same wrongtype rule as
                # lindex: a non-list value is a client error,
                # not a position, carried the same way,
                # overriding the "ok" in the response literal.
                # Bad options are the same kind of error, from
                # the store's own validation.
                try:
                    return {"lpos": self.sm.lpos(
                        lpos_key, lpos_element, lpos_rank,
                        lpos_count, lpos_maxlen)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if hget_key is not None:
                # One field of a hash: the value of the field at
                # this key — None for a missing key or a missing
                # field, Redis HGET — with the same wrongtype
                # rule as pfcount: a plain string value is a
                # client error, not a field, carried the same
                # way, overriding the "ok" in the response
                # literal.
                try:
                    return {"value": self.sm.hget(hget_key, hget_field)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hgetall_key is not None:
                # Every field of a hash: the whole field map at
                # this key — an empty dict for a missing key,
                # Redis HGETALL — with the same wrongtype rule
                # as hget: a plain string value is a client
                # error, not a field map, carried the same way,
                # overriding the "ok" in the response literal.
                try:
                    return {"fields": self.sm.hgetall(hgetall_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hlen_key is not None:
                # The size of a hash: the number of fields at
                # this key — 0 for a missing key, Redis HLEN —
                # with the same wrongtype rule as hgetall: a
                # plain string value is a client error, not a
                # count, carried the same way, overriding the
                # "ok" in the response literal.
                try:
                    return {"hlen": self.sm.hlen(hlen_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hexists_key is not None:
                # One field's presence: 1 when the field is set
                # in the hash at this key, 0 otherwise — 0 for a
                # missing key or a missing field, Redis HEXISTS —
                # with the same wrongtype rule as hget: a plain
                # string value is a client error, not a 0,
                # carried the same way, overriding the "ok" in
                # the response literal.
                try:
                    return {"hexists": self.sm.hexists(
                        hexists_key, hexists_field)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hkeys_key is not None:
                # Every field name of a hash: the field names at
                # this key, sorted — an empty list for a missing
                # key, Redis HKEYS — with the same wrongtype
                # rule as hgetall: a plain string value is a
                # client error, not a list, carried the same way,
                # overriding the "ok" in the response literal.
                try:
                    return {"fields": self.sm.hkeys(hkeys_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hvals_key is not None:
                # Every field value of a hash: the values at this
                # key, in sorted field order — an empty list for a
                # missing key, Redis HVALS — with the same
                # wrongtype rule as hkeys: a plain string value
                # is a client error, not a list, carried the same
                # way, overriding the "ok" in the response
                # literal.
                try:
                    return {"values": self.sm.hvals(hvals_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hmget_key is not None:
                # The values of named fields of a hash: one value
                # per requested field, aligned with the request —
                # None in a position whose field is not set, and
                # None in every position when the key does not
                # exist, Redis HMGET — with the same wrongtype
                # rule as hget: a plain string value is a client
                # error, not a list, carried the same way,
                # overriding the "ok" in the response literal.
                try:
                    return {"values": self.sm.hmget(
                        hmget_key, hmget_fields)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if hscan_key is not None:
                # One page of a hash: the [field, value] pairs
                # from the cursor on — at most hscan_count fields
                # examined, filtered by the glob in hscan_match
                # when one is given — and the next cursor, 0 when
                # the scan is done, Redis HSCAN — with the same
                # wrongtype rule as hmget: a plain string value
                # is a client error, not a page, carried the same
                # way, overriding the "ok" in the response
                # literal.
                try:
                    next_cursor, pairs = self.sm.hscan(
                        hscan_key, hscan_cursor, hscan_match,
                        hscan_count)
                    return {"cursor": next_cursor, "pairs": pairs}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if zrange_key is not None:
                # The members of a sorted set in a range,
                # Redis's unified ZRANGE: by rank, score, or
                # lex, reversed under rev, capped by the LIMIT
                # offset / count, or the [member, score] pairs
                # with withscores — with the same wrongtype rule
                # as hscan: a plain string value is a client
                # error, not a list, carried the same way,
                # overriding the "ok" in the response literal.
                # A bad bound or option is the same kind of
                # error, from the store's own validation.
                try:
                    return {"members": self.sm.zrange(
                        zrange_key, zrange_start, zrange_stop,
                        zrange_withscores, by=zrange_by,
                        rev=zrange_rev, offset=zrange_offset,
                        count=zrange_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zdiff_keys is not None:
                # The difference of several sorted sets: the
                # members of the first source held by no later
                # source, with their scores from the first
                # source, in score order — or the [member,
                # score] pairs with withscores, Redis ZDIFF —
                # with the same wrongtype rule as zrange: a
                # plain string source is a client error, not a
                # list, carried the same way, overriding the
                # "ok" in the response literal. A bad key list
                # is the same kind of error, from the store's
                # own validation. A missing source counts as an
                # empty set, so a difference against one keeps
                # the first set whole.
                try:
                    return {"members": self.sm.zdiff(
                        zdiff_keys, zdiff_withscores)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zcombine_op is not None:
                # The union / intersection of several sorted
                # sets, weighted and aggregated as the store
                # forms combine, in score order — or the
                # [member, score] pairs with withscores, Redis
                # ZUNION / ZINTER — with the same wrongtype rule
                # as zdiff: a plain string source is a client
                # error, not a list. Bad keys / weights /
                # aggregate / withscores and a non-finite
                # combined score are the same kind of error,
                # from the store's own validation. A missing
                # source counts as an empty set.
                try:
                    combine = (self.sm.zunion
                               if zcombine_op == "zunion"
                               else self.sm.zinter)
                    return {"members": combine(
                        zcombine_keys, zcombine_weights,
                        zcombine_aggregate, zcombine_withscores)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zintercard_keys is not None:
                # The cardinality of an intersection: how many
                # members are present in every source, capped
                # by the limit (0 means no limit), Redis
                # ZINTERCARD — with the same wrongtype rule as
                # zdiff: a plain string source is a client
                # error, not a count, carried the same way,
                # overriding the "ok" in the response literal.
                # Bad keys / limit are the same kind of error,
                # from the store's own validation. A missing
                # source counts as an empty set.
                try:
                    return {"zintercard": self.sm.zintercard(
                        zintercard_keys, zintercard_limit)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zscore_key is not None:
                # One member's score: the score of the member at
                # this key — None for a missing key or a missing
                # member, Redis ZSCORE — with the same wrongtype
                # rule as zrange: a plain string value is a
                # client error, not a score, carried the same
                # way, overriding the "ok" in the response
                # literal.
                try:
                    return {"score": self.sm.zscore(
                        zscore_key, zscore_member)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if zcard_key is not None:
                # The size of a sorted set: the number of members
                # at this key — 0 for a missing key, Redis ZCARD
                # — with the same wrongtype rule as zscore: a
                # plain string value is a client error, not a
                # count, carried the same way, overriding the
                # "ok" in the response literal.
                try:
                    return {"zcard": self.sm.zcard(zcard_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if zrevrange_key is not None:
                # The members of a sorted set in a reverse range:
                # the members from start to stop inclusive,
                # highest score first, or the [member, score]
                # pairs with withscores, Redis ZREVRANGE — with
                # the same wrongtype rule as zrange: a plain
                # string value is a client error, not a list,
                # carried the same way, overriding the "ok" in
                # the response literal. A bad bound is the same
                # kind of error, from the store's own validation.
                try:
                    return {"members": self.sm.zrevrange(
                        zrevrange_key, zrevrange_start,
                        zrevrange_stop, zrevrange_withscores)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zrank_key is not None or zrevrank_key is not None:
                # One member's rank: the 0-based position of the
                # member in the sorted set at this key — in score
                # order for a zrank, reverse score order for a
                # zrevrank — None for a missing key or a missing
                # member, Redis ZRANK / ZREVRANK, with the
                # member's score beside it under withscore
                # (Redis's WITHSCORE), both None when missing —
                # with the same wrongtype rule as zscore: a plain
                # string value is a client error, not a rank,
                # carried the same way, overriding the "ok" in
                # the response literal. A bad withscore is the
                # same kind of error, from the store's own
                # validation.
                try:
                    if zrank_key is not None:
                        result = self.sm.zrank(
                            zrank_key, zrank_member,
                            zrank_withscore)
                        withscore = zrank_withscore
                    else:
                        result = self.sm.zrevrank(
                            zrevrank_key, zrevrank_member,
                            zrevrank_withscore)
                        withscore = zrevrank_withscore
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
                if not withscore:
                    return {"rank": result}
                if result is None:
                    return {"rank": None, "score": None}
                return {"rank": result[0], "score": result[1]}
            if zrangebyscore_key is not None:
                # The members of a sorted set in a score range:
                # the members whose scores fall in [min, max],
                # in score order — score first, member name
                # second — or the [member, score] pairs with
                # withscores, Redis ZRANGEBYSCORE — with the same
                # wrongtype rule as zrange: a plain string value
                # is a client error, not a list, carried the same
                # way, overriding the "ok" in the response
                # literal. A bad bound or limit is the same kind
                # of error, from the store's own validation.
                try:
                    return {"members": self.sm.zrangebyscore(
                        zrangebyscore_key, zrangebyscore_min,
                        zrangebyscore_max, zrangebyscore_withscores,
                        zrangebyscore_offset, zrangebyscore_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zrevrangebyscore_key is not None:
                # The members of a sorted set in a score range,
                # highest-scored first: the members whose scores
                # fall in [min, max], in reverse score order, or
                # the [member, score] pairs with withscores,
                # Redis ZREVRANGEBYSCORE — with the same
                # wrongtype rule as zrangebyscore: a plain string
                # value is a client error, not a list, carried
                # the same way, overriding the "ok" in the
                # response literal. A bad bound or limit is the
                # same kind of error, from the store's own
                # validation.
                try:
                    return {"members": self.sm.zrevrangebyscore(
                        zrevrangebyscore_key, zrevrangebyscore_max,
                        zrevrangebyscore_min,
                        zrevrangebyscore_withscores,
                        zrevrangebyscore_offset,
                        zrevrangebyscore_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zcount_key is not None:
                # The number of members of a sorted set in a
                # score range: how many members sit in [min,
                # max] — 0 for a missing key, Redis ZCOUNT —
                # with the same wrongtype rule as zcard: a plain
                # string value is a client error, not a count,
                # carried the same way, overriding the "ok" in
                # the response literal. A bad bound is the same
                # kind of error, from the store's own validation.
                try:
                    return {"zcount": self.sm.zcount(
                        zcount_key, zcount_min, zcount_max)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zmscore_key is not None:
                # The scores of several members of a sorted set
                # in one call: one score per requested member,
                # aligned with the request — None where a member
                # is not in the set, None everywhere when the key
                # does not exist, Redis ZMSCORE — with the same
                # wrongtype rule as zscore: a plain string value
                # is a client error, not a list, carried the same
                # way, overriding the "ok" in the response
                # literal. A bad member list is the same kind of
                # error, from the store's own validation.
                try:
                    return {"scores": self.sm.zmscore(
                        zmscore_key, zmscore_members)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zrangebylex_key is not None:
                # The members of a sorted set in a name range:
                # the members whose names fall in [min, max], in
                # lexicographic order — "-" / "+" for the ends,
                # "[name" for an inclusive bound, "(name" for an
                # exclusive bound just past it, Redis ZRANGEBYLEX
                # — with the same wrongtype rule as zrange: a
                # plain string value is a client error, not a
                # list, carried the same way, overriding the "ok"
                # in the response literal. A bad bound or limit
                # is the same kind of error, from the store's own
                # validation.
                try:
                    return {"members": self.sm.zrangebylex(
                        zrangebylex_key, zrangebylex_min,
                        zrangebylex_max, zrangebylex_offset,
                        zrangebylex_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zrevrangebylex_key is not None:
                # The members of a sorted set in a name range,
                # highest first: the members whose names fall in
                # [min, max], in reverse lexicographic order —
                # "-" / "+" for the ends, "[name" for an
                # inclusive bound, "(name" for an exclusive
                # bound just past it, Redis ZREVRANGEBYLEX —
                # with the same wrongtype rule as zrangebylex:
                # a plain string value is a client error, not a
                # list, carried the same way, overriding the
                # "ok" in the response literal. A bad bound or
                # limit is the same kind of error, from the
                # store's own validation.
                try:
                    return {"members": self.sm.zrevrangebylex(
                        zrevrangebylex_key, zrevrangebylex_max,
                        zrevrangebylex_min, zrevrangebylex_offset,
                        zrevrangebylex_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zlexcount_key is not None:
                # The number of members of a sorted set in a
                # name range: how many members sit in [min,
                # max] — 0 for a missing key, Redis ZLEXCOUNT —
                # with the same wrongtype rule as zcount: a plain
                # string value is a client error, not a count,
                # carried the same way, overriding the "ok" in
                # the response literal. A bad bound is the same
                # kind of error, from the store's own validation.
                try:
                    return {"zlexcount": self.sm.zlexcount(
                        zlexcount_key, zlexcount_min,
                        zlexcount_max)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zrandmember_key is not None:
                # Random member(s) of a sorted set: one member
                # with no count — None when the key does not
                # exist or the set is empty — or a list with
                # one, distinct for a positive count, with
                # replacement for a negative one, Redis
                # ZRANDMEMBER — with the same wrongtype rule as
                # zlexcount: a plain string value is a client
                # error, not a member, carried the same way,
                # overriding the "ok" in the response literal.
                # A bad count, or withscores without a count, is
                # the same kind of error, from the store's own
                # validation. The draw happens here, at serve
                # time, off the applied state — so the answer is
                # one draw from one read index, and a retry of
                # the read may draw differently.
                try:
                    drawn = self.sm.zrandmember(
                        zrandmember_key, zrandmember_count,
                        zrandmember_withscores)
                    if zrandmember_count is None:
                        return {"member": drawn}
                    return {"members": drawn}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if zscan_key is not None:
                # One page of a sorted set: the [member, score]
                # pairs from the cursor on — at most zscan_count
                # members examined, filtered by the glob in
                # zscan_match when one is given — and the next
                # cursor, 0 when the scan is done, Redis ZSCAN —
                # with the same wrongtype rule as zrandmember: a
                # plain string value is a client error, not a
                # page, carried the same way, overriding the
                # "ok" in the response literal. A bad cursor,
                # match, or count is the same kind of error,
                # from the store's own validation.
                try:
                    next_cursor, pairs = self.sm.zscan(
                        zscan_key, zscan_cursor, zscan_match,
                        zscan_count)
                    return {"cursor": next_cursor, "pairs": pairs}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if xlen_key is not None:
                # The size of a stream: the number of entries at
                # this key — 0 for a missing key, Redis XLEN —
                # with the same wrongtype rule as hlen: a plain
                # string value is a client error, not a count,
                # carried the same way, overriding the "ok" in
                # the response literal.
                try:
                    return {"xlen": self.sm.xlen(xlen_key)}
                except TypeError as e:
                    return {"status": "error", "error": str(e)}
            if xrange_key is not None:
                # The entries in a stream in an ID range: the [id,
                # {field: value}] pairs whose IDs fall in [start,
                # end], in ID order — Redis XRANGE — with the same
                # wrongtype rule as xlen: a plain string value is
                # a client error, not a list, carried the same
                # way, overriding the "ok" in the response
                # literal. A bad bound or count is the same kind
                # of error, from the store's own validation.
                try:
                    return {"entries": self.sm.xrange(
                        xrange_key, xrange_start, xrange_end,
                        xrange_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if xrevrange_key is not None:
                # The entries in a stream in an ID range, newest
                # first: the [id, {field: value}] pairs whose IDs
                # fall in [start, end], in reverse ID order —
                # Redis XREVRANGE — with the same wrongtype rule
                # as xrange: a plain string value is a client
                # error, not a list, carried the same way,
                # overriding the "ok" in the response literal. A
                # bad bound or count is the same kind of error,
                # from the store's own validation.
                try:
                    return {"entries": self.sm.xrevrange(
                        xrevrange_key, xrevrange_end,
                        xrevrange_start, xrevrange_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if xread_keys is not None:
                # The entries appended to one or more streams
                # after one ID per stream: [key, [[id, {field:
                # value}], ...]] pairs for every stream that has
                # any, in the order the keys were given — Redis
                # XREAD — with the same wrongtype rule as xlen:
                # a plain string value is a client error, not a
                # list, carried the same way, overriding the "ok"
                # in the response literal. A bad id or count is
                # the same kind of error, from the store's own
                # validation. The "$" IDs are resolved once, at
                # this first read — the resolved list is kept in
                # _xread_resolved, so a blocking read that wakes
                # on a new entry still measures from the top the
                # call started with instead of re-resolving "$"
                # past the entries that arrived while it waited.
                try:
                    if _xread_resolved[0] is None:
                        _xread_resolved[0] = self.sm.xread_resolve(
                            xread_keys, xread_ids)
                    return {"streams": self.sm.xread(
                        xread_keys, _xread_resolved[0], xread_count)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if xpending_key is not None:
                # The pending-entries summary for one consumer
                # group: how many entries are handed out and not
                # yet acked, the smallest / largest pending ID,
                # and the per-consumer counts — Redis XPENDING,
                # summary form — with the same wrongtype rule as
                # xlen: a plain string value is a client error,
                # not a summary, carried the same way, overriding
                # the "ok" in the response literal. A missing key
                # or group is the same kind of error, from the
                # store's own validation.
                try:
                    return self.sm.xpending(xpending_key,
                                            xpending_group)
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if xpending_entries_key is not None:
                # The individual pending entries of one consumer
                # group: one dict per entry handed out and not yet
                # acked, in ID order, with who holds it, how many
                # times it has been delivered, and how long it has
                # been idle — Redis XPENDING, per-entry form —
                # with the same wrongtype rule as xlen: a plain
                # string value is a client error, not a list,
                # carried the same way, overriding the "ok" in the
                # response literal. A missing key or group — or a
                # bad bound, count, consumer, or minimum idle —
                # is the same kind of error, from the store's own
                # validation. The idle times are measured against
                # this node's wall clock at serve time, clamped
                # at 0 in the store, so a stamp from a leader
                # whose clock runs ahead never reads as a
                # negative idle.
                try:
                    return {"entries": self.sm.xpending_entries(
                        xpending_entries_key, xpending_entries_group,
                        int(time.time() * 1000),
                        start=xpending_entries_start,
                        end=xpending_entries_end,
                        count=xpending_entries_count,
                        consumer=xpending_entries_consumer,
                        min_idle_ms=xpending_entries_min_idle_ms)}
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if xinfo_key is not None:
                # Stream introspection — Redis XINFO: STREAM
                # reports the stream itself, GROUPS one dict per
                # consumer group, CONSUMERS one dict per consumer
                # of the group — with the same wrongtype rule as
                # xlen: a plain string value is a client error,
                # not a report, carried the same way, overriding
                # the "ok" in the response literal. A missing key
                # — or a missing group for CONSUMERS — is the
                # same kind of error, from the store's own
                # validation. The idle times are measured against
                # this node's wall clock at serve time, clamped
                # at 0 in the store, so a stamp from a leader
                # whose clock runs ahead never reads as a
                # negative idle.
                try:
                    if xinfo_sub == "GROUPS":
                        return {"groups": self.sm.xinfo_groups(
                            xinfo_key)}
                    if xinfo_sub == "CONSUMERS":
                        return {"consumers":
                                self.sm.xinfo_consumers(
                                    xinfo_key, xinfo_group,
                                    int(time.time() * 1000))}
                    if xinfo_full:
                        return self.sm.xinfo_stream_full(
                            xinfo_key, count=xinfo_count,
                            now_ms=int(time.time() * 1000))
                    return self.sm.xinfo_stream(xinfo_key)
                except (TypeError, ValueError) as e:
                    return {"status": "error", "error": str(e)}
            if keys is not None:
                return {"values": [self.sm.get(k) for k in keys]}
            return {"value": self.sm.get(key)}

        # Access noting for OBJECT IDLETIME/FREQ (v0.138.0):
        # every served read that names a key notes that key
        # once in this node's local access metadata, like
        # Redis's lookupKeyRead — GET/MGET (since v0.136.0)
        # and now every typed read too (HGET, LRANGE,
        # ZRANGE, XREAD, ...), so a key read only through
        # its type's commands no longer idles from its last
        # write. The notouch queries note nothing: OBJECT
        # itself, TYPE, EXISTS, TTL, and SCAN (enumerating
        # the keyspace is not reading each key in it);
        # TOUCH notes inside the store, so it is excluded
        # here or it would count twice. A read that answers
        # an error (wrongtype, bad bound) notes nothing —
        # the lookup failed to serve a value — and a miss
        # notes nothing, since note_access records only
        # present keys. Multi-key reads note every named
        # key, duplicates included, like MGET/TOUCH. Since
        # v0.140.0 SORT also notes the BY/GET pattern target
        # keys it actually looked up (collected by the store
        # into _sort_accessed: BY for every member, GET only
        # for members surviving LIMIT, "#" and BY nosort
        # consulting nothing), each distinct target once per
        # served request however many members or patterns
        # named it, and not again when it is the source key
        # itself — one request, one access per key. A miss
        # target notes nothing (note_access records only
        # present keys), and an errored sort notes nothing
        # at all, targets included, by the error rule above.
        # Noting happens once per served
        # request, on the first payload: a blocking XREAD
        # re-reads while it waits, and those re-reads are
        # one logical read, not several accesses.
        _access_noted = [False]

        def _values() -> dict:
            payload = _values_payload()
            if (_access_noted[0]
                    or payload.get("status") == "error"):
                return payload
            _access_noted[0] = True
            named: list = []
            for candidate in (
                    key, strlen_key, dump_key, sort_key,
                    getrange_key, getbit_key, bitcount_key,
                    pfcount_key, geodist_key,
                    lrange_key, llen_key, lindex_key, lpos_key,
                    smembers_key, scard_key, sismember_key,
                    srandmember_key,
                    hget_key, hgetall_key, hlen_key,
                    hexists_key, hkeys_key, hvals_key,
                    hmget_key, hscan_key,
                    zrange_key, zscore_key, zcard_key,
                    zrevrange_key, zrank_key, zrevrank_key,
                    zrangebyscore_key, zrevrangebyscore_key,
                    zcount_key, zmscore_key, zrangebylex_key,
                    zrevrangebylex_key, zlexcount_key,
                    zrandmember_key, zscan_key,
                    xlen_key, xrange_key, xrevrange_key,
                    xpending_key, xpending_entries_key,
                    xinfo_key):
                if candidate is not None:
                    named.append(candidate)
            for group in (keys, set_algebra_keys, zdiff_keys,
                          zcombine_keys, zintercard_keys,
                          xread_keys):
                if group is not None:
                    named.extend(group)
            named.extend(key for key in sorted(_sort_accessed)
                         if key not in named)
            for named_key in named:
                self.sm.note_access(named_key)
            return payload

        with self.lock:
            if self.role != "leader":
                # A follower with a fresh leader lease serves an
                # explicit stale read from its applied state instead
                # of redirecting: it heard from the current term's
                # leader within FOLLOWER_LEASE_DURATION, so no new
                # leader can exist yet and its applied state is a
                # committed prefix of that leader's log. Bounded
                # staleness, not linearizability — a write committed
                # after the last heartbeat may be missing — so the
                # flag is required: a plain read without it still
                # redirects to the leader and stays linearizable,
                # and a session read (which carries a watermark the
                # follower may not have applied) redirects too.
                if (stale_ok and min_index == 0 and session_term is None
                        and self._follower_lease_valid()):
                    return {"type": "client_response", "status": "ok",
                            **_values(),
                            "read_index": self.last_applied,
                            "read_term": self._term_at(self.last_applied),
                            "lease": "follower"}
                return self._redirect()
            term = self.current_term
            if min_index > self._last_log_index():
                return {"type": "client_response", "status": "error",
                        "error": f"session write at index {min_index} "
                                 "is not in this node's log"}
            if (session_term is not None
                    and min_index > self.snapshot_index
                    and self._term_at(min_index) != session_term):
                return {"type": "client_response", "status": "error",
                        "error": f"session term mismatch at index "
                                 f"{min_index}: expected term "
                                 f"{session_term}"}
            read_index = max(self.commit_index, min_index)
            lease_ok = self._lease_valid()
        if not lease_ok and not self._confirm_leadership(term):
            with self.lock:
                if self.role != "leader":
                    return self._redirect()
            return {"type": "client_response", "status": "error",
                    "error": "could not confirm leadership"}
        # Wait for the state machine to catch up to the read index.
        deadline = time.monotonic() + READ_INDEX_TIMEOUT
        values: dict | None = None
        while True:
            with self.lock:
                if self.role != "leader" or self.current_term != term:
                    return self._redirect()
                if self.last_applied >= read_index:
                    values = _values()
                    read_index = self.last_applied
                    read_term = self._term_at(self.last_applied)
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                event = self._register_pending_read(read_index, term)
            # Wait outside the lock; _apply_committed resolves the event
            # once the state machine catches up, _step_down (and the
            # follower transitions) fail it on leadership loss.
            event.wait(timeout=remaining)
            with self.lock:
                self._unregister_pending_read(event)
        if values is not None:
            # A blocking XREAD with nothing yet: long-poll the
            # watched stream keys until one changes or the block
            # expires, then read again — the same watch/condition
            # pattern _on_watch uses, so the wait holds no lock
            # and cannot stall the apply path. The "$" IDs were
            # resolved once, at the read index above (see
            # _values), so the re-read still measures from the
            # top the call started with — re-resolving "$" after
            # the wait would move the goalpost past the very
            # entries that arrived. BLOCK 0 (wait forever) is
            # capped at WATCH_MAX_TIMEOUT, like a watch: the
            # transport socket times out at 30s, so no reply
            # could be sent after that anyway. A stale
            # (follower-lease) xread never reaches here — it
            # answers immediately from _values above.
            timed_out = False
            if (xread_keys is not None and xread_block_ms is not None
                    and values.get("status") != "error"
                    and not values.get("streams")):
                wait_s = (WATCH_MAX_TIMEOUT if xread_block_ms == 0
                          else min(xread_block_ms / 1000.0,
                                   WATCH_MAX_TIMEOUT))
                cond = threading.Condition()
                arrived: list[dict] = []

                def _wake(event: dict) -> None:
                    with cond:
                        arrived.append(event)
                        cond.notify_all()

                watch_ids = [self.watch.watch(k, _wake)
                             for k in xread_keys]
                try:
                    # Re-check under the lock before waiting: an
                    # entry may have committed between the read
                    # above and the watch registration, and the
                    # watch only fires on changes after it.
                    with self.lock:
                        if (self.role != "leader"
                                or self.current_term != term):
                            return self._redirect()
                        values = _values()
                        read_index = self.last_applied
                        read_term = self._term_at(read_index)
                    if (values.get("status") != "error"
                            and not values.get("streams")):
                        block_deadline = time.monotonic() + wait_s
                        with cond:
                            while not arrived:
                                remaining = (block_deadline
                                             - time.monotonic())
                                if remaining <= 0:
                                    break
                                cond.wait(remaining)
                        timed_out = not arrived
                        with self.lock:
                            if (self.role != "leader"
                                    or self.current_term != term):
                                return self._redirect()
                            values = _values()
                            read_index = self.last_applied
                            read_term = self._term_at(read_index)
                finally:
                    for watch_id in watch_ids:
                        self.watch.cancel(watch_id)
            if xread_keys is not None and xread_block_ms is not None:
                values = {**values, "timed_out": timed_out}
            return {"type": "client_response", "status": "ok", **values,
                    "read_index": read_index, "read_term": read_term}
        # Fallback: apply stalled past the timeout, but we are still
        # leader in this term. A session read never takes it: serving
        # whatever happens to be applied could return state that
        # predates the session's own write, which is exactly the stale
        # read the session exists to prevent — so it times out and the
        # client retries against the leader once it has caught up.
        if min_index > 0:
            return {"type": "client_response", "status": "timeout",
                    "error": "session write not yet applied; "
                             "retry the read"}
        # A plain read re-confirms leadership and reads whatever is
        # applied, exactly like the old heartbeat-confirmed read.
        if not self._confirm_leadership(term):
            with self.lock:
                if self.role != "leader":
                    return self._redirect()
            return {"type": "client_response", "status": "error",
                    "error": "could not confirm leadership"}
        with self.lock:
            if self.role != "leader" or self.current_term != term:
                return self._redirect()
            values = _values()
            read_index = self.last_applied
            read_term = self._term_at(read_index)
        return {"type": "client_response", "status": "ok", **values,
                "read_index": read_index, "read_term": read_term}

    def _follower_lease_valid(self) -> bool:
        """True if this follower heard from the current term's leader
        within FOLLOWER_LEASE_DURATION. Lock held.

        The contact must be in the current term: a higher term means
        an election happened since, so the leader we heard from may
        be deposed even though the contact is still recent. Safe for
        the same reason as the leader lease — the window is shorter
        than the minimum election timeout, so no new leader can have
        been elected since the contact, and every entry this node has
        applied came from that leader's committed log. A candidate
        holds no lease (role check), and a removed node never reaches
        here — _on_client rejects it first.
        """
        if self.role != "follower":
            return False
        if self._last_leader_contact is None:
            return False
        if self._last_leader_contact_term != self.current_term:
            return False
        return (time.monotonic() - self._last_leader_contact
                <= FOLLOWER_LEASE_DURATION)

    def _lease_valid(self) -> bool:
        """True if a majority of voters acked us within
        LEADER_LEASE_DURATION. Lock held.

        The leader itself counts as one. A peer counts only if it is a
        voting member — a server being added may ack, but it is not a
        voter yet. Safe because the lease is shorter than the minimum
        election timeout: a follower that acked at time T cannot start
        an election before T + ELECTION_TIMEOUT_MIN, and any majority
        that could elect a new leader overlaps the acking majority in
        at least one node, so no new leader can exist while the lease
        holds. A single-node cluster is trivially leased (majority 1).
        """
        if self.role != "leader":
            return False
        now = time.monotonic()
        # The leader itself counts as one; a peer counts if it acked
        # recently. _has_quorum intersects with the voting config(s),
        # so a server being added never extends the lease — and during
        # a joint transition the acking set must be a majority of BOTH
        # configs.
        holders = {self.id}
        holders.update(
            p for p, t in self._last_ack.items()
            if now - t <= LEADER_LEASE_DURATION
        )
        return self._has_quorum(holders)

    def _confirm_leadership(self, term: int) -> bool:
        """Heartbeat round: succeed only if a majority acks in this term.
        Only voting members count — a server being added may ack too,
        but it is not a voter until its config entry commits."""
        peers = list(self.peers)
        acks: dict[str, bool] = {}
        ack_lock = threading.Lock()

        def _ping(peer: str) -> None:
            ok = self._replicate_to_peer(peer)
            with ack_lock:
                acks[peer] = ok

        threads = [threading.Thread(target=_ping, args=(p,), daemon=True)
                   for p in peers]
        for t in threads:
            t.start()
        deadline = time.monotonic() + LEADER_LEASE_TIMEOUT
        for t in threads:
            t.join(timeout=max(0.0, deadline - time.monotonic()))
        with self.lock:
            self._confirm_rounds += 1
            still_leader = self.role == "leader" and self.current_term == term
            holders = {self.id}
            holders.update(p for p, ok in acks.items() if ok)
        return still_leader and self._has_quorum(holders)

    # ------------------------------------------------------------------
    # Leader replication
    # ------------------------------------------------------------------
    def _build_append_entries(self, peer: str, start_index: int | None = None,
                              max_entries: int | None = None) -> dict | None:
        """Build an AppendEntries for a peer. Lock held. Returns None if
        this node is no longer the leader, or if the start index is at
        or below the snapshot (the caller must send InstallSnapshot
        instead — those entries no longer exist in the log).

        start_index defaults to next_index[peer] (the oldest entry the
        follower is not known to have); max_entries caps the batch so
        the pipelined driver can send several batches at once instead
        of one message carrying the whole suffix.
        """
        if self.role != "leader":
            return None
        next_idx = (start_index if start_index is not None
                    else self.next_index.get(peer, self._last_log_index() + 1))
        if next_idx <= self.snapshot_index:
            return None
        prev_index = next_idx - 1
        prev_term = self._term_at(prev_index)
        entries = self.log[next_idx - self.snapshot_index - 1:]
        if max_entries is not None:
            entries = entries[:max_entries]
        return {
            "type": "append_entries",
            "term": self.current_term,
            "leader_id": self.id,
            "prev_log_index": prev_index,
            "prev_log_term": prev_term,
            "entries": entries,
            "leader_commit": self.commit_index,
        }

    def pipeline_stats(self) -> dict[str, dict]:
        """Per-peer pipelining state, for tests and debugging: the
        current in-flight window, its high-water mark, acks this term,
        and where the leader thinks the peer is."""
        with self.lock:
            return {
                p: {
                    "in_flight": len(self._in_flight.get(p, {})),
                    "max_in_flight": self._max_in_flight.get(p, 0),
                    "acks": self._pipeline_acks.get(p, 0),
                    "next_to_send": self._next_to_send.get(p, 0),
                    "next_index": self.next_index.get(p, 0),
                    "match_index": self.match_index.get(p, 0),
                }
                for p in self.peers
            }

    def _apply_append_reply(self, peer: str, resp: dict | None,
                            prev: int, end: int, start: int | None,
                            epoch: int) -> None:
        """Apply one AppendEntries reply. Lock held.

        ``start`` is the batch's start index, or None for a heartbeat
        (a zero-entry batch, not tracked in the window). A reply is
        only applied if its batch is still tracked at the same epoch:
        a log-mismatch backoff bumps the epoch and clears the window,
        so replies from superseded batches are ignored instead of
        clobbering the new next_index. The commit rule is unchanged —
        _advance_commit only counts current-term entries.
        """
        if start is not None:
            tracked = self._in_flight.get(peer, {}).get(start)
            if tracked is None or tracked["epoch"] != epoch:
                return
            del self._in_flight[peer][start]
        if resp is None:
            # Outcome unknown — the batch may or may not have landed.
            # Count it against this peer's failure budget either way:
            # five fresh timeouts in one call means the peer is not
            # answering, and the driver should give up instead of
            # spinning until its deadline.
            self._pipeline_failures[peer] = (
                self._pipeline_failures.get(peer, 0) + 1)
            if start is not None:
                # Requeue it from its start index; AppendEntries is
                # idempotent, so a re-send is safe either way. Back
                # off briefly so a dead peer does not spin the window.
                self._next_to_send[peer] = min(
                    self._next_to_send.get(peer, start), start)
                self._peer_retry_after[peer] = (
                    time.monotonic() + PIPELINE_RETRY_BACKOFF)
            return
        resp_term = int(resp.get("term", 0))
        if resp_term > self.current_term:
            self._step_down(resp_term)
            return
        if self.role != "leader" or resp_term != self.current_term:
            return
        if resp.get("success"):
            # A successful batch proves the follower holds the whole
            # prefix up to its end: the follower rejects a batch whose
            # prev_log_index it does not have, so an ack for a later
            # batch implies the earlier ones landed too — which is
            # what lets out-of-order acks advance match_index safely.
            # It also refreshes this peer's share of the leader lease:
            # the follower heard from us just before it acked, so it
            # cannot time out and elect a new leader before the lease
            # (shorter than its election timeout) runs out.
            self._last_ack[peer] = time.monotonic()
            self.match_index[peer] = max(
                self.match_index.get(peer, 0), end)
            self.next_index[peer] = self.match_index[peer] + 1
            self._pipeline_acks[peer] = self._pipeline_acks.get(peer, 0) + 1
            self._pipeline_failures[peer] = 0
            self._advance_commit()
            # match_index moved even when commit did not (the
            # second follower acking an already-committed entry):
            # a WAIT counting replicas must wake for it.
            self.commit_cond.notify_all()
            # A removed peer just reported a commit index at or past
            # its removal entry: it has applied the removal, so it
            # knows it is out. Stop replicating to it now — keeping it
            # in self.peers past this point would mean heartbeating a
            # server that refuses every AppendEntries.
            pending = self._removal_pending.get(peer)
            if (pending is not None
                    and int(resp.get("commit_index", 0)) >= pending):
                del self._removal_pending[peer]
                self.peers.pop(peer, None)
                for table in (self.next_index, self.match_index):
                    table.pop(peer, None)
                self._in_flight.pop(peer, None)
                self._next_to_send.pop(peer, None)
                self._pipeline_epoch.pop(peer, None)
                self._pipeline_acks.pop(peer, None)
                self._max_in_flight.pop(peer, None)
                self._peer_retry_after.pop(peer, None)
                self._pipeline_failures.pop(peer, None)
                self._replicating.discard(peer)
            # A removed learner just reported a commit index at or past
            # its removal entry: it has applied the removal, so it
            # knows it is out. Stop replicating to it now, exactly like
            # a removed voter above.
            learner_pending = self._learner_removal_pending.get(peer)
            if (learner_pending is not None
                    and int(resp.get("commit_index", 0)) >= learner_pending):
                del self._learner_removal_pending[peer]
                self.peers.pop(peer, None)
                for table in (self.next_index, self.match_index):
                    table.pop(peer, None)
                self._in_flight.pop(peer, None)
                self._next_to_send.pop(peer, None)
                self._pipeline_epoch.pop(peer, None)
                self._pipeline_acks.pop(peer, None)
                self._max_in_flight.pop(peer, None)
                self._peer_retry_after.pop(peer, None)
                self._pipeline_failures.pop(peer, None)
                self._replicating.discard(peer)
            return
        # Log mismatch: back up and retry from the follower's hint.
        # Bump the epoch and clear the window — every other batch in
        # flight was built on the old prefix, so their replies are
        # stale; they are re-dispatched from the backed-off index.
        hint = int(resp.get("match_index", prev - 1))
        self._pipeline_epoch[peer] = self._pipeline_epoch.get(peer, 0) + 1
        self._in_flight.get(peer, {}).clear()
        self.next_index[peer] = max(
            1, min(self.next_index.get(peer, 1), hint + 1))
        self._next_to_send[peer] = self.next_index[peer]
        self._peer_retry_after[peer] = (
            time.monotonic() + PIPELINE_MISMATCH_BACKOFF)

    def _send_pipeline_batch(self, peer: str, msg: dict, start: int,
                             prev: int, end: int, epoch: int) -> None:
        """Send one pipelined AppendEntries batch and apply its reply.
        Runs on its own thread; network I/O outside the lock, the
        reply applied under it by _apply_append_reply."""
        # _send_peer_rpc returns None for a partitioned (or removed)
        # peer, which _apply_append_reply treats as a timeout.
        resp = self._send_peer_rpc(peer, msg)
        with self.lock:
            self._apply_append_reply(peer, resp, prev, end, start, epoch)

    def _wait_for_ack(self, peer: str, acks_at_entry: int) -> bool:
        """Another driver is already driving this peer; wait for it to
        get an ack in our term instead of opening a second window.
        Bail out early if the peer has five consecutive timeouts and
        no ack since — it is not answering, and waiting out the full
        deadline would stall the caller for nothing. (Bailing never
        stops future attempts: the next heartbeat drives a fresh
        call.)"""
        deadline = time.monotonic() + RPC_TIMEOUT * 4
        while time.monotonic() < deadline:
            with self.lock:
                if self.role != "leader":
                    return False
                if self._pipeline_acks.get(peer, 0) > acks_at_entry:
                    return True
                if self._pipeline_failures.get(peer, 0) >= 5:
                    return False
            time.sleep(0.005)
        return False

    def _replicate_to_peer(self, peer: str) -> bool:
        """Replicate to one peer; returns True if the peer acked an
        AppendEntries in our term during this call.

        At most one driver per peer is active: if another driver is
        already driving this peer, this call just waits for an ack.
        Otherwise this call drives the window itself (see
        _drive_replication)."""
        with self.lock:
            acks_at_entry = self._pipeline_acks.get(peer, 0)
            if peer in self._replicating:
                already_active = True
            else:
                self._replicating.add(peer)
                already_active = False
        if already_active:
            return self._wait_for_ack(peer, acks_at_entry)
        try:
            return self._drive_replication(peer, acks_at_entry)
        finally:
            with self.lock:
                self._replicating.discard(peer)

    def _drive_replication(self, peer: str, acks_at_entry: int) -> bool:
        """Drive pipelined replication to one peer: keep up to
        pipeline_window AppendEntries batches in flight, each carrying
        at most pipeline_batch_size entries, and return True once the
        peer acks one in our term.

        The old code sent one batch, waited for its reply, then sent
        the next — a lagging follower stalled the pipeline for a round
        trip per batch. Here batches are dispatched concurrently and
        acks are applied as they arrive; a rejected batch backs
        next_index down (via _apply_append_reply) and the window is
        re-dispatched from there. When the peer is caught up and the
        window is empty, one empty AppendEntries goes out as the
        heartbeat, sent synchronously like the old path.

        Give up after the peer has five consecutive timeouts and this
        call has tried at least once — the old code retried five
        times, and spinning until the deadline would make every write
        while a follower is down cost the full 2s. The budget is
        persistent across calls (it resets on the next ack), so a
        peer that has been dead for a while fails fast on the first
        fresh attempt instead of paying five more rounds.
        """
        addr = self.peers.get(peer)
        if addr is None:
            return False  # Peer was removed while this call was queued.
        deadline = time.monotonic() + RPC_TIMEOUT * 4
        tried_this_call = False
        while time.monotonic() < deadline:
            send_snapshot = False
            heartbeat_msg = None
            heartbeat_meta = None
            with self.lock:
                if self.role != "leader":
                    return False
                if self._pipeline_acks.get(peer, 0) > acks_at_entry:
                    return True
                last = self._last_log_index()
                in_flight = self._in_flight.setdefault(peer, {})
                # If the peer is behind our snapshot, AppendEntries
                # cannot help it: the entries it needs no longer exist
                # in our log. Send the snapshot instead — but only
                # once the window is empty, so no batch is in flight
                # when the snapshot lands.
                if (self.next_index.get(peer, 1) <= self.snapshot_index
                        and not in_flight):
                    send_snapshot = True
                else:
                    # next_index is the oldest index not known to be
                    # replicated; anything below it is already on the
                    # follower (a later batch's ack proves the whole
                    # prefix), so never re-dispatch below it — a
                    # timed-out batch requeued behind a newer ack is
                    # skipped, not re-sent.
                    next_to_send = max(
                        self._next_to_send.get(peer, last + 1),
                        self.next_index.get(peer, 1))
                    if ((time.monotonic()
                            >= self._peer_retry_after.get(peer, 0.0)
                            # A peer already known dead (five
                            # consecutive timeouts) fails fast: bypass
                            # the backoff so the call can try once and
                            # give up, instead of paying a backoff
                            # period on every write while it is down.
                            or self._pipeline_failures.get(peer, 0) >= 5)
                            and next_to_send > self.snapshot_index):
                        while (len(in_flight) < self.pipeline_window
                                and next_to_send <= last):
                            if next_to_send in in_flight:
                                # Already dispatched (a timed-out batch
                                # was requeued behind a batch still in
                                # flight): skip past it instead of
                                # double-sending.
                                next_to_send = (
                                    in_flight[next_to_send]["end"] + 1)
                                continue
                            count = min(self.pipeline_batch_size,
                                        last - next_to_send + 1)
                            msg = self._build_append_entries(
                                peer, start_index=next_to_send,
                                max_entries=self.pipeline_batch_size)
                            if msg is None:
                                break
                            epoch = self._pipeline_epoch.get(peer, 0)
                            in_flight[next_to_send] = {
                                "prev": msg["prev_log_index"],
                                "end": next_to_send + count - 1,
                                "epoch": epoch,
                            }
                            tried_this_call = True
                            self._max_in_flight[peer] = max(
                                self._max_in_flight.get(peer, 0),
                                len(in_flight))
                            threading.Thread(
                                target=self._send_pipeline_batch,
                                args=(peer, msg, next_to_send,
                                      msg["prev_log_index"],
                                      next_to_send + count - 1, epoch),
                                daemon=True).start()
                            next_to_send += count
                        self._next_to_send[peer] = next_to_send
                    # Caught up and the window is empty: one empty
                    # AppendEntries as the heartbeat. There is nothing
                    # left to send (next_to_send is past the log end),
                    # so the peer is caught up as far as this leader
                    # knows — send the heartbeat even if match_index is
                    # still 0. A leader elected with a non-empty log
                    # starts with match_index 0 for every peer, and
                    # requiring match_index >= last here meant it never
                    # sent anything at all until a write arrived: the
                    # followers heard nothing, timed out, and elected a
                    # new leader with the same problem, forever. The
                    # heartbeat is what keeps followers from timing
                    # out, so it must not depend on an ack that can
                    # only arrive after a heartbeat.
                    if not in_flight and next_to_send > last:
                        msg = self._build_append_entries(
                            peer, start_index=last + 1, max_entries=0)
                        if msg is not None:
                            heartbeat_msg = msg
                            heartbeat_meta = (
                                msg["prev_log_index"], last,
                                self._pipeline_epoch.get(peer, 0))
                    # Five consecutive timeouts, this call has tried
                    # at least once, the window is empty, and work is
                    # still pending: the peer is not answering. Give
                    # up now instead of spinning until the deadline;
                    # the next heartbeat retries from a clean call.
                    if (not in_flight and next_to_send <= last
                            and tried_this_call
                            and self._pipeline_failures.get(peer, 0) >= 5):
                        return False
            if send_snapshot:
                return self._send_install_snapshot(peer)
            if heartbeat_msg is not None:
                resp = self._send_peer_rpc(peer, heartbeat_msg)
                with self.lock:
                    prev, end, epoch = heartbeat_meta
                    self._apply_append_reply(peer, resp, prev, end,
                                             None, epoch)
                continue
            time.sleep(0.005)
        with self.lock:
            return self._pipeline_acks.get(peer, 0) > acks_at_entry

    def _send_install_snapshot(self, peer: str) -> bool:
        """Stream this node's snapshot to a lagging peer, in chunks.
        Network I/O happens outside the lock; each chunk's reply is
        applied under it. The snapshot (state + config + dedup table)
        is serialized once, split into ``snapshot_chunk_size``
        pieces, and sent one RPC at a time — each chunk acked before
        the next goes out, so a failed chunk aborts the transfer
        instead of leaving a half-installed snapshot behind, and the
        follower never has to hold a multi-megabyte snapshot in one
        message. Returns True only if the peer installed the final
        chunk in our term."""
        addr = self.peers.get(peer)
        if addr is None:
            return False  # Peer was removed while this call was queued.
        if self._is_partitioned(peer):
            return False  # Partitioned: the snapshot never arrives.
        with self.lock:
            if self.role != "leader":
                return False
            term = self.current_term
            last_included_index = self.snapshot_index
            last_included_term = self.snapshot_term
            payload = json.dumps({
                "data": self.sm.items(),
                "config": self._config_list(),
                # C-new while a joint transition is in flight, so a
                # follower that installs this snapshot resumes in
                # joint phase instead of forgetting the change.
                "joint_new": self._joint_list(),
                # The learner set, so a follower that installs this
                # snapshot adopts it — a learner catching up through
                # a snapshot stays a learner.
                "learners": self._learners_list(),
                # The live TTL deadlines as of the snapshot index,
                # so the follower keeps expiring keys on schedule.
                "expiry": self.sm.expiries(),
                # The dedup table for the covered prefix, so the
                # follower adopts it (see _on_install_snapshot) and a
                # retry of a compacted-away write still dedups there.
                "dedup": [[c, r, res]
                          for (c, r), res in self._dedup.items()],
            })
        size = self.snapshot_chunk_size
        chunks = [payload[i:i + size]
                  for i in range(0, len(payload), size)] or [""]
        for i, chunk in enumerate(chunks):
            msg = {
                "type": "install_snapshot",
                "term": term,
                "leader_id": self.id,
                "last_included_index": last_included_index,
                "last_included_term": last_included_term,
                "chunk_index": i,
                "chunk_total": len(chunks),
                "chunk": chunk,
            }
            resp = self._send_peer_rpc(peer, msg)
            with self.lock:
                if resp is None:
                    return False
                resp_term = int(resp.get("term", 0))
                if resp_term > self.current_term:
                    self._step_down(resp_term)
                    return False
                if self.role != "leader" or resp_term != term:
                    return False
                if not resp.get("success"):
                    return False
                # Every chunk ack is a fresh ack from this follower,
                # so it extends the leader lease like any other ack.
                self._last_ack[peer] = time.monotonic()
                if i != len(chunks) - 1:
                    continue
                self.match_index[peer] = int(
                    resp.get("match_index", last_included_index))
                self.next_index[peer] = self.match_index[peer] + 1
                self._next_to_send[peer] = self.next_index[peer]
                self._pipeline_acks[peer] = self._pipeline_acks.get(peer, 0) + 1
                self._pipeline_failures[peer] = 0
                self._advance_commit()
                self.commit_cond.notify_all()
                return True
        return False

    def _become_leader(self) -> None:
        with self.lock:
            self.role = "leader"
            self.leader_id = self.id
            last = self._last_log_index()
            self.next_index = {}
            self.match_index = {}
            # Fresh pipeline state for this term: no batches in flight,
            # nothing dispatched yet, no acks counted, no backoff.
            # Established followers start at last+1 (assumed caught up);
            # a non-voting server still catching up keeps the state it
            # already has instead of being reset.
            self._in_flight = {}
            self._next_to_send = {}
            self._pipeline_epoch = {}
            self._pipeline_acks = {}
            self._max_in_flight = {}
            self._peer_retry_after = {}
            self._pipeline_failures = {}
            self._last_ack = {}
            for p in self.peers:
                if p in self._non_voting:
                    # A server still catching up for an add starts from
                    # index 1, so the whole log is replicated to it
                    # (or a snapshot, if the prefix is compacted) —
                    # unlike an established follower, it is not assumed
                    # caught up to the log end.
                    self._init_peer_state(p, 1)
                elif (self._joint_new is not None
                        and p in self._joint_new and p not in self.config):
                    # A server in C-new only (being added) may not
                    # have the log yet. _non_voting is not persisted,
                    # so a new leader that inherited the joint config
                    # cannot tell a caught-up new server from a fresh
                    # one — start it from 1 and let the log flow.
                    self._init_peer_state(p, 1)
                else:
                    self._init_peer_state(p, last + 1)
            # Append a no-op entry in this term. The commit rule only
            # counts current-term entries (Raft section 5.4.2), so
            # without one, committed entries from earlier terms would
            # sit unapplied — and invisible to reads — until the next
            # client write arrived. The no-op commits as soon as a
            # majority acks it, and committing it transitively commits
            # everything before it. It changes no state: _apply_committed
            # skips it. (next_index was set from the pre-append last, so
            # the no-op is exactly the one entry left to dispatch.)
            self._append_entry({"term": self.current_term,
                                "command": {"op": "noop"}})
            # A leader that inherits a joint config must complete the
            # transition: the change's driver may have died after the
            # joint entry committed, and until the final entry lands
            # the cluster refuses every new membership change.
            complete_joint = self._joint_new is not None
        if complete_joint:
            threading.Thread(target=self._complete_joint_transition,
                             daemon=True).start()
        # Assert leadership immediately so followers learn about it and
        # the commit index starts flowing.
        self._send_heartbeats()

    def _send_heartbeats(self) -> None:
        peers = list(self.peers)
        for peer in peers:
            threading.Thread(target=self._replicate_to_peer,
                             args=(peer,), daemon=True).start()

    # ------------------------------------------------------------------
    # Elections
    # ------------------------------------------------------------------
    def _run_pre_vote(self) -> tuple[bool, int, float]:
        """One pre-vote round for term current_term + 1.

        Sends RequestPreVote to every peer without changing any local
        state. Returns (majority_granted, term_before, heartbeat_mark):
        the gate values _run_election re-checks under the lock before
        starting the real election, so a leader that contacted us
        mid-round still wins the race. If any voter reports a term
        newer than ours, step down to it first — we learned of a newer
        term, so an election in our old term + 1 is moot.
        """
        with self.lock:
            term_before = self.current_term
            heartbeat_mark = self._last_heartbeat
            proposed_term = term_before + 1
            last_index = self._last_log_index()
            last_term = self._last_log_term()
        msg = {
            "type": "request_pre_vote",
            "term": proposed_term,
            "candidate_id": self.id,
            "last_log_index": last_index,
            "last_log_term": last_term,
        }
        grants: set[str] = {self.id}
        grant_lock = threading.Lock()
        max_term = [term_before]
        with self.lock:
            # Voters are the union of both configs during a joint
            # transition: a server in C-new only still votes, and
            # _has_quorum needs its grant for the new majority.
            voters = set(self.config) | set(self._joint_new or {})

        def _ask(peer: str) -> None:
            resp = self._send_peer_rpc(peer, msg)
            if resp is None:
                return
            with grant_lock:
                max_term[0] = max(max_term[0], int(resp.get("term", 0)))
                # Only a voting member's grant counts: a server being
                # added may answer, but it is not a voter yet.
                if resp.get("pre_vote_granted") and peer in voters:
                    grants.add(peer)

        threads = [threading.Thread(target=_ask, args=(p,), daemon=True)
                   for p in self.peers]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=RPC_TIMEOUT + 0.2)
        with self.lock:
            if max_term[0] > self.current_term:
                self._step_down(max_term[0])
            # A pre-vote win needs a quorum: a majority of the config,
            # or of BOTH configs during a joint transition.
            return self._has_quorum(grants), term_before, heartbeat_mark

    def _run_election(self) -> None:
        """Start an election in this term. Runs on the timer thread.

        Pre-vote first: only start a real election if a majority would
        vote for us. A candidate that cannot reach a majority (or whose
        log is stale, or whose cluster already has a live leader) never
        bumps its term, so it cannot disrupt the leader when it
        rejoins. The gate is re-checked under the lock right before the
        term increment, so a heartbeat that lands mid-round still wins.
        """
        granted, term_before, heartbeat_mark = self._run_pre_vote()
        with self.lock:
            if (
                not granted
                or self.role == "leader"
                or self._is_removed()
                or self._is_learner()
                or self.current_term != term_before
                or self._last_heartbeat != heartbeat_mark
            ):
                # No mandate, or something changed while we asked: a
                # leader contacted us, we stepped down to a newer term,
                # we were removed from the cluster, we are a learner
                # (a learner never stands for election), or we granted
                # a vote. Back off and try again after a fresh
                # randomized timeout instead of spinning.
                self._reset_election_timer()
                return
            self.current_term += 1
            self.voted_for = self.id
            self.role = "candidate"
            self.leader_id = None
            self.votes = {self.id}
            term = self.current_term
            last_index = self._last_log_index()
            last_term = self._last_log_term()
            self._save_meta()
            self._reset_election_timer()
        msg = {
            "type": "request_vote",
            "term": term,
            "candidate_id": self.id,
            "last_log_index": last_index,
            "last_log_term": last_term,
        }

        def _ask(peer: str) -> None:
            resp = self._send_peer_rpc(peer, msg)
            if resp and resp.get("vote_granted") and int(resp.get("term", 0)) == term:
                with self.lock:
                    # Only a voting member's vote counts. During a
                    # joint transition the voters are the union of
                    # both configs, so a server in C-new only (being
                    # added) still votes — its vote is what makes the
                    # new majority.
                    if (peer in self.config
                            or (self._joint_new is not None
                                and peer in self._joint_new)):
                        self.votes.add(peer)

        threads = [threading.Thread(target=_ask, args=(p,), daemon=True)
                   for p in self.peers]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=RPC_TIMEOUT + 0.2)
        with self.lock:
            if (
                self.role == "candidate"
                and self.current_term == term
                and self._has_quorum(self.votes)
            ):
                won = True
            else:
                won = False
        if won:
            self._become_leader()

    # ------------------------------------------------------------------
    # Timer loop
    # ------------------------------------------------------------------
    def _timer_loop(self) -> None:
        while True:
            sweep_due = False
            with self.lock:
                if not self._running:
                    return
                if self._is_removed():
                    # Removed from the cluster: never run for election
                    # or send heartbeats again. The loop keeps polling
                    # so a (hypothetical) re-add could resume it, but
                    # nothing in this node drives that — rejoining goes
                    # through a fresh add_server.
                    role = "follower"
                    timed_out = False
                    heartbeat_due = False
                elif self._is_learner():
                    # A learner never stands for election: it only
                    # replicates and serves stale reads. Its timer
                    # still sweeps wall-expired keys, like any other
                    # node holding state — a learner's stale reads must
                    # not return keys whose wall deadline passed.
                    role = "follower"
                    timed_out = False
                    heartbeat_due = False
                    now = time.monotonic()
                    if now - self._last_wall_sweep >= WALL_TTL_SWEEP_INTERVAL:
                        self._last_wall_sweep = now
                        sweep_due = True
                else:
                    role = self.role
                    now = time.monotonic()
                    timed_out = now - self._last_heartbeat > self._election_timeout
                    heartbeat_due = (
                        role == "leader"
                        and now - self._last_heartbeat_sent >= HEARTBEAT_INTERVAL
                    )
                    if heartbeat_due:
                        self._last_heartbeat_sent = now
                    # Wall-clock sweep, at most every
                    # WALL_TTL_SWEEP_INTERVAL: a key whose wall
                    # deadline passed dies here even on a quiet
                    # cluster, with no log advance and no read to
                    # trigger the purge. Every role sweeps its own
                    # state — a follower's wall-expired keys are
                    # dead on the follower too, not just the leader.
                    if now - self._last_wall_sweep >= WALL_TTL_SWEEP_INTERVAL:
                        self._last_wall_sweep = now
                        sweep_due = True
            if role == "leader" and heartbeat_due:
                self._send_heartbeats()
            elif role != "leader" and timed_out:
                self._run_election()
            if sweep_due:
                with self.lock:
                    self._purge_wall_expired()
            time.sleep(0.005)
