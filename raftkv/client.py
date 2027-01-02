"""raftkv client: set / get / del / cas against a cluster.

The client talks to any node; writes and reads sent to a follower get a
redirect naming the current leader, which the client follows
automatically (up to 10 hops).

Examples:

    python -m raftkv.client --node 127.0.0.1:5001 set mykey myvalue
    python -m raftkv.client --node 127.0.0.1:5001 get mykey
    python -m raftkv.client --node 127.0.0.1:5001 ttl mykey
    python -m raftkv.client --node 127.0.0.1:5001 mget mykey otherkey
    python -m raftkv.client --node 127.0.0.1:5001 keys --prefix my
    python -m raftkv.client --node 127.0.0.1:5001 pipeline < ops.jsonl
    python -m raftkv.client --node 127.0.0.1:5001 del mykey otherkey
    python -m raftkv.client --node 127.0.0.1:5001 cas mykey myvalue newvalue
    python -m raftkv.client --node 127.0.0.1:5001 watch mykey --timeout 10
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import uuid

from .store import (SORT_MAX_GET_PATTERNS, _parse_zlex_bound,
                    _parse_zscore_bound, deserialize_value)
from .transport import ConnectionPool, PipelinedConnection, send_rpc

MAX_REDIRECTS = 10
# One pooled connection per concurrent in-flight request is enough;
# past the cap, extra requests open an ephemeral connection instead
# of blocking, so this bounds idle sockets, not throughput.
DEFAULT_POOL_SIZE = 8


def _validate_bzpop_args(op, keys, timeout):
    """Validate BZPOPMIN / BZPOPMAX arguments the way the leader
    does; return an error response dict, or None. ``timeout`` is
    seconds (Redis's spelling), 0 meaning wait up to the
    server's cap."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": f"{op} takes a list of 1-1000 keys"}
    if (not isinstance(timeout, (int, float))
            or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout < 0):
        return {"type": "client_response", "status": "error",
                "error": f"{op} timeout must be a non-negative "
                         "number of seconds"}
    return None


def _validate_bzmpop_args(keys, timeout, where, count):
    """Validate BZMPOP arguments the way the leader does; return
    an error response dict, or None when they are well-formed.
    ``timeout`` is seconds (Redis's spelling), 0 meaning wait up
    to the server's cap."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "bzmpop takes a list of 1-1000 keys"}
    if (not isinstance(timeout, (int, float))
            or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout < 0):
        return {"type": "client_response", "status": "error",
                "error": "bzmpop timeout must be a non-negative "
                         "number of seconds"}
    if (not isinstance(where, str)
            or where.upper() not in ("MIN", "MAX")):
        return {"type": "client_response", "status": "error",
                "error": "bzmpop where must be MIN or MAX"}
    if (not isinstance(count, int) or isinstance(count, bool)
            or count < 1):
        return {"type": "client_response", "status": "error",
                "error": "bzmpop count must be a positive integer"}
    return None


def _validate_blmpop_args(keys, timeout, where, count):
    """Validate BLMPOP arguments the way the leader does; return
    an error response dict, or None when they are well-formed.
    ``timeout`` is seconds (Redis's spelling), 0 meaning wait up
    to the server's cap."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "blmpop takes a list of 1-1000 keys"}
    if (not isinstance(timeout, (int, float))
            or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout < 0):
        return {"type": "client_response", "status": "error",
                "error": "blmpop timeout must be a non-negative "
                         "number of seconds"}
    if (not isinstance(where, str)
            or where.upper() not in ("LEFT", "RIGHT")):
        return {"type": "client_response", "status": "error",
                "error": "blmpop where must be LEFT or RIGHT"}
    if (not isinstance(count, int) or isinstance(count, bool)
            or count < 1):
        return {"type": "client_response", "status": "error",
                "error": "blmpop count must be a positive integer"}
    return None


def _validate_blmove_args(source, destination, timeout,
                          wherefrom, whereto):
    """Validate BLMOVE arguments the way the leader does;
    return an error response dict, or None when they are
    well-formed. ``timeout`` is seconds (Redis's spelling),
    0 meaning wait up to the server's cap."""
    if not isinstance(source, str):
        return {"type": "client_response", "status": "error",
                "error": "blmove key must be a string"}
    if not isinstance(destination, str):
        return {"type": "client_response", "status": "error",
                "error": "blmove destination must be a string"}
    if (not isinstance(timeout, (int, float))
            or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout < 0):
        return {"type": "client_response", "status": "error",
                "error": "blmove timeout must be a non-negative "
                         "number of seconds"}
    for field, where in (("wherefrom", wherefrom),
                         ("whereto", whereto)):
        if (not isinstance(where, str)
                or where.upper() not in ("LEFT", "RIGHT")):
            return {"type": "client_response", "status": "error",
                    "error": f"blmove {field} must be "
                             "LEFT or RIGHT"}
    return None


def _validate_wait_args(numreplicas, timeout_ms):
    """Validate WAIT arguments the way the leader does; return
    an error response dict, or None when they are well-formed.
    ``timeout_ms`` is milliseconds (Redis's spelling), 0
    meaning wait up to the server's cap."""
    if (not isinstance(numreplicas, int)
            or isinstance(numreplicas, bool)
            or numreplicas < 0):
        return {"type": "client_response", "status": "error",
                "error": "wait numreplicas must be a "
                         "non-negative integer"}
    if (not isinstance(timeout_ms, int)
            or isinstance(timeout_ms, bool)
            or timeout_ms < 0):
        return {"type": "client_response", "status": "error",
                "error": "wait timeout_ms must be a "
                         "non-negative integer number of "
                         "milliseconds"}
    return None


def _validate_waitaof_args(numlocal, numreplicas, timeout_ms):
    """Validate WAITAOF arguments the way the leader does;
    return an error response dict, or None when they are
    well-formed. ``numlocal`` is 0 or 1 (Redis's spelling),
    ``timeout_ms`` milliseconds, 0 meaning wait up to the
    server's cap."""
    if (not isinstance(numlocal, int)
            or isinstance(numlocal, bool)
            or numlocal not in (0, 1)):
        return {"type": "client_response", "status": "error",
                "error": "waitaof numlocal must be 0 or 1"}
    if (not isinstance(numreplicas, int)
            or isinstance(numreplicas, bool)
            or numreplicas < 0):
        return {"type": "client_response", "status": "error",
                "error": "waitaof numreplicas must be a "
                         "non-negative integer"}
    if (not isinstance(timeout_ms, int)
            or isinstance(timeout_ms, bool)
            or timeout_ms < 0):
        return {"type": "client_response", "status": "error",
                "error": "waitaof timeout_ms must be a "
                         "non-negative integer number of "
                         "milliseconds"}
    return None


def _validate_info_args(sections):
    """Validate INFO arguments the way the node does; return
    (error, normalized) — an error response dict or None, and
    the section list to put on the wire (None for every
    section). ``sections`` is None, one section name, or a
    list of names; names are matched case-insensitively by
    the node, and an unknown name simply matches nothing."""
    if sections is None:
        return None, None
    if isinstance(sections, str):
        sections = [sections]
    if (not isinstance(sections, (list, tuple))
            or not all(isinstance(s, str) for s in sections)):
        return ({"type": "client_response", "status": "error",
                 "error": "info sections must be a section name "
                          "or a list of section names"}, None)
    return None, list(sections)


def _validate_ping_echo_args(op, message):
    """Validate PING / ECHO arguments the way the node does;
    return an error response dict, or None when well-formed.
    PING's message is optional (None answers PONG); ECHO's is
    required. An empty string is a real message either way."""
    if op == "echo" and message is None:
        return {"type": "client_response", "status": "error",
                "error": "echo takes a message"}
    if message is not None and not isinstance(message, str):
        return {"type": "client_response", "status": "error",
                "error": f"{op} message must be a string"}
    return None


def _validate_latency_events(events):
    """Validate LATENCY RESET / HISTORY / GRAPH events
    the way the node does;
    return (error, normalized) — an error response dict or
    None, and the event list to put on the wire (None for
    every op). ``events`` is None, one op name, or a list of
    names; the node matches them case-insensitively and an
    unknown name resets nothing."""
    if events is None:
        return None, None
    if isinstance(events, str):
        events = [events]
    if (not isinstance(events, (list, tuple))
            or not all(isinstance(e, str) for e in events)):
        return ({"type": "client_response", "status": "error",
                 "error": "latency events must be an op name "
                          "or a list of op names"}, None)
    return None, list(events)


def _validate_trim_args(strategy, threshold, approximate, mode):
    """Validate an inline XADD trim — the MAXLEN / MINID strategy,
    threshold, approximate flag, and KEEPREF / DELREF / ACKED mode
    — the way the leader does: return (error, strategy, mode),
    where error is a message when the trim is malformed and None
    when it is fine, and strategy / mode are the normalized upper
    case spellings. A threshold, approximate flag, or mode without
    a strategy is malformed too, since there is nothing for it to
    trim. The MINID bound itself is not parsed here — the leader
    parses it, like it does for an xtrim bound — so a nonsense
    bound is still a client error there, not a log entry."""
    if strategy is None:
        if (threshold is not None
                or approximate not in (None, False)
                or mode is not None):
            return ("xadd trim threshold, approximate, or mode "
                    "needs a trim strategy", None, None)
        return None, None, None
    if (not isinstance(strategy, str)
            or strategy.upper() not in ("MAXLEN", "MINID")):
        return ("xadd trim_strategy must be \"MAXLEN\" or "
                "\"MINID\"", None, None)
    strategy = strategy.upper()
    if threshold is None:
        return "xadd trim needs a threshold", None, None
    if strategy == "MAXLEN":
        if (not isinstance(threshold, int)
                or isinstance(threshold, bool) or threshold < 0):
            return ("xadd MAXLEN trim threshold must be a "
                    "non-negative integer", None, None)
    else:
        if not isinstance(threshold, str):
            return ("xadd MINID trim threshold must be a string",
                    None, None)
    if approximate not in (None, False, True):
        return "xadd trim_approximate takes no argument", None, None
    if mode is not None:
        if (not isinstance(mode, str)
                or mode.upper() not in ("KEEPREF", "DELREF",
                                        "ACKED")):
            return ("xadd trim_mode must be \"KEEPREF\", \"DELREF\", "
                    "or \"ACKED\"", None, None)
        mode = mode.upper()
    return None, strategy, mode


class Session:
    """A read-your-writes, monotonic-reads client session.

    A session is one client talking to the cluster under one
    ``client_id``. Every write it acks advances its write watermark
    to the log index (and term) of that write's entry, and every
    read it serves advances its read watermark to the applied index
    (and term) the returned value reflects. Every read it issues
    carries the higher of the two watermarks — so a client that
    wrote through the leader and then reads from any node, or from
    a new leader after a failover, never sees its own write missing,
    and a read never goes backwards to state older than a previous
    read: the serving node waits until it has applied at least that
    far before answering.

    The watermark is also the dedup session: each write carries a
    unique request id within the session, so a retried write returns
    the first attempt's result (and the same index) instead of
    appending a second entry. Reads need no request id — they write
    nothing.
    """

    def __init__(self, node_addr: tuple[str, int],
                 client_id: str | None = None,
                 pool_size: int = DEFAULT_POOL_SIZE):
        self.node_addr = node_addr
        self.client_id = client_id or uuid.uuid4().hex[:12]
        # Index/term of the last write this session saw acknowledged
        # (0/0 = no write yet: reads are plain ReadIndex reads).
        self.last_write_index = 0
        self.last_write_term = 0
        # Applied index/term of the newest state a read of this
        # session has returned (0/0 = nothing read yet). A later
        # read waits until the serving node has applied at least
        # this far, so reads never go backwards.
        self.last_read_index = 0
        self.last_read_term = 0
        self._next_request = 0
        # Persistent connections to the cluster: every request reuses
        # a pooled TCP connection instead of opening a fresh one, so
        # a read stops paying a handshake and a fresh server thread.
        # ``pool_size`` caps pooled connections per node, not
        # concurrency — past the cap a request opens an ephemeral
        # connection instead of waiting. Pass 0 for one-shot
        # connections, exactly as before pooling.
        self._pool_size = pool_size
        self._pool: ConnectionPool | None = None

    @property
    def _pooled(self) -> ConnectionPool | None:
        """The session's pool, created lazily so a closed session can
        be used again — close() releases sockets, it does not retire
        the session."""
        if self._pool is None and self._pool_size > 0:
            self._pool = ConnectionPool(max_size=self._pool_size)
        return self._pool

    def close(self) -> None:
        """Release the session's pooled connections. The session stays
        usable afterwards; the next request opens a fresh pool."""
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    def __enter__(self) -> "Session":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    @property
    def token(self) -> dict:
        """The session token: what identifies this client and how far
        its acknowledged writes reach in the log, plus how far its
        reads have seen."""
        return {"client_id": self.client_id,
                "last_write_index": self.last_write_index,
                "last_write_term": self.last_write_term,
                "last_read_index": self.last_read_index,
                "last_read_term": self.last_read_term}

    def _write(self, msg: dict, timeout: float = 12.0,
               pooled: bool = True) -> dict:
        """Send one write, following leader redirects, and advance
        the write watermark from any reply that names a committed
        entry. ``timeout`` must outlast any server-side wait the
        write carries — a blocking xreadgroup passes the block
        plus headroom — and ``pooled`` False sends it one-shot
        instead of over a pooled connection, so a long wait never
        pins one, like a blocking xread."""
        self._next_request += 1
        msg["client_id"] = self.client_id
        msg["request_id"] = str(self._next_request)
        resp = request(self.node_addr, msg, timeout=timeout,
                       pool=self._pooled if pooled else None)
        # Any response that names a committed entry advances the
        # watermark — a failed CAS still committed its entry, so its
        # index is a valid watermark too. Timeouts and errors carry no
        # index and leave the watermark where it was: the write may
        # still have committed, and the next read must not claim a
        # watermark the client never saw acknowledged.
        if (resp.get("status")
                in ("ok", "cas_failed", "incr_failed",
                    "incrbyfloat_failed", "append_failed",
                    "setrange_failed", "setbit_failed",
                    "bitop_failed",
                    "pfadd_failed", "hset_failed", "hdel_failed",
                    "geoadd_failed", "zadd_failed", "zrem_failed",
                    "zremrangebyscore_failed",
                    "zremrangebyrank_failed",
                    "zremrangebylex_failed",
                    "zincrby_failed", "zpopmin_failed",
                    "zpopmax_failed", "zmpop_failed", "lmpop_failed", "blmpop_failed", "blpop_failed", "brpop_failed", "lmove_failed", "blmove_failed", "bzmpop_failed",
                    "bzpopmin_failed", "bzpopmax_failed",
                    "zunionstore_failed", "zinterstore_failed",
                    "zrangestore_failed", "zdiffstore_failed",
                    "sinterstore_failed", "sunionstore_failed",
                    "sdiffstore_failed", "spop_failed", "smove_failed",
                    "rename_failed", "renamenx_failed", "copy_failed",
                    "sort_failed",
                    "restore_failed",
                    "xadd_failed", "xtrim_failed",
                    "xdel_failed",
                    "xgroup_create_failed", "xreadgroup_failed",
                    "xack_failed")
                and resp.get("index") is not None):
            self.last_write_index = int(resp["index"])
            self.last_write_term = int(resp.get("term") or 0)
        return resp

    def set(self, key: str, value: str,
            ttl_entries: int | None = None,
            nx: bool = False, xx: bool = False,
            keepttl: bool = False, get: bool = False,
            ex: int | None = None, px: int | None = None,
            exat: int | None = None, pxat: int | None = None) -> dict:
        """Write one key. With ``ttl_entries`` (a positive number
        of log entries) the key expires when the log reaches this
        entry's index + ``ttl_entries`` — a distance in the log,
        not a duration in seconds, so every node agrees on when
        the key goes (see KVStore). Without it the write clears
        any deadline the key had. With ``nx`` the write happens
        only when the key does not exist, with ``xx`` only when
        it does — Redis SET NX / XX — and the reply carries
        ``set`` 1 when the key was written, 0 when the condition
        failed and nothing changed. With ``keepttl`` the write
        keeps whatever deadline the key had instead of clearing
        it — Redis SET KEEPTTL. With ``get`` the reply also
        carries ``old_value`` — the value the key held before
        this write, None when it was absent — so one round trip
        swaps the value and reports what it replaced, Redis
        SET ... GET; a losing conditional set answers
        ``old_value`` None. With ``ex`` (seconds) or ``px``
        (milliseconds) the write carries an inline wall-clock
        TTL — Redis SET ... EX / PX: the leader fixes the
        absolute deadline at log time, so every replica applies
        the same one and the key dies when the wall clock reaches
        it, like a ``setex`` written as a plain set. With
        ``exat`` (Unix seconds) or ``pxat`` (Unix milliseconds)
        the write carries an absolute wall-clock deadline
        instead — Redis SET ... EXAT / PXAT: the timestamp
        itself is the deadline, recorded as-is by the leader,
        so the key dies when the wall clock reaches it; a
        deadline already past deletes the key at apply time
        instead, like an ``expireat`` whose deadline was already
        past, and the reply carries ``deleted`` when a key
        actually went. The outcome is decided at apply time, at
        the entry's exact position in the log, like a CAS: a
        retry with the same session id returns the first
        attempt's result instead of writing twice. NX and XX
        together, any two of EX / PX / EXAT / PXAT together,
        EX/PX/EXAT/PXAT with a log-entry TTL, or with KEEPTTL,
        is a client error — the server rejects it and appends no
        log entry."""
        msg: dict = {"type": "client", "op": "set",
                     "key": key, "value": value}
        if ttl_entries is not None:
            msg["ttl_entries"] = ttl_entries
        if nx:
            msg["nx"] = True
        if xx:
            msg["xx"] = True
        if keepttl:
            msg["keepttl"] = True
        if get:
            msg["get"] = True
        if ex is not None:
            msg["ex"] = ex
        if px is not None:
            msg["px"] = px
        if exat is not None:
            msg["exat"] = exat
        if pxat is not None:
            msg["pxat"] = pxat
        return self._write(msg)

    def setex(self, key: str, value: str, seconds: int) -> dict:
        """Write one key with a wall-clock TTL, Redis SETEX: the
        key dies ``seconds`` wall-clock seconds after the leader
        logs the entry — an absolute deadline fixed by the leader
        at log time, so every replica applies the same deadline.
        The opt-in alternative to a log-entry TTL: use it when the
        expiry must be a duration in seconds, not a distance in
        the log — and accept that two nodes' clocks may disagree
        briefly about whether the key is alive, which a log-entry
        TTL can never do. Like ``set`` it is a fresh life for the
        key: any deadline it had (log or wall-clock) is dropped.
        A write like ``set``: it appends a log entry, carries a
        session request id, and advances the write watermark from
        the reply's index."""
        return self._write({"type": "client", "op": "setex",
                            "key": key, "value": value,
                            "seconds": seconds})

    def psetex(self, key: str, value: str,
               milliseconds: int) -> dict:
        """Write one key with a wall-clock TTL in milliseconds,
        Redis PSETEX (v0.147.0): the key dies ``milliseconds``
        wall-clock milliseconds after the leader logs the
        entry — an absolute deadline fixed by the leader at
        log time, so every replica applies the same deadline.
        The millisecond analogue of ``setex``, for a sub-second
        or precisely counted duration; the same opt-in clock
        caveat applies (two nodes may disagree briefly about
        whether the key is alive). Like ``set`` it is a fresh
        life for the key: any deadline it had (log or
        wall-clock) is dropped. ``milliseconds`` must be an
        integer from 1 to 1,000,000,000, the cap SET ... PX
        carries; a bad value is a client error and appends no
        log entry. A write like ``setex``: it appends a log
        entry, carries a session request id (a retry returns
        the first attempt's result instead of re-fixing a
        later deadline), and advances the write watermark
        from the reply's index."""
        return self._write({"type": "client", "op": "psetex",
                            "key": key, "value": value,
                            "milliseconds": milliseconds})

    def expire(self, key: str, entries: int, nx: bool = False,
               xx: bool = False, gt: bool = False,
               lt: bool = False) -> dict:
        """Set a deadline on a key that already exists: the key is
        purged when the log reaches this entry's index + ``entries``
        — the same log-index units as a ``set`` with ``ttl_entries``,
        so the deadline is deterministic across replicas. Returns
        ``expire`` 1 when the key exists (the deadline is set, and
        the reply also carries it) and 0 when it does not — like
        Redis's EXPIRE, a missing key is a no-op, not an error. A
        write like ``set``: it appends a log entry, carries a session
        request id (a retry returns the first attempt's result
        instead of setting the deadline twice), and advances the
        write watermark from the reply's index.
        The condition flags are Redis 7's (v0.145.0), decided
        at apply time against the deadline recorded at that
        point in the log: ``nx`` sets only when the key has no
        deadline of either kind, ``xx`` only when it has one,
        ``gt`` / ``lt`` only when the new deadline is strictly
        greater / less than the recorded one of the same kind
        (a key with none counts as infinite, so ``gt`` never
        sets on it and ``lt`` always does; ``xx`` may combine
        with ``gt`` / ``lt``, ``nx`` with nothing, ``gt`` and
        ``lt`` never together). A condition not met answers 0
        and leaves the deadline untouched, naming it in
        ``deadline`` / ``wall_deadline``; a ``gt`` / ``lt``
        against the other deadline kind is never met, since a
        log index and a Unix time name no order."""
        msg = {"type": "client", "op": "expire", "key": key,
               "ttl_entries": entries}
        for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                            ("lt", lt)):
            if flag:
                msg[field] = True
        return self._write(msg)

    def expireat(self, key: str, timestamp: int,
                 nx: bool = False, xx: bool = False,
                 gt: bool = False, lt: bool = False) -> dict:
        """Set an absolute wall-clock deadline on a key that
        already exists, Redis EXPIREAT: the key dies when the wall
        clock reaches ``timestamp`` — Unix seconds, fixed by the
        leader at log time, so every replica applies the same
        deadline. The wall-clock analogue of ``expire``: the value
        is untouched, only the deadline changes, and a log-entry
        deadline the key had is dropped, so a key holds at most
        one kind of TTL. Returns ``expireat`` 1 when the key
        exists (the deadline is set, and the reply also carries
        it) and 0 when it does not — like Redis, a missing key is
        a no-op, not an error. A deadline already past deletes
        the key outright and still answers 1, with ``deleted``
        set. A write like ``expire``: it appends a log entry,
        carries a session request id (a retry returns the first
        attempt's result instead of setting the deadline twice),
        and advances the write watermark from the reply's index.
        The condition flags are Redis 7's (v0.145.0), decided
        at apply time against the deadline recorded at that
        point in the log: ``nx`` sets only when the key has no
        deadline of either kind, ``xx`` only when it has one,
        ``gt`` / ``lt`` only when the new deadline is strictly
        greater / less than the recorded one of the same kind
        (a key with none counts as infinite, so ``gt`` never
        sets on it and ``lt`` always does; ``xx`` may combine
        with ``gt`` / ``lt``, ``nx`` with nothing, ``gt`` and
        ``lt`` never together). A condition not met answers 0
        and leaves the deadline untouched, naming it in
        ``deadline`` / ``wall_deadline``; a ``gt`` / ``lt``
        against the other deadline kind is never met, since a
        log index and a Unix time name no order."""
        msg = {"type": "client", "op": "expireat", "key": key,
               "timestamp": timestamp}
        for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                            ("lt", lt)):
            if flag:
                msg[field] = True
        return self._write(msg)

    def pexpireat(self, key: str, timestamp_ms: int,
                  nx: bool = False, xx: bool = False,
                  gt: bool = False, lt: bool = False) -> dict:
        """Set an absolute wall-clock deadline on a key that
        already exists, Redis PEXPIREAT: the same as
        ``expireat``, but ``timestamp_ms`` names the deadline in
        Unix milliseconds — the leader divides by 1000 before the
        entry is logged, so the deadline the replicas apply is
        still an absolute Unix time in seconds. Returns
        ``pexpireat`` 1 when the key exists (the reply also
        carries ``wall_deadline``, the deadline in seconds) and 0
        when it does not; a deadline already past deletes the key
        outright and still answers 1, with ``deleted`` set. A
        write like ``expireat``: it appends a log entry, carries
        a session request id, and advances the write watermark
        from the reply's index.
        The condition flags are Redis 7's (v0.145.0), decided
        at apply time against the deadline recorded at that
        point in the log: ``nx`` sets only when the key has no
        deadline of either kind, ``xx`` only when it has one,
        ``gt`` / ``lt`` only when the new deadline is strictly
        greater / less than the recorded one of the same kind
        (a key with none counts as infinite, so ``gt`` never
        sets on it and ``lt`` always does; ``xx`` may combine
        with ``gt`` / ``lt``, ``nx`` with nothing, ``gt`` and
        ``lt`` never together). A condition not met answers 0
        and leaves the deadline untouched, naming it in
        ``deadline`` / ``wall_deadline``; a ``gt`` / ``lt``
        against the other deadline kind is never met, since a
        log index and a Unix time name no order."""
        msg = {"type": "client", "op": "pexpireat", "key": key,
               "timestamp_ms": timestamp_ms}
        for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                            ("lt", lt)):
            if flag:
                msg[field] = True
        return self._write(msg)

    def pexpire(self, key: str, milliseconds: int,
                nx: bool = False, xx: bool = False,
                gt: bool = False, lt: bool = False) -> dict:
        """Set a relative wall-clock deadline on a key that
        already exists, Redis PEXPIRE (v0.146.0): the key dies
        ``milliseconds`` wall-clock milliseconds after the
        leader logs the entry — an absolute deadline fixed by
        the leader at log time, so every replica applies the
        same deadline. The relative analogue of
        ``pexpireat``, for a caller who wants a duration, not
        a timestamp; the value is untouched, only the
        deadline changes, and a log-entry deadline the key
        had is dropped, so a key holds at most one kind of
        TTL. Returns ``pexpire`` 1 when the key exists (the
        reply also carries ``wall_deadline``, the deadline in
        seconds) and 0 when it does not — like Redis, a
        missing key is a no-op, not an error.
        ``milliseconds`` must be an integer from 1 to
        1,000,000,000, the same cap SET ... PX carries; a bad
        value is a client error and appends no log entry. A
        write like ``pexpireat``: it appends a log entry,
        carries a session request id (a retry returns the
        first attempt's result — and its deadline — instead
        of re-fixing a later one), and advances the write
        watermark from the reply's index.
        The condition flags are Redis 7's (v0.145.0), decided
        at apply time against the deadline recorded at that
        point in the log: ``nx`` sets only when the key has
        no deadline of either kind, ``xx`` only when it has
        one, ``gt`` / ``lt`` only when the new deadline is
        strictly greater / less than the recorded one of the
        same kind (a key with none counts as infinite, so
        ``gt`` never sets on it and ``lt`` always does;
        ``xx`` may combine with ``gt`` / ``lt``, ``nx`` with
        nothing, ``gt`` and ``lt`` never together). A
        condition not met answers 0 and leaves the deadline
        untouched, naming it in ``deadline`` /
        ``wall_deadline``; a ``gt`` / ``lt`` against the
        other deadline kind is never met, since a log index
        and a Unix time name no order."""
        msg = {"type": "client", "op": "pexpire", "key": key,
               "milliseconds": milliseconds}
        for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                            ("lt", lt)):
            if flag:
                msg[field] = True
        return self._write(msg)

    def persist(self, key: str) -> dict:
        """Remove a key's deadline, Redis PERSIST: whichever
        kind is recorded — log-entry or wall-clock — is
        cleared, the value is untouched, and the key then
        lives until deleted. Returns ``persist`` 1 when a
        deadline was removed and 0 when the key is missing
        or had none — like Redis, both are no-ops, not
        errors. The reply also names what went:
        ``deadline``, the cleared log-entry purge index, and
        ``wall_deadline``, the cleared absolute Unix time,
        each None when that kind was not the one recorded,
        so a caller can tell which expiry it cancelled. A
        write like ``expire``: it appends a log entry,
        carries a session request id (a retry returns the
        first attempt's result instead of clearing twice —
        the second clear would answer 0), and advances the
        write watermark from the reply's index."""
        return self._write({"type": "client", "op": "persist",
                            "key": key})

    def mset(self, pairs: list,
             ttl_entries: int | None = None) -> dict:
        """Write many keys with one ``mset`` RPC: the whole batch
        appends as a single log entry and applies atomically, so a
        read after it commits sees every pair. It carries a session
        request id like ``set`` — a retry returns the first
        attempt's result instead of appending a second entry — and
        the response's index advances the write watermark exactly
        as a single write does. With ``ttl_entries`` the batch
        carries one deadline for every pair — this entry's index
        + the TTL — so the whole batch expires together at one log
        position, exactly like a single ``set`` with a TTL;
        without it every pair loses any deadline it had. An empty
        batch is a client error — the server rejects it — so this
        returns the error response instead of sending it."""
        if not pairs:
            return {"type": "client_response", "status": "error",
                    "error": "mset takes a list of 1-1000 "
                             "[key, value] pairs"}
        msg: dict = {"type": "client", "op": "mset",
                     "pairs": [[k, v] for k, v in pairs]}
        if ttl_entries is not None:
            msg["ttl_entries"] = ttl_entries
        return self._write(msg)

    def msetnx(self, pairs: list) -> dict:
        """Set many keys only if none of them exists, Redis
        MSETNX (v0.148.0): the whole batch appends as a single
        log entry, and at that entry's position either every
        pair is set (reply ``msetnx`` 1) or — if even one
        named key already exists — nothing is written at all
        (``msetnx`` 0). The outcome is decided at apply time,
        like a CAS, so two concurrent batches naming a common
        key race in log order and exactly one wins; a
        duplicate key inside one call does not block its own
        batch and keeps its last value, as in Redis. It
        carries a session request id like ``mset`` — a retry
        returns the first attempt's 1 or 0 instead of
        re-deciding against keys the first attempt created —
        and the response's index advances the write watermark.
        No TTL, as in Redis. An empty batch is a client error
        — the server rejects it — so this returns the error
        response instead of sending it."""
        if not pairs:
            return {"type": "client_response", "status": "error",
                    "error": "msetnx takes a list of 1-1000 "
                             "[key, value] pairs"}
        return self._write({"type": "client", "op": "msetnx",
                            "pairs": [[k, v] for k, v in pairs]})

    def pipeline(self, ops: list, depth: int = 50,
                 timeout: float = 12.0) -> list[dict]:
        """Send many writes pipelined over one connection.

        ``ops`` is a list of write operations, one dict each:

            {"op": "set", "key": k, "value": v}
            {"op": "set", "key": k, "value": v, "ttl_entries": n}
            {"op": "set", "key": k, "value": v, "nx": True}
            {"op": "set", "key": k, "value": v, "xx": True}
            {"op": "set", "key": k, "value": v, "keepttl": True}
            {"op": "set", "key": k, "value": v, "ex": n}
            {"op": "set", "key": k, "value": v, "px": n}
            {"op": "set", "key": k, "value": v, "exat": t}
            {"op": "set", "key": k, "value": v, "pxat": t}
            {"op": "del", "key": k}
            {"op": "del", "keys": [k1, k2, ...]}
            {"op": "unlink", "keys": [k1, k2, ...]}
            {"op": "cas", "key": k, "expected": e, "value": v}
            {"op": "incr", "key": k, "by": n}
            {"op": "incrbyfloat", "key": k, "by": x}
            {"op": "setnx", "key": k, "value": v}
            {"op": "msetnx", "pairs": [[k1, v1], [k2, v2]]}
            {"op": "getset", "key": k, "value": v}
            {"op": "append", "key": k, "value": v}
            {"op": "getdel", "key": k}
            {"op": "rename", "key": k, "newkey": k2}
            {"op": "renamenx", "key": k, "newkey": k2}
            {"op": "copy", "key": k, "newkey": k2}
            {"op": "copy", "key": k, "newkey": k2, "replace": True}
            {"op": "restore", "key": k, "serialized": p}
            {"op": "restore", "key": k, "ttl": n,
             "serialized": p, "replace": True}
            {"op": "getex", "key": k}
            {"op": "getex", "key": k, "ex": n}
            {"op": "getex", "key": k, "persist": True}
            {"op": "setrange", "key": k, "offset": n, "value": v}
            {"op": "setbit", "key": k, "offset": n, "bit": b}
            {"op": "bitop", "key": d, "operation": "AND",
             "keys": [k1, k2, ...]}
            {"op": "geoadd", "key": k, "members": [[lon, lat, m], ...]}
            {"op": "pfadd", "key": k, "elements": [e1, e2, ...]}
            {"op": "hset", "key": k, "pairs": [[f1, v1], [f2, v2]]}
            {"op": "setex", "key": k, "value": v, "seconds": n}
            {"op": "psetex", "key": k, "value": v, "milliseconds": n}
            {"op": "expireat", "key": k, "timestamp": t}
            {"op": "expireat", "key": k, "timestamp": t, "gt": True}
            {"op": "pexpireat", "key": k, "timestamp_ms": t}
            {"op": "pexpire", "key": k, "milliseconds": n}
            {"op": "pexpire", "key": k, "milliseconds": n, "lt": True}
            {"op": "persist", "key": k}

        The whole list goes out in batches of ``depth`` on a single
        persistent socket without waiting between requests, and the
        replies come back aligned by position: the i-th reply
        answers the i-th op. A failed op is an ``error`` response in
        its position, never an exception, so a partial batch is
        still usable — and a batch that hits a follower is re-sent
        to the leader it names, like ``request`` follows a redirect.

        Each op carries its own session request id, so the batch is
        safe to re-send: the server dedups by (client_id,
        request_id), and a retry returns the first attempt's
        result instead of appending a second entry. That is what
        makes pipelining writes safe where pipelining bare writes
        would not be. A reply lost to a dead connection is retried
        once, with the same request ids, on a fresh connection —
        so a write whose reply was lost but which did apply still
        comes back ``ok`` with its original index instead of
        applying twice.

        This is NOT ``mset``: every op appends its own log entry
        and pays its own fsync, so the batch is not atomic — a
        failure part-way leaves the earlier ops applied — and a
        batch of pure sets is cheaper as one ``mset`` (one entry,
        one fsync, atomic), and an all-or-nothing conditional
        batch is one ``msetnx`` entry. Pipelining removes the client's
        round-trip wait between writes, not the server's per-entry
        fsync: on localhost that wait is ~0.2ms against an ~8-9ms
        commit, so expect a modest gain here and a bigger one over
        a real network RTT. The write watermark advances to the
        highest committed index any reply in the batch carries, so
        a later read through this session still sees every write
        the batch acknowledged.

        An op that is not a well-formed dict (unknown op, missing
        or non-string key/value) never goes on the wire: its
        position comes back an ``error`` response, and the ops
        around it still run. An empty list sends nothing and
        returns an empty list.
        """
        if not ops:
            return []
        msgs: list[dict] = []
        positions: list[int] = []
        replies: list[dict | None] = [None] * len(ops)
        for i, op in enumerate(ops):
            msg, err = _pipeline_op_message(op)
            if err is not None:
                replies[i] = err
                continue
            self._next_request += 1
            msg["client_id"] = self.client_id
            msg["request_id"] = str(self._next_request)
            msgs.append(msg)
            positions.append(i)
        if msgs:
            sent = request_many(self.node_addr, msgs,
                                timeout=timeout, depth=depth)
            # A reply lost to a dead connection is retried once
            # with the same request ids — dedup makes the re-send
            # safe even if the first attempt applied and only its
            # reply was lost. Anything the server actually answered
            # (including an error) is final and is not retried.
            failed = [j for j, resp in enumerate(sent)
                      if resp.get("status") == "error"
                      and "did not answer"
                      in (resp.get("error") or "")]
            if failed:
                retried = request_many(
                    self.node_addr, [msgs[j] for j in failed],
                    timeout=timeout, depth=depth)
                for j, resp in zip(failed, retried):
                    sent[j] = resp
            for j, resp in enumerate(sent):
                replies[positions[j]] = resp
                if (resp.get("status")
                        in ("ok", "cas_failed", "incr_failed",
                            "incrbyfloat_failed",
                            "append_failed", "setrange_failed",
                            "setbit_failed", "bitop_failed",
                            "pfadd_failed", "hset_failed", "hdel_failed",
                            "geoadd_failed", "zadd_failed", "zrem_failed",
                            "zremrangebyscore_failed",
                            "zremrangebyrank_failed",
                            "zremrangebylex_failed",
                            "zincrby_failed", "zpopmin_failed",
                            "zpopmax_failed", "zmpop_failed", "lmpop_failed",
                            "lmove_failed",
                            "zunionstore_failed", "zinterstore_failed",
                            "zrangestore_failed", "zdiffstore_failed",
                            "sinterstore_failed", "sunionstore_failed",
                            "sdiffstore_failed", "spop_failed", "smove_failed",
                            "rename_failed", "renamenx_failed",
                            "copy_failed", "sort_failed",
                            "restore_failed")
                        and resp.get("index") is not None):
                    index = int(resp["index"])
                    if index > self.last_write_index:
                        self.last_write_index = index
                        self.last_write_term = int(resp.get("term") or 0)
        return [r if r is not None else
                {"type": "client_response", "status": "error",
                 "error": "no reply for pipeline op"}
                for r in replies]

    def delete(self, key: str, *more_keys: str) -> dict:
        """Remove the named keys, Redis DEL key [key ...]:
        one replicated log entry removes them all at its
        position on every replica, and the reply carries
        ``del``, how many actually went (a missing key
        counts 0, a key named twice counts once). A write:
        it carries a session request id (a retry returns
        the first attempt's count instead of deleting keys
        recreated since) and advances the write watermark.
        More than 1000 keys, or a non-string one, is a
        client error and never goes on the wire."""
        keys = [key, *more_keys]
        if (len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "del takes a list of 1-1000 keys"}
        return self._write({"type": "client", "op": "del",
                            "keys": keys})

    def flushdb(self) -> dict:
        """Remove every key in the store, Redis FLUSHDB: one
        replicated log entry empties the keyspace at its
        position on every replica, and the reply carries
        ``flushdb``, how many keys it removed there (Redis
        answers plain OK; flushing an empty store answers 0).
        A write like ``delete``: it appends a log entry,
        carries a session request id (a retry returns the
        first attempt's count instead of flushing keys written
        since), and advances the write watermark from the
        reply's index, so a later session read never sees the
        flushed keys. Deadlines and access metadata go with
        their keys; the log and dedup table are untouched."""
        return self._write({"type": "client", "op": "flushdb"})

    def unlink(self, keys: list[str]) -> dict:
        """Remove the named keys, Redis UNLINK: one replicated
        log entry removes them all at its position on every
        replica, and the reply carries ``unlink``, how many
        actually went (a missing key counts 0, a key named
        twice counts once). Like ``delete`` but many keys
        and a count; unlike Redis there is no asynchronous
        reclamation — the values drop synchronously at apply
        time, which is the observable semantics. A write: it
        carries a session request id (a retry returns the
        first attempt's count instead of unlinking keys
        recreated since) and advances the write watermark. A
        key list that is not 1-1000 strings is a client
        error and never goes on the wire."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "unlink takes a list of 1-1000 keys"}
        return self._write({"type": "client", "op": "unlink",
                            "keys": list(keys)})

    def cas(self, key: str, expected: str, value: str) -> dict:
        return self._write({"type": "client", "op": "cas", "key": key,
                            "expected": expected, "value": value})

    def incr(self, key: str, by: int = 1) -> dict:
        """Atomically add ``by`` (default 1) to the key's integer
        value, Redis INCR/INCRBY: a missing key counts as 0, so
        the first incr creates it at ``by``. The outcome is decided
        at apply time, at the entry's position in the log, so the
        reply carries the new value as a string (``value``) — or
        ``incr_failed`` with a reason (``not_an_integer`` when the
        current value is not an integer, ``overflow`` when the
        result would leave the signed 64-bit range) and the current
        value. A failed incr still committed its entry, so its
        index is a valid watermark, exactly like a failed CAS; a
        retry with the same session id returns the first attempt's
        result instead of incrementing twice, and a successful
        incr keeps the key's TTL deadline, like a CAS."""
        return self._write({"type": "client", "op": "incr", "key": key,
                            "by": by})

    def incrbyfloat(self, key: str, by: float = 1.0) -> dict:
        """Atomically add ``by`` (default 1.0) to the key's float
        value, Redis INCRBYFLOAT: a missing key counts as 0, so
        the first incrbyfloat creates it at ``by``. The outcome is
        decided at apply time, at the entry's position in the log,
        so the reply carries the new value as a string (``value``)
        — or ``incrbyfloat_failed`` with a reason
        (``not_a_float`` when the current value is not a valid
        float, ``overflow`` when the result would be NaN or
        Infinity) and the current value. A failed incrbyfloat
        still committed its entry, so its index is a valid
        watermark, exactly like a failed incr; a retry with the
        same session id returns the first attempt's result
        instead of adding twice, and a successful incrbyfloat
        keeps the key's TTL deadline, like an incr. An integer
        ``by`` counts as a float, and the stored value is the
        formatted float, so a later incr on it fails — "2.5" is
        not an integer string."""
        return self._write({"type": "client", "op": "incrbyfloat",
                            "key": key, "by": by})

    def setnx(self, key: str, value: str) -> dict:
        """Set the key only if it does not already exist, Redis
        SETNX: returns ``setnx`` 1 when the key was created and 0
        when it already existed — and the existing value is left
        untouched. The outcome is decided at apply time, at the
        entry's position in the log, so two concurrent setnx on
        the same key race in log order and exactly one wins; a
        retry with the same session id returns the first
        attempt's result instead of setting twice. A successful
        setnx advances the write watermark from the reply's
        index, like any other write."""
        return self._write({"type": "client", "op": "setnx", "key": key,
                            "value": value})

    def getset(self, key: str, value: str) -> dict:
        """Atomically set the key and return its old value, Redis
        GETSET: returns ``old_value`` — the value the key held
        before this write, or None when the key did not exist —
        and the key holds ``value`` after. The old value is
        decided at apply time, at the entry's position in the log,
        so a retry with the same session id returns the first
        attempt's old value instead of setting twice, and a
        second getset sees the first one's value as the old value
        — the atomic swap Redis promises. A getset always writes,
        even on a missing key, which it creates, and it keeps the
        key's TTL deadline, like a CAS. A successful getset
        advances the write watermark from the reply's index, like
        any other write."""
        return self._write({"type": "client", "op": "getset", "key": key,
                            "value": value})

    def append(self, key: str, value: str) -> dict:
        """Append ``value`` to the key's string value, Redis APPEND:
        a missing key is created holding just ``value``, and the
        reply carries the new value and its length (``length``).
        The outcome is decided at apply time, at the entry's
        position in the log, so a retry with the same session id
        returns the first attempt's length instead of appending
        twice, and a successful append keeps the key's TTL
        deadline, like a CAS. A non-string value fails with
        ``append_failed`` and reason ``wrongtype`` instead of
        appending. A successful append advances the write
        watermark from the reply's index, like any other write —
        and so does a failed one, since it still committed its
        entry."""
        return self._write({"type": "client", "op": "append", "key": key,
                            "value": value})

    def strlen(self, key: str) -> dict:
        """Ask how long the string value at ``key`` is: the reply
        carries ``length`` — 0 when the key does not exist, Redis
        STRLEN. It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the read
        watermark from the reply's ``read_index`` exactly the same
        way: a length query after your own write sees the length
        that write produced, and a later read never goes backwards
        past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "strlen", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def exists(self, keys: list[str]) -> dict:
        """Ask how many of ``keys`` exist: the reply carries
        ``exists`` — a key named twice counts twice when it
        exists, Redis EXISTS, and every value kind counts the
        same. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a count after your own write includes
        the key that write created, and a later read never
        goes backwards past it. A key list that is not 1-1000
        strings is a client error — the server rejects it —
        so this returns the error response instead of sending
        it."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "exists takes a list of 1-1000 keys"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "exists",
                     "keys": list(keys),
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def dbsize(self) -> dict:
        """Ask how many keys the store holds: the reply carries
        ``dbsize`` — Redis DBSIZE, every value kind counting
        once. It rides the same ReadIndex path as ``get`` /
        ``exists``, so it carries the same session watermark
        and advances the read watermark from the reply's
        ``read_index`` exactly the same way: a count after
        your own write includes the key that write created,
        and a later read never goes backwards past it. That
        is the difference from INFO's keyspace ``keys=``,
        which is one node's possibly-lagging local view."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "dbsize",
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def bigkeys(self) -> dict:
        """Ask for the largest key of each type: the reply
        carries ``bigkeys`` — redis-cli ``--bigkeys`` as one
        read, ``keys`` plus a ``types`` entry per type name
        (``count``, ``biggest``, ``size``, ``avg_size``;
        size is the type's own length — string characters,
        hash fields, list elements, set/zset members,
        stream entries — not bytes; ``memory_usage`` is
        the byte figure for the key it names). It rides
        the same ReadIndex path as ``get`` / ``dbsize``,
        so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a scan after
        your own write measures the keyspace that write
        produced, and the scan itself notes no access."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "bigkeys",
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def memkeys(self) -> dict:
        """Ask for the largest key of each type by memory
        estimate: the reply carries ``memkeys`` —
        redis-cli ``--memkeys`` as one read, ``keys`` plus
        a ``types`` entry per type name (``count``,
        ``biggest``, ``size``, ``avg_size``; size is the
        key's ``memory_usage`` estimate in bytes, the
        byte ranking ``bigkeys``' length measure cannot
        see). It rides the same ReadIndex path as ``get``
        / ``bigkeys``, so it carries the same session
        watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way:
        a scan after your own write measures the keyspace
        that write produced, and the scan itself notes no
        access."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "memkeys",
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hotkeys(self) -> dict:
        """Ask for the most-accessed keys by LFU
        frequency: the reply carries ``hotkeys`` —
        redis-cli ``--hotkeys`` as one read, ``keys``
        plus ``hot``, at most ten entries hottest first
        (``key``, ``freq``, ``type``; only keys above
        the counter's initial 5 are named, so an
        untouched keyspace answers an empty list). It
        rides the same ReadIndex path as ``get`` /
        ``memkeys``, so it carries the same session
        watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way:
        a scan after your own write ranks the keyspace
        that write produced. The counters are the
        serving node's local access metadata, never
        replicated — the leader ranks by its reads plus
        every applied write — and the scan itself notes
        no access."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hotkeys",
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def scan(self, cursor: int = 0, match: str | None = None,
             count: int = 10, key_type: str | None = None) -> dict:
        """Ask for one page of the keyspace, Redis SCAN: the
        keys from ``cursor`` on — at most ``count`` keys
        examined (a hint, like Redis's COUNT), filtered by the
        glob in ``match`` and the type name in ``key_type``
        (``string``, ``hash``, ``list``, ``set``, ``zset``, or
        ``stream`` — Redis's TYPE, riding as ``key_type``
        because ``type`` names the frame kind) when given —
        and the next ``cursor`` to pass back, 0 when the scan
        is done. Start at cursor 0 and keep going until a
        reply answers cursor 0; a selective filter can answer
        an empty page with a cursor still to go. A bad cursor,
        match, count, or key_type never goes on the wire and
        returns the server's error shape instead. It rides the
        same ReadIndex path as ``get`` / ``dbsize``, so it
        carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a page after your own write can name the
        key that write created, and a later read never goes
        backwards past it. Each page is linearizable on its
        own; the walk as a whole is not a snapshot."""
        if not isinstance(cursor, int) or isinstance(cursor, bool) \
                or cursor < 0:
            return {"type": "client_response", "status": "error",
                    "error": "scan cursor must be a "
                             "non-negative integer"}
        if match is not None and not isinstance(match, str):
            return {"type": "client_response", "status": "error",
                    "error": "scan match must be a string"}
        if not isinstance(count, int) or isinstance(count, bool) \
                or count < 1 or count > 1000:
            return {"type": "client_response", "status": "error",
                    "error": "scan count must be an integer "
                             "between 1 and 1000"}
        if key_type is not None and key_type not in (
                "string", "hash", "list", "set", "zset", "stream"):
            return {"type": "client_response", "status": "error",
                    "error": "scan key_type must be one of "
                             "string, hash, list, set, zset, "
                             "stream"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "scan",
                     "cursor": cursor, "count": count,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if match is not None:
            msg["match"] = match
        if key_type is not None:
            msg["key_type"] = key_type
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def scan_all(self, match: str | None = None, count: int = 10,
                 key_type: str | None = None) -> dict:
        """Read every matching key by paging through the
        ``scan`` RPC: each page examines at most ``count``
        keys, then resumes from the page's ``cursor`` until a
        page answers cursor 0. The reply is one merged
        ``scan`` response — every matching key in sorted
        order, ``cursor`` 0 — plus ``pages``, how many RPCs
        the walk took, and the ``read_index`` / ``read_term``
        of the last page. Each page is linearizable on its
        own, but the walk as a whole is not a snapshot: a key
        written or deleted mid-walk can be missed or appear
        once the cursor has passed it. An error on any page
        stops the walk and returns that error response instead
        of a partial list."""
        all_keys: list[str] = []
        cursor = 0
        pages = 0
        last_resp: dict = {}
        while True:
            resp = self.scan(cursor=cursor, match=match,
                             count=count, key_type=key_type)
            if resp.get("status") != "ok":
                return resp
            pages += 1
            all_keys.extend(resp.get("keys") or [])
            last_resp = resp
            cursor = resp.get("cursor")
            if cursor == 0:
                break
            if not isinstance(cursor, int):
                # A page that ends the scan any other way cannot
                # be resumed — treat it as a server bug, not a
                # partial answer.
                return {"type": "client_response", "status": "error",
                        "error": "scan page returned a "
                                 "non-integer cursor"}
        last_resp = dict(last_resp)
        last_resp["keys"] = all_keys
        last_resp["pages"] = pages
        return last_resp

    def randomkey(self) -> dict:
        """Ask for one key picked uniformly from the keyspace:
        the reply carries ``randomkey`` — Redis RANDOMKEY,
        None when the store is empty. It rides the same
        ReadIndex path as ``get`` / ``dbsize``, so it carries
        the same session watermark and advances the read
        watermark from the reply's ``read_index`` exactly the
        same way: a pick after your own write draws from a
        keyspace that includes the key that write created,
        and a later read never goes backwards past it. The
        named key existed at that read index; it can still be
        deleted before a following get, which is the
        command."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "randomkey",
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def touch(self, keys: list[str]) -> dict:
        """Touch ``keys``: the reply carries ``touch`` — how
        many of them exist, a key named twice counting twice
        when it exists, Redis TOUCH, and every value kind
        counting the same. Like Redis, a touch also updates
        each present key's access clock on the serving node
        (OBJECT IDLETIME restarts from the touch) — local
        metadata, never replicated, which is why it rides
        the same ReadIndex path as ``get`` (Redis marks
        TOUCH readonly too) instead of appending a log
        entry. It
        carries the same session watermark and advances the
        read watermark from the reply's ``read_index``
        exactly the same way: a touch after your own write
        counts the key that write created, and a later read
        never goes backwards past it. A key list that is not
        1-1000 strings is a client error — the server rejects
        it — so this returns the error response instead of
        sending it."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "touch takes a list of 1-1000 keys"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "touch",
                     "keys": list(keys),
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def type(self, key: str) -> dict:
        """Ask the type of the value at ``key``: the reply
        carries ``key_type`` — "none" when the key does not
        exist, else "string" / "hash" / "list" / "set" / "zset" /
        "stream", a
        geo set answering "zset" and a HyperLogLog "string"
        exactly as Redis TYPE answers (the field is
        ``key_type``, not ``type``: ``type`` names the frame
        kind in every reply). It rides the same ReadIndex
        path as ``get``, so it carries the same session
        watermark and advances the read watermark from the
        reply's ``read_index`` exactly the same way: a type
        query after your own write names the type that write
        created, and a later read never goes backwards past
        it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "type", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def _object(self, sub: str, key: str) -> dict:
        """One OBJECT query on the ReadIndex path, carrying
        and advancing the session watermark like ``type``."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "object",
                     "sub": sub, "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def object_idletime(self, key: str) -> dict:
        """Ask how long ``key`` has been idle: the reply
        carries ``idletime`` — whole seconds since the
        serving node last noted an access (a write it
        applied, or a read it served — GET/MGET, TOUCH,
        or any typed read), or None
        when the key does not exist — Redis OBJECT IDLETIME.
        It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the
        read watermark from the reply's ``read_index``
        exactly the same way: an idletime query after your
        own write measures from that write. The metadata is
        the serving node's local clock, never replicated,
        and the query itself notes no access."""
        return self._object("IDLETIME", key)

    def object_freq(self, key: str) -> dict:
        """Ask ``key``'s access frequency: the reply carries
        ``freq`` — the LFU logarithmic counter, 5 for a
        just-created key, rising slowly with access and
        decaying one per idle minute, or None when the key
        does not exist — Redis OBJECT FREQ. It rides the
        same ReadIndex path as ``get`` with the same session
        watermark, like ``object_idletime``; Redis answers
        FREQ only under an LFU eviction policy, but this
        store tracks the counter always and has no policy,
        so it always answers."""
        return self._object("FREQ", key)

    def object_encoding(self, key: str) -> dict:
        """Ask the internal encoding of the value at
        ``key``: the reply carries ``encoding`` — ``"raw"``
        for a plain string, the marker-JSON blob name for
        a typed kind (``"hash-json"``, ``"list-json"``,
        ``"set-json"``, ``"zset-json"``, ``"geo-json"``,
        ``"stream-json"``), ``"hll-registers"`` for a
        HyperLogLog, or None when the key does not exist —
        Redis OBJECT ENCODING, with names for this store's
        actual representation rather than Redis's listpack
        / skiplist encodings it does not have. It rides
        the same ReadIndex path as ``get`` with the same
        session watermark, like ``object_idletime``: an
        encoding query after your own write names the
        encoding that write produced, and the query itself
        notes no access."""
        return self._object("ENCODING", key)

    def object_refcount(self, key: str) -> dict:
        """Ask the reference count of the value at
        ``key``: the reply carries ``refcount`` — 1 when
        the key exists, None when it does not — Redis
        OBJECT REFCOUNT. It is always 1 here, honestly:
        each key owns its value string outright, there is
        no shared-object pool and no shared-integer cache
        for a second reference to come from, and a COPY
        duplicates the entry so each copy answers 1 for
        itself. Redis answers more only for its shared
        objects; this store shares nothing. It rides the
        same ReadIndex path as ``get`` with the same
        session watermark, like ``object_idletime``, and
        the query itself notes no access."""
        return self._object("REFCOUNT", key)

    def memory_usage(self, key: str,
                     samples: int | None = None) -> dict:
        """Ask how many bytes ``key`` approximately
        occupies: the reply carries ``memory_usage`` —
        Redis MEMORY USAGE, or None when the key does not
        exist. The estimate is the serving node's own
        representation (the key and value strings, the
        dict/index overhead, any deadline, and its local
        access-metadata entry), not Redis's allocator
        figure and not RSS. It rides the same ReadIndex
        path as ``get`` with the same session watermark,
        like ``object_refcount``: a usage query after your
        own write measures the value that write produced,
        and the query itself notes no access. ``samples``
        is Redis's SAMPLES count (default 5, 0 samples
        everything); it is validated but cannot change
        the answer, because values here are flat blobs
        always measured whole — a bad count never goes on
        the wire and returns the server's error shape
        instead."""
        if samples is not None and (
                not isinstance(samples, int)
                or isinstance(samples, bool) or samples < 0):
            return {"type": "client_response", "status": "error",
                    "error": "memory usage samples must be a "
                             "non-negative integer"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "memory",
                     "sub": "USAGE", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if samples is not None:
            msg["samples"] = samples
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def memory_stats(self) -> dict:
        """Ask for the keyspace-wide roll-up of the per-key
        size estimates: the reply carries ``memory_stats``
        — Redis MEMORY STATS, the subset this store can
        answer honestly (``keys.count``,
        ``keys.bytes-per-key``, ``dataset.bytes``,
        ``overhead.total``, ``total.allocated``; no
        allocator, peak, or fragmentation figures, which
        this store does not have). ``total.allocated`` is
        exactly the sum of ``memory_usage`` over every
        key on the serving node, whose own representation
        the figures estimate — not Redis's allocator
        number and not RSS. It rides the same ReadIndex
        path as ``get`` with the same session watermark,
        like ``memory_usage``: a stats query after your
        own write totals the keyspace that write produced,
        and the query itself notes no access."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "memory",
                     "sub": "STATS",
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def memory_doctor(self) -> dict:
        """Ask for advice derived from the per-key size
        estimates: the reply carries ``memory_doctor`` —
        Redis MEMORY DOCTOR, the subset this store can
        answer honestly (overhead's share of the total
        with bytes-per-key, a dominant largest key named
        for MEMORY USAGE, HyperLogLogs carrying their
        16 KiB register blobs; no fragmentation, peak, or
        allocator advice, which this store does not
        have). The figures behind the advice are the
        serving node's own representation, not Redis's
        allocator number and not RSS, and agree with a
        ``memory_stats`` reply at the same index. It
        rides the same ReadIndex path as ``get`` with the
        same session watermark, like ``memory_stats``: a
        doctor query after your own write advises on the
        keyspace that write produced, and the query
        itself notes no access."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "memory",
                     "sub": "DOCTOR",
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def dump(self, key: str) -> dict:
        """Serialize the value at ``key``: the reply carries
        ``serialized`` — a portable payload ``restore`` turns
        back into the same value, whatever kind it is, under
        any key — or None when the key does not exist, Redis
        DUMP. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a dump after your own write serializes
        the value that write produced. The deadline does not
        ride in the payload; ``restore`` takes its own TTL."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "dump", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def sort(self, key: str, by: str | None = None,
             limit: tuple[int, int] | None = None,
             get: list[str] | None = None,
             desc: bool = False, alpha: bool = False,
             store: str | None = None) -> dict:
        """Order the elements of the list / members of the set
        or sorted set at ``key``: Redis SORT (a geo set sorts by
        its members, as TYPE calls it a zset; a list keeps
        its duplicates). Without ``store`` the reply carries
        ``members`` — the flat ordered list. By default
        members order
        numerically by their own value (a non-numeric member
        is an error); ``alpha`` orders lexicographically.
        ``by`` is a weight pattern — ``*`` stands for the
        member, the substituted key's string value (or the
        hash field in ``key->field``) is the weight, a miss
        weighing 0 (or "" under ``alpha``) — and
        ``by="nosort"`` answers in the source's own order
        (list order for a list, score order for a sorted
        set). ``limit`` is
        an (offset, count) window, a negative count meaning
        all from the offset. ``get`` expands each surviving
        member into one value per pattern (``#`` is the
        member itself, None a miss), flat like Redis. The
        read form rides the same ReadIndex path as ``get``,
        so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a sort after
        your own write orders the members that write
        produced. With ``store`` naming a destination key
        it is a write instead — SORT ... STORE lands the
        ordered result there as a list (a GET miss stored
        as an empty string, an empty result deleting the
        destination, its deadline cleared either way, the
        destination allowed to be the source itself) — and
        the reply carries ``sort``, the number of elements
        stored, or ``sort_failed`` with reason ``wrongtype``
        / ``not_a_number``. Decided at apply time and
        deduped by session id exactly like ``copy``, so a
        retry returns the first attempt's count instead of
        storing twice, and it advances the write watermark
        like any other write. Either form notes access for
        OBJECT IDLETIME/FREQ on the source and on each
        distinct BY/GET pattern target key it actually
        looked up (v0.140.0)."""
        if store is not None:
            msg = {"type": "client", "op": "sort", "key": key,
                   "store": store}
            if by is not None:
                msg["by"] = by
            if limit is not None:
                msg["limit_offset"], msg["limit_count"] = limit
            if get is not None:
                msg["get"] = list(get)
            if desc:
                msg["desc"] = True
            if alpha:
                msg["alpha"] = True
            return self._write(msg)
        return self._sort_read("sort", key, by=by, limit=limit,
                               get=get, desc=desc, alpha=alpha)

    def sort_ro(self, key: str, by: str | None = None,
                limit: tuple[int, int] | None = None,
                get: list[str] | None = None,
                desc: bool = False,
                alpha: bool = False) -> dict:
        """Order the elements / members at ``key`` read-only:
        Redis SORT_RO (v0.141.0). Exactly ``sort`` without
        ``store`` — same ordering, options, ``members``
        reply, ReadIndex path, session watermark, and
        access noting — except there is no ``store``
        parameter to pass, so this form can never write,
        and the server refuses a STORE destination on the
        ``sort_ro`` wire op outright. Use it where the
        caller must be able to promise no write happened:
        no log entry is appended and no destination is
        created, overwritten, or deleted."""
        return self._sort_read("sort_ro", key, by=by,
                               limit=limit, get=get, desc=desc,
                               alpha=alpha)

    def _sort_read(self, op: str, key: str,
                   by: str | None = None,
                   limit: tuple[int, int] | None = None,
                   get: list[str] | None = None,
                   desc: bool = False,
                   alpha: bool = False) -> dict:
        """The read form shared by ``sort`` and ``sort_ro``:
        one ReadIndex request carrying the session
        watermark, advancing the read watermark from the
        reply's ``read_index``."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": op, "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if by is not None:
            msg["by"] = by
        if limit is not None:
            msg["limit_offset"], msg["limit_count"] = limit
        if get is not None:
            msg["get"] = list(get)
        if desc:
            msg["desc"] = True
        if alpha:
            msg["alpha"] = True
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def restore(self, key: str, serialized: str, ttl: int = 0,
                replace: bool = False) -> dict:
        """Create ``key`` from a ``dump`` payload, Redis
        RESTORE: the reply carries ``restore`` 1 and the
        ``deadline`` recorded (None without one). ``ttl`` is a
        count of log entries — 0 leaves the key with no
        deadline, a positive count expires it that many
        entries past this one, this store's TTL units like
        ``expire``. An existing key without ``replace`` fails
        with ``restore_failed`` and reason ``busykey`` (Redis's
        BUSYKEY) and is left untouched; with it the key is
        overwritten, value and deadline alike. A payload that
        is not an intact dump is a client error the server
        rejects before anything logs. Decided at apply time
        and deduped by session id exactly like ``copy``, so a
        retry returns the first attempt's result — a busykey
        failure included — instead of restoring over whatever
        a later write put at ``key``."""
        msg: dict = {"type": "client", "op": "restore",
                     "key": key, "serialized": serialized,
                     "ttl": ttl}
        if replace:
            msg["replace"] = True
        return self._write(msg)

    def getdel(self, key: str) -> dict:
        """Atomically get a key's value and delete it, Redis GETDEL:
        returns ``value`` — the value the key held, or None when
        it did not exist — and ``getdel`` 1 when the key was there
        and is now gone, 0 when there was nothing to delete. The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's value instead of deleting a key a
        later write recreated, and the key takes its TTL deadline
        with it when it goes. A successful getdel advances the
        write watermark from the reply's index, like any other
        write."""
        return self._write({"type": "client", "op": "getdel", "key": key})

    def rename(self, key: str, newkey: str) -> dict:
        """Move ``key``'s value to ``newkey``, Redis RENAME:
        the reply carries ``rename`` 1, ``key`` stops existing,
        and an existing ``newkey`` is overwritten — value and
        deadline alike, the source's deadline (log-entry or
        wall-clock) moving with the value. A missing source
        fails with ``rename_failed`` and reason
        ``no_such_key`` (Redis errors there, it is not a
        no-op), and naming the source itself is a client
        error the server rejects before anything logs. The
        outcome is decided at apply time, at the entry's
        position in the log, so a retry with the same session
        id returns the first attempt's result instead of
        renaming whatever a later write put at ``key``; the
        watermark advances from the reply's index, like any
        other write — and so does a failed one's, since it
        still committed its entry."""
        return self._write({"type": "client", "op": "rename",
                            "key": key, "newkey": newkey})

    def renamenx(self, key: str, newkey: str) -> dict:
        """Move ``key``'s value to ``newkey`` only when
        ``newkey`` does not exist, Redis RENAMENX: the reply
        carries ``renamenx`` 1 when the key moved and 0 when
        the destination already existed — and then neither
        key is touched, like a losing setnx. A missing source
        fails with ``renamenx_failed`` and reason
        ``no_such_key``, and naming the source itself is a
        client error. Decided at apply time and deduped by
        session id exactly like ``rename``."""
        return self._write({"type": "client", "op": "renamenx",
                            "key": key, "newkey": newkey})

    def copy(self, key: str, newkey: str,
             replace: bool = False) -> dict:
        """Copy ``key``'s value to ``newkey``, Redis COPY: the
        source stays exactly as it was and the reply carries
        ``copy`` 1 when the value was copied. Without
        ``replace`` an existing ``newkey`` answers ``copy`` 0
        and neither key is touched, like a losing renamenx;
        with it the destination is overwritten, value and
        deadline alike — the source's deadline (log-entry or
        wall-clock) is copied with the value, and the source
        keeps its own. A missing source also answers ``copy``
        0, a no-op unlike rename's error, and naming the
        source itself is a client error the server rejects
        before anything logs. Decided at apply time and
        deduped by session id exactly like ``rename``, so a
        retry returns the first attempt's result instead of
        copying whatever a later write put at ``key``."""
        msg: dict = {"type": "client", "op": "copy",
                     "key": key, "newkey": newkey}
        if replace:
            msg["replace"] = True
        return self._write(msg)

    def getex(self, key: str, ex: int | None = None,
              px: int | None = None, exat: int | None = None,
              pxat: int | None = None, persist: bool = False) -> dict:
        """Get the value at ``key`` and optionally set, refresh, or
        clear its expiry in the same atomic operation, Redis GETEX:
        returns ``value`` — the value the key held, or None when
        it did not exist — and ``getex`` 1 when the key was there,
        0 when there was nothing to get, plus ``deadline`` — the
        key's deadline after the op, or None without one. At most
        one option: ``ex`` / ``px`` expire the key after that many
        further log entries (the store's log-entry units, like
        ``ttl_entries`` — the Redis seconds / milliseconds are
        read as log entries, since this store has no wall clock);
        ``exat`` / ``pxat`` expire it when the log reaches that
        absolute index; ``persist`` clears the deadline. With no
        option the value and the deadline are both left alone. The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's value and deadline instead of
        re-expiring, and the value is never changed — a pure
        expiry change fires no watch event. A successful getex
        advances the write watermark from the reply's index, like
        any other write."""
        msg: dict = {"type": "client", "op": "getex", "key": key}
        if ex is not None:
            msg["ex"] = ex
        if px is not None:
            msg["px"] = px
        if exat is not None:
            msg["exat"] = exat
        if pxat is not None:
            msg["pxat"] = pxat
        if persist:
            msg["persist"] = True
        return self._write(msg)

    def getrange(self, key: str, start: int, end: int) -> dict:
        """Ask for the substring of the string value at ``key``
        from ``start`` to ``end`` inclusive, Redis GETRANGE: a
        negative index counts back from the end of the string,
        an index past either end is clamped, and a missing key
        holds the empty string, so any range of it is "". It
        rides the same ReadIndex path as ``get``, so it carries
        the same session watermark and advances the read
        watermark from the reply's ``read_index`` exactly the
        same way: a substring query after your own write sees
        the substring that write produced, and a later read never
        goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "getrange", "key": key,
                     "start": start, "end": end,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def setrange(self, key: str, offset: int, value: str) -> dict:
        """Overwrite part of the string value at ``key`` starting
        at ``offset``, Redis SETRANGE: a missing key counts as an
        empty string, and when the offset lies past the end the
        gap is padded with zero bytes. The reply carries the new
        value and its length (``length``). The outcome is decided
        at apply time, at the entry's position in the log, so a
        retry with the same session id returns the first
        attempt's value and length instead of overwriting twice,
        and a successful setrange keeps the key's TTL deadline,
        like a CAS. A non-string value fails with
        ``setrange_failed`` and reason ``wrongtype`` instead of
        overwriting. A successful setrange advances the write
        watermark from the reply's index, like any other write —
        and so does a failed one, since it still committed its
        entry."""
        return self._write({"type": "client", "op": "setrange",
                            "key": key, "offset": offset,
                            "value": value})

    def setbit(self, key: str, offset: int, bit: int) -> dict:
        """Set the bit at ``offset`` in the string value at ``key``
        to ``bit`` (0 or 1), Redis SETBIT: bit 0 is the most
        significant bit of the first byte, a missing key counts
        as an empty string, and when the offset lies past the end
        the gap is padded with zero bytes. The reply carries the
        old bit value (``old_bit``) — 0 when the bit was clear or
        the key did not exist — and the new value. The outcome is
        decided at apply time, at the entry's position in the log,
        so a retry with the same session id returns the first
        attempt's old bit instead of setting twice, and a
        successful setbit keeps the key's TTL deadline, like a
        CAS. A value that is not a byte string fails with
        ``setbit_failed`` and reason ``wrongtype`` instead of
        writing. A successful setbit advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "setbit",
                            "key": key, "offset": offset, "bit": bit})

    def getbit(self, key: str, offset: int) -> dict:
        """Ask for the bit at ``offset`` in the string value at
        ``key``, Redis GETBIT: bit 0 is the most significant bit
        of the first byte, a missing key holds no bits so any
        offset of it is 0, and an offset past the end of the
        value is 0 too. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a bit query after
        your own write sees the bit that write set, and a later
        read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "getbit", "key": key,
                     "offset": offset,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def bitcount(self, key: str, start: int | None = None,
                 end: int | None = None,
                 mode: str | None = None) -> dict:
        """Ask how many bits are set to 1 in the string value at
        ``key``, Redis BITCOUNT: 0 when the key does not exist.
        With ``start`` and ``end`` only that slice is counted —
        bytes in BYTE mode, bits in BIT mode (``mode`` is
        matched case-insensitively server-side), negative bounds
        counting back from the end and out-of-range bounds
        clamped, like a getrange — and a range with start past
        end counts 0. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a count query
        after your own write sees the bits that write set, and
        a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "bitcount", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if start is not None:
            msg["start"] = start
        if end is not None:
            msg["end"] = end
        if mode is not None:
            msg["mode"] = mode
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def geodist(self, key: str, member1: str, member2: str,
                unit: str = "m") -> dict:
        """Ask for the distance between two members of the geo set
        at ``key``, Redis GEODIST: the haversine over the stored
        coordinates, in ``unit`` (``m`` by default, or ``km``,
        ``mi``, ``ft``) — None when the key does not exist or
        either member is not in the set, and a client error when
        the key holds a plain string. It rides the same ReadIndex
        path as ``get``, so it carries the same session watermark
        and advances the read watermark from the reply's
        ``read_index`` exactly the same way: a distance query
        after your own geoadd sees the members that geoadd added,
        and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "geodist", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term,
                     "member1": member1, "member2": member2,
                     "unit": unit}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def bitop(self, dest: str, operation: str,
              keys: list[str]) -> dict:
        """Combine the string values at ``keys`` bitwise and store
        the result at ``dest``, Redis BITOP: ``operation`` is one
        of AND, OR, XOR, NOT (NOT takes exactly one source key),
        the result is as long as the longest input, missing keys
        count as empty strings, and the reply carries ``bitop`` —
        the length of the result — and the result ``value``. A
        result of length 0 deletes the destination instead of
        storing an empty value, and answers ``bitop`` 0. The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's length instead of combining twice,
        and a successful bitop clears the destination's TTL
        deadline, like a plain set. A source value that is not a
        byte string fails with ``bitop_failed`` and reason
        ``wrongtype`` instead of writing. A successful bitop
        advances the write watermark from the reply's index, like
        any other write — and so does a failed one, since it still
        committed its entry."""
        return self._write({"type": "client", "op": "bitop",
                            "key": dest, "operation": operation,
                            "keys": list(keys)})

    def geoadd(self, key: str,
               members: list[tuple[float, float, str]]) -> dict:
        """Add ``members`` — (longitude, latitude, member) triples —
        to the geo set at ``key``, Redis GEOADD: longitude in
        -180..180, latitude in -85.05112878..85.05112878, and the
        reply carries ``geoadd`` — the number of members that did
        not exist before (a member whose position is updated is
        not counted, and a member repeated in one call counts
        once, at its last position). A missing key is created as
        an empty geo set; at most 1000 members per call, like an
        mget batch. The outcome is decided at apply time, at the
        entry's exact position in the log, so a retry with the
        same session id returns the first attempt's count instead
        of adding twice, and a successful geoadd keeps the key's
        TTL deadline, like an hset. A plain string value fails
        with ``geoadd_failed`` and reason ``wrongtype`` instead
        of writing. A successful geoadd advances the write
        watermark from the reply's index, like any other write —
        and so does a failed one, since it still committed its
        entry."""
        return self._write({"type": "client", "op": "geoadd",
                            "key": key,
                            "members": [[lon, lat, member]
                                        for lon, lat, member
                                        in members]})

    def xadd(self, key: str, fields: dict[str, str],
             id: str = "*", nomkstream: bool = False,
             trim_strategy: str | None = None,
             trim_threshold=None,
             trim_approximate: bool = False,
             trim_mode: str | None = None) -> dict:
        """Append one entry to the stream at ``key``, Redis XADD:
        ``fields`` is a dict of field to value, and ``id`` is "*"
        (auto-generate, the default), an explicit "ms-seq", or
        "ms-*" (auto sequence) — the reply carries ``xadd``, the
        ID the entry got. A missing key is created as an empty
        stream; at most 1000 fields per call, like an hset batch.
        With ``nomkstream`` True (since v0.84.0) a missing key is
        not created: the reply is ok with ``xadd`` None, Redis's
        nil reply, and nothing is written — on an existing stream
        it appends exactly like a plain xadd. With an inline trim
        (since v0.85.0) — ``trim_strategy`` "MAXLEN" (keep at most
        ``trim_threshold`` entries, the newest ones) or "MINID"
        (drop every entry with an ID below ``trim_threshold``),
        the same trim XTRIM does, applied after the entry is
        appended — the reply also carries ``trimmed``, how many
        entries went, and a trim that empties the stream deletes
        the key outright, like an xtrim that took the last entry,
        with ``deleted`` set; ``trim_approximate`` ("~" in Redis)
        is accepted and ignored, and ``trim_mode`` is KEEPREF,
        DELREF, or ACKED when one is given, governing
        consumer-group references like xtrim's mode. A bad trim
        never goes on the wire and returns the server's error
        shape instead. The outcome is decided at apply time, at
        the entry's position in the log, so a retry with the same
        session id returns the first attempt's result instead of
        appending twice — including a NOMKSTREAM no-op returning
        None again — and a successful xadd keeps the key's TTL
        deadline, like an hset. A plain string value fails with
        ``xadd_failed`` and reason ``wrongtype`` instead of
        writing, and an explicit ID equal to or smaller than the
        stream's top fails with reason ``id_not_greater``. A
        successful xadd advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        trim_err, trim_strategy, trim_mode = _validate_trim_args(
            trim_strategy, trim_threshold, trim_approximate,
            trim_mode)
        if trim_err is not None:
            return {"type": "client_response", "status": "error",
                    "error": trim_err}
        msg: dict = {"type": "client", "op": "xadd",
                     "key": key,
                     "pairs": [[f, v]
                               for f, v in fields.items()],
                     "id": id}
        if nomkstream:
            msg["nomkstream"] = True
        if trim_strategy is not None:
            msg["trim_strategy"] = trim_strategy
            msg["trim_threshold"] = trim_threshold
            if trim_approximate:
                msg["trim_approximate"] = True
            if trim_mode is not None:
                msg["trim_mode"] = trim_mode
        return self._write(msg)

    def xlen(self, key: str) -> dict:
        """Ask for the number of entries in the stream at ``key``,
        Redis XLEN: 0 when the key does not exist, and a client
        error — not a count — when the key holds a plain string.
        It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the read
        watermark from the reply's ``read_index`` exactly the
        same way: a length queried after your own xadd counts
        the entry that xadd appended, and a later read never
        goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xlen", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xrange(self, key: str, start: str = "-",
               end: str = "+", count: int | None = None) -> dict:
        """Ask for the entries in the stream at ``key`` whose IDs
        fall in [``start``, ``end``], in ID order — Redis XRANGE:
        ``start`` and ``end`` are "-", "+", a bare millisecond
        (that millisecond, sequence 0), or a full "ms-seq", and
        ``count`` caps how many entries one call returns, like
        Redis's COUNT — None means no cap, 0 answers an empty
        list. The reply carries ``entries`` — the [id, {field:
        value}] pairs in ID order — an empty list when the key
        does not exist or no entry falls in the range, and a
        client error — not a list — when the key holds a plain
        string. A bad bound or count never goes on the wire and
        returns the server's error shape instead. It rides the
        same ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way: a range
        queried after your own xadd shows the entry that xadd
        appended, and a later read never goes backwards past
        it."""
        if not isinstance(start, str):
            return {"type": "client_response", "status": "error",
                    "error": "xrange start must be a string"}
        if not isinstance(end, str):
            return {"type": "client_response", "status": "error",
                    "error": "xrange end must be a string"}
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xrange count must be a "
                             "non-negative integer"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xrange", "key": key,
                     "start": start, "end": end,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if count is not None:
            msg["count"] = count
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xrevrange(self, key: str, end: str = "+",
                  start: str = "-",
                  count: int | None = None) -> dict:
        """Ask for the entries in the stream at ``key`` whose IDs
        fall in [``start``, ``end``], in reverse ID order — Redis
        XREVRANGE: the arguments name the range the way Redis
        spells them, ``end`` first, then ``start`` — so the usual
        whole-stream call is ``xrevrange(k)`` or
        ``xrevrange(k, "+", "-")``, the mirror of ``xrange(k,
        "-", "+")``. ``end`` and ``start`` are "-", "+", a bare
        millisecond (that millisecond, sequence 0), or a full
        "ms-seq", and ``count`` caps how many entries one call
        returns, like Redis's COUNT — None means no cap, 0
        answers an empty list — taken from the newest end. The
        reply carries ``entries`` — the [id, {field: value}]
        pairs in reverse ID order — an empty list when the key
        does not exist or no entry falls in the range, and a
        client error — not a list — when the key holds a plain
        string. A bad bound or count never goes on the wire and
        returns the server's error shape instead. It rides the
        same ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way: a range
        queried after your own xadd shows the entry that xadd
        appended, and a later read never goes backwards past
        it."""
        if not isinstance(end, str):
            return {"type": "client_response", "status": "error",
                    "error": "xrevrange end must be a string"}
        if not isinstance(start, str):
            return {"type": "client_response", "status": "error",
                    "error": "xrevrange start must be a string"}
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xrevrange count must be a "
                             "non-negative integer"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xrevrange", "key": key,
                     "end": end, "start": start,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if count is not None:
            msg["count"] = count
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xread(self, keys: list[str], ids: list[str],
              count: int | None = None,
              block: int | None = None) -> dict:
        """Ask for the entries appended to the streams at ``keys``
        after the matching ID in ``ids``, in ID order — Redis
        XREAD: each id is "$" (only entries appended after this
        call — the stream's top at the read index), a bare
        millisecond (that millisecond, sequence 0), or a full
        "ms-seq", and ``count`` caps how many entries one stream
        returns, like Redis's COUNT — None means no cap, 0
        answers nothing for that stream. ``block`` waits that many
        milliseconds for a new entry when the first read finds
        none — 0 waits up to the server's 25s cap, like a watch —
        and the reply carries ``timed_out`` when the wait expired
        with no new entry. The reply carries ``streams`` — the
        [key, [[id, {field: value}], ...]] pairs for every stream
        that has an entry after its id, in the order the keys were
        given, so a stream with nothing new is simply absent —
        an empty list when no stream has anything, and a client
        error — not a list — when a key holds a plain string. A
        bad key, id, count, or block never goes on the wire and
        returns the server's error shape instead. It rides the
        same ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way: a read
        after your own xadd shows the entry that xadd appended,
        and a later read never goes backwards past it. A blocking
        read goes one-shot, not over a pooled connection, so a
        long wait never pins one — like a watch."""
        if (not isinstance(keys, list) or not keys
                or not all(isinstance(k, str) and k for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "xread keys must be a non-empty list "
                             "of non-empty strings"}
        if (not isinstance(ids, list) or len(ids) != len(keys)
                or not all(isinstance(i, str) for i in ids)):
            return {"type": "client_response", "status": "error",
                    "error": "xread ids must be a list of one id "
                             "per key"}
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xread count must be a "
                             "non-negative integer"}
        if block is not None and (
                not isinstance(block, int) or isinstance(block, bool)
                or block < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xread block must be a non-negative "
                             "integer number of milliseconds"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xread",
                     "keys": list(keys), "ids": list(ids),
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if count is not None:
            msg["count"] = count
        if block is not None:
            msg["block"] = block
        # A blocking read waits on the server up to block ms (0
        # waits up to the server's 25s cap), so the request
        # timeout must outlast the wait — plus headroom for the
        # leadership confirmation and the reply.
        timeout = 12.0
        if block is not None:
            timeout = min(block / 1000.0, 25.0) + 10.0
        resp = request(self.node_addr, msg, timeout=timeout,
                       pool=self._pooled if block is None else None)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xtrim(self, key: str, strategy: str, threshold,
              approximate: bool = False,
              mode: str | None = None) -> dict:
        """Trim the stream at ``key`` from the front, Redis XTRIM:
        ``strategy`` is "MAXLEN" (keep at most ``threshold``
        entries, the newest ones — ``threshold`` a non-negative
        integer) or "MINID" (drop every entry with an ID below
        ``threshold`` — a bound a range bound can parse: "-",
        "+", a bare millisecond, or "ms-seq"), and the reply
        carries ``xtrim`` — the number of entries removed, 0 when
        the key does not exist or nothing fell below the bound.
        ``approximate`` ("~" in Redis) is accepted and ignored —
        this store trims exactly — and ``mode`` is KEEPREF, DELREF,
        or ACKED when one is given: those govern consumer-group
        references — DELREF, and no mode at all, drops the pending
        reference of a trimmed entry, KEEPREF keeps it, and ACKED
        (since v0.86.0) drops only entries already acked by every
        group, stopping at the first one some group has not acked.
        A bad strategy,
        threshold, or mode never goes on the wire and returns the
        server's error shape instead. The outcome is decided at
        apply time, at the entry's position in the log, so a retry
        with the same session id returns the first attempt's count
        instead of trimming twice, and a successful xtrim keeps
        the key's TTL deadline when entries remain, like an xadd.
        A plain string value fails with ``xtrim_failed`` and
        reason ``wrongtype`` instead of writing, and a trim that
        empties the stream deletes the key, like an hdel that
        removes the last field. A successful xtrim advances the
        write watermark from the reply's index, like any other
        write — and so does a failed one, since it still committed
        its entry."""
        if (not isinstance(strategy, str)
                or strategy.upper() not in ("MAXLEN", "MINID")):
            return {"type": "client_response", "status": "error",
                    "error": "xtrim strategy must be \"MAXLEN\" "
                             "or \"MINID\""}
        strategy = strategy.upper()
        if strategy == "MAXLEN":
            if (not isinstance(threshold, int)
                    or isinstance(threshold, bool)
                    or threshold < 0):
                return {"type": "client_response", "status": "error",
                        "error": "xtrim MAXLEN threshold must be a "
                                 "non-negative integer"}
        else:
            if not isinstance(threshold, str):
                return {"type": "client_response", "status": "error",
                        "error": "xtrim MINID threshold must be "
                                 "a string"}
        if mode is not None and (
                not isinstance(mode, str)
                or mode.upper() not in ("KEEPREF", "DELREF", "ACKED")):
            return {"type": "client_response", "status": "error",
                    "error": "xtrim mode must be \"KEEPREF\", "
                             "\"DELREF\", or \"ACKED\""}
        msg: dict = {"type": "client", "op": "xtrim", "key": key,
                     "strategy": strategy, "threshold": threshold}
        if approximate:
            msg["approximate"] = True
        if mode is not None:
            msg["mode"] = mode.upper()
        return self._write(msg)

    def xdel(self, key: str, *ids: str) -> dict:
        """Delete named entries from the stream at ``key``, Redis
        XDEL: every ID in ``ids`` that is in the stream goes, and
        the reply carries ``xdel`` — how many actually went, 0
        when none of them was in the stream. An ID that is not in
        the stream simply does not count, and one named twice
        counts once. A missing key answers 0, like an xtrim on a
        missing key, and a plain string value fails with
        ``xdel_failed`` and reason ``wrongtype`` instead of
        writing. Unlike an xtrim that empties the stream, an xdel
        that takes the last entry leaves the key behind as an
        empty stream — Redis keeps it too, with its top ID
        remembered, so an xadd after a full delete still refuses
        an ID at or below the old top — and the deleted entries
        stop being pending in every group, so XPENDING agrees
        with the stream. A bad ID list never goes on the wire and
        returns the server's error shape instead. The outcome is
        decided at apply time, at the entry's position in the log,
        so a retry with the same session id returns the first
        attempt's count instead of deleting twice, and a
        successful xdel keeps the key's TTL deadline, like an
        xadd. A successful xdel advances the write watermark from
        the reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        if (not ids or len(ids) > 1000
                or any(not isinstance(i, str) for i in ids)):
            return {"type": "client_response", "status": "error",
                    "error": "xdel ids must be a list of 1 to 1000 "
                             "stream IDs"}
        for entry_id in ids:
            parts = entry_id.split("-")
            if (len(parts) != 2 or not parts[0].isdigit()
                    or not parts[1].isdigit()
                    or int(parts[0]) > 2 ** 64 - 1
                    or int(parts[1]) > 2 ** 64 - 1
                    or (int(parts[0]) == 0 and int(parts[1]) == 0)):
                return {"type": "client_response", "status": "error",
                        "error": "xdel ids must be explicit "
                                 "\"ms-seq\" stream IDs greater "
                                 "than 0-0"}
        return self._write({"type": "client", "op": "xdel",
                            "key": key, "ids": list(ids)})

    def xgroup_create(self, key: str, group: str,
                      start_id: str = "$",
                      mkstream: bool = False,
                      entries_read: int | None = None) -> dict:
        """Create a consumer group on the stream at ``key``, Redis
        XGROUP CREATE: the group starts reading from
        ``start_id`` — "$" (only entries appended after the group
        is created, the default), "0" (from the very first entry),
        a bare millisecond, or a full "ms-seq" — and the reply
        carries ``xgroup_create`` 1. With ``mkstream`` a missing
        key is created as an empty stream, like an xadd creating
        its key; without it a missing key fails with
        ``xgroup_create_failed`` and reason ``no_group``. A group
        that already exists fails the same way, reason
        ``group_exists``, and a plain string value fails with
        reason ``wrongtype``. An optional ``entries_read`` sets
        the group's entries-read count, Redis's ENTRIESREAD
        option, so XINFO GROUPS reports it at once instead of
        only after a later SETID. A bad group name, start ID, or
        entries-read never goes on the wire and returns the
        server's error shape instead. The outcome is decided at
        apply time, at the entry's position in the log, so a retry
        with the same session id returns the first attempt's
        result instead of creating the group twice, and a
        successful create keeps the key's TTL deadline, like an
        xadd. A successful create advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_create group must be a "
                             "non-empty string"}
        if not isinstance(start_id, str):
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_create start_id must be a "
                             "string"}
        if entries_read is not None and (
                not isinstance(entries_read, int)
                or isinstance(entries_read, bool)
                or entries_read < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_create entries_read must be "
                             "a non-negative integer"}
        msg: dict = {"type": "client", "op": "xgroup_create",
                     "key": key, "group": group,
                     "start_id": start_id}
        if mkstream:
            msg["mkstream"] = True
        if entries_read is not None:
            msg["entries_read"] = entries_read
        return self._write(msg)

    def xreadgroup(self, key: str, group: str, consumer: str,
                   id: str = ">", count: int | None = None,
                   noack: bool = False,
                   block: int | None = None,
                   claim_min_idle_ms: int | None = None) -> dict:
        """Read entries for one consumer of one group on the
        stream at ``key``, Redis XREADGROUP: with ``id`` ">" (the
        default) the group hands the consumer the entries appended
        after its last delivery — in ID order, at most ``count``
        of them when a count is given — and marks each one pending
        for that consumer, moving the group's last delivery to the
        last entry handed out; with any other ID ("0", a bare
        millisecond, or a full "ms-seq") it re-reads the
        consumer's own pending entries — the ones already handed
        to this consumer and not yet acked, at or after the given
        ID — and each re-read raises that entry's delivery count
        by one, unless ``noack`` rides along: a NOACK re-read hands
        the entries back without raising the delivery count or
        re-stamping the delivery time, so it reads as a peek. With
        ``noack`` the entries are delivered without
        being recorded pending, though the last delivery still
        advances. ``block`` waits that many milliseconds for a new
        entry when a ">" read has nothing to hand out yet — 0
        waits up to the server's 25s cap, like a watch — and the
        reply then carries ``timed_out`` when the wait expired
        with no new entry; with any other ID the block is ignored
        and the read answers at once, like Redis.
        ``claim_min_idle_ms`` — Redis 8.4's XREADGROUP CLAIM —
        first claims the pending entries idle at least that many
        milliseconds, from any consumer, longest idle first,
        moving them to this consumer, and then reads new entries;
        COUNT is one shared budget across the claim and the new
        entries, and the reply carries ``claimed`` — one dict per
        claimed entry, with its idle at claim time and how many
        times it had been delivered before — alongside
        ``entries``, claimed first, then new. With an explicit ID
        the claim is ignored, like Redis, and NOACK does not apply
        to claimed entries: the transfer of ownership is the
        point, so they stay pending, now held by this consumer.
        The reply carries ``entries`` — the [id, {field: value}]
        pairs in ID order, an empty list when the group has
        nothing for this consumer. A missing key or group fails
        with ``xreadgroup_failed`` and reason ``no_group``, and a
        plain string value fails with reason ``wrongtype``. A bad
        group, consumer, ID, count, block, or claim never goes on
        the wire and returns the server's error shape instead. This is a write,
        not a read: handing entries out mutates the pending list
        and the last delivery, and the mutation replicates through
        the log like any other, so a retry with the same session
        id returns the first attempt's entries instead of
        delivering them twice — a redelivery only ever comes from
        a fresh explicit-ID read, never from a retry. A successful
        read keeps the key's TTL deadline, like an xadd, and
        advances the write watermark from the reply's index, like
        any other write — and so does a failed one, since it still
        committed its entry. A blocking readgroup goes one-shot,
        not over a pooled connection, so a long wait never pins
        one — like a watch."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup group must be a non-empty "
                             "string"}
        if not isinstance(consumer, str) or not consumer:
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup consumer must be a "
                             "non-empty string"}
        if not isinstance(id, str):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup id must be a string"}
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup count must be a "
                             "non-negative integer"}
        if block is not None and (
                not isinstance(block, int) or isinstance(block, bool)
                or block < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup block must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        if claim_min_idle_ms is not None and (
                not isinstance(claim_min_idle_ms, int)
                or isinstance(claim_min_idle_ms, bool)
                or claim_min_idle_ms < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup claim must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        msg: dict = {"type": "client", "op": "xreadgroup",
                     "key": key, "group": group,
                     "consumer": consumer, "id": id}
        if count is not None:
            msg["count"] = count
        if noack:
            msg["noack"] = True
        if block is not None:
            msg["block"] = block
        if claim_min_idle_ms is not None:
            msg["claim_min_idle_ms"] = claim_min_idle_ms
        # A blocking readgroup waits on the server up to block ms
        # (0 waits up to the server's 25s cap), so the request
        # timeout must outlast the wait — plus headroom for the
        # commit and the reply.
        timeout = 12.0
        if block is not None:
            timeout = min(block / 1000.0, 25.0) + 10.0
        return self._write(msg, timeout=timeout,
                           pooled=block is None)

    def xreadgroup_multi(self, streams: list, group: str,
                         consumer: str, count: int | None = None,
                         noack: bool = False,
                         block: int | None = None,
                         claim_min_idle_ms: int | None = None,
                         ) -> dict:
        """Read entries for one consumer of one group across
        several streams in a single call, Redis XREADGROUP with
        STREAMS: ``streams`` is a list of [key, id] pairs — one
        group name, one consumer, one ID per stream — and the same
        group must exist on every stream. Each stream reads like a
        single-stream xreadgroup — ">" hands out the entries
        appended after that group's last delivery on that stream,
        any other ID ("0", a bare millisecond, or a full "ms-seq")
        re-reads the consumer's own pending entries on that
        stream — and ``count`` is one shared budget across all the
        streams, in the order they were given, so a stream early
        in the list can take the whole budget. With ``noack`` the
        entries are delivered without being recorded pending,
        though each stream's last delivery still advances. With
        ``block`` the call waits that many milliseconds for a new
        entry on any of its ">" streams when no stream has
        anything to hand out yet — 0 waits up to the server's 25s
        cap, like a watch — and the reply then carries
        ``timed_out`` when the wait expired with no new entry;
        with explicit IDs only the block is ignored and the read
        answers at once, like a single-stream explicit-ID read.
        With ``claim_min_idle_ms`` a ">" read on each stream first
        claims the pending entries idle at least that many
        milliseconds — Redis 8.4's XREADGROUP CLAIM, from any
        consumer, longest idle first — and then reads new entries;
        COUNT is one shared budget across the claim and the new
        entries on every stream, and the reply carries ``claimed``
        — one [key, [{id, idle_ms, deliveries}, ...]] pair per
        stream that claimed at least one entry, in the order the
        streams were given — alongside ``streams``, claimed first,
        then new, like Redis. With an explicit ID on a stream the
        claim is ignored on that stream, like Redis, and NOACK
        does not apply to claimed entries: the transfer of
        ownership is the point, so they stay pending, now held by
        this consumer.
        The reply carries ``streams`` — the [key, [[id, {field:
        value}], ...]] pairs for every stream that handed out at
        least one entry, in the order the streams were given, like
        XREAD — so a stream with nothing for this consumer is
        simply absent. A missing key or group on any stream fails
        the whole call with ``xreadgroup_failed`` and reason
        ``no_group``, and a plain string value fails with reason
        ``wrongtype`` — and the failure is decided before anything
        is delivered, so a failed call writes nothing on any
        stream. A bad group, consumer, stream list, count, block,
        claim, or noack never goes on the wire and returns the
        server's error shape instead. This is a write, not a read: the whole
        call is one log entry, so the deliveries across streams
        are atomic, and a retry with the same session id returns
        the first attempt's streams instead of delivering them
        twice. A successful read keeps every key's TTL deadline,
        like an xadd, and advances the write watermark from the
        reply's index, like any other write — and so does a failed
        one, since it still committed its entry. A blocking
        multi-stream read goes one-shot, not over a pooled
        connection, so a long wait never pins one — like a
        blocking readgroup."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup_multi group must be a "
                             "non-empty string"}
        if not isinstance(consumer, str) or not consumer:
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup_multi consumer must be a "
                             "non-empty string"}
        if (not isinstance(streams, list) or not streams
                or any(not isinstance(pair, (list, tuple))
                       or len(pair) != 2
                       or not isinstance(pair[0], str)
                       or not pair[0]
                       or not isinstance(pair[1], str)
                       for pair in streams)):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup_multi streams must be a "
                             "non-empty list of [key, id] pairs of "
                             "non-empty string key and string id"}
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup_multi count must be a "
                             "non-negative integer"}
        if block is not None and (
                not isinstance(block, int) or isinstance(block, bool)
                or block < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup_multi block must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        if claim_min_idle_ms is not None and (
                not isinstance(claim_min_idle_ms, int)
                or isinstance(claim_min_idle_ms, bool)
                or claim_min_idle_ms < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xreadgroup_multi claim must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        msg: dict = {"type": "client", "op": "xreadgroup_multi",
                     "streams": [[k, i] for k, i in streams],
                     "group": group, "consumer": consumer}
        if count is not None:
            msg["count"] = count
        if noack:
            msg["noack"] = True
        if block is not None:
            msg["block"] = block
        if claim_min_idle_ms is not None:
            msg["claim_min_idle_ms"] = claim_min_idle_ms
        # A blocking multi-stream readgroup waits on the server up
        # to block ms (0 waits up to the server's 25s cap), so the
        # request timeout must outlast the wait — plus headroom for
        # the commit and the reply.
        timeout = 12.0
        if block is not None:
            timeout = min(block / 1000.0, 25.0) + 10.0
        return self._write(msg, timeout=timeout,
                           pooled=block is None)

    def xack(self, key: str, group: str, *ids: str) -> dict:
        """Acknowledge entries for a consumer group on the stream
        at ``key``, Redis XACK: every ID in ``ids`` that is pending
        in the group — for any consumer, since an ack names the
        entry, not its holder — leaves the pending list, and the
        reply carries ``xack`` — how many entries actually went, 0
        when none of them was pending. An ID that was never
        delivered, or was already acked, simply does not count. A
        missing key or group fails with ``xack_failed`` and reason
        ``no_group``, and a plain string value fails with reason
        ``wrongtype``. A bad group or ID list never goes on the wire
        and returns the server's error shape instead. The outcome
        is decided at apply time, at the entry's position in the
        log, so a retry with the same session id returns the first
        attempt's count instead of acking twice, and a successful
        ack keeps the key's TTL deadline, like an xadd. A
        successful ack advances the write watermark from the
        reply's index, like any other write — and so does a failed
        one, since it still committed its entry."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xack group must be a non-empty string"}
        if (not ids or len(ids) > 1000
                or any(not isinstance(i, str) for i in ids)):
            return {"type": "client_response", "status": "error",
                    "error": "xack ids must be a list of 1 to 1000 "
                             "stream IDs"}
        return self._write({"type": "client", "op": "xack",
                            "key": key, "group": group,
                            "ids": list(ids)})

    def xclaim(self, key: str, group: str, consumer: str,
               min_idle_ms: int, *ids: str,
               justid: bool = False, force: bool = False,
               retrycount: int | None = None) -> dict:
        """Claim pending entries for ``consumer`` in ``group`` on
        the stream at ``key``, Redis XCLAIM: every ID in ``ids``
        that is pending in the group and has been idle at least
        ``min_idle_ms`` — the milliseconds since its last
        delivery — moves to ``consumer``: its holder changes, its
        delivery count rises by one (or is set to ``retrycount``
        when one is given), and its delivery stamp is re-set to
        the claim's time, so the idle measures since this claim.
        With ``force`` the idle check is skipped, so even an entry
        delivered a moment ago can be taken over. With ``justid``
        the reply carries ``ids`` — only the claimed IDs — instead
        of ``entries``. An ID that is not pending is simply
        skipped. A missing key or group fails with
        ``xclaim_failed`` and reason ``no_group``, and a plain
        string value fails with reason ``wrongtype``. A bad group,
        consumer, ID list, minimum idle, or option never goes on
        the wire and returns the server's error shape instead. The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's entries instead of claiming them
        twice, and a successful claim keeps the key's TTL deadline,
        like an xadd. A successful claim advances the write
        watermark from the reply's index, like any other write —
        and so does a failed one, since it still committed its
        entry."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xclaim group must be a non-empty "
                             "string"}
        if not isinstance(consumer, str) or not consumer:
            return {"type": "client_response", "status": "error",
                    "error": "xclaim consumer must be a non-empty "
                             "string"}
        if (not ids or len(ids) > 1000
                or any(not isinstance(i, str) for i in ids)):
            return {"type": "client_response", "status": "error",
                    "error": "xclaim ids must be a list of 1 to 1000 "
                             "stream IDs"}
        if (not isinstance(min_idle_ms, int)
                or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xclaim min_idle_ms must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        if retrycount is not None and (
                not isinstance(retrycount, int)
                or isinstance(retrycount, bool) or retrycount < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xclaim retrycount must be a "
                             "non-negative integer"}
        msg: dict = {"type": "client", "op": "xclaim",
                     "key": key, "group": group,
                     "consumer": consumer,
                     "min_idle_ms": min_idle_ms,
                     "ids": list(ids)}
        if justid:
            msg["justid"] = True
        if force:
            msg["force"] = True
        if retrycount is not None:
            msg["retrycount"] = retrycount
        return self._write(msg)

    def xautoclaim(self, key: str, group: str, consumer: str,
                   min_idle_ms: int, start: str = "0-0",
                   count: int | None = None,
                   justid: bool = False) -> dict:
        """Claim pending entries in bulk for ``consumer`` in
        ``group`` on the stream at ``key``, Redis XAUTOCLAIM:
        walk the group's pending list in ID order from just after
        ``start`` ("0-0" from the very first pending entry, a bare
        millisecond, or a full "ms-seq") and take over every entry
        idle at least ``min_idle_ms`` — the milliseconds since its
        last delivery — moving it to ``consumer``, raising its
        delivery count by one, and re-stamping its delivery time
        to the claim's time. COUNT caps how many pending entries
        one call examines (default 100): a call can return fewer
        than COUNT claimed entries when the ones it examined were
        too fresh to take. The reply carries ``next`` — the ID to
        pass as ``start`` on the next call, "0-0" when the scan
        reached the end of the pending list — plus ``entries``
        ([id, {field: value}] pairs in ID order), or ``ids`` with
        JUSTID, and ``deleted`` — pending entries whose data was
        trimmed away and so dropped from the pending list. An
        entry with no provable idle is skipped, like an xclaim
        without FORCE. A missing key or group fails with
        ``xautoclaim_failed`` and reason ``no_group``, and a
        plain string value fails with reason ``wrongtype``. A bad
        group, consumer, start, minimum idle, or count never goes
        on the wire and returns the server's error shape instead.
        The outcome is decided at apply time, at the entry's
        position in the log, so a retry with the same session id
        returns the first attempt's cursor and entries instead of
        claiming them twice, and a successful claim keeps the
        key's TTL deadline, like an xadd. A successful claim
        advances the write watermark from the reply's index, like
        any other write — and so does a failed one, since it still
        committed its entry."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xautoclaim group must be a non-empty "
                             "string"}
        if not isinstance(consumer, str) or not consumer:
            return {"type": "client_response", "status": "error",
                    "error": "xautoclaim consumer must be a "
                             "non-empty string"}
        if not isinstance(start, str) or not start:
            return {"type": "client_response", "status": "error",
                    "error": "xautoclaim start must be a stream ID "
                             "string"}
        if (not isinstance(min_idle_ms, int)
                or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xautoclaim min_idle_ms must be a "
                             "non-negative integer number of "
                             "milliseconds"}
        if count is not None and (
                not isinstance(count, int)
                or isinstance(count, bool) or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xautoclaim count must be a "
                             "non-negative integer"}
        msg: dict = {"type": "client", "op": "xautoclaim",
                     "key": key, "group": group,
                     "consumer": consumer,
                     "min_idle_ms": min_idle_ms,
                     "start": start}
        if count is not None:
            msg["count"] = count
        if justid:
            msg["justid"] = True
        return self._write(msg)

    def xgroup_setid(self, key: str, group: str, id: str = "$",
                     entries_read: int | None = None) -> dict:
        """Set a consumer group's last-delivered ID on the stream
        at ``key``, Redis XGROUP SETID: ``id`` is "$" (the
        stream's top at apply time, the default), "0" (from the
        very first entry), a bare millisecond, or a full "ms-seq"
        — even one past the stream's top, so a later ">" read
        hands out nothing until entries pass it — and
        ``entries_read`` sets the group's entries-read count,
        Redis's ENTRIESREAD option. The pending entries are
        untouched: a SETID moves the read position, it does not
        ack or drop anything. The reply carries
        ``xgroup_setid`` 1, and ``changed`` 1 only when the
        group's read position actually moved. A missing key or
        group fails with ``xgroup_setid_failed`` and reason
        ``no_group``, and a plain string value fails with reason
        ``wrongtype``. A bad group, ID, or entries-read never
        goes on the wire and returns the server's error shape
        instead. The outcome is decided at apply time, at the
        entry's position in the log, so a retry with the same
        session id returns the first attempt's result instead of
        setting the ID twice, and a successful setid keeps the
        key's TTL deadline, like an xadd. A successful setid
        advances the write watermark from the reply's index, like
        any other write — and so does a failed one, since it
        still committed its entry."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_setid group must be a "
                             "non-empty string"}
        if not isinstance(id, str):
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_setid id must be a string"}
        if entries_read is not None and (
                not isinstance(entries_read, int)
                or isinstance(entries_read, bool)
                or entries_read < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_setid entries_read must be a "
                             "non-negative integer"}
        msg: dict = {"type": "client", "op": "xgroup_setid",
                     "key": key, "group": group, "id": id}
        if entries_read is not None:
            msg["entries_read"] = entries_read
        return self._write(msg)

    def xgroup_destroy(self, key: str, group: str) -> dict:
        """Destroy a consumer group on the stream at ``key``,
        Redis XGROUP DESTROY: the group leaves the stream
        entirely, pending entries and all, and the reply carries
        ``xgroup_destroy`` 1 when the group existed and was
        destroyed, 0 when the stream exists but the group does
        not. A missing key fails with
        ``xgroup_destroy_failed`` and reason ``no_group``, and a
        plain string value fails with reason ``wrongtype``. A bad
        group never goes on the wire and returns the server's
        error shape instead. The outcome is decided at apply
        time, at the entry's position in the log, so a retry with
        the same session id returns the first attempt's result
        instead of destroying the group twice — a retry after a
        successful destroy answers 0, the group already gone —
        and a successful destroy keeps the key's TTL deadline,
        like an xadd. A successful destroy advances the write
        watermark from the reply's index, like any other write
        — and so does a failed one, since it still committed its
        entry."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_destroy group must be a "
                             "non-empty string"}
        return self._write({"type": "client", "op": "xgroup_destroy",
                            "key": key, "group": group})

    def xgroup_delconsumer(self, key: str, group: str,
                           consumer: str) -> dict:
        """Delete one consumer from a consumer group on the
        stream at ``key``, Redis XGROUP DELCONSUMER: the consumer
        leaves the group, and every entry it held pending leaves
        with it — the entries themselves stay in the stream, only
        their pending record goes — and the reply carries
        ``xgroup_delconsumer`` — how many pending entries the
        consumer held, 0 when the consumer held none or did not
        exist at all. A missing key or group fails with
        ``xgroup_delconsumer_failed`` and reason ``no_group``,
        and a plain string value fails with reason
        ``wrongtype``. A bad group or consumer never goes on the
        wire and returns the server's error shape instead. The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's count instead of deleting the
        consumer twice — a retry after a successful delete
        answers 0, the consumer already gone — and a successful
        delete keeps the key's TTL deadline, like an xadd. A
        successful delete advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_delconsumer group must be a "
                             "non-empty string"}
        if not isinstance(consumer, str) or not consumer:
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_delconsumer consumer must be "
                             "a non-empty string"}
        return self._write({"type": "client",
                            "op": "xgroup_delconsumer",
                            "key": key, "group": group,
                            "consumer": consumer})

    def xgroup_createconsumer(self, key: str, group: str,
                              consumer: str) -> dict:
        """Create a consumer in a consumer group on the stream at
        ``key`` without handing it anything, Redis XGROUP
        CREATECONSUMER: the consumer joins the group with no
        pending entries, and the reply carries
        ``xgroup_createconsumer`` 1 when it was created, 0 when
        the consumer already existed. A missing key or group
        fails with ``xgroup_createconsumer_failed`` and reason
        ``no_group``, and a plain string value fails with reason
        ``wrongtype``. A bad group or consumer never goes on the
        wire and returns the server's error shape instead. The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's result instead of creating the
        consumer twice — a retry after a successful create
        answers 0, the consumer already there — and a successful
        create keeps the key's TTL deadline, like an xadd. A
        successful create advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry. XINFO
        CONSUMERS lists the new consumer at once, with pending 0
        and an idle measured from its creation."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_createconsumer group must be "
                             "a non-empty string"}
        if not isinstance(consumer, str) or not consumer:
            return {"type": "client_response", "status": "error",
                    "error": "xgroup_createconsumer consumer must "
                             "be a non-empty string"}
        return self._write({"type": "client",
                            "op": "xgroup_createconsumer",
                            "key": key, "group": group,
                            "consumer": consumer})

    def xpending(self, key: str, group: str) -> dict:
        """Ask for the pending-entries summary for ``group`` on the
        stream at ``key``, Redis XPENDING, summary form: the reply
        carries ``pending`` — the number of entries handed out and
        not yet acked — ``min_id`` / ``max_id`` — the smallest /
        largest pending ID, None when nothing is pending — and
        ``consumers`` — the [[consumer, count], ...] pairs sorted
        by consumer name. A missing key or group is a client error
        — not a summary of zeros — and a plain string value is one
        too. A bad group never goes on the wire and returns the
        server's error shape instead. It rides the same ReadIndex
        path as ``get``, so it carries the same session watermark
        and advances the read watermark from the reply's
        ``read_index`` exactly the same way: a summary queried
        after your own xreadgroup counts the entries that read
        handed out, and a later read never goes backwards past
        it."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xpending group must be a non-empty "
                             "string"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xpending", "key": key,
                     "group": group,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xpending_entries(self, key: str, group: str,
                         start: str = "-", end: str = "+",
                         count: int | None = None,
                         consumer: str | None = None,
                         min_idle_ms: int | None = None) -> dict:
        """Ask for the individual pending entries of ``group`` on
        the stream at ``key``, Redis XPENDING, per-entry form: the
        reply carries ``entries`` — one dict per entry handed out
        and not yet acked, in ID order, each with ``id``,
        ``consumer`` — who holds it — ``idle`` — the milliseconds
        since it was last delivered, None when it was never
        delivered through a delivery this version stamped — and
        ``deliveries`` — how many times it has been handed out.
        ``start`` / ``end`` bound the IDs ("-" the start of the
        stream, "+" the end, a bare millisecond naming that
        millisecond with sequence 0), ``count`` caps the list,
        ``consumer`` keeps only the entries one consumer holds,
        and ``min_idle_ms`` keeps only the entries idle at least
        that long. A missing key or group is a client error — not
        an empty list — and a plain string value is one too. A bad
        group, bound, count, consumer, or minimum idle never goes
        on the wire and returns the server's error shape instead.
        It rides the same ReadIndex path as ``get``, so it carries
        the same session watermark and advances the read watermark
        from the reply's ``read_index`` exactly the same way: a
        list queried after your own xreadgroup counts the entries
        that read handed out, and a later read never goes
        backwards past it."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xpending group must be a non-empty "
                             "string"}
        if not isinstance(start, str) or not isinstance(end, str):
            return {"type": "client_response", "status": "error",
                    "error": "xpending start and end must be "
                             "stream ID bounds"}
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xpending count must be a non-negative "
                             "integer"}
        if consumer is not None and (
                not isinstance(consumer, str) or not consumer):
            return {"type": "client_response", "status": "error",
                    "error": "xpending consumer must be a "
                             "non-empty string"}
        if min_idle_ms is not None and (
                not isinstance(min_idle_ms, int)
                or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xpending min_idle_ms must be a "
                             "non-negative integer"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xpending_entries",
                     "key": key, "group": group,
                     "start": start, "end": end,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if count is not None:
            msg["count"] = count
        if consumer is not None:
            msg["consumer"] = consumer
        if min_idle_ms is not None:
            msg["min_idle_ms"] = min_idle_ms
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xinfo_stream(self, key: str, full: bool = False,
                     count: int | None = None) -> dict:
        """Ask for the stream at ``key`` itself, Redis XINFO STREAM:
        the reply carries ``length`` — the number of entries —
        ``last_generated_id`` — the top ID, "0-0" when the stream
        holds no entries yet — ``groups`` — how many consumer
        groups the stream has — ``entries_added`` — since v0.87.0
        the count of entries ever appended, which survives trims
        and deletes — ``max_deleted_entry_id`` — since v0.88.0
        the ID of the last entry a trim or delete took, "0-0"
        when nothing was ever deleted — and ``first_entry`` /
        ``last_entry`` — the [id, {field: value}] pairs at the
        ends of the stream, None when it holds no entries. With
        ``full`` — since v0.92.0, Redis XINFO STREAM FULL — the
        reply carries the summary fields plus ``entries`` — every
        entry still in the stream as [id, {field: value}] pairs,
        at most ``count`` of them when a count is given — and
        ``groups`` — one dict per group, sorted by group name,
        each with ``name``, ``last_delivered_id``,
        ``entries_read``, ``lag``, ``pel`` — the group's pending
        entries in ID order, each with ``id``, ``consumer``,
        ``idle`` and ``deliveries`` — and ``consumers`` — one
        dict per consumer, each with ``name``, ``seen_time`` and
        ``active_time`` — the milliseconds since that consumer
        was last handed an entry, the same measurement twice,
        since a delivery is the only interaction this store
        records — and ``pel`` — that consumer's pending entries.
        A missing key is a client error — not an empty report —
        and a plain string value is one too. A bad count never
        goes on the wire and returns the server's error shape
        instead. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a report queried after your own xadd counts
        the entry that xadd appended, and a later read never goes
        backwards past it."""
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xinfo count must be a non-negative "
                             "integer"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xinfo", "sub": "STREAM",
                     "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if full:
            msg["full"] = True
        if count is not None:
            msg["count"] = count
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xinfo_groups(self, key: str) -> dict:
        """Ask for the consumer groups on the stream at ``key``,
        Redis XINFO GROUPS: the reply carries ``groups`` — one
        dict per group, sorted by group name, each with ``name``,
        ``last_delivered_id`` — the last entry the group was
        handed, None when nothing has been handed out yet —
        ``entries_read`` — the count an XGROUP SETID ...
        ENTRIESREAD set, None when no SETID ever set it —
        ``lag`` — the entries appended after the group's last
        delivery that it has not read yet, counted from the
        entries-added counter since v0.89.0, so a trim or delete
        that took entries the group never read no longer makes it
        undercount — and ``pending`` — the
        entries handed out and not yet acked. A missing key is a
        client error — not an empty list — and a plain string
        value is one too. A bad key never goes on the wire and
        returns the server's error shape instead. It rides the
        same ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from the
        reply's ``read_index`` exactly the same way: a report
        queried after your own xgroup_create lists the group
        that create made, and a later read never goes backwards
        past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xinfo", "sub": "GROUPS",
                     "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def xinfo_consumers(self, key: str, group: str) -> dict:
        """Ask for the consumers of ``group`` on the stream at
        ``key``, Redis XINFO CONSUMERS: the reply carries
        ``consumers`` — one dict per consumer, sorted by consumer
        name, each with ``name``, ``pending`` — the entries handed
        out to that consumer and not yet acked — ``idle`` — the
        milliseconds since that consumer was last handed an
        entry, None when it was never handed one through a
        delivery this version stamped — and ``lag`` — the entries
        in the stream past the newest entry ever handed to that
        consumer, counted from the entries-added counter since
        v0.89.0, so a trim or delete that took entries the
        consumer never read no longer makes it undercount, None
        when no stamped delivery recorded one. A
        missing key or group is a client error — not an empty
        list — and a plain string value is one too. A bad group
        never goes on the wire and returns the server's error
        shape instead. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a report queried
        after your own xreadgroup lists the consumer that read
        handed entries to, and a later read never goes backwards
        past it."""
        if not isinstance(group, str) or not group:
            return {"type": "client_response", "status": "error",
                    "error": "xinfo group must be a non-empty "
                             "string"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "xinfo",
                     "sub": "CONSUMERS", "key": key, "group": group,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def pfadd(self, key: str, *elements: str) -> dict:
        """Add ``elements`` to the HyperLogLog at ``key``, Redis
        PFADD: each element hashes into one of 16384 registers
        (SHA-256, deterministic across nodes), and the reply
        carries ``pfadd`` 1 when at least one register rose — the
        HLL was modified — and 0 when every element was already
        counted, plus ``estimate`` — the cardinality estimate
        after the add, good to under 1% once the count is past a
        few thousand. A missing key is created as an empty HLL;
        at most 1000 elements per call, like an mget batch. The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's pfadd flag and estimate instead of
        adding twice, and a successful pfadd keeps the key's TTL
        deadline, like a CAS. A plain string value fails with
        ``pfadd_failed`` and reason ``wrongtype`` instead of
        writing. A successful pfadd advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "pfadd",
                            "key": key, "elements": list(elements)})

    def pfcount(self, key: str) -> dict:
        """Ask for the HyperLogLog cardinality estimate at ``key``,
        Redis PFCOUNT: 0 when the key does not exist, and a
        client error — not an estimate — when the key holds a
        plain string. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: an estimate query
        after your own write sees the estimate that write
        produced, and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "pfcount", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hset(self, key: str, fields: dict[str, str]) -> dict:
        """Set ``fields`` — a dict of field to value — in the hash
        at ``key``, Redis HSET: a missing key is created as an
        empty hash, and the reply carries ``hset`` — the number of
        fields that did not exist before (a field overwritten with
        a new value is not counted). The outcome is decided at
        apply time, at the entry's position in the log, so a retry
        with the same session id returns the first attempt's count
        instead of setting twice, and a successful hset keeps the
        key's TTL deadline, like a CAS. A plain string value fails
        with ``hset_failed`` and reason ``wrongtype`` instead of
        writing. A successful hset advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "hset",
                            "key": key,
                            "pairs": [[f, v]
                                      for f, v in fields.items()]})

    def hdel(self, key: str, *fields: str) -> dict:
        """Delete ``fields`` from the hash at ``key``, Redis HDEL:
        the reply carries ``hdel`` — the number of fields actually
        removed (a missing key or a missing field counts 0, and
        removing the last field deletes the key outright). The
        outcome is decided at apply time, at the entry's position
        in the log, so a retry with the same session id returns
        the first attempt's count instead of deleting twice, and
        an hdel that leaves fields behind keeps the key's TTL
        deadline, like an hset. A plain string value fails with
        ``hdel_failed`` and reason ``wrongtype`` instead of
        writing. A successful hdel advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "hdel",
                            "key": key, "fields": list(fields)})

    def lpush(self, key: str, elements: list[str]) -> dict:
        """Prepend ``elements`` to the list at ``key``, Redis
        LPUSH: each element goes on the head in argument order,
        so lpush(k, ["a", "b", "c"]) leaves c at the head, then
        b, then a. A missing key is created as an empty list,
        and the reply carries ``lpush`` — the list's new length.
        The outcome is decided at apply time, at the entry's
        position in the log, so a retry with the same session id
        returns the first attempt's length instead of pushing
        twice, and a successful lpush keeps the key's TTL
        deadline, like an hset. A non-list value fails with
        ``lpush_failed`` and reason ``wrongtype`` instead of
        writing. A successful lpush advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "lpush",
                            "key": key,
                            "elements": list(elements)})

    def lrange(self, key: str, start: int = 0,
               stop: int = -1) -> dict:
        """Ask for the elements of the list at ``key`` between
        ``start`` and ``stop``, both inclusive, negative indexes
        counting back from the tail — Redis LRANGE: an empty
        list when the key does not exist or the range is empty,
        and a client error — not a slice — when the key holds
        anything but a list. It rides the same ReadIndex path
        as ``get``, so it carries the same session watermark
        and advances the read watermark from the reply's
        ``read_index`` exactly the same way: a slice queried
        after your own push shows the elements that push added,
        and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "lrange", "key": key,
                     "start": start, "stop": stop,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def rpush(self, key: str, elements: list[str]) -> dict:
        """Append ``elements`` to the list at ``key``, Redis
        RPUSH: each element goes on the tail in argument order,
        so rpush(k, ["a", "b", "c"]) leaves a at the head and c
        at the tail. A missing key is created as an empty list,
        and the reply carries ``rpush`` — the list's new length.
        The outcome is decided at apply time, at the entry's
        position in the log, so a retry with the same session id
        returns the first attempt's length instead of pushing
        twice, and a successful rpush keeps the key's TTL
        deadline, like an lpush. A non-list value fails with
        ``rpush_failed`` and reason ``wrongtype`` instead of
        writing. A successful rpush advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "rpush",
                            "key": key,
                            "elements": list(elements)})

    def lpop(self, key: str, count: int | None = None) -> dict:
        """Remove and return the head element(s) of the list at
        ``key``, Redis LPOP: without ``count`` the reply carries
        ``lpop`` — the head element, or None when the key does
        not exist; with a count (0 or more) it carries the list
        of up to that many head elements, head first, an empty
        list for a missing key or a count of 0. Popping the last
        element deletes the key, deadline and all; a pop that
        leaves elements behind keeps the deadline, like an
        lpush. The outcome is decided at apply time, at the
        entry's position in the log, so a retry with the same
        session id returns the first attempt's element instead
        of popping the next one. A non-list value fails with
        ``lpop_failed`` and reason ``wrongtype`` instead of
        writing. The write watermark advances from the reply's
        index, like any other write — a missing-key pop too,
        since it still committed its entry."""
        msg: dict = {"type": "client", "op": "lpop", "key": key}
        if count is not None:
            msg["count"] = count
        return self._write(msg)

    def lmpop(self, keys: list[str], where: str = "LEFT",
              count: int = 1) -> dict:
        """Pop from the first non-empty list among ``keys``,
        Redis LMPOP: keys tried in order, missing ones skipped,
        first key holding elements pops up to ``count``
        (default 1) — head first under ``where="LEFT"`` (the
        default), tail first under ``"RIGHT"``, matched
        case-insensitively. Reply carries ``lmpop`` —
        [key, [element, ...]] — or None when every key is
        missing. Decided at apply time, so a dedup retry
        returns the first attempt's key and elements instead
        of popping twice; a pop leaving elements keeps that
        key's TTL deadline. A non-list at the first existing
        key fails ``lmpop_failed`` / ``wrongtype``, even when
        a later key holds a list. Bad keys, where, or count
        are answered locally and never go on the wire. The
        write watermark advances from the reply's index, like
        any other write — a failed one too, since it still
        committed its entry."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "lmpop takes a list of 1-1000 keys"}
        if (not isinstance(where, str)
                or where.upper() not in ("LEFT", "RIGHT")):
            return {"type": "client_response", "status": "error",
                    "error": "lmpop where must be LEFT or RIGHT"}
        if (not isinstance(count, int)
                or isinstance(count, bool) or count < 1):
            return {"type": "client_response", "status": "error",
                    "error": "lmpop count must be a positive "
                             "integer"}
        return self._write({"type": "client", "op": "lmpop",
                            "keys": list(keys),
                            "where": where.upper(),
                            "count": count})

    def blmpop(self, keys: list[str], timeout: float = 0,
               where: str = "LEFT", count: int = 1) -> dict:
        """Blocking pop from the first non-empty list among
        ``keys``, Redis BLMPOP: like ``lmpop``, but when every
        key is missing/empty the leader waits up to ``timeout``
        seconds (0 waits up to the server's 25s cap) for an
        element to land on any candidate key, then pops from
        the first non-empty key in order — head first under
        ``where="LEFT"`` (the default), tail first under
        ``"RIGHT"``, at most ``count`` elements. The reply
        carries ``blmpop`` — [key, [element, ...]] — or None
        when the wait expired with nothing to pop, plus
        ``timed_out`` saying which. A non-list at the first
        existing key fails at once with ``blmpop_failed`` /
        ``wrongtype`` instead of waiting. The pop is decided
        at apply time, so a retry with the same session id
        returns the first attempt's result without waiting
        again; bad arguments are answered locally and never
        go on the wire. Goes one-shot, not over a pooled
        connection, so the wait never pins one — and it is
        not a pipeline op, like ``bzmpop``."""
        error = _validate_blmpop_args(keys, timeout, where, count)
        if error is not None:
            return error
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        return self._write({"type": "client", "op": "blmpop",
                            "keys": list(keys),
                            "timeout": float(timeout),
                            "where": where.upper(),
                            "count": count},
                           timeout=wait + 10.0, pooled=False)

    def _blocking_list_pop(self, op: str, keys: list[str],
                           timeout: float) -> dict:
        """Shared BLPOP / BRPOP body: validate locally, then
        one-shot (never pooled) so the wait pins nothing."""
        error = _validate_bzpop_args(op, keys, timeout)
        if error is not None:
            return error
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        return self._write({"type": "client", "op": op,
                            "keys": list(keys),
                            "timeout": float(timeout)},
                           timeout=wait + 10.0, pooled=False)

    def blpop(self, keys: list[str],
              timeout: float = 0) -> dict:
        """Blocking head pop from the first non-empty list
        among ``keys``, Redis BLPOP: keys tried in order,
        missing ones skipped, and when every key is
        missing/empty the leader waits up to ``timeout``
        seconds (0 waits up to the server's 25s cap) for an
        element to land on any candidate key, then pops the
        head element of the first non-empty key. The reply
        carries ``blpop`` — [key, element] — or None when
        the wait expired with nothing to pop, plus
        ``timed_out`` saying which. A non-list at the first
        existing key fails at once with ``blpop_failed`` /
        ``wrongtype`` instead of waiting. The pop is decided
        at apply time, so a retry with the same session id
        returns the first attempt's result without waiting
        again; bad arguments are answered locally and never
        go on the wire. Goes one-shot, not over a pooled
        connection, so the wait never pins one — and it is
        not a pipeline op, like ``blmpop``."""
        return self._blocking_list_pop("blpop", keys, timeout)

    def brpop(self, keys: list[str],
              timeout: float = 0) -> dict:
        """Blocking tail pop from the first non-empty list
        among ``keys``, Redis BRPOP: ``blpop`` mirrored —
        the tail element pops instead of the head, the
        reply carries ``brpop`` — [key, element] — or None
        on expiry, plus ``timed_out``, and a non-list at
        the first existing key fails at once with
        ``brpop_failed`` / ``wrongtype``. One-shot, not
        pooled, and not a pipeline op, like ``blpop``."""
        return self._blocking_list_pop("brpop", keys, timeout)

    def wait(self, numreplicas: int,
             timeout_ms: int = 0) -> dict:
        """Block until at least ``numreplicas`` followers have
        acknowledged this session's last write, or
        ``timeout_ms`` expires (0 waits up to the server's
        25s cap) — Redis WAIT. The target is the session's
        write watermark, so the wait covers exactly the
        writes this session saw acknowledged (with no write
        yet, the leader's commit index at arrival). The reply
        carries ``wait`` — followers at the target when it
        answered, the leader never counting — plus
        ``timed_out`` and the ``index`` / ``term`` waited on.
        A committed write already has a majority, so WAIT
        only blocks for the followers past that majority —
        WAIT naming every follower is the "on every replica"
        guarantee commit alone does not give. Nothing is
        appended and no request id is spent: it is a wait,
        not a write, and the watermark does not move. Bad
        arguments are answered locally; goes one-shot, not
        pooled, so the wait pins nothing — and it is not a
        pipeline op, like ``blpop``."""
        error = _validate_wait_args(numreplicas, timeout_ms)
        if error is not None:
            return error
        wait_s = (25.0 if timeout_ms == 0
                  else min(timeout_ms / 1000.0, 25.0))
        msg = {"type": "client", "op": "wait",
               "numreplicas": numreplicas,
               "timeout_ms": timeout_ms,
               "client_id": self.client_id,
               "min_commit_index": self.last_write_index,
               "session_term": self.last_write_term}
        return request(self.node_addr, msg,
                       timeout=wait_s + 10.0, pool=None)

    def waitaof(self, numlocal: int, numreplicas: int,
                timeout_ms: int = 0) -> dict:
        """Block until this session's last write is fsynced
        on the leader (``numlocal`` 1) and on at least
        ``numreplicas`` followers, or ``timeout_ms``
        expires (0 waits up to the server's 25s cap) —
        Redis WAITAOF, with log.jsonl as the AOF. Target
        and reply follow ``wait``: the session's write
        watermark (else the leader's commit index at
        arrival), and ``waitaof`` — [local, replicas] —
        plus ``timed_out``, ``index`` / ``term``, and the
        leader's ``durable_index``. Appends fsync before
        they return here, so the local leg normally answers
        at once; the wait is for the followers past the
        commit majority. Nothing is appended and no request
        id is spent, the watermark does not move, bad
        arguments are answered locally, and it goes
        one-shot, not pooled — not a pipeline op, like
        ``wait``."""
        error = _validate_waitaof_args(numlocal, numreplicas,
                                       timeout_ms)
        if error is not None:
            return error
        wait_s = (25.0 if timeout_ms == 0
                  else min(timeout_ms / 1000.0, 25.0))
        msg = {"type": "client", "op": "waitaof",
               "numlocal": numlocal,
               "numreplicas": numreplicas,
               "timeout_ms": timeout_ms,
               "client_id": self.client_id,
               "min_commit_index": self.last_write_index,
               "session_term": self.last_write_term}
        return request(self.node_addr, msg,
                       timeout=wait_s + 10.0, pool=None)

    def info(self, sections=None) -> dict:
        """Ask for a Redis-shaped INFO reply — server,
        replication, persistence, keyspace, cluster, and
        commandstats, and errorstats sections over the
        node's own state.
        Commandstats (v0.176.0) is one ``cmdstat_<op>``
        line per op the node has handled, with call counts
        and handler microseconds, plus (v0.183.0) the
        lifetime ``histogram_p50_us`` / ``histogram_p95_us``
        / ``histogram_p99_us`` bucket-upper-bound
        percentiles (``null`` in the overflow bucket); the
        recent per-op samples behind it ride the status
        RPC.
        Node-local, like Redis: it reports the node this session was opened
        against, follower or leader, and never redirects, so
        open a session per node to compare replicas.
        ``sections`` is None for every section, one name, or
        a list of names (case-insensitive; ``all`` /
        ``default`` mean every section; an unknown name
        matches nothing). The reply carries ``info`` (the
        Redis text form) plus ``sections`` (the same fields
        structured). Nothing is appended, no request id is
        spent, and the watermarks do not move; bad arguments
        are answered locally. Not a pipeline op: the pipeline
        carries writes only."""
        error, normalized = _validate_info_args(sections)
        if error is not None:
            return error
        msg: dict = {"type": "client", "op": "info"}
        if normalized is not None:
            msg["sections"] = normalized
        return request(self.node_addr, msg, pool=self._pooled)

    def role(self) -> dict:
        """Ask for Redis's compact ROLE reply about the node
        this session was opened against. Node-local, like
        ``info``: a follower reports itself and never
        redirects, so open a session per node to compare
        replicas. The reply carries ``role`` in Redis's
        shape, log indexes as the offsets: a leader answers
        ``["master", last_log_index, [[host, port,
        match_index], ...]]`` (learners included), any
        other node ``["slave", leader_host, leader_port,
        state, last_log_index]`` — state ``"connected"``
        with a known leader, else ``"connect"`` with
        ``""`` / 0 (a candidate included: Redis has no
        candidate, and ``raft_role`` alongside tells the
        truth). Nothing is appended, no request id is
        spent, and the watermarks do not move. Not a
        pipeline op: the pipeline carries writes only."""
        return request(self.node_addr,
                       {"type": "client", "op": "role"},
                       pool=self._pooled)

    def ping(self, message=None) -> dict:
        """Ping the node this session was opened against,
        Redis PING: no message answers ``"PONG"`` under
        ``ping``, a message answers the message back
        verbatim. Node-local, like ``info`` / ``role``: a
        follower answers for itself and never redirects,
        so this proves that node is up, not that it leads
        or can commit. The reply also carries ``node_id``,
        ``raft_role``, ``term``, ``leader_id``, and
        ``removed``. Nothing is appended, no request id is
        spent, and the watermarks do not move; a non-string
        message is answered locally. Not a pipeline op:
        the pipeline carries writes only."""
        error = _validate_ping_echo_args("ping", message)
        if error is not None:
            return error
        msg: dict = {"type": "client", "op": "ping"}
        if message is not None:
            msg["message"] = message
        return request(self.node_addr, msg, pool=self._pooled)

    def echo(self, message) -> dict:
        """Echo ``message`` back from the node this session
        was opened against, Redis ECHO: the reply carries
        it verbatim under ``echo``, plus ``node_id``,
        ``raft_role``, ``term``, ``leader_id``, and
        ``removed``. Node-local like ``ping`` — a follower
        answers for itself, proving liveness only, not
        leadership. The message is required (an empty
        string counts); a missing or non-string one is
        answered locally. Nothing is appended, no request
        id is spent, and the watermarks do not move. Not a
        pipeline op: the pipeline carries writes only."""
        error = _validate_ping_echo_args("echo", message)
        if error is not None:
            return error
        return request(self.node_addr,
                       {"type": "client", "op": "echo",
                        "message": message},
                       pool=self._pooled)

    def time(self) -> dict:
        """Ask the node this session was opened against for
        its wall clock, Redis TIME: the reply carries
        ``time`` as ``[unix seconds, microseconds]`` (both
        integers), plus ``node_id``, ``raft_role``, ``term``,
        ``leader_id``, and ``removed``. Node-local, like
        ``ping`` / ``role``: a follower answers with its own
        clock and never redirects, so open a session per node
        to compare clocks and spot skew between replicas.
        Nothing is appended, no request id is spent, and the
        watermarks do not move. Not a pipeline op: the
        pipeline carries writes only."""
        return request(self.node_addr,
                       {"type": "client", "op": "time"},
                       pool=self._pooled)

    def lastsave(self) -> dict:
        """Ask the node this session was opened against when
        it last successfully wrote its snapshot, Redis
        LASTSAVE: the reply carries ``lastsave`` as Unix
        seconds, or None when that node has never written a
        snapshot (no fabricated start time), plus
        ``snapshot_index``, ``snapshot_term``,
        ``durable_index``, ``node_id``, ``raft_role``,
        ``term``, ``leader_id``, and ``removed``. Node-local,
        like ``time`` / ``ping``: a follower answers for its
        own snapshot and never redirects, so open a session
        per node to compare compaction freshness. Writes
        after the snapshot sit in the fsynced log, so an old
        LASTSAVE is compaction lag, not data at risk.
        Nothing is appended, no snapshot is triggered, no
        request id is spent, and the watermarks do not move.
        Not a pipeline op: the pipeline carries writes
        only."""
        return request(self.node_addr,
                       {"type": "client", "op": "lastsave"},
                       pool=self._pooled)

    def latency_latest(self) -> dict:
        """Ask the node this session was opened against for
        its per-op latency table, Redis LATENCY LATEST: the
        reply carries ``latency_latest`` — per op that node
        has handled, sorted by name, lifetime ``calls`` /
        ``failed_calls`` / ``avg_us`` / ``max_us`` /
        ``last_us`` handler microseconds plus ``p50_us`` /
        ``p95_us`` / ``p99_us`` nearest-rank percentiles over
        only the retained recent samples (``samples`` says
        how many, at most 16, so p95/p99 land on the window
        maximum — a recent-window tail, not a lifetime
        one) and ``histogram_p50_us`` / ``histogram_p95_us``
        / ``histogram_p99_us``, the lifetime histogram
        percentiles as bucket upper bounds (None past the
        last bound), so a tail that left the window is
        still quoted beside it, plus ``errors``, the
        per-op errorstats kind counts (sorted by kind,
        empty when nothing non-ok; wider than
        ``failed_calls`` — redirects, timeouts, and
        apply-time failures count there without counting
        as failed calls).
        Node-local, like ``info``: a follower reports its own
        handler times and never redirects, so open a session
        per node to compare replicas. The call itself is
        recorded after its reply, so a fresh node answers
        empty. Nothing is appended, no request id is spent,
        and the watermarks do not move. Not a pipeline op:
        the pipeline carries writes only."""
        return request(self.node_addr,
                       {"type": "client", "op": "latency",
                        "sub": "LATEST"},
                       pool=self._pooled)

    def latency_reset(self, events=None) -> dict:
        """Clear the per-op latency table on the node this
        session was opened against, Redis LATENCY RESET:
        every op, or only the named ``events`` (one op name
        or a list, matched case-insensitively; an unknown
        name resets nothing). The reply carries
        ``latency_reset``, how many op entries were cleared.
        Node-local, like ``latency_latest``: only that node's
        table clears, never a replica's. The reset itself is
        recorded after its reply, so it leaves its own
        ``latency`` entry behind. Nothing is appended, no
        request id is spent, and the watermarks do not move;
        bad arguments are answered locally. Not a pipeline
        op: the pipeline carries writes only."""
        error, normalized = _validate_latency_events(events)
        if error is not None:
            return error
        msg: dict = {"type": "client", "op": "latency",
                     "sub": "RESET"}
        if normalized:
            msg["events"] = normalized
        return request(self.node_addr, msg, pool=self._pooled)

    def latency_doctor(self) -> dict:
        """Ask the node this session was opened against for
        latency advice over its per-op table, Redis LATENCY
        DOCTOR: the reply carries ``latency_doctor`` — text
        naming, with the LATEST figures quoted (lifetime
        histogram percentiles included), a slowest recent
        p50 at or above 10ms, a tail spike (window maximum
        at or above both 10ms and ten times the p50), a
        lifetime histogram tail over at least 100 calls
        that the recent window may have forgotten, a
        failed-call share worth reporting (at
        least five failures and a tenth of all calls,
        naming the dominant errorstats kind — redirects,
        timeouts, client errors, and apply-time failures
        split apart — or a non-ok outcome share clearing
        the same floor on a kind that is not a failed
        call), or an ``unknown`` bucket of malformed
        or invented op names — or a no-issue answer quoting
        the slowest p50, the failed share, and the slowest
        lifetime histogram p99, and an empty table examined
        honestly. Node-local, like
        ``latency_latest``: a follower diagnoses its own
        handler times and never redirects. The call itself
        is recorded after its reply, so a fresh node
        examines an empty table. Nothing is appended, no
        request id is spent, and the watermarks do not
        move. Not a pipeline op: the pipeline carries
        writes only."""
        return request(self.node_addr,
                       {"type": "client", "op": "latency",
                        "sub": "DOCTOR"},
                       pool=self._pooled)

    def latency_history(self, events=None) -> dict:
        """Ask the node this session was opened against for
        its retained slow calls, Redis LATENCY HISTORY:
        the reply carries ``latency_history`` — timestamped
        calls at or above 10ms handler time, oldest first,
        at most 128 retained, each ``{"op", "at",
        "elapsed_us", "failed", "error_kind"}`` with ``at``
        in Unix seconds and ``error_kind`` that call's own
        errorstats kind (None for an ok slow call; wider
        than ``failed`` — a slow redirect or apply-time
        failure names its kind without being a failed
        call) — every op, or only the named ``events``
        (one op name or a list, matched case-insensitively;
        an unknown name matches nothing), plus since
        v0.192.0 ``latency_history_errors``, the
        error-kind total over exactly the filtered
        entries beside them (sorted by kind, empty when
        ok-only, wider than the ``failed`` flags,
        agreeing with GRAPH's top-level ``errors``),
        since v0.193.0 ``latency_history_failed_calls``,
        how many of exactly the filtered entries
        actually failed (0 when ok-only, narrower than
        the kind total, agreeing with GRAPH's top-level
        ``failed_calls``), since v0.194.0
        ``latency_history_peak_us``, the peak handler
        time over exactly the filtered entries (0 when
        empty, agreeing with GRAPH's ``peak_us``), since
        v0.195.0 ``latency_history_from_at`` /
        ``latency_history_to_at``, the retained span of
        exactly the filtered entries in Unix seconds
        (both None when empty, agreeing with GRAPH's
        ``from_at`` / ``to_at``), since v0.196.0
        ``latency_history_count``, how many entries
        exactly the filtered view retains (0 when
        empty, agreeing with GRAPH's ``count``), since
        v0.197.0 ``latency_history_total_us``, the
        summed handler time over exactly the filtered
        entries (0 when empty), and
        the threshold and cap. An empty history means no slow
        call is retained on that node, not that none ever
        happened: fast calls never enter the ring, older
        slow ones fall off it, and LATENCY RESET clears it.
        Node-local, like ``latency_latest``: a follower
        reports its own slow calls and never redirects, so
        open a session per node to compare when replicas
        stalled. The call itself is recorded after its
        reply, so a fresh node answers empty. Nothing is
        appended, no request id is spent, and the
        watermarks do not move; bad arguments are answered
        locally. Not a pipeline op: the pipeline carries
        writes only."""
        error, normalized = _validate_latency_events(events)
        if error is not None:
            return error
        msg: dict = {"type": "client", "op": "latency",
                     "sub": "HISTORY"}
        if normalized:
            msg["events"] = normalized
        return request(self.node_addr, msg, pool=self._pooled)

    def latency_graph(self, events=None) -> dict:
        """Ask the node this session was opened against for
        a sparkline of its retained slow calls, Redis
        LATENCY GRAPH: the reply carries ``latency_graph``
        — the HISTORY ring (calls at or above 10ms handler
        time, at most 128 retained) bucketed by time into
        at most 32 equal-width buckets from the earliest
        to the latest retained stamp, ``sparkline`` one
        ASCII character per bucket (a space where no slow
        call is retained, otherwise scaled by the bucket's
        peak against the ring's ``peak_us``, so the shape
        is relative, not absolute), with exact per-bucket
        ``count`` / ``max_us`` / ``errors`` (since
        v0.188.0 the sorted per-kind errorstats counts of
        that bucket's retained calls, empty when ok-only,
        so a slow stretch says whether it was redirects,
        timeouts, or real failures) / ``failed_calls``
        (since v0.189.0 how many of that bucket's retained
        calls were actual failures, narrower than the
        wider ``errors`` total), ``count`` beside a
        top-level ``failed_calls`` total (since v0.190.0
        how many of the retained slow calls failed, the
        per-bucket sum without summing buckets) beside a
        top-level ``errors`` kind total (since v0.191.0
        the sorted per-kind counts summed over the
        filtered ring, empty when ok-only, wider than
        ``failed_calls``),
        ``from_at`` /
        ``to_at``, ``bucket_seconds``, and the threshold
        and cap alongside — every op, or only the named
        ``events`` (one op name or a list, matched
        case-insensitively; an unknown name matches
        nothing). An empty sparkline means no slow call
        is retained on that node, not that none ever
        happened. Node-local, like ``latency_history``: a
        follower graphs its own slow calls and never
        redirects. The call itself is recorded after its
        reply, so a fresh node answers empty. Nothing is
        appended, no request id is spent, and the
        watermarks do not move; bad arguments are answered
        locally. Not a pipeline op: the pipeline carries
        writes only."""
        error, normalized = _validate_latency_events(events)
        if error is not None:
            return error
        msg: dict = {"type": "client", "op": "latency",
                     "sub": "GRAPH"}
        if normalized:
            msg["events"] = normalized
        return request(self.node_addr, msg, pool=self._pooled)

    def bgsave(self) -> dict:
        """Ask the node this session was opened against to
        snapshot its applied state in the background, Redis
        BGSAVE: the reply carries ``bgsave`` as
        ``"Background saving started"`` and returns before
        the write lands, plus the pre-save
        ``snapshot_index``, ``last_applied``,
        ``durable_index``, ``node_id``, ``raft_role``,
        ``term``, ``leader_id``, and ``removed``. Node-local,
        like ``lastsave`` / ``time``: a follower snapshots
        its own disk and never redirects, so open a session
        per node to compact each replica. A second BGSAVE
        while one runs is an error and starts nothing.
        Observe completion through ``lastsave()`` (the stamp
        moves only when the snapshot lands) and INFO's
        ``rdb_bgsave_in_progress`` /
        ``rdb_last_bgsave_status``. Nothing is appended, no
        request id is spent, and the watermarks do not move.
        Not a pipeline op: the pipeline carries writes
        only."""
        return request(self.node_addr,
                       {"type": "client", "op": "bgsave"},
                       pool=self._pooled)

    def save(self) -> dict:
        """Ask the node this session was opened against to
        snapshot its applied state synchronously, Redis
        SAVE: the reply carries ``save`` as ``"OK"`` and
        comes back only once snapshot.json has landed on
        that node, plus the post-save ``snapshot_index``,
        ``snapshot_term``, ``last_applied``, the new
        ``lastsave`` stamp, ``durable_index``, ``node_id``,
        ``raft_role``, ``term``, ``leader_id``, and
        ``removed`` — an ok reply is proof the snapshot is
        on disk, no ``lastsave()`` polling needed, unlike
        ``bgsave()``. Node-local, like ``bgsave()`` /
        ``lastsave()``: a follower snapshots its own disk
        and never redirects, so open a session per node to
        compact each replica. A failed write is an error
        reply and leaves the previous snapshot standing;
        SAVE does not move INFO's BGSAVE status fields.
        Nothing is appended, no request id is spent, and
        the watermarks do not move. Not a pipeline op: the
        pipeline carries writes only."""
        return request(self.node_addr,
                       {"type": "client", "op": "save"},
                       pool=self._pooled)

    def bgrewriteaof(self) -> dict:
        """Ask the node this session was opened against to
        rewrite its log.jsonl in the background, Redis
        BGREWRITEAOF: the reply carries ``bgrewriteaof`` as
        ``"Background append only file rewriting started"``
        and returns before the write lands, plus the
        pre-rewrite ``snapshot_index``, ``log_length``,
        ``aof_current_size``, ``last_applied``,
        ``durable_index``, ``node_id``, ``raft_role``,
        ``term``, ``leader_id``, and ``removed``. The
        rewrite drops entries a snapshot already covers
        that still sit in the file; it is not a snapshot,
        so ``snapshot_index`` and LASTSAVE do not move, and
        entries no snapshot covers stay — BGSAVE / SAVE are
        how coverage advances. Node-local, like ``bgsave``
        / ``save``: a follower rewrites its own disk and
        never redirects, so open a session per node to
        rewrite each replica. A second BGREWRITEAOF while
        one runs is an error and starts nothing. Observe
        completion through INFO's
        ``aof_rewrite_in_progress`` /
        ``aof_last_bgrewrite_status`` / ``aof_current_size``.
        Nothing is appended, no request id is spent, and
        the watermarks do not move. Not a pipeline op: the
        pipeline carries writes only."""
        return request(self.node_addr,
                       {"type": "client", "op": "bgrewriteaof"},
                       pool=self._pooled)

    def lmove(self, source: str, destination: str,
              wherefrom: str = "LEFT",
              whereto: str = "LEFT") -> dict:
        """Atomically move one element from the list at
        ``source`` to the list at ``destination``, Redis
        LMOVE: pop from the head (``wherefrom="LEFT"``, the
        default) or tail (``"RIGHT"``) of the source and push
        onto the head (``whereto="LEFT"``, the default) or
        tail (``"RIGHT"``) of the destination, matched
        case-insensitively. The reply carries ``lmove`` — the
        element moved, or None when the source does not
        exist, in which case nothing changes and the
        destination is not created. Moving within one key
        rotates it (head to tail or tail to head;
        LEFT-to-LEFT leaves it as it was) and keeps its
        deadline; taking the source's last element deletes
        the source, deadline and all, while a source that
        keeps elements and a destination that already
        existed keep theirs. Decided at apply time, so a
        retry with the same session id returns the first
        attempt's element instead of moving the next one. A
        non-list source — or, when there is an element to
        move, a non-list destination — fails with
        ``lmove_failed`` / ``wrongtype`` writing nothing.
        Bad directions are answered locally and never go on
        the wire. The write watermark advances from the
        reply's index, like any other write — a failed one
        too, since it still committed its entry."""
        for field, where in (("wherefrom", wherefrom),
                             ("whereto", whereto)):
            if (not isinstance(where, str)
                    or where.upper() not in ("LEFT", "RIGHT")):
                return {"type": "client_response",
                        "status": "error",
                        "error": f"lmove {field} must be "
                                 "LEFT or RIGHT"}
        return self._write({"type": "client", "op": "lmove",
                            "key": source,
                            "destination": destination,
                            "wherefrom": wherefrom.upper(),
                            "whereto": whereto.upper()})

    def blmove(self, source: str, destination: str,
               timeout: float = 0, wherefrom: str = "LEFT",
               whereto: str = "LEFT") -> dict:
        """Blocking move of one element from the list at
        ``source`` to the list at ``destination``, Redis
        BLMOVE: like ``lmove``, but when the source is
        missing/empty the leader waits up to ``timeout``
        seconds (0 waits up to the server's 25s cap) for an
        element to land on it, then moves it — head
        (``wherefrom="LEFT"``, the default) or tail
        (``"RIGHT"``) of the source onto the head
        (``whereto="LEFT"``, the default) or tail
        (``"RIGHT"``) of the destination, matched
        case-insensitively. The reply carries ``blmove`` —
        the element moved, or None when the wait expired
        with the source still empty (the destination is
        not created then) — plus ``timed_out`` saying
        which. A non-list source fails at once with
        ``blmove_failed`` / ``wrongtype`` instead of
        waiting; a non-list destination fails the same way
        once there is an element to move, writing nothing.
        Moving within one key rotates it and keeps its
        deadline; taking the source's last element deletes
        the source, deadline and all. The move is decided
        at apply time, so a retry with the same session id
        returns the first attempt's element without waiting
        again; bad arguments are answered locally and never
        go on the wire. Goes one-shot, not over a pooled
        connection, so the wait never pins one — and it is
        not a pipeline op, like ``blmpop``."""
        error = _validate_blmove_args(source, destination,
                                      timeout, wherefrom,
                                      whereto)
        if error is not None:
            return error
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        return self._write({"type": "client", "op": "blmove",
                            "key": source,
                            "destination": destination,
                            "timeout": float(timeout),
                            "wherefrom": wherefrom.upper(),
                            "whereto": whereto.upper()},
                           timeout=wait + 10.0, pooled=False)

    def llen(self, key: str) -> dict:
        """Ask for the number of elements in the list at ``key``,
        Redis LLEN: 0 when the key does not exist, and a client
        error — not a count — when the key holds anything but a
        list. It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a length queried after your own push
        counts the elements that push added, and a later read
        never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "llen", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def sadd(self, key: str, members: list[str]) -> dict:
        """Add ``members`` to the set at ``key``, Redis SADD:
        the reply carries ``sadd`` — how many members were not
        already present (a repeat in one call counts once). A
        missing key is created. The outcome is decided at
        apply time, so a retry with the same session id
        returns the first attempt's count, and a successful
        add keeps the key's TTL deadline, like an hset. A
        non-set value fails with ``sadd_failed`` / ``wrongtype``.
        The write watermark advances from the reply's index,
        like any other write."""
        return self._write({"type": "client", "op": "sadd",
                            "key": key,
                            "members": list(members)})

    def smembers(self, key: str) -> dict:
        """Ask for every member of the set at ``key``, sorted,
        Redis SMEMBERS: the reply carries ``members`` — an
        empty list when the key does not exist, and a client
        error when it holds anything but a set. It rides the
        same ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        ``read_index``: a query after your own sadd shows the
        members that sadd added."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "smembers",
                     "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def srem(self, key: str, members: list[str]) -> dict:
        """Remove ``members`` from the set at ``key``, Redis
        SREM: the reply carries ``srem`` — how many were
        actually present (a repeat counts once). A missing key
        answers 0; removing the last member deletes the key.
        Decided at apply time, so a retry returns the first
        attempt's count. A non-set value fails with
        ``srem_failed`` / ``wrongtype``."""
        return self._write({"type": "client", "op": "srem",
                            "key": key,
                            "members": list(members)})

    def scard(self, key: str) -> dict:
        """Ask for the size of the set at ``key``, Redis SCARD:
        the reply carries ``scard`` — 0 when the key does not
        exist, a client error when it holds anything but a
        set. Same ReadIndex path and session watermark as
        ``smembers``."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "scard",
                     "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def sismember(self, key: str, member: str) -> dict:
        """Ask whether ``member`` is in the set at ``key``,
        Redis SISMEMBER: the reply carries ``sismember`` — 1
        when it is, 0 when the key or member is absent, a
        client error when the key holds anything but a set.
        Same ReadIndex path and session watermark as
        ``smembers``."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "sismember",
                     "key": key, "member": member,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def _set_algebra_read(self, op: str,
                          keys: list[str]) -> dict:
        """Ask for the intersection / union / difference of the
        sets at ``keys``, sorted — Redis SINTER / SUNION /
        SDIFF, by ``op``: the reply carries ``members``. A
        missing source counts as an empty set, and a source
        holding anything but a set is a client error, not a
        list. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from ``read_index``: a query after your
        own sadd shows the members that sadd added. An empty
        list is a client error — the server rejects it — so
        this returns the error response instead of sending it."""
        if not keys:
            return {"type": "client_response", "status": "error",
                    "error": f"{op} takes a list of 1-1000 keys"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": op,
                     "keys": list(keys),
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def sinter(self, keys: list[str]) -> dict:
        """Members present in every set at ``keys``, sorted —
        Redis SINTER. See _set_algebra_read."""
        return self._set_algebra_read("sinter", keys)

    def sunion(self, keys: list[str]) -> dict:
        """Members present in any set at ``keys``, sorted —
        Redis SUNION. See _set_algebra_read."""
        return self._set_algebra_read("sunion", keys)

    def sdiff(self, keys: list[str]) -> dict:
        """Members of the first set at ``keys`` held by no
        later source, sorted — Redis SDIFF. See
        _set_algebra_read."""
        return self._set_algebra_read("sdiff", keys)

    def _set_algebra_store(self, op: str, dest: str,
                           keys: list[str]) -> dict:
        """Store the intersection / union / difference of the
        sets at ``keys`` at ``dest`` — Redis SINTERSTORE /
        SUNIONSTORE / SDIFFSTORE, by ``op``: the reply carries
        the op name, the number of members in the stored set
        (0 with ``deleted`` set when an empty result took the
        destination with it). A missing source counts as an
        empty set, the destination may be one of its own
        sources, and whatever kind the destination held is
        replaced with its TTL deadline cleared, like a fresh
        set. Decided at apply time, so a retry with the same
        session id returns the first attempt's count. A
        non-set source fails with ``<op>_failed`` /
        ``wrongtype`` writing nothing; that failure still
        committed its entry, so it advances the write
        watermark like a success."""
        return self._write({"type": "client", "op": op,
                            "key": dest, "keys": list(keys)})

    def sinterstore(self, dest: str, keys: list[str]) -> dict:
        """Store the members present in every set at ``keys``
        at ``dest`` — Redis SINTERSTORE. See
        _set_algebra_store."""
        return self._set_algebra_store("sinterstore", dest, keys)

    def sunionstore(self, dest: str, keys: list[str]) -> dict:
        """Store the members present in any set at ``keys`` at
        ``dest`` — Redis SUNIONSTORE. See _set_algebra_store."""
        return self._set_algebra_store("sunionstore", dest, keys)

    def sdiffstore(self, dest: str, keys: list[str]) -> dict:
        """Store the members of the first set at ``keys`` held
        by no later source at ``dest`` — Redis SDIFFSTORE.
        See _set_algebra_store."""
        return self._set_algebra_store("sdiffstore", dest, keys)

    def spop(self, key: str,
             count: int | None = None) -> dict:
        """Remove and return random member(s) of the set at
        ``key``, Redis SPOP: without ``count`` the reply carries
        ``spop`` — one member, or None when the key does not
        exist; with a count (0 or more) it carries the list of
        up to that many distinct members, an empty list for a
        missing key or a count of 0, and a count past the set's
        size pops the whole set. Popping the last member
        deletes the key, deadline and all; a pop that leaves
        members behind keeps the deadline, like an srem. The
        leader fixes the draw's seed in the log entry, so every
        replica pops the same members and a retry with the same
        session id returns the first attempt's members instead
        of popping more. A non-set value fails with
        ``spop_failed`` / ``wrongtype``. The write watermark
        advances from the reply's index, like any other write —
        a missing-key pop too, since it still committed its
        entry."""
        msg: dict = {"type": "client", "op": "spop", "key": key}
        if count is not None:
            msg["count"] = count
        return self._write(msg)

    def smove(self, source: str, destination: str,
              member: str) -> dict:
        """Move ``member`` from the set at ``source`` to the
        set at ``destination``, Redis SMOVE: the reply carries
        ``smove`` — 1 when the member was in the source (and
        now is in the destination, created if it did not
        exist), 0 when the source does not exist or does not
        hold the member, in which case nothing changes.
        Moving within one key answers 1 and changes nothing.
        Removing the source's last member deletes the source,
        deadline and all; a source that keeps members keeps
        its deadline, as does a destination that already
        existed. The outcome is decided at apply time, so a
        retry with the same session id returns the first
        attempt's 1 instead of moving a member a later write
        put back. A non-set source — or, when the member is
        present, a non-set destination — fails with
        ``smove_failed`` / ``wrongtype`` writing nothing. The
        write watermark advances from the reply's index, like
        any other write."""
        return self._write({"type": "client", "op": "smove",
                            "key": source,
                            "destination": destination,
                            "member": member})

    def srandmember(self, key: str,
                    count: int | None = None) -> dict:
        """Draw random member(s) of the set at ``key`` without
        removing them, Redis SRANDMEMBER: one member in the
        ``member`` field with no ``count`` (None when the key
        does not exist), or a list in ``members`` with one — a
        positive count draws distinct members, at most the size
        of the set, a negative count draws with replacement,
        and 0 draws []. A non-set value is a client error, not
        a member. Same ReadIndex path and session watermark as
        ``smembers``: a draw after your own sadd draws from the
        members that sadd added. The draw happens at serve
        time, so two identical calls may answer different
        members, exactly as in Redis."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "srandmember",
                     "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if count is not None:
            msg["count"] = count
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def rpop(self, key: str, count: int | None = None) -> dict:
        """Remove and return the tail element(s) of the list at
        ``key``, Redis RPOP: without ``count`` the reply carries
        ``rpop`` — the tail element, or None when the key does
        not exist; with a count (0 or more) it carries the list
        of up to that many tail elements, tail first, an empty
        list for a missing key or a count of 0. Popping the last
        element deletes the key, deadline and all; a pop that
        leaves elements behind keeps the deadline, like an
        lpush. The outcome is decided at apply time, at the
        entry's position in the log, so a retry with the same
        session id returns the first attempt's element instead
        of popping the next one. A non-list value fails with
        ``rpop_failed`` and reason ``wrongtype`` instead of
        writing. The write watermark advances from the reply's
        index, like any other write — a missing-key pop too,
        since it still committed its entry."""
        msg: dict = {"type": "client", "op": "rpop", "key": key}
        if count is not None:
            msg["count"] = count
        return self._write(msg)

    def lindex(self, key: str, index: int) -> dict:
        """Ask for the element at ``index`` in the list at
        ``key``, Redis LINDEX: 0 is the head, -1 the tail,
        negative indexes count back from the tail, and the
        reply carries ``lindex`` — None when the key does not
        exist or the index is out of range, and a client
        error — not an element — when the key holds anything
        but a list. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: an element queried
        after your own push is the element that push placed,
        and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "lindex", "key": key,
                     "index": index,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def lpos(self, key: str, element: str, rank: int = 1,
             count: int | None = None,
             maxlen: int = 0) -> dict:
        """Ask for the position of ``element`` in the list at
        ``key``, Redis LPOS: the reply carries ``lpos`` — the
        zero-based index of the ``rank``-th match (1 the first
        from the head, a negative rank searching from the
        tail), None when the key does not exist or nothing
        matches; with ``count`` given it carries a list of up
        to that many indexes in search order instead (0 for
        all of them, descending for a negative rank), an
        empty list when nothing matches. ``maxlen`` caps how
        many elements are compared (0 scans the whole list).
        A client error — not a position — when the key holds
        anything but a list, or an option is bad (a zero rank,
        a negative count or maxlen). It rides the same
        ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark
        from the reply's ``read_index`` exactly the same way:
        a position queried after your own push finds the
        element that push placed, and a later read never goes
        backwards past it. Not a pipeline op, since the
        pipeline carries writes only, like lindex."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "lpos", "key": key,
                     "element": element, "rank": rank,
                     "maxlen": maxlen,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if count is not None:
            msg["count"] = count
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def lrem(self, key: str, count: int, element: str) -> dict:
        """Remove occurrences of ``element`` from the list at
        ``key``, Redis LREM: ``count`` > 0 removes up to that
        many scanning from the head, ``count`` < 0 up to that
        many from the tail, ``count`` == 0 every occurrence.
        The reply carries ``lrem`` — how many were removed, 0
        for a missing key or no match. Removing the last
        element deletes the key, deadline and all; a removal
        leaving elements keeps the deadline. Decided at apply
        time, so a retry with the same session id returns the
        first count instead of removing more. A non-list value
        fails ``lrem_failed``/``wrongtype``. The write
        watermark advances like any other write."""
        return self._write({"type": "client", "op": "lrem",
                            "key": key, "count": count,
                            "element": element})

    def lset(self, key: str, index: int, element: str) -> dict:
        """Replace the element at ``index`` in the list at
        ``key``, Redis LSET: 0 is the head, -1 the tail. The
        reply carries ``lset`` 1 on success and keeps the
        key's deadline. A missing key fails
        ``lset_failed``/``no_such_key``, an out-of-range index
        ``index_out_of_range``, a non-list value
        ``wrongtype`` — all writing nothing, decided at apply
        time so a dedup retry returns the first outcome. The
        write watermark advances like any other write."""
        return self._write({"type": "client", "op": "lset",
                            "key": key, "index": index,
                            "element": element})

    def ltrim(self, key: str, start: int, stop: int) -> dict:
        """Keep only the inclusive ``start``..``stop`` slice of
        the list at ``key``, Redis LTRIM: negative indexes
        count back from the tail and indexes past either end
        clamp, as LRANGE normalizes them. The reply carries
        ``ltrim`` — the length left, 0 for a missing key (a
        no-op) or a range keeping nothing — and ``removed``.
        Trimming everything deletes the key, deadline and all;
        a trim leaving elements keeps the deadline; keeping
        the whole list changes nothing. Decided at apply time,
        so a retry with the same session id returns the first
        length instead of trimming again. A non-list value
        fails ``ltrim_failed``/``wrongtype``. The write
        watermark advances like any other write."""
        return self._write({"type": "client", "op": "ltrim",
                            "key": key, "start": start,
                            "stop": stop})

    def linsert(self, key: str, position: str, pivot: str,
                element: str) -> dict:
        """Insert ``element`` BEFORE or AFTER the first
        occurrence of ``pivot`` in the list at ``key``, Redis
        LINSERT (position matched case-insensitively). The
        reply carries ``linsert`` — the length after
        inserting, 0 for a missing key (a no-op creating
        nothing), -1 when the pivot is not in the list. A
        successful insert keeps the deadline. Decided at
        apply time, so a retry with the same session id
        returns the first length instead of inserting a
        second copy. A non-list value fails
        ``linsert_failed``/``wrongtype``. The write watermark
        advances like any other write."""
        return self._write({"type": "client", "op": "linsert",
                            "key": key, "position": position,
                            "pivot": pivot, "element": element})

    def hget(self, key: str, field: str) -> dict:
        """Ask for the value of ``field`` in the hash at ``key``,
        Redis HGET: None when the key does not exist or the field
        is not set, and a client error — not a field — when the key
        holds a plain string. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a field query after
        your own write sees the field that write set, and a later
        read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hget", "key": key,
                     "field": field,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hgetall(self, key: str) -> dict:
        """Ask for every field and value in the hash at ``key``,
        Redis HGETALL: an empty dict when the key does not exist,
        and a client error — not a field map — when the key holds
        a plain string. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a field map queried
        after your own write shows the fields that write set,
        and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hgetall", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hlen(self, key: str) -> dict:
        """Ask for the number of fields in the hash at ``key``,
        Redis HLEN: 0 when the key does not exist, and a client
        error — not a count — when the key holds a plain string.
        It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a length queried after your own write
        counts the fields that write set, and a later read
        never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hlen", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hexists(self, key: str, field: str) -> dict:
        """Ask whether ``field`` is set in the hash at ``key``,
        Redis HEXISTS: 1 when it is, 0 when the key does not
        exist or the field is not set, and a client error — not
        a 0 — when the key holds a plain string. It rides the
        same ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way: a
        presence query after your own write sees the field
        that write set, and a later read never goes backwards
        past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hexists", "key": key,
                     "field": field,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hkeys(self, key: str) -> dict:
        """Ask for every field name in the hash at ``key``,
        Redis HKEYS: the field names, sorted, an empty list
        when the key does not exist, and a client error — not
        a list — when the key holds a plain string. It rides
        the same ReadIndex path as ``get``, so it carries the
        same session watermark and advances the read watermark
        from the reply's ``read_index`` exactly the same way:
        a field list queried after your own write shows the
        fields that write set, and a later read never goes
        backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hkeys", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hvals(self, key: str) -> dict:
        """Ask for every field value in the hash at ``key``,
        Redis HVALS: the values, in sorted field order, an
        empty list when the key does not exist, and a client
        error — not a list — when the key holds a plain
        string. The values are aligned with ``hkeys`` — the
        value at position i is the value of the field at
        position i in the sorted field list. It rides the same
        ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way: a
        value list queried after your own write shows the
        values that write set, and a later read never goes
        backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hvals", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hmget(self, key: str, fields: list[str]) -> dict:
        """Ask for the values of ``fields`` in the hash at
        ``key``, Redis HMGET: one value per requested field,
        aligned with the request — None in a position whose
        field is not set, and None in every position when the
        key does not exist — and a client error — not a list —
        when the key holds a plain string. At most 1000 fields
        per call, like an hdel batch. It rides the same
        ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way: a
        value list queried after your own write shows the
        values that write set, and a later read never goes
        backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hmget", "key": key,
                     "fields": list(fields),
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hscan(self, key: str, cursor: int = 0,
              match: str | None = None, count: int = 10) -> dict:
        """Ask for one page of the hash at ``key``, Redis HSCAN:
        the [field, value] pairs from ``cursor`` on — at most
        ``count`` fields examined (a hint, like Redis's COUNT),
        filtered by the glob in ``match`` when one is given — and
        the next ``cursor`` to pass back, 0 when the scan is
        done. Start at cursor 0 and keep going until a reply
        answers cursor 0. A missing key answers cursor 0 with an
        empty page, and a plain string value is a client error —
        not a page. A bad cursor, match, or count never goes on
        the wire and returns the server's error shape instead.
        It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the read
        watermark from the reply's ``read_index`` exactly the
        same way: a page queried after your own write shows the
        fields that write set, and a later read never goes
        backwards past it."""
        if not isinstance(cursor, int) or isinstance(cursor, bool) \
                or cursor < 0:
            return {"type": "client_response", "status": "error",
                    "error": "hscan cursor must be a "
                             "non-negative integer"}
        if match is not None and not isinstance(match, str):
            return {"type": "client_response", "status": "error",
                    "error": "hscan match must be a string"}
        if not isinstance(count, int) or isinstance(count, bool) \
                or count < 1 or count > 1000:
            return {"type": "client_response", "status": "error",
                    "error": "hscan count must be an integer "
                             "between 1 and 1000"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "hscan", "key": key,
                     "cursor": cursor, "count": count,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if match is not None:
            msg["match"] = match
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def hscan_all(self, key: str, match: str | None = None,
                  count: int = 10) -> dict:
        """Read every field of the hash at ``key`` by paging
        through the ``hscan`` RPC: each page fetches at most
        ``count`` fields examined, then resumes from the page's
        ``cursor`` until a page answers cursor 0. The reply is
        one merged ``hscan`` response — every [field, value]
        pair in sorted field order, ``cursor`` 0 — plus
        ``pages``, how many RPCs the walk took, and the
        ``read_index`` / ``read_term`` of the last page. Each
        page is linearizable on its own, but the walk as a whole
        is not a snapshot: a field written or deleted mid-walk
        can be missed or appear once the cursor has passed it.
        An error on any page stops the walk and returns that
        error response instead of a partial list."""
        all_pairs: list[list[str]] = []
        cursor = 0
        pages = 0
        last_resp: dict = {}
        while True:
            resp = self.hscan(key, cursor=cursor, match=match,
                              count=count)
            if resp.get("status") != "ok":
                return resp
            pages += 1
            all_pairs.extend(resp.get("pairs") or [])
            last_resp = resp
            cursor = resp.get("cursor")
            if cursor == 0:
                break
            if not isinstance(cursor, int):
                # A page that ends the scan any other way cannot
                # be resumed — treat it as a server bug, not a
                # partial answer.
                return {"type": "client_response", "status": "error",
                        "error": "hscan page returned a "
                                 "non-integer cursor"}
        last_resp = dict(last_resp)
        last_resp["pairs"] = all_pairs
        last_resp["pages"] = pages
        return last_resp

    def zadd(self, key: str, members: dict[str, float]) -> dict:
        """Add ``members`` — a dict of member to score — to the
        sorted set at ``key``, Redis ZADD: a missing key is
        created as an empty sorted set, and the reply carries
        ``zadd`` — the number of members that did not exist
        before (a member whose score is updated is not counted).
        The outcome is decided at apply time, at the entry's
        position in the log, so a retry with the same session id
        returns the first attempt's count instead of adding
        twice, and a successful zadd keeps the key's TTL deadline,
        like a CAS. A plain string value fails with
        ``zadd_failed`` and reason ``wrongtype`` instead of
        writing. A successful zadd advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "zadd",
                            "key": key,
                            "pairs": [[m, s]
                                      for m, s in members.items()]})

    def zrem(self, key: str, *members: str) -> dict:
        """Delete ``members`` from the sorted set at ``key``,
        Redis ZREM: the reply carries ``zrem`` — the number of
        members actually removed (a missing key or a missing
        member counts 0, and removing the last member deletes
        the key outright). The outcome is decided at apply time,
        at the entry's position in the log, so a retry with the
        same session id returns the first attempt's count
        instead of deleting twice, and a zrem that leaves
        members behind keeps the key's TTL deadline, like a
        zadd. A plain string value fails with ``zrem_failed``
        and reason ``wrongtype`` instead of writing. A
        successful zrem advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "zrem",
                            "key": key, "members": list(members)})

    def zremrangebyscore(self, key: str, min_score="-inf",
                         max_score="+inf") -> dict:
        """Delete the members of the sorted set at ``key`` whose
        scores fall in [``min_score``, ``max_score``], Redis
        ZREMRANGEBYSCORE: the reply carries
        ``zremrangebyscore`` — the number of members actually
        removed (a missing key or a range matching nothing
        counts 0, and removing the last member deletes the key
        outright). The bounds are numbers or Redis bound
        strings: "-inf" / "+inf" for the ends, "(N" for an
        exclusive bound just past N. The outcome is decided at
        apply time, at the entry's position in the log, so a
        retry with the same session id returns the first
        attempt's count instead of deleting twice, and a
        zremrangebyscore that leaves members behind keeps the
        key's TTL deadline, like a zrem. A plain string value
        fails with ``zremrangebyscore_failed`` and reason
        ``wrongtype`` instead of writing. A successful
        zremrangebyscore advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        return self._write({"type": "client",
                            "op": "zremrangebyscore",
                            "key": key, "min": min_score,
                            "max": max_score})

    def zremrangebyrank(self, key: str, start: int = 0,
                        stop: int = -1) -> dict:
        """Delete the members of the sorted set at ``key`` from
        ``start`` to ``stop`` inclusive, in score order — score
        first, member name second — Redis ZREMRANGEBYRANK: the
        reply carries ``zremrangebyrank`` — the number of
        members actually removed (a missing key or a range past
        the end counts 0, and removing the last member deletes
        the key outright). A negative index counts back from
        the end of the set, and an index past either end is
        clamped to the set, like zrange. The outcome is decided
        at apply time, at the entry's position in the log, so a
        retry with the same session id returns the first
        attempt's count instead of deleting twice, and a
        zremrangebyrank that leaves members behind keeps the
        key's TTL deadline, like a zrem. A plain string value
        fails with ``zremrangebyrank_failed`` and reason
        ``wrongtype`` instead of writing. A successful
        zremrangebyrank advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        return self._write({"type": "client",
                            "op": "zremrangebyrank",
                            "key": key, "start": start,
                            "stop": stop})

    def zremrangebylex(self, key: str, min_name: str = "-",
                       max_name: str = "+") -> dict:
        """Delete the members of the sorted set at ``key`` whose
        names fall in [``min_name``, ``max_name``], Redis
        ZREMRANGEBYLEX: the reply carries ``zremrangebylex`` —
        the number of members actually removed (a missing key or
        a range matching nothing counts 0, and removing the last
        member deletes the key outright). The bounds are Redis
        bound strings: "-" / "+" for the ends, "[name" for an
        inclusive bound at that member, "(name" for an exclusive
        bound just past it. The outcome is decided at apply
        time, at the entry's position in the log, so a retry with
        the same session id returns the first attempt's count
        instead of deleting twice, and a zremrangebylex that
        leaves members behind keeps the key's TTL deadline,
        like a zrem. A plain string value fails with
        ``zremrangebylex_failed`` and reason ``wrongtype``
        instead of writing. A successful zremrangebylex advances
        the write watermark from the reply's index, like any
        other write — and so does a failed one, since it still
        committed its entry."""
        return self._write({"type": "client",
                            "op": "zremrangebylex",
                            "key": key, "min": min_name,
                            "max": max_name})

    def zincrby(self, key: str, member: str,
                increment: float = 1.0) -> dict:
        """Add ``increment`` to ``member``'s score in the sorted
        set at ``key``, Redis ZINCRBY: the reply carries
        ``zincrby`` — the member's new score (a missing key is
        created as an empty sorted set and a missing member
        starts at 0, so the first zincrby creates the member at
        the increment). The outcome is decided at apply time, at
        the entry's exact position in the log, so a retry with
        the same session id returns the first attempt's score
        instead of adding twice, and a zincrby keeps the key's
        TTL deadline, like a zadd. A result that would not be
        finite fails with ``zincrby_failed`` and reason
        ``overflow`` and writes nothing, like an incrbyfloat,
        and a plain string value fails with ``zincrby_failed``
        and reason ``wrongtype`` instead of writing. A
        successful zincrby advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "zincrby",
                            "key": key, "member": member,
                            "increment": increment})

    def zpopmin(self, key: str, count: int = 1) -> dict:
        """Remove and return the lowest-scored members of the
        sorted set at ``key``, Redis ZPOPMIN: the reply carries
        ``zpopmin`` — the [member, score] pairs popped, lowest
        first, at most ``count`` of them (default 1), fewer when
        the set holds fewer (an empty list when the key does not
        exist, and popping the last member deletes the key
        outright). The outcome is decided at apply time, at the
        entry's exact position in the log, so a retry with the
        same session id returns the first attempt's pairs
        instead of popping twice, and a zpopmin that leaves
        members behind keeps the key's TTL deadline, like a
        zrem. A plain string value fails with ``zpopmin_failed``
        and reason ``wrongtype`` instead of writing. A
        successful zpopmin advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "zpopmin",
                            "key": key, "count": count})

    def zpopmax(self, key: str, count: int = 1) -> dict:
        """Remove and return the highest-scored members of the
        sorted set at ``key``, Redis ZPOPMAX: the reply carries
        ``zpopmax`` — the [member, score] pairs popped, highest
        first, at most ``count`` of them (default 1), fewer when
        the set holds fewer (an empty list when the key does not
        exist, and popping the last member deletes the key
        outright). The outcome is decided at apply time, at the
        entry's exact position in the log, so a retry with the
        same session id returns the first attempt's pairs
        instead of popping twice, and a zpopmax that leaves
        members behind keeps the key's TTL deadline, like a
        zrem. A plain string value fails with ``zpopmax_failed``
        and reason ``wrongtype`` instead of writing. A
        successful zpopmax advances the write watermark from the
        reply's index, like any other write — and so does a
        failed one, since it still committed its entry."""
        return self._write({"type": "client", "op": "zpopmax",
                            "key": key, "count": count})

    def zmpop(self, keys: list[str], where: str = "MIN",
              count: int = 1) -> dict:
        """Pop from the first non-empty sorted set among ``keys``,
        Redis ZMPOP: the keys are tried in order, missing ones
        are skipped, and the first key holding members pops up
        to ``count`` of them (default 1) — lowest first under
        ``where="MIN"`` (the default), highest first under
        ``"MAX"``, matched case-insensitively. The reply
        carries ``zmpop`` — [key, [[member, score], ...]],
        naming the key popped from — or None when every key
        is missing. The outcome is decided at apply time, at
        the entry's exact position in the log, so a retry with
        the same session id returns the first attempt's key
        and pairs instead of popping twice, and a pop that
        leaves members behind keeps that key's TTL deadline,
        like a zpopmin. A plain string at the first existing
        key fails with ``zmpop_failed`` and reason
        ``wrongtype`` instead of writing, even when a later
        key holds a sorted set. Bad keys, where, or count are
        answered locally with an error and never go on the
        wire, like zintercard's. A successful zmpop advances
        the write watermark from the reply's index, like any
        other write — and so does a failed one, since it still
        committed its entry."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return {"type": "client_response", "status": "error",
                    "error": "zmpop takes a list of 1-1000 keys"}
        if (not isinstance(where, str)
                or where.upper() not in ("MIN", "MAX")):
            return {"type": "client_response", "status": "error",
                    "error": "zmpop where must be MIN or MAX"}
        if (not isinstance(count, int)
                or isinstance(count, bool) or count < 1):
            return {"type": "client_response", "status": "error",
                    "error": "zmpop count must be a positive "
                             "integer"}
        return self._write({"type": "client", "op": "zmpop",
                            "keys": list(keys),
                            "where": where.upper(),
                            "count": count})

    def bzmpop(self, keys: list[str], timeout: float = 0,
               where: str = "MIN", count: int = 1) -> dict:
        """Blocking pop from the first non-empty sorted set among
        ``keys``, Redis BZMPOP: like ``zmpop``, but when every
        key is missing/empty the leader waits up to ``timeout``
        seconds (0 waits up to the server's 25s cap) for a member
        to land on any candidate key, then pops from the first
        non-empty key in order. The reply carries ``bzmpop`` —
        [key, [[member, score], ...]] — or None when the wait
        expired with nothing to pop, plus ``timed_out`` saying
        which. A plain string at the first existing key fails at
        once with ``bzmpop_failed`` / ``wrongtype`` instead of
        waiting. The pop is decided at apply time, so a retry
        with the same session id returns the first attempt's
        result without waiting again; bad arguments are answered
        locally and never go on the wire. Goes one-shot, not over
        a pooled connection, so the wait never pins one."""
        error = _validate_bzmpop_args(keys, timeout, where, count)
        if error is not None:
            return error
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        return self._write({"type": "client", "op": "bzmpop",
                            "keys": list(keys),
                            "timeout": float(timeout),
                            "where": where.upper(),
                            "count": count},
                           timeout=wait + 10.0, pooled=False)

    def _bzpop(self, op: str, keys: list[str],
               timeout: float = 0) -> dict:
        error = _validate_bzpop_args(op, keys, timeout)
        if error is not None:
            return error
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        return self._write({"type": "client", "op": op,
                            "keys": list(keys),
                            "timeout": float(timeout)},
                           timeout=wait + 10.0, pooled=False)

    def bzpopmin(self, keys: list[str],
                 timeout: float = 0) -> dict:
        """Blocking pop of the lowest-scored member of the first
        non-empty sorted set among ``keys``, Redis BZPOPMIN:
        like ``bzmpop`` with MIN and count 1, but the reply
        carries ``bzpopmin`` — [key, member, score] — or None
        when the wait expired, plus ``timed_out``. Keys are
        tried in order, missing ones skipped; a plain string at
        the first existing key fails at once with
        ``bzpopmin_failed`` / ``wrongtype`` instead of waiting.
        The pop is decided at apply time, so a retry with the
        same session id returns the first attempt's result
        without waiting again; bad arguments are answered
        locally. One-shot, not pooled, so the wait never pins a
        connection."""
        return self._bzpop("bzpopmin", keys, timeout)

    def bzpopmax(self, keys: list[str],
                 timeout: float = 0) -> dict:
        """Blocking pop of the highest-scored member of the first
        non-empty sorted set among ``keys``, Redis BZPOPMAX:
        ``bzpopmin`` at the other end — the reply carries
        ``bzpopmax`` — [key, member, score] — or None on
        expiry, plus ``timed_out``; a plain string at the first
        existing key fails at once with ``bzpopmax_failed`` /
        ``wrongtype``."""
        return self._bzpop("bzpopmax", keys, timeout)

    def zrange(self, key: str, start=None, stop=None,
               withscores: bool = False, by: str = "RANK",
               rev: bool = False, offset: int | None = None,
               count: int | None = None) -> dict:
        """Ask for the members of the sorted set at ``key`` in a
        range, Redis's unified ZRANGE: by rank by default
        (``start`` / ``stop`` indexes into score order — score
        first, member name second — negative counting back
        from the end), by score with ``by="SCORE"`` (or
        "BYSCORE"; score bounds, numbers or Redis bound
        strings), or by lex with ``by="LEX"`` (or "BYLEX"; lex
        bound strings). ``rev`` reads in reverse and swaps the
        bound order for score / lex, like Redis (max first);
        ``offset`` / ``count`` are LIMIT, legal only by score
        or lex; ``withscores`` rides [member, score] pairs,
        never by lex. Bounds left out mean the whole range in
        the order read. An empty list when the key does not
        exist or the range matches nothing, and a client error
        — not a list — when the key holds a plain string or
        the options are malformed. It rides the same ReadIndex
        path as ``get``, so it carries the same session
        watermark and advances the read watermark from the
        reply's ``read_index`` exactly the same way: a range
        queried after your own write shows the members that
        write added, and a later read never goes backwards
        past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrange", "key": key,
                     "withscores": withscores, "by": by,
                     "rev": rev,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if start is not None:
            msg["start"] = start
        if stop is not None:
            msg["stop"] = stop
        if offset is not None:
            msg["offset"] = offset
        if count is not None:
            msg["count"] = count
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrevrange(self, key: str, start: int = 0, stop: int = -1,
                  withscores: bool = False) -> dict:
        """Ask for the members of the sorted set at ``key`` from
        ``start`` to ``stop`` inclusive, in reverse score order —
        highest score first, ties broken by member name in
        reverse lexicographic order — Redis ZREVRANGE: an empty
        list when the key does not exist or the range is empty,
        and a client error — not a list — when the key holds a
        plain string. With ``withscores`` each member rides
        along with its score as a [member, score] pair. It rides
        the same ReadIndex path as ``get``, so it carries the
        same session watermark and advances the read watermark
        from the reply's ``read_index`` exactly the same way: a
        range queried after your own write shows the members
        that write added, and a later read never goes backwards
        past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrevrange", "key": key,
                     "start": start, "stop": stop,
                     "withscores": withscores,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zscore(self, key: str, member: str) -> dict:
        """Ask for the score of ``member`` in the sorted set at
        ``key``, Redis ZSCORE: None when the key does not exist
        or the member is not in the set, and a client error —
        not a score — when the key holds a plain string. It rides
        the same ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way: a score
        queried after your own write shows the score that write
        set, and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zscore", "key": key,
                     "member": member,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrank(self, key: str, member: str,
              withscore: bool = False) -> dict:
        """Ask for the 0-based rank of ``member`` in the sorted
        set at ``key``, in score order — score first, member
        name second — Redis ZRANK: ``rank`` is None when the key
        does not exist or the member is not in the set, and a
        client error — not a rank — when the key holds a plain
        string. With ``withscore`` (Redis's WITHSCORE) the reply
        also carries the member's ``score`` beside the rank —
        both None when the member is missing — so one read
        answers both. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: a rank queried
        after your own write shows the position that write put
        the member at, and a later read never goes backwards
        past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrank", "key": key,
                     "member": member, "withscore": withscore,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrevrank(self, key: str, member: str,
                 withscore: bool = False) -> dict:
        """Ask for the 0-based rank of ``member`` in the sorted
        set at ``key``, in reverse score order — highest score
        first, ties broken by member name in reverse
        lexicographic order — Redis ZREVRANK: ``rank`` is None
        when the key does not exist or the member is not in the
        set, and a client error — not a rank — when the key
        holds a plain string. With ``withscore`` (Redis's
        WITHSCORE) the reply also carries the member's ``score``
        beside the rank — both None when the member is missing.
        It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the read
        watermark from the reply's ``read_index`` exactly the
        same way as a zrank."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrevrank",
                     "key": key, "member": member,
                     "withscore": withscore,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zcard(self, key: str) -> dict:
        """Ask for the number of members in the sorted set at
        ``key``, Redis ZCARD: 0 when the key does not exist, and
        a client error — not a count — when the key holds a plain
        string. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a count queried after your own write shows
        the members that write added, and a later read never
        goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zcard", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrangebyscore(self, key: str, min_score="-inf",
                      max_score="+inf", withscores: bool = False,
                      offset: int = 0,
                      count: int | None = None) -> dict:
        """Ask for the members of the sorted set at ``key`` whose
        scores fall in [``min_score``, ``max_score``], in score
        order — score first, member name second — Redis
        ZRANGEBYSCORE: an empty list when the key does not exist
        or the range matches nothing, and a client error — not a
        list — when the key holds a plain string. The bounds are
        numbers or Redis bound strings: "-inf" / "+inf" for the
        ends, "(N" for an exclusive bound just past N. With
        ``withscores`` each member rides along with its score as
        a [member, score] pair, and ``offset`` / ``count`` cap
        the page like Redis's LIMIT. It rides the same ReadIndex
        path as ``get``, so it carries the same session watermark
        and advances the read watermark from the reply's
        ``read_index`` exactly the same way: members queried
        after your own write show the members that write added,
        and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrangebyscore",
                     "key": key, "min": min_score, "max": max_score,
                     "withscores": withscores, "offset": offset,
                     "count": count,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrevrangebyscore(self, key: str, max_score="+inf",
                         min_score="-inf", withscores: bool = False,
                         offset: int = 0,
                         count: int | None = None) -> dict:
        """Ask for the members of the sorted set at ``key`` whose
        scores fall in [``min_score``, ``max_score``], in reverse
        score order — highest score first, ties broken by member
        name in reverse lexicographic order — Redis
        ZREVRANGEBYSCORE: an empty list when the key does not
        exist or the range matches nothing, and a client error —
        not a list — when the key holds a plain string. The
        bounds ride max first, like Redis's argument order, and
        parse the same way as ``zrangebyscore``'s: "-inf" /
        "+inf" for the ends, "(N" for an exclusive bound. With
        ``withscores`` each member rides along with its score as
        a [member, score] pair, and ``offset`` / ``count`` cap
        the page like Redis's LIMIT, counted into the reversed
        order. It rides the same ReadIndex path as ``get``, so it
        carries the same session watermark and advances the read
        watermark from the reply's ``read_index`` exactly the
        same way: members queried after your own write show the
        members that write added, and a later read never goes
        backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrevrangebyscore",
                     "key": key, "max": max_score, "min": min_score,
                     "withscores": withscores, "offset": offset,
                     "count": count,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zcount(self, key: str, min_score="-inf",
               max_score="+inf") -> dict:
        """Ask for the number of members of the sorted set at
        ``key`` whose scores fall in [``min_score``,
        ``max_score``], Redis ZCOUNT: 0 when the key does not
        exist or the range matches nothing, and a client error —
        not a count — when the key holds a plain string. The
        bounds are numbers or Redis bound strings: "-inf" /
        "+inf" for the ends, "(N" for an exclusive bound just
        past N. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a count queried after your own write
        counts the members that write added, and a later read
        never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zcount",
                     "key": key, "min": min_score, "max": max_score,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zmscore(self, key: str, members: list[str]) -> dict:
        """Ask for the scores of several members of the sorted set
        at ``key`` in one call, Redis ZMSCORE: one score per
        requested member, aligned with the request — None where
        a member is not in the set, and None in every position
        when the key does not exist — and a client error, not a
        list, when the key holds a plain string. A member
        repeated in one call is answered once per occurrence,
        like an hmget. It rides the same ReadIndex path as
        ``get``, so it carries the same session watermark and
        advances the read watermark from the reply's
        ``read_index`` exactly the same way: scores queried
        after your own write show the scores that write set,
        and a later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zmscore",
                     "key": key, "members": members,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrangebylex(self, key: str, min_name: str = "-",
                    max_name: str = "+", offset: int = 0,
                    count: int | None = None) -> dict:
        """Ask for the members of the sorted set at ``key`` whose
        names fall in [``min_name``, ``max_name``], in
        lexicographic order — Redis ZRANGEBYLEX: an empty list
        when the key does not exist or the range matches nothing,
        and a client error — not a list — when the key holds a
        plain string. The bounds are Redis bound strings: "-"
        / "+" for the ends, "[name" for an inclusive bound at
        that member, "(name" for an exclusive bound just past
        it. ``offset`` / ``count`` cap the page like Redis's
        LIMIT. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: members queried after your own write show
        the members that write added, and a later read never
        goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrangebylex",
                     "key": key, "min": min_name, "max": max_name,
                     "offset": offset, "count": count,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrevrangebylex(self, key: str, max_name: str = "+",
                       min_name: str = "-", offset: int = 0,
                       count: int | None = None) -> dict:
        """Ask for the members of the sorted set at ``key`` whose
        names fall in [``min_name``, ``max_name``], in reverse
        lexicographic order — Redis ZREVRANGEBYLEX, the bounds
        riding max first like Redis: an empty list when the key
        does not exist or the range matches nothing, and a
        client error — not a list — when the key holds a plain
        string. The bounds are Redis bound strings: "-"
        / "+" for the ends, "[name" for an inclusive bound at
        that member, "(name" for an exclusive bound just past
        it. ``offset`` / ``count`` cap the page from the
        highest end, like Redis's LIMIT. It rides the same
        ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way:
        members queried after your own write show the members
        that write added, and a later read never goes backwards
        past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrevrangebylex",
                     "key": key, "max": max_name, "min": min_name,
                     "offset": offset, "count": count,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zlexcount(self, key: str, min_name: str = "-",
                  max_name: str = "+") -> dict:
        """Ask how many members of the sorted set at ``key``
        fall in [``min_name``, ``max_name``] — Redis ZLEXCOUNT:
        0 when the key does not exist or the range matches
        nothing, and a client error — not a count — when the
        key holds a plain string. The bounds are Redis bound
        strings: "-" / "+" for the ends, "[name" for an
        inclusive bound, "(name" for an exclusive bound just
        past it. It rides the same ReadIndex path as ``get``,
        so it carries the same session watermark and advances
        the read watermark from the reply's ``read_index``
        exactly the same way: a count queried after your own
        write counts the members that write added, and a later
        read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zlexcount",
                     "key": key, "min": min_name, "max": max_name,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zrandmember(self, key: str, count: int | None = None,
                    withscores: bool = False) -> dict:
        """Draw random member(s) of the sorted set at ``key`` —
        Redis ZRANDMEMBER: one member with no ``count`` (None
        when the key does not exist or the set is empty), or a
        list with one — a positive count draws distinct members,
        at most the size of the set, a negative count draws with
        replacement, and 0 draws []; with ``withscores`` each
        drawn member rides along with its score as a [member,
        score] pair. A plain string value is a client error, not
        a member. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly the
        same way: a draw after your own write draws from the
        members that write added, and a later read never goes
        backwards past it. The draw happens at serve time, so
        two identical calls may answer different members,
        exactly as in Redis."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zrandmember",
                     "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if count is not None:
            msg["count"] = count
        if withscores:
            msg["withscores"] = True
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zscan(self, key: str, cursor: int = 0,
              match: str | None = None, count: int = 10) -> dict:
        """Ask for one page of the sorted set at ``key``, Redis
        ZSCAN: the [member, score] pairs from ``cursor`` on — at
        most ``count`` members examined (a hint, like Redis's
        COUNT), filtered by the glob in ``match`` when one is
        given — and the next ``cursor`` to pass back, 0 when the
        scan is done. Start at cursor 0 and keep going until a
        reply answers cursor 0. The pairs come back in score
        order — score first, member name second, the same order
        zrange reads them in. A missing key answers cursor 0
        with an empty page, and a plain string value is a client
        error — not a page. A bad cursor, match, or count never
        goes on the wire and returns the server's error shape
        instead. It rides the same ReadIndex path as ``get``, so
        it carries the same session watermark and advances the
        read watermark from the reply's ``read_index`` exactly
        the same way: a page queried after your own write shows
        the members that write added, and a later read never
        goes backwards past it."""
        if not isinstance(cursor, int) or isinstance(cursor, bool) \
                or cursor < 0:
            return {"type": "client_response", "status": "error",
                    "error": "zscan cursor must be a "
                             "non-negative integer"}
        if match is not None and not isinstance(match, str):
            return {"type": "client_response", "status": "error",
                    "error": "zscan match must be a string"}
        if not isinstance(count, int) or isinstance(count, bool) \
                or count < 1 or count > 1000:
            return {"type": "client_response", "status": "error",
                    "error": "zscan count must be an integer "
                             "between 1 and 1000"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zscan", "key": key,
                     "cursor": cursor, "count": count,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if match is not None:
            msg["match"] = match
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zscan_all(self, key: str, match: str | None = None,
                  count: int = 10) -> dict:
        """Read every member of the sorted set at ``key`` by
        paging through the ``zscan`` RPC: each page fetches at
        most ``count`` members examined, then resumes from the
        page's ``cursor`` until a page answers cursor 0. The
        reply is one merged ``zscan`` response — every [member,
        score] pair in score order, ``cursor`` 0 — plus
        ``pages``, how many RPCs the walk took, and the
        ``read_index`` / ``read_term`` of the last page. Each
        page is linearizable on its own, but the walk as a whole
        is not a snapshot: a member written or deleted mid-walk
        can be missed or appear once the cursor has passed it.
        An error on any page stops the walk and returns that
        error response instead of a partial list."""
        all_pairs: list[list] = []
        cursor = 0
        pages = 0
        last_resp: dict = {}
        while True:
            resp = self.zscan(key, cursor=cursor, match=match,
                              count=count)
            if resp.get("status") != "ok":
                return resp
            pages += 1
            all_pairs.extend(resp.get("pairs") or [])
            last_resp = resp
            cursor = resp.get("cursor")
            if cursor == 0:
                break
            if not isinstance(cursor, int):
                # A page that ends the scan any other way cannot
                # be resumed — treat it as a server bug, not a
                # partial answer.
                return {"type": "client_response", "status": "error",
                        "error": "zscan page returned a "
                                 "non-integer cursor"}
        last_resp = dict(last_resp)
        last_resp["pairs"] = all_pairs
        last_resp["pages"] = pages
        return last_resp

    def zunionstore(self, dest: str, keys: list[str],
                    weights: list[float] | None = None,
                    aggregate: str = "SUM") -> dict:
        """Store the union of the sorted sets at ``keys`` at
        ``dest``, Redis ZUNIONSTORE: every source contributes its
        members with their scores multiplied by its weight (1 when
        no weights are given), and the scores of a member present
        in several sources combine by ``aggregate`` — SUM by
        default, or MIN / MAX. A missing source counts as an empty
        set, and the destination may be one of its own sources.
        The reply carries ``zunionstore`` — the number of members
        in the stored set (0 with ``deleted`` set when an empty
        result took the destination with it). The outcome is
        decided at apply time, at the entry's position in the log,
        so a retry with the same session id returns the first
        attempt's count instead of combining twice, and a
        successful zunionstore clears the destination's TTL
        deadline, like a fresh set. A source holding a plain
        string fails with ``zunionstore_failed`` and reason
        ``wrongtype`` instead of writing, and a combined score
        that would not be finite fails with reason ``overflow``.
        A successful zunionstore advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        msg: dict = {"type": "client", "op": "zunionstore",
                     "key": dest, "keys": list(keys),
                     "aggregate": aggregate}
        if weights is not None:
            msg["weights"] = list(weights)
        return self._write(msg)

    def zinterstore(self, dest: str, keys: list[str],
                    weights: list[float] | None = None,
                    aggregate: str = "SUM") -> dict:
        """Store the intersection of the sorted sets at ``keys``
        at ``dest``, Redis ZINTERSTORE: only a member present in
        every source is kept, with its scores multiplied by each
        source's weight (1 when no weights are given) and combined
        by ``aggregate`` — SUM by default, or MIN / MAX. A missing
        source counts as an empty set, so an intersection with
        one is empty, and the destination may be one of its own
        sources. The reply carries ``zinterstore`` — the number
        of members in the stored set (0 with ``deleted`` set when
        an empty result took the destination with it). The outcome
        is decided at apply time, at the entry's position in the
        log, so a retry with the same session id returns the first
        attempt's count instead of combining twice, and a
        successful zinterstore clears the destination's TTL
        deadline, like a fresh set. A source holding a plain
        string fails with ``zinterstore_failed`` and reason
        ``wrongtype`` instead of writing, and a combined score
        that would not be finite fails with reason ``overflow``.
        A successful zinterstore advances the write watermark
        from the reply's index, like any other write — and so
        does a failed one, since it still committed its entry."""
        msg: dict = {"type": "client", "op": "zinterstore",
                     "key": dest, "keys": list(keys),
                     "aggregate": aggregate}
        if weights is not None:
            msg["weights"] = list(weights)
        return self._write(msg)

    def zrangestore(self, dest: str, src: str,
                    min_value=None, max_value=None,
                    by: str = "rank", rev: bool = False,
                    offset: int = 0,
                    count: int | None = None) -> dict:
        """Store a range of the sorted set at ``src`` at ``dest``,
        Redis ZRANGESTORE: the members in the range keep their
        scores exactly as they stood in the source. ``by`` names
        the range — "rank" (integer indexes, negative counting
        back from the end, clamped like a zrange), "score"
        (numbers or Redis bound strings, like a zrangebyscore),
        or "lex" (Redis bound strings, like a zrangebylex) — and
        ``min_value`` / ``max_value`` left out mean the whole
        range in that mode (0..-1 by rank, -inf..+inf by score,
        -..+ by lex). With ``rev`` the range is taken in reverse
        order before LIMIT applies, so a LIMIT with REV takes the
        highest-scored members first — and unlike Redis, the
        bounds keep their low / high meaning with REV. ``offset``
        counts into the selected members (a negative one counts
        as 0) and ``count`` caps how many are stored (a negative
        one means no cap), like a zrangebyscore LIMIT. A missing
        source counts as an empty set, and the destination may
        be the source itself. The reply carries ``zrangestore``
        — the number of members in the stored set (0 with
        ``deleted`` set when an empty result took the
        destination with it). The outcome is decided at apply
        time, at the entry's position in the log, so a retry with
        the same session id returns the first attempt's count
        instead of storing twice, and a successful zrangestore
        clears the destination's TTL deadline, like a fresh set.
        A source holding a plain string fails with
        ``zrangestore_failed`` and reason ``wrongtype`` instead
        of writing. A successful zrangestore advances the write
        watermark from the reply's index, like any other write —
        and so does a failed one, since it still committed its
        entry."""
        msg: dict = {"type": "client", "op": "zrangestore",
                     "key": dest, "src": src, "by": by,
                     "rev": rev, "offset": offset}
        if min_value is not None:
            msg["min"] = min_value
        if max_value is not None:
            msg["max"] = max_value
        if count is not None:
            msg["count"] = count
        return self._write(msg)

    def zdiffstore(self, dest: str, keys: list[str]) -> dict:
        """Store the difference of the sorted sets at ``keys``
        at ``dest``, Redis ZDIFFSTORE: a member of the first
        source is kept only when no later source holds it, with
        its score from the first source exactly as it stood —
        there are no weights or aggregate to combine, unlike a
        zunionstore. A missing source counts as an empty set, so
        a difference against one keeps the first set whole, and
        the destination may be one of its own sources. The reply
        carries ``zdiffstore`` — the number of members in the
        stored set (0 with ``deleted`` set when an empty result
        took the destination with it). The outcome is decided at
        apply time, at the entry's position in the log, so a
        retry with the same session id returns the first
        attempt's count instead of differencing twice, and a
        successful zdiffstore clears the destination's TTL
        deadline, like a fresh set. A source holding a plain
        string fails with ``zdiffstore_failed`` and reason
        ``wrongtype`` instead of writing. A successful zdiffstore
        advances the write watermark from the reply's index, like
        any other write — and so does a failed one, since it
        still committed its entry."""
        msg: dict = {"type": "client", "op": "zdiffstore",
                     "key": dest, "keys": list(keys)}
        return self._write(msg)

    def zdiff(self, keys: list[str],
              withscores: bool = False) -> dict:
        """Ask for the members of the first sorted set held by no
        later source, with their scores from the first source —
        Redis ZDIFF, the read-only counterpart of zdiffstore: a
        missing source counts as an empty set, so a difference
        against one keeps the first set whole, and a source
        holding a plain string is a client error, not a list.
        With ``withscores`` each member rides along with its
        score as a [member, score] pair. It rides the same
        ReadIndex path as ``get``, so it carries the same session
        watermark and advances the read watermark from the
        reply's ``read_index`` exactly the same way: a difference
        queried after your own write shows the members that
        write added, and a later read never goes backwards past
        it. An empty list is a client error — the server rejects
        it — so this returns the error response instead of
        sending it."""
        if not keys:
            return {"type": "client_response", "status": "error",
                    "error": "zdiff takes a list of 1-1000 keys"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zdiff",
                     "keys": list(keys), "withscores": withscores,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def zunion(self, keys: list[str],
               weights: list[float] | None = None,
               aggregate: str = "SUM",
               withscores: bool = False) -> dict:
        """Ask for the union of the sorted sets at ``keys`` —
        Redis ZUNION, the read-only counterpart of zunionstore.
        See _zcombine_read."""
        return self._zcombine_read("zunion", keys, weights,
                                   aggregate, withscores)

    def zinter(self, keys: list[str],
               weights: list[float] | None = None,
               aggregate: str = "SUM",
               withscores: bool = False) -> dict:
        """Ask for the intersection of the sorted sets at
        ``keys`` — Redis ZINTER, the read-only counterpart of
        zinterstore. See _zcombine_read."""
        return self._zcombine_read("zinter", keys, weights,
                                   aggregate, withscores)

    def zintercard(self, keys: list[str],
                   limit: int = 0) -> dict:
        """Ask how many members are present in every sorted set
        at ``keys`` — Redis ZINTERCARD, the counting counterpart
        of zinter: the reply carries ``zintercard``, the
        cardinality, capped by ``limit`` when a positive one is
        given (counting stops at the limit, so an answer equal
        to it means "at least limit"; 0, the default, means no
        limit). A missing source counts as an empty set, so an
        intersection with one counts 0, and a source holding a
        plain string is a client error, not a count. It rides
        the same ReadIndex path as ``get``, so it carries the
        same session watermark and advances the read watermark
        from the reply's ``read_index`` exactly the same way: a
        count queried after your own write includes the members
        that write added, and a later read never goes backwards
        past it. An empty list is a client error — the server
        rejects it — so this returns the error response instead
        of sending it."""
        if not keys:
            return {"type": "client_response", "status": "error",
                    "error": "zintercard takes a list of 1-1000 keys"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "zintercard",
                     "keys": list(keys), "limit": limit,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def _zcombine_read(self, op: str, keys: list[str],
                       weights: list[float] | None,
                       aggregate: str, withscores: bool) -> dict:
        """Ask for the union / intersection of the sorted sets
        at ``keys``, combined exactly as the store forms
        combine: scores multiplied by each source's weight (1
        when no weights are given) and combined by
        ``aggregate`` — SUM by default, or MIN / MAX. A missing
        source counts as an empty set, and a source holding a
        plain string is a client error, not a list. With
        ``withscores`` each member rides along with its combined
        score as a [member, score] pair. It rides the same
        ReadIndex path as ``get``, so it carries the same
        session watermark and advances the read watermark from
        the reply's ``read_index`` exactly the same way. An
        empty key list is a client error — the server rejects
        it — so this returns the error response instead of
        sending it."""
        if not keys:
            return {"type": "client_response", "status": "error",
                    "error": f"{op} takes a list of 1-1000 keys"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": op,
                     "keys": list(keys), "aggregate": aggregate,
                     "withscores": withscores,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if weights is not None:
            msg["weights"] = list(weights)
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def get(self, key: str) -> dict:
        # The read carries the higher of the two watermarks — the
        # last acknowledged write, or the newest state a previous
        # read returned — with the term of whichever index wins, so
        # the serving node checks the right log position.
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "get", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        # A served read advances the read watermark to the applied
        # index the value reflects — never backwards: a read that
        # was served from a newer applied state raises the floor
        # for every read after it. A response without the fields
        # (an older server) leaves the watermark where it was.
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def ttl(self, key: str) -> dict:
        """Ask how many more log entries ``key`` has left before it
        expires: the reply carries ``ttl`` — the remaining entries
        in Redis's convention (-2 the key does not exist, -1 it
        exists with no deadline, otherwise the entries left) —
        plus ``deadline``, the absolute log index at which the key
        is purged (None without one). It rides the same ReadIndex
        path as ``get``, so it carries the same session watermark
        and advances the read watermark from the reply's
        ``read_index`` exactly the same way: a TTL query after
        your own write sees the deadline that write set, and a
        later read never goes backwards past it."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "ttl", "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def expiretime(self, key: str) -> dict:
        """Ask when ``key`` dies, as an absolute Unix time in
        seconds (v0.142.0): the reply carries ``expiretime`` —
        Redis EXPIRETIME's convention (-2 the key does not
        exist, -1 it exists with no wall-clock deadline,
        otherwise the whole seconds of its wall deadline) —
        plus ``wall_deadline``, the exact deadline or None,
        and ``deadline``, the key's log-entry deadline index
        or None. The last field keeps the -1 honest: a key
        expiring by log position has no Unix time to report,
        so it answers -1 and still names the index at which
        it is purged. It rides the same ReadIndex path as
        ``get``, carrying the session watermark and advancing
        the read watermark from the reply's ``read_index``
        exactly like ``ttl``."""
        return self._deadline_read("expiretime", key)

    def pexpiretime(self, key: str) -> dict:
        """Ask when ``key`` dies, as an absolute Unix time in
        milliseconds (v0.142.0): the reply carries
        ``pexpiretime`` — Redis PEXPIRETIME's convention (-2
        the key does not exist, -1 it exists with no
        wall-clock deadline, otherwise its wall deadline in
        milliseconds) — plus the exact ``wall_deadline`` and
        the log-entry ``deadline``, exactly as ``expiretime``
        reports them. Same ReadIndex path and session
        watermark as ``expiretime``."""
        return self._deadline_read("pexpiretime", key)

    def pttl(self, key: str) -> dict:
        """Ask how many more wall-clock milliseconds ``key``
        has left before it expires (v0.143.0): the reply
        carries ``pttl`` — Redis PTTL's convention (-2 the
        key does not exist, -1 it exists with no wall-clock
        deadline, otherwise the milliseconds left) — plus
        ``wall_deadline``, the exact deadline or None, and
        ``deadline``, the key's log-entry deadline index or
        None. The last field keeps the -1 honest: a key
        expiring by log position has no wall-clock duration
        to report, so it answers -1 and still names the index
        at which it is purged. It rides the same ReadIndex
        path as ``get``, carrying the session watermark and
        advancing the read watermark from the reply's
        ``read_index`` exactly like ``ttl``."""
        return self._deadline_read("pttl", key)

    def _deadline_read(self, op: str, key: str) -> dict:
        """The read shared by ``expiretime``, ``pexpiretime``,
        and ``pttl``: one ReadIndex request carrying the
        session watermark, advancing the read watermark from
        the reply's ``read_index``."""
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": op, "key": key,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def mget(self, keys: list[str]) -> dict:
        """Read many keys with one ``mget`` RPC: one leadership
        confirmation and one apply wait for the whole batch, and the
        reply carries ``values`` aligned with ``keys`` (None for a
        missing key). Carries the same session watermark as ``get``
        and advances the read watermark from the reply's
        ``read_index`` exactly the same way, so a multi-get is
        read-your-writes and monotonic like any other session read.
        An empty list is a client error — the server rejects it —
        so this returns the error response instead of sending it."""
        if not keys:
            return {"type": "client_response", "status": "error",
                    "error": "mget takes a list of 1-1000 keys"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "mget", "keys": list(keys),
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def keys(self, prefix: str = "", limit: int = 1000,
             start_after: str | None = None) -> dict:
        """Enumerate keys with one ``keys`` RPC: every key in the
        applied state machine starting with ``prefix`` (empty
        prefix means all keys) and strictly after ``start_after``
        when one is given, sorted, at most ``limit`` of them
        (default 1000, the server cap). ``start_after`` is an
        exclusive lower bound on the sorted key order — pass the
        previous page's last key (or the reply's
        ``next_start_after``) to fetch the next page, with no
        repeats and no gaps while the state is unchanged. The reply
        carries ``keys`` plus ``truncated`` — True when more keys
        matched than the limit returned. Carries the same session
        watermark as ``get`` and advances the read watermark from
        the reply's ``read_index`` exactly the same way, so a scan
        is read-your-writes and monotonic like any other session
        read. A bad limit or cursor is a client error — the server
        rejects it — so this returns the error response instead of
        sending it."""
        if not isinstance(prefix, str):
            return {"type": "client_response", "status": "error",
                    "error": "keys prefix must be a string"}
        if not isinstance(limit, int) or isinstance(limit, bool) \
                or limit < 1 or limit > 1000:
            return {"type": "client_response", "status": "error",
                    "error": "keys limit must be between 1 and 1000"}
        if start_after is not None \
                and not isinstance(start_after, str):
            return {"type": "client_response", "status": "error",
                    "error": "keys start_after must be a string"}
        if self.last_read_index > self.last_write_index:
            min_index = self.last_read_index
            term = self.last_read_term
        else:
            min_index = self.last_write_index
            term = self.last_write_term
        msg: dict = {"type": "client", "op": "keys",
                     "prefix": prefix, "limit": limit,
                     "client_id": self.client_id,
                     "min_commit_index": min_index,
                     "session_term": term}
        if start_after is not None:
            msg["start_after"] = start_after
        resp = request(self.node_addr, msg, pool=self._pooled)
        if (resp.get("status") == "ok"
                and resp.get("read_index") is not None):
            read_index = int(resp["read_index"])
            if read_index > self.last_read_index:
                self.last_read_index = read_index
                self.last_read_term = int(resp.get("read_term") or 0)
        return resp

    def keys_all(self, prefix: str = "", limit: int = 1000) -> dict:
        """Enumerate every key under ``prefix`` by paging through
        the ``keys`` RPC: each page fetches at most ``limit`` keys,
        then resumes from the page's ``next_start_after`` until a
        page comes back untruncated. The reply is one merged
        ``keys`` response — every key in sorted order, ``truncated``
        False — plus ``pages``, how many RPCs the walk took, and
        the ``read_index`` / ``read_term`` of the last page. Each
        page is linearizable on its own, but the walk as a whole
        is not a snapshot: a key written or deleted mid-walk can
        be missed or appear once the cursor has passed it. An
        error on any page stops the walk and returns that error
        response instead of a partial list."""
        all_keys: list[str] = []
        start_after: str | None = None
        pages = 0
        last_resp: dict = {}
        while True:
            resp = self.keys(prefix=prefix, limit=limit,
                             start_after=start_after)
            if resp.get("status") != "ok":
                return resp
            pages += 1
            all_keys.extend(resp.get("keys") or [])
            last_resp = resp
            if not resp.get("truncated"):
                break
            start_after = resp.get("next_start_after")
            if start_after is None:
                # A truncated reply without a cursor cannot be
                # resumed — treat it as a server bug, not a
                # partial answer.
                return {"type": "client_response", "status": "error",
                        "error": "keys page truncated without a "
                                 "next_start_after cursor"}
        last_resp = dict(last_resp)
        last_resp["keys"] = all_keys
        last_resp["pages"] = pages
        return last_resp

    def watch(self, key: str, prefix: bool = False,
              timeout: float = 5.0) -> dict:
        """Long-poll for committed changes to ``key`` (or to every key
        starting with ``key`` when ``prefix=True``).

        One call is one long-poll: the node waits up to ``timeout``
        seconds for the first change and returns ``{"status": "ok" |
        "timeout", "events": [...]}``; each event carries ``key``,
        ``value`` (``None`` on delete), ``op`` (``"set"`` | ``"del"``)
        and the log ``index`` of the entry that caused it. Any node
        can serve a watch — call this again to keep watching. The RPC
        timeout is the watch timeout plus headroom, so a slow node
        reports a timeout instead of the client giving up first.
        """
        msg: dict = {"type": "watch", "key": key, "prefix": prefix,
                     "timeout": timeout}
        host, port = self.node_addr
        # A watch is a long-poll, not a pooled request: it would pin
        # a pooled connection for up to ``timeout`` seconds, so it
        # stays one-shot and never touches the session's pool.
        resp = send_rpc(host, port, msg, timeout=timeout + 5.0)
        if resp is None:
            return {"type": "watch_response", "status": "error",
                    "error": f"node {host}:{port} did not answer"}
        return resp


def membership_status(node_addr: tuple[str, int]) -> dict:
    """Ask one node for its status response, which carries the
    ``membership`` object: the current config, the joint config
    while a transition is open, which phase it is in, and the
    change itself (op, server, entry indexes). Any node answers —
    no redirect following, since this reads local state, not a
    client-protocol op."""
    host, port = node_addr
    resp = send_rpc(host, port, {"type": "status"}, timeout=5.0)
    if resp is None:
        return {"type": "status_response", "status": "error",
                "error": f"node {host}:{port} did not answer"}
    return resp


def _format_membership_status(status: dict) -> list[str]:
    """Human-readable lines for a status response's membership
    object: one line naming the node, one for the config, one for
    the phase and the change in flight, then the joint config and
    any servers still catching up or pending removal."""
    m = status.get("membership") or {}
    lines = [
        f"{status.get('node_id')} ({status.get('role')}, "
        f"term {status.get('term')})",
        "config: " + ", ".join(m.get("config") or []),
    ]
    phase = m.get("phase", "stable")
    pending = m.get("pending_change") or {}
    detail = f"membership: {phase}"
    if pending:
        detail += f" — {pending.get('op')} {pending.get('server_id')}"
        joint_index = pending.get("joint_index")
        final_index = pending.get("final_index")
        if phase == "catching_up":
            detail += (" (replicating the log as a non-voter; joint "
                       "entry not yet appended)")
        elif phase == "joint_pending":
            detail += f" (joint entry {joint_index} not yet committed)"
        elif phase == "joint_committed":
            detail += (f" (joint entry {joint_index} committed; final "
                       "entry not yet appended)")
        elif phase == "final_pending":
            detail += (f" (joint entry {joint_index} committed; final "
                       f"entry {final_index} not yet committed)")
    lines.append(detail)
    if m.get("joint_new") is not None:
        lines.append("joint config: " + ", ".join(m["joint_new"]))
    if m.get("learners"):
        lines.append("learners (non-voting): " + ", ".join(m["learners"]))
    if m.get("non_voting"):
        lines.append("non-voting (catching up): "
                     + ", ".join(m["non_voting"]))
    if m.get("removal_pending"):
        lines.append("removal pending: " + ", ".join(
            f"{sid} (entry {idx})"
            for sid, idx in sorted(m["removal_pending"].items())))
    return lines


def _pipeline_op_message(op) -> tuple[dict | None, dict | None]:
    """Validate one pipeline op dict into its wire message.

    Returns (message, None) for a well-formed op, or (None, error
    response) when the op is malformed — the error goes in the
    op's reply position and nothing goes on the wire for it.
    ``set`` needs a string key and value, and may carry
    ``ttl_entries`` (an integer number of log entries,
    1..1000000) and the bare boolean flags ``nx`` / ``xx`` /
    ``keepttl`` / ``get`` — NX and XX never together, KEEPTTL never with
    a TTL — ``del`` a string ``key`` (the old form) or a
    non-empty list of at most 1000 string ``keys`` and nothing
    else, ``flushdb`` no fields at all (it names no key — it clears them all),
    ``unlink`` a non-empty list of at most 1000 string keys
    and nothing else (it names its keys, not one key),
    ``cas`` a string key, expected, and value, ``incr`` a string
    key and an integer ``by`` (default 1), ``incrbyfloat`` a string
    key and a finite number ``by`` (default 1.0), ``setnx`` a string key
    and value, ``msetnx`` a non-empty list of at most 1000
    [key, value] string pairs (it names its keys in the pairs,
    not one key, so it carries no ``key``), ``getset`` a string
    key and value, ``append`` a
    string key and value, ``getdel`` a string key, ``rename`` /
    ``renamenx`` / ``copy`` a string key and a string ``newkey``
    different from it (``copy`` also an optional boolean
    ``replace``), ``sort`` a string key and a string ``store``
    destination (required — the pipeline carries writes only, so
    a sort with no store is a read and is rejected here), plus
    an optional ``by`` pattern, an optional LIMIT
    ``limit_offset`` / ``limit_count`` pair, an optional ``get``
    list of at most 1000 patterns, and optional boolean
    ``desc`` / ``alpha`` flags, ``restore`` a string key and an intact dump
    ``serialized`` payload, plus an optional ``ttl`` count of
    log entries (0..1000000, default 0) and an optional boolean
    ``replace``, ``getex`` a
    string key and at most one expiry option (``ex`` / ``px`` a
    relative count of log entries, ``exat`` / ``pxat`` an absolute
    log index, ``persist`` a bare flag), ``setrange`` a
    string key, an integer ``offset`` and a string value,
    ``setbit`` a string key, an integer ``offset`` and a bit
    that is 0 or 1, ``bitop`` a string destination key, an
    operation that is AND, OR, XOR, or NOT, and a non-empty list
    of at most 1000 string source keys (NOT takes exactly one),
    ``pfadd`` a string key and a non-empty list
    of at most 1000 string elements, ``geoadd`` a string key and a
    non-empty list of at most 1000 [lon, lat, member] triples —
    longitude a finite number in -180..180, latitude a finite
    number in -85.05112878..85.05112878, the member a string —
    ``xadd`` a string key, a non-empty list of at most 1000
    [field, value] string pairs, and an ID — "*" to auto-generate,
    "ms-seq" explicit, or "ms-*" for an auto sequence —
    ``xtrim`` a string key, a strategy that is MAXLEN or MINID,
    and a threshold — a non-negative integer for MAXLEN, a bound
    a range bound can parse ("-", "+", a bare millisecond, or
    "ms-seq") for MINID — plus an optional ``approximate`` flag
    and an optional ``mode`` that is KEEPREF, DELREF, or ACKED,
    ``xdel`` a string key and a non-empty list of at most 1000
    explicit "ms-seq" stream IDs greater than 0-0,
    ``xgroup_create`` a string key, a non-empty string group, and
    a start ID — "$" (only entries appended after the group is
    created), "0" (from the very first entry), a bare millisecond,
    or a full "ms-seq" — plus an optional ``mkstream`` flag and an
    optional non-negative integer ``entries_read``,
    ``xreadgroup`` a string key, a non-empty string group, a
    non-empty string consumer, and an ID — ">" (new entries, past
    the group's last delivery), "0", a bare millisecond, or a full
    "ms-seq" — plus an optional non-negative integer ``count``
    and an optional ``noack`` flag (BLOCK is not a pipeline op:
    a blocking readgroup goes as its own request), ``xack`` a
    string key, a
    non-empty string group, and a non-empty list of at most 1000
    explicit "ms-seq" IDs, ``xgroup_setid`` a string key, a
    non-empty string group, and an ID — "$" (the stream's top),
    "0", a bare millisecond, or a full "ms-seq" — plus an optional
    non-negative integer ``entries_read``, ``xgroup_destroy`` a
    string key and a non-empty string group, ``xgroup_delconsumer``
    a string key, a non-empty string group, and a non-empty string
    consumer, ``xgroup_createconsumer`` a string key, a non-empty
    string group, and a non-empty string consumer,
    ``hset`` a string key and a
    non-empty list of at most 1000 [field, value] string pairs,
    ``hdel`` a string key and a non-empty list of at most 1000
    string fields, ``sadd`` / ``srem`` a string key and a
    non-empty list of at most 1000 string members, ``spop`` a
    string key plus an optional non-negative integer ``count``,
    ``smove`` a string source key plus a string ``destination``
    and a string ``member`` (the destination may be the source
    itself),
    ``setex`` a
    string key and
    value plus an integer ``seconds`` from 1 to 1000000 — the
    wall-clock TTL, whose absolute deadline the leader fixes at
    log time — ``psetex`` a string key and value plus an integer
    ``milliseconds`` from 1 to 1000000000, the same TTL counted
    in milliseconds, ``expireat`` a string key and a positive integer
    ``timestamp`` (Unix seconds), ``pexpireat`` a string key and
    a positive integer ``timestamp_ms`` (Unix milliseconds),
    ``pexpire`` a string key and an integer ``milliseconds``
    from 1 to 1000000000 (a relative wall-clock count the
    leader fixes into an absolute deadline at log time),
    ``expireat`` / ``pexpireat`` / ``pexpire`` also take the
    optional bare
    condition flags ``nx`` / ``xx`` / ``gt`` / ``lt`` (v0.145.0,
    Redis 7: NX never with XX, GT, or LT; GT and LT never
    together; XX may combine with GT or LT),
    ``persist`` a string key and nothing else,
    ``zunionstore`` / ``zinterstore`` a string destination key
    and a non-empty list of at most 1000 string source keys,
    plus an optional list of one finite weight per key and an
    optional ``aggregate`` of SUM / MIN / MAX, ``zrangestore``
    a string destination key and a string source key, plus an
    optional ``by`` of RANK / SCORE / LEX, an optional ``rev``
    flag, optional ``min`` / ``max`` bounds in that mode's shape
    (integers by rank, numbers or bound strings by score, bound
    strings by lex), and an optional LIMIT ``offset`` / ``count``,
    ``zdiffstore`` a string destination key and a non-empty list
    of at most 1000 string source keys, ``sinterstore`` /
    ``sunionstore`` / ``sdiffstore`` the same shape over plain
    sets, ``zmpop`` a non-empty
    list of at most 1000 string keys plus an optional ``where``
    of MIN / MAX and an optional positive integer ``count``
    (it names its candidate keys, not one key, so it carries
    no ``key``), ``lmpop`` the same shape over lists
    with ``where`` LEFT / RIGHT, ``lmove`` a string source key
    plus a string ``destination`` and optional ``wherefrom``
    / ``whereto`` of LEFT / RIGHT (both default LEFT; the
    destination may be the source itself)."""
    if not isinstance(op, dict):
        return None, {"type": "client_response", "status": "error",
                      "error": "pipeline op must be an object with "
                               "op, key, and value fields"}
    name = op.get("op")
    if name == "sort_ro":
        # Read-only by definition, so never a pipeline op:
        # the pipeline carries writes only, and a STORE
        # destination does not make it one — SORT_RO
        # refuses STORE everywhere (v0.141.0). Refused here,
        # client-side, so it never goes on the wire.
        return None, {"type": "client_response",
                      "status": "error",
                      "error": "pipeline sort_ro is read-only "
                               "(STORE is not allowed) and "
                               "the pipeline carries writes "
                               "only"}
    if name not in ("set", "del", "flushdb", "unlink", "cas", "incr", "incrbyfloat",
                    "setnx", "msetnx", "getset",
                    "append", "getdel", "rename", "renamenx", "copy",
                    "sort", "restore",
                    "getex", "setrange", "setbit",
                    "bitop",
                    "pfadd", "geoadd", "xadd", "xtrim", "xdel",
                    "xgroup_create", "xreadgroup", "xack",
                    "xclaim", "xautoclaim",
                    "xgroup_setid", "xgroup_destroy",
                    "xgroup_delconsumer", "xgroup_createconsumer",
                    "hset", "hdel", "sadd", "srem", "spop", "smove",
                    "sinterstore",
                    "sunionstore", "sdiffstore",
                    "lpush", "rpush", "lpop", "rpop", "lmpop",
                    "lmove",
                    "lrem", "lset", "ltrim", "linsert",
                    "zadd", "zrem", "zremrangebyscore",
                    "zremrangebyrank", "zremrangebylex", "zincrby", "zpopmin",
                    "zpopmax", "zmpop", "zunionstore", "zinterstore",
                    "zrangestore", "zdiffstore",
                    "setex", "psetex",
                    "expireat",
                    "pexpireat", "pexpire", "persist"):
        return None, {"type": "client_response", "status": "error",
                      "error": "pipeline op must be set, del, flushdb, unlink, cas, "
                               "incr, incrbyfloat, setnx, msetnx, getset, append, "
                               "getdel, rename, renamenx, copy, "
                               "sort (with store), restore, "
                               "getex, "
                               "setrange, setbit, bitop, "
                               "pfadd, geoadd, xadd, xtrim, xdel, "
                               "xgroup_create, xreadgroup, xack, xclaim, "
                               "xautoclaim, "
                               "xgroup_setid, "
                               "xgroup_destroy, xgroup_delconsumer, "
                               "xgroup_createconsumer, hset, "
                               "hdel, sadd, srem, spop, smove, sinterstore, sunionstore, sdiffstore, lpush, rpush, lpop, rpop, lmpop, lmove, lrem, lset, ltrim, linsert, zadd, zrem, zremrangebyscore, "
                               "zremrangebyrank, zremrangebylex, zincrby, zpopmin, "
                               "zpopmax, zmpop, zunionstore, zinterstore, zrangestore, zdiffstore, setex, psetex, expireat, "
                               "pexpireat, pexpire, or persist"}
    if name == "flushdb" and set(op) - {"op"}:
        # FLUSHDB takes no arguments, in a pipeline as on the
        # wire: an extra field is a malformed op, rejected
        # here so it never goes on the wire.
        return None, {"type": "client_response",
                      "status": "error",
                      "error": "pipeline flushdb takes no "
                               "arguments"}
    if name == "del" and "keys" in op:
        # Multi-key DEL names its keys in ``keys``, like
        # UNLINK: a list of 1-1000 strings and no other
        # field, validated here so a malformed one never
        # goes on the wire. The old {"op": "del", "key": k}
        # form falls through to the generic key handling.
        keys = op.get("keys")
        if (set(op) - {"op", "keys"}
                or not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or not all(isinstance(k, str) for k in keys)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline del takes a list "
                                   "of 1-1000 keys only"}
        return {"type": "client", "op": "del",
                "keys": list(keys)}, None
    if name == "unlink":
        # UNLINK names its keys in ``keys``, not one ``key``,
        # in a pipeline as on the wire: a list of 1-1000
        # strings and no other field, validated here so a
        # malformed one never goes on the wire.
        keys = op.get("keys")
        if (set(op) - {"op", "keys"}
                or not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or not all(isinstance(k, str) for k in keys)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline unlink takes a list "
                                   "of 1-1000 keys only"}
        return {"type": "client", "op": "unlink",
                "keys": list(keys)}, None
    key = op.get("key")
    if name not in ("zmpop", "msetnx", "lmpop", "flushdb") \
            and not isinstance(key, str):
        return None, {"type": "client_response", "status": "error",
                      "error": f"pipeline {name} needs a string key"}
    # A zmpop / lmpop names its candidate keys in "keys"
    # and an msetnx names its keys in "pairs", not one key,
    # so their messages carry no "key" — every other op's does.
    msg: dict = {"type": "client", "op": name}
    if name not in ("zmpop", "msetnx", "lmpop", "flushdb"):
        msg["key"] = key
    if name == "msetnx":
        # ``pairs`` rides along with a pipelined msetnx,
        # validated here so a malformed one never goes on the
        # wire: a list of 1-1000 [key, value] string pairs —
        # the same bounds the server enforces. No TTL, as in
        # Redis: a ttl_entries field is refused rather than
        # silently dropped.
        if op.get("ttl_entries") is not None:
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline msetnx takes no "
                                   "ttl_entries"}
        pairs = op.get("pairs")
        if (not isinstance(pairs, list) or not pairs
                or len(pairs) > 1000
                or not all(isinstance(pr, (list, tuple))
                           and len(pr) == 2
                           and isinstance(pr[0], str)
                           and isinstance(pr[1], str)
                           for pr in pairs)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline msetnx takes a list "
                                   "of 1-1000 [key, value] pairs"}
        msg["pairs"] = [[k, v] for k, v in pairs]
    if name in ("set", "cas", "setnx", "getset", "append", "setrange",
                "setex", "psetex"):
        value = op.get("value")
        if not isinstance(value, str):
            return None, {"type": "client_response", "status": "error",
                          "error": f"pipeline {name} needs a string "
                                   "value"}
        msg["value"] = value
    if name == "set" and op.get("ttl_entries") is not None:
        # A TTL rides along with a pipelined set, validated here
        # so a malformed one never goes on the wire: an integer
        # number of log entries, 1..1,000,000, the same bounds
        # the server enforces.
        ttl = op.get("ttl_entries")
        if (not isinstance(ttl, int) or isinstance(ttl, bool)
                or ttl < 1 or ttl > 1_000_000):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set ttl_entries must be "
                                   "an integer between 1 and 1000000"}
        msg["ttl_entries"] = ttl
    if name == "set":
        # NX / XX / KEEPTTL / GET ride along with a pipelined set,
        # validated here so a malformed one never goes on the
        # wire: bare boolean flags, NX and XX never together,
        # KEEPTTL never with a TTL — the same shapes the server
        # enforces.
        for field in ("nx", "xx", "keepttl", "get"):
            if (op.get(field) is not None
                    and op[field] is not True):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline set {field.upper()} "
                                       "takes no argument"}
        if op.get("nx") and op.get("xx"):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set NX and XX are "
                                   "mutually exclusive"}
        if (op.get("keepttl")
                and op.get("ttl_entries") is not None):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set KEEPTTL cannot be "
                                   "combined with ttl_entries"}
        for field in ("nx", "xx", "keepttl", "get"):
            if op.get(field):
                msg[field] = True
        # EX / PX ride along with a pipelined set, validated here
        # so a malformed one never goes on the wire: an integer
        # number of seconds / milliseconds, 1..1,000,000 /
        # 1..1,000,000,000, never together, never with a
        # log-entry TTL and never with KEEPTTL — the same shapes
        # the server enforces. EXAT / PXAT ride along the same
        # way: an absolute Unix time in seconds / milliseconds,
        # a positive integer like ``expireat`` takes, never with
        # each other, never with EX or PX, never with a log-entry
        # TTL and never with KEEPTTL.
        ex = op.get("ex")
        if (ex is not None
                and (not isinstance(ex, int) or isinstance(ex, bool)
                     or ex < 1 or ex > 1_000_000)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EX must be an "
                                   "integer between 1 and 1000000"}
        px = op.get("px")
        if (px is not None
                and (not isinstance(px, int) or isinstance(px, bool)
                     or px < 1 or px > 1_000_000_000)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set PX must be an "
                                   "integer between 1 and 1000000000"}
        exat = op.get("exat")
        if (exat is not None
                and (not isinstance(exat, int) or isinstance(exat, bool)
                     or exat < 1)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EXAT must be a "
                                   "positive integer"}
        pxat = op.get("pxat")
        if (pxat is not None
                and (not isinstance(pxat, int) or isinstance(pxat, bool)
                     or pxat < 1)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set PXAT must be a "
                                   "positive integer"}
        if ex is not None and px is not None:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EX and PX are "
                                   "mutually exclusive"}
        if exat is not None and pxat is not None:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EXAT and PXAT are "
                                   "mutually exclusive"}
        if ((exat is not None or pxat is not None)
                and (ex is not None or px is not None)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EXAT/PXAT cannot be "
                                   "combined with EX/PX"}
        if ((ex is not None or px is not None)
                and op.get("ttl_entries") is not None):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EX/PX cannot be "
                                   "combined with ttl_entries"}
        if ((exat is not None or pxat is not None)
                and op.get("ttl_entries") is not None):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EXAT/PXAT cannot be "
                                   "combined with ttl_entries"}
        if ((ex is not None or px is not None)
                and op.get("keepttl")):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EX/PX cannot be "
                                   "combined with KEEPTTL"}
        if ((exat is not None or pxat is not None)
                and op.get("keepttl")):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline set EXAT/PXAT cannot be "
                                   "combined with KEEPTTL"}
        if ex is not None:
            msg["ex"] = ex
        if px is not None:
            msg["px"] = px
        if exat is not None:
            msg["exat"] = exat
        if pxat is not None:
            msg["pxat"] = pxat
    if name == "cas":
        expected = op.get("expected")
        if not isinstance(expected, str):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline cas needs a string "
                                   "expected value"}
        msg["expected"] = expected
    if name in ("rename", "renamenx", "copy"):
        # ``newkey`` rides along with a pipelined rename/copy,
        # validated here so a malformed one never goes on the
        # wire: a string different from the source key — the
        # same shapes the server enforces.
        newkey = op.get("newkey")
        if not isinstance(newkey, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": f"pipeline {name} needs a "
                                   "string newkey"}
        if newkey == key:
            return None, {"type": "client_response",
                          "status": "error",
                          "error": f"pipeline {name} source and "
                                   "destination are the same"}
        msg["newkey"] = newkey
        if name == "copy" and "replace" in op:
            if not isinstance(op["replace"], bool):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline copy replace "
                                       "must be a boolean"}
            if op["replace"]:
                msg["replace"] = True
    if name == "sort":
        # ``store`` and the ordering options ride along with a
        # pipelined sort, validated here so a malformed one
        # never goes on the wire: a string store destination —
        # required, since the pipeline carries writes only and
        # a sort without one is a read — by/get patterns
        # non-empty strings (get capped), a limit offset/count
        # pair with a non-negative offset, desc/alpha bare
        # booleans — the same shapes the server enforces. The
        # destination may be the source itself, unlike a
        # rename/copy newkey.
        store_key = op.get("store")
        if not isinstance(store_key, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline sort needs a "
                                   "string store destination"}
        msg["store"] = store_key
        by = op.get("by")
        if by is not None and (not isinstance(by, str)
                               or not by):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline sort by must be a "
                                   "non-empty string"}
        if by is not None:
            msg["by"] = by
        get = op.get("get")
        if get is not None and (
                not isinstance(get, list)
                or len(get) > SORT_MAX_GET_PATTERNS
                or any(not isinstance(pat, str) or not pat
                       for pat in get)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline sort get must be a "
                                   "list of at most "
                                   f"{SORT_MAX_GET_PATTERNS} "
                                   "non-empty strings"}
        if get is not None:
            msg["get"] = list(get)
        limit_offset = op.get("limit_offset")
        limit_count = op.get("limit_count")
        if (limit_offset is None) != (limit_count is None):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline sort limit needs "
                                   "an offset and a count"}
        if limit_offset is not None and (
                not isinstance(limit_offset, int)
                or isinstance(limit_offset, bool)
                or limit_offset < 0
                or not isinstance(limit_count, int)
                or isinstance(limit_count, bool)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline sort limit offset "
                                   "must be a non-negative "
                                   "integer and count an "
                                   "integer"}
        if limit_offset is not None:
            msg["limit_offset"] = limit_offset
            msg["limit_count"] = limit_count
        for flag in ("desc", "alpha"):
            if flag in op and not isinstance(op[flag], bool):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline sort {flag} "
                                       "must be a boolean"}
            if op.get(flag):
                msg[flag] = True
    if name == "restore":
        # ``serialized`` / ``ttl`` / ``replace`` ride along with a
        # pipelined restore, validated here so a malformed one
        # never goes on the wire: an intact dump payload, a ttl
        # count of log entries 0..1,000,000, a bare boolean
        # replace — the same shapes the server enforces.
        serialized = op.get("serialized")
        try:
            deserialize_value(serialized)
        except ValueError:
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline restore serialized "
                                   "is not a valid dump payload"}
        ttl = op.get("ttl", 0)
        if (not isinstance(ttl, int) or isinstance(ttl, bool)
                or ttl < 0 or ttl > 1_000_000):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline restore ttl must be "
                                   "an integer between 0 and "
                                   "1000000"}
        if "replace" in op and not isinstance(op["replace"], bool):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline restore replace must "
                                   "be a boolean"}
        msg["serialized"] = serialized
        msg["ttl"] = ttl
        if op.get("replace"):
            msg["replace"] = True
    if name == "incr":
        # ``by`` rides along with a pipelined incr, validated here
        # so a malformed one never goes on the wire: an integer,
        # default 1 — the same shape the server enforces.
        by = op.get("by", 1)
        if not isinstance(by, int) or isinstance(by, bool):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline incr by must be an "
                                   "integer"}
        msg["by"] = by
    if name == "incrbyfloat":
        # ``by`` rides along with a pipelined incrbyfloat,
        # validated here so a malformed one never goes on the
        # wire: a finite number, default 1.0 — an integer counts,
        # a bool does not — the same shape the server enforces.
        by = op.get("by", 1.0)
        if (not isinstance(by, (int, float))
                or isinstance(by, bool)
                or not math.isfinite(by)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline incrbyfloat by must be "
                                   "a finite number"}
        msg["by"] = by
    if name == "setrange":
        # ``offset`` rides along with a pipelined setrange,
        # validated here so a malformed one never goes on the
        # wire: a non-negative integer — the same shape the
        # server enforces (the server also caps it, so a huge
        # offset is still a client error there, not a log entry).
        offset = op.get("offset")
        if (not isinstance(offset, int) or isinstance(offset, bool)
                or offset < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline setrange offset must be "
                                   "a non-negative integer"}
        msg["offset"] = offset
    if name == "setbit":
        # ``offset`` and ``bit`` ride along with a pipelined
        # setbit, validated here so a malformed one never goes
        # on the wire: a non-negative integer offset and a bit
        # that is 0 or 1 — the same shapes the server enforces
        # (the server also caps the offset, so a huge offset is
        # still a client error there, not a log entry).
        offset = op.get("offset")
        if (not isinstance(offset, int) or isinstance(offset, bool)
                or offset < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline setbit offset must be "
                                   "a non-negative integer"}
        bit = op.get("bit")
        if (not isinstance(bit, int) or isinstance(bit, bool)
                or bit not in (0, 1)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline setbit bit must be 0 "
                                   "or 1"}
        msg["offset"] = offset
        msg["bit"] = bit
    if name == "bitop":
        # ``operation`` and ``keys`` ride along with a pipelined
        # bitop, validated here so a malformed one never goes on
        # the wire: an operation that is AND, OR, XOR, or NOT —
        # matched case-insensitively, like the server — and a
        # non-empty list of at most 1000 string source keys, with
        # NOT taking exactly one — the same shapes the server
        # enforces.
        operation = op.get("operation")
        if (not isinstance(operation, str)
                or operation.upper()
                not in ("AND", "OR", "XOR", "NOT")):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline bitop operation must be "
                                   "AND, OR, XOR, or NOT"}
        keys = op.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline bitop keys must be a "
                                   "list of 1 to 1000 strings"}
        if operation.upper() == "NOT" and len(keys) != 1:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline bitop NOT takes exactly "
                                   "one source key"}
        msg["operation"] = operation.upper()
        msg["keys"] = list(keys)
    if name in ("pfadd", "lpush", "rpush"):
        # ``elements`` rides along with a pipelined pfadd,
        # validated here so a malformed one never goes on the
        # wire: a non-empty list of at most 1000 strings — the
        # same shape the server enforces (the server also caps
        # it, so a huge list is still a client error there, not
        # a log entry).
        elements = op.get("elements")
        if (not isinstance(elements, list) or not elements
                or len(elements) > 1000
                or any(not isinstance(e, str) for e in elements)):
            return None, {"type": "client_response", "status": "error",
                          "error": f"pipeline {name} elements must be "
                                   "a list of 1 to 1000 strings"}
        msg["elements"] = list(elements)
    if name in ("sadd", "srem"):
        # ``members`` rides along with a pipelined sadd/srem,
        # validated here so a malformed one never goes on the
        # wire: a non-empty list of at most 1000 strings — the
        # same shape the server enforces.
        members = op.get("members")
        if (not isinstance(members, list) or not members
                or len(members) > 1000
                or any(not isinstance(m, str) for m in members)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": f"pipeline {name} members must be "
                                   "a list of 1 to 1000 strings"}
        msg["members"] = list(members)
    if name in ("lpop", "rpop", "spop"):
        # The optional ``count`` rides along with a pipelined
        # pop, validated here so a malformed one never goes on
        # the wire: a non-negative integer — the same shape the
        # server enforces.
        count = op.get("count")
        if count is not None:
            if (not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline {name} count must "
                                       "be a non-negative integer"}
            msg["count"] = count

    if name == "smove":
        # ``destination`` and ``member`` ride along with a
        # pipelined smove, validated here so a malformed one
        # never goes on the wire: both strings — the same
        # shapes the server enforces. The destination may be
        # the source itself, unlike a rename/copy newkey.
        destination = op.get("destination")
        if not isinstance(destination, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline smove needs a "
                                   "string destination"}
        member = op.get("member")
        if not isinstance(member, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline smove needs a "
                                   "string member"}
        msg["destination"] = destination
        msg["member"] = member
    if name == "lmove":
        # ``destination`` / ``wherefrom`` / ``whereto`` ride
        # along with a pipelined lmove, validated here so a
        # malformed one never goes on the wire: a string
        # destination and LEFT / RIGHT directions matched
        # case-insensitively, both defaulting to LEFT — the
        # same shapes the server enforces. The destination
        # may be the source itself, unlike a rename/copy
        # newkey.
        destination = op.get("destination")
        if not isinstance(destination, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lmove needs a "
                                   "string destination"}
        msg["destination"] = destination
        for field in ("wherefrom", "whereto"):
            where = op.get(field, "LEFT")
            if (not isinstance(where, str)
                    or where.upper() not in ("LEFT", "RIGHT")):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline lmove {field} "
                                       "must be LEFT or RIGHT"}
            msg[field] = where.upper()
    if name == "lrem":
        # ``count`` (any-sign integer) and ``element`` (string)
        # ride along with a pipelined lrem, validated here so
        # a malformed one never goes on the wire.
        count = op.get("count")
        if not isinstance(count, int) or isinstance(count, bool):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lrem count must be "
                                   "an integer"}
        element = op.get("element")
        if not isinstance(element, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lrem element must be "
                                   "a string"}
        msg["count"] = count
        msg["element"] = element
    if name == "lset":
        # ``index`` (integer) and ``element`` (string) ride
        # along with a pipelined lset, validated here.
        index = op.get("index")
        if not isinstance(index, int) or isinstance(index, bool):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lset index must be "
                                   "an integer"}
        element = op.get("element")
        if not isinstance(element, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lset element must be "
                                   "a string"}
        msg["index"] = index
        msg["element"] = element
    if name == "ltrim":
        # ``start``/``stop`` (integers, negatives from the
        # tail) ride along with a pipelined ltrim, validated
        # here so a malformed one never goes on the wire.
        start = op.get("start")
        stop = op.get("stop")
        if (not isinstance(start, int)
                or isinstance(start, bool)
                or not isinstance(stop, int)
                or isinstance(stop, bool)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline ltrim start and "
                                   "stop must be integers"}
        msg["start"] = start
        msg["stop"] = stop
    if name == "linsert":
        # ``position`` (BEFORE/AFTER, case-insensitive),
        # ``pivot`` and ``element`` (strings) ride along with
        # a pipelined linsert, validated here so a malformed
        # one never goes on the wire; position is normalized
        # to upper case, as the server logs it.
        position = op.get("position")
        if (not isinstance(position, str)
                or position.upper() not in ("BEFORE", "AFTER")):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline linsert position "
                                   "must be BEFORE or AFTER"}
        pivot = op.get("pivot")
        if not isinstance(pivot, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline linsert pivot must "
                                   "be a string"}
        element = op.get("element")
        if not isinstance(element, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline linsert element must "
                                   "be a string"}
        msg["position"] = position.upper()
        msg["pivot"] = pivot
        msg["element"] = element
    if name == "geoadd":
        # ``members`` rides along with a pipelined geoadd,
        # validated here so a malformed one never goes on the
        # wire: a non-empty list of at most 1000 [lon, lat,
        # member] triples — longitude a finite number in
        # -180..180, latitude a finite number in
        # -85.05112878..85.05112878, the member a string — the
        # same shape the server enforces (the server also caps
        # it, so a huge list is still a client error there, not
        # a log entry).
        members = op.get("members")
        if (not isinstance(members, list) or not members
                or len(members) > 1000
                or any(not isinstance(m, (list, tuple))
                       or len(m) != 3
                       or not isinstance(m[0], (int, float))
                       or isinstance(m[0], bool)
                       or not math.isfinite(m[0])
                       or m[0] < -180.0 or m[0] > 180.0
                       or not isinstance(m[1], (int, float))
                       or isinstance(m[1], bool)
                       or not math.isfinite(m[1])
                       or m[1] < -85.05112878 or m[1] > 85.05112878
                       or not isinstance(m[2], str)
                       for m in members)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline geoadd members must be "
                                   "a list of 1 to 1000 [lon, lat, "
                                   "member] triples with lon in "
                                   "-180..180 and lat in "
                                   "-85.05112878..85.05112878"}
        msg["members"] = [[float(m[0]), float(m[1]), m[2]]
                          for m in members]
    if name == "xadd":
        # ``pairs``, ``id``, ``nomkstream``, and the inline trim
        # ride along with a pipelined xadd, validated here so a
        # malformed one never goes on the wire: a non-empty list
        # of at most 1000 [field, value] string pairs, and an ID
        # of "*", "ms-seq", or "ms-*" with 64-bit halves and never
        # 0-0, and NOMKSTREAM True or absent, and a trim — when
        # one rides along — a MAXLEN or MINID strategy with a
        # threshold of the matching shape, an approximate flag
        # that is True or absent, and a KEEPREF / DELREF / ACKED
        # mode when one is given — the same shapes the server
        # enforces (the server also caps it, so a huge list is
        # still a client error there, not a log entry).
        pairs = op.get("pairs")
        if (not isinstance(pairs, list) or not pairs
                or len(pairs) > 1000
                or any(not isinstance(p, (list, tuple))
                       or len(p) != 2
                       or not isinstance(p[0], str)
                       or not isinstance(p[1], str)
                       for p in pairs)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xadd pairs must be a "
                                   "list of 1 to 1000 [field, value] "
                                   "string pairs"}
        msg["pairs"] = [[f, v] for f, v in pairs]
        id_str = op.get("id", "*")
        if not isinstance(id_str, str):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xadd id must be a string"}
        if id_str != "*":
            parts = id_str.split("-")
            if (len(parts) != 2 or not parts[0].isdigit()
                    or (parts[1] != "*"
                        and not parts[1].isdigit())):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xadd id must be "
                                       "\"*\", \"ms-seq\", or \"ms-*\""}
            if (int(parts[0]) > 2 ** 64 - 1
                    or (parts[1] != "*"
                        and int(parts[1]) > 2 ** 64 - 1)):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xadd id halves must "
                                       "be at most 2**64 - 1"}
            if (parts[1] != "*" and int(parts[0]) == 0
                    and int(parts[1]) == 0):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xadd id must be "
                                       "greater than 0-0"}
        msg["id"] = id_str
        if op.get("nomkstream") is not None:
            if op.get("nomkstream") is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xadd nomkstream "
                                       "takes True or nothing"}
            msg["nomkstream"] = True
        trim_err, trim_strategy, trim_mode = _validate_trim_args(
            op.get("trim_strategy"), op.get("trim_threshold"),
            op.get("trim_approximate"), op.get("trim_mode"))
        if trim_err is not None:
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline " + trim_err}
        if trim_strategy is not None:
            msg["trim_strategy"] = trim_strategy
            msg["trim_threshold"] = op.get("trim_threshold")
            if op.get("trim_approximate"):
                msg["trim_approximate"] = True
            if trim_mode is not None:
                msg["trim_mode"] = trim_mode
    if name == "xtrim":
        # ``strategy``, ``threshold``, ``approximate``, and ``mode``
        # ride along with a pipelined xtrim, validated here so a
        # malformed one never goes on the wire: MAXLEN or MINID, a
        # non-negative integer threshold for MAXLEN, a string
        # threshold for MINID — the same shapes the server
        # enforces (the server also parses the MINID bound, so a
        # nonsense bound is still a client error there, not a log
        # entry).
        strategy = op.get("strategy")
        if (not isinstance(strategy, str)
                or strategy.upper() not in ("MAXLEN", "MINID")):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xtrim strategy must be "
                                   "\"MAXLEN\" or \"MINID\""}
        strategy = strategy.upper()
        msg["strategy"] = strategy
        threshold = op.get("threshold")
        if strategy == "MAXLEN":
            if (not isinstance(threshold, int)
                    or isinstance(threshold, bool)
                    or threshold < 0):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xtrim MAXLEN "
                                       "threshold must be a "
                                       "non-negative integer"}
        else:
            if not isinstance(threshold, str):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xtrim MINID "
                                       "threshold must be a string"}
        msg["threshold"] = threshold
        if op.get("approximate") is not None:
            if op.get("approximate") is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xtrim approximate "
                                       "takes no argument"}
            msg["approximate"] = True
        mode = op.get("mode")
        if mode is not None:
            if (not isinstance(mode, str)
                    or mode.upper() not in ("KEEPREF", "DELREF",
                                            "ACKED")):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xtrim mode must be "
                                       "\"KEEPREF\", \"DELREF\", or "
                                       "\"ACKED\""}
            msg["mode"] = mode.upper()
    if name == "xdel":
        # ``ids`` rides along with a pipelined xdel, validated here
        # so a malformed one never goes on the wire: a non-empty
        # list of at most 1000 explicit "ms-seq" IDs greater than
        # 0-0 — the same shapes the server enforces.
        ids = op.get("ids")
        if (not isinstance(ids, list) or not ids
                or len(ids) > 1000
                or any(not isinstance(i, str) for i in ids)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xdel ids must be a list "
                                   "of 1 to 1000 stream IDs"}
        for entry_id in ids:
            parts = entry_id.split("-")
            if (len(parts) != 2 or not parts[0].isdigit()
                    or not parts[1].isdigit()
                    or int(parts[0]) > 2 ** 64 - 1
                    or int(parts[1]) > 2 ** 64 - 1
                    or (int(parts[0]) == 0 and int(parts[1]) == 0)):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xdel ids must be "
                                       "explicit \"ms-seq\" stream IDs "
                                       "greater than 0-0"}
        msg["ids"] = list(ids)
    if name == "xgroup_create":
        # ``group``, ``start_id``, ``mkstream``, and
        # ``entries_read`` ride along with a pipelined
        # xgroup_create, validated here so a malformed one never
        # goes on the wire: a non-empty string group, a start ID
        # of "$", "0", a bare millisecond, or a full "ms-seq", a
        # bare ``mkstream`` flag, and a non-negative integer
        # entries-read when one is given — the same shapes the
        # server enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_create group "
                                   "must be a non-empty string"}
        msg["group"] = group
        start_id = op.get("start_id", "$")
        if not isinstance(start_id, str):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_create start_id "
                                   "must be a string"}
        if start_id != "$":
            parts = start_id.split("-")
            if (start_id in ("-", "+")
                    or len(parts) not in (1, 2)
                    or not parts[0].isdigit()
                    or int(parts[0]) > 2 ** 64 - 1
                    or (len(parts) == 2
                        and (not parts[1].isdigit()
                             or int(parts[1]) > 2 ** 64 - 1))):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xgroup_create "
                                       "start_id must be \"$\", "
                                       "\"0\", \"ms\", or \"ms-seq\""}
        msg["start_id"] = start_id
        if op.get("mkstream") is not None:
            if op.get("mkstream") is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xgroup_create "
                                       "MKSTREAM takes no argument"}
            msg["mkstream"] = True
        entries_read = op.get("entries_read")
        if entries_read is not None and (
                not isinstance(entries_read, int)
                or isinstance(entries_read, bool)
                or entries_read < 0):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline xgroup_create "
                                   "entries_read must be a "
                                   "non-negative integer"}
        if entries_read is not None:
            msg["entries_read"] = entries_read
    if name == "xreadgroup":
        # ``group``, ``consumer``, ``id``, ``count``, ``noack``,
        # and ``claim_min_idle_ms`` ride along with a pipelined
        # xreadgroup, validated here
        # so a malformed one never goes on the wire: non-empty
        # string group and consumer, an ID of ">", "0", a bare
        # millisecond, or a full "ms-seq", a non-negative integer
        # count when one is given, a bare ``noack`` flag, and a
        # non-negative integer claim when one is given —
        # the same shapes the server enforces. ``block`` does not
        # ride along: a blocking read would stall the whole
        # pipeline batch waiting on one op, so a pipelined
        # xreadgroup with a block is an error here, not a wait —
        # send a blocking readgroup as its own request instead.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xreadgroup group must "
                                   "be a non-empty string"}
        msg["group"] = group
        consumer = op.get("consumer")
        if not isinstance(consumer, str) or not consumer:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xreadgroup consumer "
                                   "must be a non-empty string"}
        msg["consumer"] = consumer
        id_str = op.get("id", ">")
        if not isinstance(id_str, str):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xreadgroup id must be "
                                   "a string"}
        if id_str != ">":
            parts = id_str.split("-")
            if (id_str in ("-", "+", "$")
                    or len(parts) not in (1, 2)
                    or not parts[0].isdigit()
                    or int(parts[0]) > 2 ** 64 - 1
                    or (len(parts) == 2
                        and (not parts[1].isdigit()
                             or int(parts[1]) > 2 ** 64 - 1))):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xreadgroup id must "
                                       "be \">\", \"0\", \"ms\", or "
                                       "\"ms-seq\""}
        msg["id"] = id_str
        count = op.get("count")
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xreadgroup count must "
                                   "be a non-negative integer"}
        if count is not None:
            msg["count"] = count
        if op.get("noack") is not None:
            if op.get("noack") is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xreadgroup NOACK "
                                       "takes no argument"}
            msg["noack"] = True
        claim_min_idle_ms = op.get("claim_min_idle_ms")
        if claim_min_idle_ms is not None and (
                not isinstance(claim_min_idle_ms, int)
                or isinstance(claim_min_idle_ms, bool)
                or claim_min_idle_ms < 0):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline xreadgroup claim must "
                                   "be a non-negative integer number "
                                   "of milliseconds"}
        if claim_min_idle_ms is not None:
            msg["claim_min_idle_ms"] = claim_min_idle_ms
        if op.get("block") is not None:
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline xreadgroup does not "
                                   "support BLOCK"}
    if name == "xack":
        # ``group`` and ``ids`` ride along with a pipelined xack,
        # validated here so a malformed one never goes on the wire:
        # a non-empty string group and a non-empty list of at most
        # 1000 explicit "ms-seq" IDs — the same shapes the server
        # enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xack group must be a "
                                   "non-empty string"}
        msg["group"] = group
        ids = op.get("ids")
        if (not isinstance(ids, list) or not ids
                or len(ids) > 1000
                or any(not isinstance(i, str) for i in ids)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xack ids must be a list "
                                   "of 1 to 1000 stream IDs"}
        for entry_id in ids:
            parts = entry_id.split("-")
            if (len(parts) != 2 or not parts[0].isdigit()
                    or not parts[1].isdigit()
                    or int(parts[0]) > 2 ** 64 - 1
                    or int(parts[1]) > 2 ** 64 - 1
                    or (int(parts[0]) == 0 and int(parts[1]) == 0)):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xack ids must be "
                                       "explicit \"ms-seq\" stream IDs "
                                       "greater than 0-0"}
        msg["ids"] = list(ids)
    if name == "xclaim":
        # ``group``, ``consumer``, ``min_idle_ms``, ``ids``,
        # ``justid``, ``force``, and ``retrycount`` ride along
        # with a pipelined xclaim, validated here so a malformed
        # one never goes on the wire: a non-empty string group and
        # consumer, a non-empty list of at most 1000 explicit
        # "ms-seq" IDs, a non-negative integer minimum idle, bare
        # ``justid`` / ``force`` flags, and a non-negative integer
        # retry count when one is given — the same shapes the
        # server enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xclaim group must be a "
                                   "non-empty string"}
        msg["group"] = group
        consumer = op.get("consumer")
        if not isinstance(consumer, str) or not consumer:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xclaim consumer must be "
                                   "a non-empty string"}
        msg["consumer"] = consumer
        ids = op.get("ids")
        if (not isinstance(ids, list) or not ids
                or len(ids) > 1000
                or any(not isinstance(i, str) for i in ids)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xclaim ids must be a list "
                                   "of 1 to 1000 stream IDs"}
        for entry_id in ids:
            parts = entry_id.split("-")
            if (len(parts) != 2 or not parts[0].isdigit()
                    or not parts[1].isdigit()
                    or int(parts[0]) > 2 ** 64 - 1
                    or int(parts[1]) > 2 ** 64 - 1
                    or (int(parts[0]) == 0 and int(parts[1]) == 0)):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xclaim ids must be "
                                       "explicit \"ms-seq\" stream IDs "
                                       "greater than 0-0"}
        msg["ids"] = list(ids)
        min_idle_ms = op.get("min_idle_ms")
        if (not isinstance(min_idle_ms, int)
                or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xclaim min_idle_ms must "
                                   "be a non-negative integer number of "
                                   "milliseconds"}
        msg["min_idle_ms"] = min_idle_ms
        if op.get("justid") is not None:
            if op.get("justid") is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xclaim JUSTID takes "
                                       "no argument"}
            msg["justid"] = True
        if op.get("force") is not None:
            if op.get("force") is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xclaim FORCE takes no "
                                       "argument"}
            msg["force"] = True
        retrycount = op.get("retrycount")
        if retrycount is not None and (
                not isinstance(retrycount, int)
                or isinstance(retrycount, bool) or retrycount < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xclaim retrycount must "
                                   "be a non-negative integer"}
        if retrycount is not None:
            msg["retrycount"] = retrycount
    if name == "xautoclaim":
        # ``group``, ``consumer``, ``min_idle_ms``, ``start``,
        # ``count``, and ``justid`` ride along with a pipelined
        # xautoclaim, validated here so a malformed one never goes
        # on the wire: a non-empty string group and consumer, a
        # start ID string, a non-negative integer minimum idle, a
        # non-negative integer count when one is given, and a bare
        # ``justid`` flag — the same shapes the server enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xautoclaim group must be "
                                   "a non-empty string"}
        msg["group"] = group
        consumer = op.get("consumer")
        if not isinstance(consumer, str) or not consumer:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xautoclaim consumer must "
                                   "be a non-empty string"}
        msg["consumer"] = consumer
        start = op.get("start")
        if not isinstance(start, str) or not start:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xautoclaim start must be "
                                   "a stream ID string"}
        msg["start"] = start
        min_idle_ms = op.get("min_idle_ms")
        if (not isinstance(min_idle_ms, int)
                or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xautoclaim min_idle_ms "
                                   "must be a non-negative integer "
                                   "number of milliseconds"}
        msg["min_idle_ms"] = min_idle_ms
        count = op.get("count")
        if count is not None and (
                not isinstance(count, int)
                or isinstance(count, bool) or count < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xautoclaim count must be "
                                   "a non-negative integer"}
        if count is not None:
            msg["count"] = count
        if op.get("justid") is not None:
            if op.get("justid") is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xautoclaim JUSTID "
                                       "takes no argument"}
            msg["justid"] = True
    if name == "xgroup_setid":
        # ``group``, ``id``, and ``entries_read`` ride along with
        # a pipelined xgroup_setid, validated here so a malformed
        # one never goes on the wire: a non-empty string group,
        # an ID of "$", "0", a bare millisecond, or a full
        # "ms-seq", and a non-negative integer entries-read when
        # one is given — the same shapes the server enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_setid group "
                                   "must be a non-empty string"}
        msg["group"] = group
        id_str = op.get("id", "$")
        if not isinstance(id_str, str):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_setid id must be "
                                   "a string"}
        if id_str != "$":
            parts = id_str.split("-")
            if (id_str in ("-", "+")
                    or len(parts) not in (1, 2)
                    or not parts[0].isdigit()
                    or int(parts[0]) > 2 ** 64 - 1
                    or (len(parts) == 2
                        and (not parts[1].isdigit()
                             or int(parts[1]) > 2 ** 64 - 1))):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline xgroup_setid id "
                                       "must be \"$\", \"0\", \"ms\", "
                                       "or \"ms-seq\""}
        msg["id"] = id_str
        entries_read = op.get("entries_read")
        if entries_read is not None and (
                not isinstance(entries_read, int)
                or isinstance(entries_read, bool) or entries_read < 0):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_setid "
                                   "entries_read must be a "
                                   "non-negative integer"}
        if entries_read is not None:
            msg["entries_read"] = entries_read
    if name == "xgroup_destroy":
        # ``group`` rides along with a pipelined xgroup_destroy,
        # validated here so a malformed one never goes on the
        # wire: a non-empty string group — the same shape the
        # server enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_destroy group "
                                   "must be a non-empty string"}
        msg["group"] = group
    if name == "xgroup_delconsumer":
        # ``group`` and ``consumer`` ride along with a pipelined
        # xgroup_delconsumer, validated here so a malformed one
        # never goes on the wire: non-empty string group and
        # consumer — the same shapes the server enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_delconsumer group "
                                   "must be a non-empty string"}
        msg["group"] = group
        consumer = op.get("consumer")
        if not isinstance(consumer, str) or not consumer:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_delconsumer "
                                   "consumer must be a non-empty "
                                   "string"}
        msg["consumer"] = consumer
    if name == "xgroup_createconsumer":
        # ``group`` and ``consumer`` ride along with a pipelined
        # xgroup_createconsumer, validated here so a malformed one
        # never goes on the wire: non-empty string group and
        # consumer — the same shapes the server enforces.
        group = op.get("group")
        if not isinstance(group, str) or not group:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_createconsumer "
                                   "group must be a non-empty string"}
        msg["group"] = group
        consumer = op.get("consumer")
        if not isinstance(consumer, str) or not consumer:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline xgroup_createconsumer "
                                   "consumer must be a non-empty "
                                   "string"}
        msg["consumer"] = consumer
    if name == "hset":
        # ``pairs`` rides along with a pipelined hset, validated
        # here so a malformed one never goes on the wire: a
        # non-empty list of at most 1000 [field, value] string
        # pairs — the same shape the server enforces (the server
        # also caps it, so a huge list is still a client error
        # there, not a log entry).
        pairs = op.get("pairs")
        if (not isinstance(pairs, list) or not pairs
                or len(pairs) > 1000
                or any(not isinstance(p, (list, tuple))
                       or len(p) != 2
                       or not isinstance(p[0], str)
                       or not isinstance(p[1], str)
                       for p in pairs)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline hset pairs must be a "
                                   "list of 1 to 1000 [field, value] "
                                   "string pairs"}
        msg["pairs"] = [[f, v] for f, v in pairs]
    if name == "hdel":
        # ``fields`` rides along with a pipelined hdel, validated
        # here so a malformed one never goes on the wire: a
        # non-empty list of at most 1000 strings — the same shape
        # the server enforces (the server also caps it, so a huge
        # list is still a client error there, not a log entry).
        fields = op.get("fields")
        if (not isinstance(fields, list) or not fields
                or len(fields) > 1000
                or any(not isinstance(f, str) for f in fields)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline hdel fields must be a "
                                   "list of 1 to 1000 strings"}
        msg["fields"] = list(fields)
    if name == "zadd":
        # ``pairs`` rides along with a pipelined zadd, validated
        # here so a malformed one never goes on the wire: a
        # non-empty list of at most 1000 [member, score] pairs —
        # the member a string, the score a finite number (a bool
        # is not one) — the same shape the server enforces (the
        # server also caps it, so a huge list is still a client
        # error there, not a log entry).
        pairs = op.get("pairs")
        if (not isinstance(pairs, list) or not pairs
                or len(pairs) > 1000
                or any(not isinstance(p, (list, tuple))
                       or len(p) != 2
                       or not isinstance(p[0], str)
                       or not isinstance(p[1], (int, float))
                       or isinstance(p[1], bool)
                       or not math.isfinite(p[1])
                       for p in pairs)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline zadd pairs must be a "
                                   "list of 1 to 1000 [member, score] "
                                   "pairs with a finite score"}
        msg["pairs"] = [[m, float(s)] for m, s in pairs]
    if name == "zrem":
        # ``members`` rides along with a pipelined zrem, validated
        # here so a malformed one never goes on the wire: a
        # non-empty list of at most 1000 strings — the same shape
        # the server enforces (the server also caps it, so a huge
        # list is still a client error there, not a log entry).
        members = op.get("members")
        if (not isinstance(members, list) or not members
                or len(members) > 1000
                or any(not isinstance(m, str) for m in members)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline zrem members must be a "
                                   "list of 1 to 1000 strings"}
        msg["members"] = list(members)
    if name == "zremrangebyscore":
        # ``min`` / ``max`` ride along with a pipelined
        # zremrangebyscore, validated here so a malformed one
        # never goes on the wire: numbers or Redis bound strings
        # ("-inf" / "+inf" for the ends, "(N" for an exclusive
        # bound) — the same shape the server enforces, parsed
        # with the store's own parser, so a bound that does not
        # parse is a client error here, not a log entry.
        low = op.get("min", "-inf")
        high = op.get("max", "+inf")
        for field, bound in (("min", low), ("max", high)):
            if (isinstance(bound, bool)
                    or not isinstance(bound, (str, int, float))):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline zremrangebyscore "
                                       f"{field} must be a number or "
                                       "a bound string"}
            try:
                _parse_zscore_bound(bound)
            except ValueError:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline zremrangebyscore "
                                       f"{field} is not a number or "
                                       "a bound string"}
        msg["min"] = low
        msg["max"] = high
    if name == "zremrangebyrank":
        # ``start`` / ``stop`` ride along with a pipelined
        # zremrangebyrank, validated here so a malformed one
        # never goes on the wire: both integers (a bool is not
        # one) — the same shape the server enforces (the server
        # also caps it, so a bad rank is still a client error
        # there, not a log entry).
        start = op.get("start", 0)
        stop = op.get("stop", -1)
        if (not isinstance(start, int) or isinstance(start, bool)
                or not isinstance(stop, int)
                or isinstance(stop, bool)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zremrangebyrank start "
                                   "and stop must be integers"}
        msg["start"] = start
        msg["stop"] = stop
    if name == "zremrangebylex":
        # ``min`` / ``max`` ride along with a pipelined
        # zremrangebylex, validated here so a malformed one
        # never goes on the wire: Redis bound strings ("-" /
        # "+" for the ends, "[name" for an inclusive bound,
        # "(name" for an exclusive bound just past it) — the
        # same shape the server enforces, parsed with the
        # store's own parser, so a bound that does not parse
        # is a client error here, not a log entry.
        low = op.get("min", "-")
        high = op.get("max", "+")
        for field, bound in (("min", low), ("max", high)):
            if not isinstance(bound, str):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline zremrangebylex "
                                       f"{field} must be a bound "
                                       "string"}
            try:
                _parse_zlex_bound(bound)
            except ValueError:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline zremrangebylex "
                                       f"{field} is not a bound "
                                       "string"}
        msg["min"] = low
        msg["max"] = high
    if name == "zincrby":
        # ``member`` and ``increment`` ride along with a pipelined
        # zincrby, validated here so a malformed one never goes on
        # the wire: a string member and a finite number for the
        # increment (an int counts, a bool is not one) — the same
        # shape the server enforces.
        member = op.get("member")
        increment = op.get("increment", 1.0)
        if not isinstance(member, str):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline zincrby member must be "
                                   "a string"}
        if (not isinstance(increment, (int, float))
                or isinstance(increment, bool)
                or not math.isfinite(increment)):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline zincrby increment must "
                                   "be a finite number"}
        msg["member"] = member
        msg["increment"] = increment
    if name in ("zpopmin", "zpopmax"):
        # ``count`` rides along with a pipelined zpopmin /
        # zpopmax, validated here so a malformed one never goes
        # on the wire: a positive integer (a bool is not one),
        # default 1 — the same shape the server enforces.
        count = op.get("count", 1)
        if (not isinstance(count, int) or isinstance(count, bool)
                or count < 1):
            return None, {"type": "client_response", "status": "error",
                          "error": f"pipeline {name} count must be a "
                                   "positive integer"}
        msg["count"] = count
    if name == "lmpop":
        # ``keys`` / ``where`` / ``count`` ride along with a
        # pipelined lmpop, validated here so a malformed one
        # never goes on the wire: a non-empty list of at most
        # 1000 string keys, LEFT / RIGHT matched
        # case-insensitively, a positive integer count
        # (a bool is not one), default 1 — the server's shapes.
        keys = op.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lmpop keys must be a "
                                   "list of 1 to 1000 strings"}
        where = op.get("where", "LEFT")
        if (not isinstance(where, str)
                or where.upper() not in ("LEFT", "RIGHT")):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lmpop where must be "
                                   "LEFT or RIGHT"}
        count = op.get("count", 1)
        if (not isinstance(count, int)
                or isinstance(count, bool) or count < 1):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline lmpop count must be a "
                                   "positive integer"}
        msg["keys"] = list(keys)
        msg["where"] = where.upper()
        msg["count"] = count
    if name == "zmpop":
        # ``keys`` / ``where`` / ``count`` ride along with a
        # pipelined zmpop, validated here so a malformed one
        # never goes on the wire: a non-empty list of at most
        # 1000 string keys, a where of MIN / MAX matched
        # case-insensitively, and a positive integer count
        # (a bool is not one), default 1 — the same shapes
        # the server enforces.
        keys = op.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zmpop keys must be a "
                                   "list of 1 to 1000 strings"}
        where = op.get("where", "MIN")
        if (not isinstance(where, str)
                or where.upper() not in ("MIN", "MAX")):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zmpop where must be "
                                   "MIN or MAX"}
        count = op.get("count", 1)
        if (not isinstance(count, int)
                or isinstance(count, bool) or count < 1):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zmpop count must be a "
                                   "positive integer"}
        msg["keys"] = list(keys)
        msg["where"] = where.upper()
        msg["count"] = count
    if name in ("zunionstore", "zinterstore"):
        # ``keys`` / ``weights`` / ``aggregate`` ride along with
        # a pipelined zunionstore / zinterstore, validated here
        # so a malformed one never goes on the wire: a non-empty
        # list of at most 1000 string source keys, one finite
        # weight per key when weights are given (a bool is not
        # one), and an aggregate of SUM / MIN / MAX, matched
        # case-insensitively — the same shapes the server
        # enforces (the server also caps the keys, so a huge
        # list is still a client error there, not a log entry).
        keys = op.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return None, {"type": "client_response", "status": "error",
                          "error": f"pipeline {name} keys must be a "
                                   "list of 1 to 1000 strings"}
        msg["keys"] = list(keys)
        weights = op.get("weights")
        if weights is not None:
            if (not isinstance(weights, list)
                    or len(weights) != len(keys)
                    or any(not isinstance(w, (int, float))
                           or isinstance(w, bool)
                           or not math.isfinite(w)
                           for w in weights)):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline {name} weights "
                                       "must be a list of one "
                                       "finite weight per key"}
            msg["weights"] = [float(w) for w in weights]
        aggregate = op.get("aggregate", "SUM")
        if (not isinstance(aggregate, str)
                or aggregate.upper() not in ("SUM", "MIN", "MAX")):
            return None, {"type": "client_response", "status": "error",
                          "error": f"pipeline {name} aggregate must "
                                   "be SUM, MIN, or MAX"}
        msg["aggregate"] = aggregate.upper()
    if name == "zrangestore":
        # ``src`` / ``by`` / ``rev`` / ``min`` / ``max`` /
        # ``offset`` / ``count`` ride along with a pipelined
        # zrangestore, validated here so a malformed one never
        # goes on the wire: a string source key, a ``by`` of
        # RANK / SCORE / LEX matched case-insensitively, a bool
        # ``rev``, bounds in that mode's shape — integers by
        # rank, numbers or Redis bound strings by score, bound
        # strings by lex, parsed with the store's own parsers —
        # and an integer LIMIT offset and an integer-or-absent
        # count — the same shapes the server enforces (the
        # server also parses the bounds, so a bad bound is still
        # a client error there, not a log entry).
        src = op.get("src")
        if not isinstance(src, str):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zrangestore src must "
                                   "be a string"}
        msg["src"] = src
        by = op.get("by", "RANK")
        if (not isinstance(by, str)
                or by.upper() not in ("RANK", "SCORE", "LEX")):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zrangestore by must "
                                   "be RANK, SCORE, or LEX"}
        msg["by"] = by.upper()
        rev = op.get("rev", False)
        if not isinstance(rev, bool):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zrangestore rev must "
                                   "be a bool"}
        msg["rev"] = rev
        by = by.upper()
        low = op.get("min", 0 if by == "RANK" else
                     "-inf" if by == "SCORE" else "-")
        high = op.get("max", -1 if by == "RANK" else
                      "+inf" if by == "SCORE" else "+")
        if by == "RANK":
            if (not isinstance(low, int)
                    or isinstance(low, bool)
                    or not isinstance(high, int)
                    or isinstance(high, bool)):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline zrangestore min "
                                       "and max must be integers"}
        elif by == "SCORE":
            for field, bound in (("min", low), ("max", high)):
                if (isinstance(bound, bool)
                        or not isinstance(bound, (str, int, float))):
                    return None, {"type": "client_response",
                                  "status": "error",
                                  "error": "pipeline zrangestore "
                                           f"{field} must be a number "
                                           "or a bound string"}
                try:
                    _parse_zscore_bound(bound)
                except ValueError:
                    return None, {"type": "client_response",
                                  "status": "error",
                                  "error": "pipeline zrangestore "
                                           f"{field} is not a number "
                                           "or a bound string"}
        else:
            for field, bound in (("min", low), ("max", high)):
                if not isinstance(bound, str):
                    return None, {"type": "client_response",
                                  "status": "error",
                                  "error": "pipeline zrangestore "
                                           f"{field} must be a bound "
                                           "string"}
                try:
                    _parse_zlex_bound(bound)
                except ValueError:
                    return None, {"type": "client_response",
                                  "status": "error",
                                  "error": "pipeline zrangestore "
                                           f"{field} is not a bound "
                                           "string"}
        msg["min"] = low
        msg["max"] = high
        offset = op.get("offset", 0)
        if (not isinstance(offset, int)
                or isinstance(offset, bool)):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zrangestore offset "
                                   "must be an integer"}
        msg["offset"] = offset
        count = op.get("count")
        if (count is not None
                and (not isinstance(count, int)
                     or isinstance(count, bool))):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline zrangestore count "
                                   "must be an integer"}
        if count is not None:
            msg["count"] = count
    if name in ("zdiffstore", "sinterstore", "sunionstore",
                "sdiffstore"):
        # ``keys`` ride along with a pipelined zdiffstore (or a
        # set STORE form),
        # validated here so a malformed one never goes on the
        # wire: a non-empty list of at most 1000 string source
        # keys — the same shape the server enforces (the server
        # also caps the keys, so a huge list is still a client
        # error there, not a log entry).
        keys = op.get("keys")
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            return None, {"type": "client_response", "status": "error",
                          "error": f"pipeline {name} keys must "
                                   "be a list of 1 to 1000 strings"}
        msg["keys"] = list(keys)
    if name == "setex":
        # ``seconds`` rides along with a pipelined setex,
        # validated here so a malformed one never goes on the
        # wire: an integer number of wall-clock seconds,
        # 1..1,000,000, the same bounds the server enforces.
        seconds = op.get("seconds")
        if (not isinstance(seconds, int) or isinstance(seconds, bool)
                or seconds < 1 or seconds > 1_000_000):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline setex seconds must be "
                                   "an integer between 1 and 1000000"}
        msg["seconds"] = seconds
    if name == "psetex":
        # ``milliseconds`` rides along with a pipelined psetex,
        # validated here so a malformed one never goes on the
        # wire: an integer number of wall-clock milliseconds,
        # 1..1,000,000,000 — the same bounds the server
        # enforces.
        ms = op.get("milliseconds")
        if (not isinstance(ms, int) or isinstance(ms, bool)
                or ms < 1 or ms > 1_000_000_000):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline psetex milliseconds "
                                   "must be an integer between "
                                   "1 and 1000000000"}
        msg["milliseconds"] = ms
    if name == "expireat":
        # ``timestamp`` rides along with a pipelined expireat,
        # validated here so a malformed one never goes on the
        # wire: a positive integer number of Unix seconds — the
        # same shape the server enforces.
        ts = op.get("timestamp")
        if (not isinstance(ts, int) or isinstance(ts, bool)
                or ts < 1):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline expireat timestamp "
                                   "must be a positive integer"}
        msg["timestamp"] = ts
    if name == "pexpireat":
        # ``timestamp_ms`` rides along with a pipelined
        # pexpireat, validated here so a malformed one never
        # goes on the wire: a positive integer number of Unix
        # milliseconds — the same shape the server enforces.
        ts = op.get("timestamp_ms")
        if (not isinstance(ts, int) or isinstance(ts, bool)
                or ts < 1):
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline pexpireat timestamp_ms "
                                   "must be a positive integer"}
        msg["timestamp_ms"] = ts
    if name == "pexpire":
        # ``milliseconds`` rides along with a pipelined
        # pexpire, validated here so a malformed one never
        # goes on the wire: an integer number of wall-clock
        # milliseconds, 1..1,000,000,000 — the same bounds
        # the server enforces.
        ms = op.get("milliseconds")
        if (not isinstance(ms, int) or isinstance(ms, bool)
                or ms < 1 or ms > 1_000_000_000):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": "pipeline pexpire milliseconds "
                                   "must be an integer between "
                                   "1 and 1000000000"}
        msg["milliseconds"] = ms
    if name in ("expireat", "pexpireat", "pexpire"):
        # The NX / XX / GT / LT condition flags ride along with
        # a pipelined expireat / pexpireat / pexpire, validated
        # here so a
        # malformed one never goes on the wire: bare booleans,
        # NX never with XX, GT, or LT, GT and LT never
        # together — the same shapes the server enforces.
        for field in ("nx", "xx", "gt", "lt"):
            if (op.get(field) is not None
                    and op[field] is not True):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline {name} "
                                       f"{field.upper()} takes "
                                       "no argument"}
        if op.get("nx") and (op.get("xx") or op.get("gt")
                             or op.get("lt")):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": f"pipeline {name} NX and XX, "
                                   "GT or LT options at the "
                                   "same time are not "
                                   "compatible"}
        if op.get("gt") and op.get("lt"):
            return None, {"type": "client_response",
                          "status": "error",
                          "error": f"pipeline {name} GT and LT "
                                   "options at the same time "
                                   "are not compatible"}
        for field in ("nx", "xx", "gt", "lt"):
            if op.get(field):
                msg[field] = True
    if name == "getex":
        # At most one expiry option rides along with a pipelined
        # getex, validated here so a malformed one never goes on
        # the wire: EX / PX a relative count of log entries,
        # 1..1,000,000, like ttl_entries; EXAT / PXAT an absolute
        # log index, a positive integer; PERSIST a bare flag —
        # the same shapes the server enforces. Anything else on
        # the op is an unknown option, not a silently ignored
        # field.
        options = [f for f in ("ex", "px", "exat", "pxat", "persist")
                   if op.get(f) is not None]
        extra = [f for f in op
                 if f not in ("op", "key", "ex", "px", "exat",
                              "pxat", "persist")
                 and op.get(f) is not None]
        if extra:
            return None, {"type": "client_response", "status": "error",
                          "error": f"unknown getex option: {extra[0]}"}
        if len(options) > 1:
            return None, {"type": "client_response", "status": "error",
                          "error": "pipeline getex takes at most one "
                                   "of EX, PX, EXAT, PXAT, PERSIST"}
        if "ex" in options or "px" in options:
            field = "ex" if "ex" in options else "px"
            n = op[field]
            if (not isinstance(n, int) or isinstance(n, bool)
                    or n < 1 or n > 1_000_000):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline getex {field.upper()} "
                                       "must be an integer between 1 "
                                       "and 1000000"}
            msg[field] = n
        elif "exat" in options or "pxat" in options:
            field = "exat" if "exat" in options else "pxat"
            t = op[field]
            if (not isinstance(t, int) or isinstance(t, bool)
                    or t < 1):
                return None, {"type": "client_response",
                              "status": "error",
                              "error": f"pipeline getex {field.upper()} "
                                       "must be a positive integer"}
            msg[field] = t
        elif "persist" in options:
            if op["persist"] is not True:
                return None, {"type": "client_response",
                              "status": "error",
                              "error": "pipeline getex PERSIST takes "
                                       "no argument"}
            msg["persist"] = True
    return msg, None


def pipeline(node_addr: tuple[str, int], ops: list,
             timeout: float = 12.0, depth: int = 50) -> list[dict]:
    """Send many writes pipelined over one connection.

    One ``set`` / ``del`` / ``cas`` / ``incr`` / ``setnx`` /
    ``msetnx`` /
    ``getset`` / ``append`` / ``getdel`` / ``rename`` / ``renamenx`` /
    ``copy`` / ``getex`` / ``setrange`` /
    ``setbit`` / ``bitop`` / ``pfadd`` / ``setex`` / ``psetex`` /
    ``expireat`` /
    ``pexpireat`` / ``pexpire`` / ``persist``
    op per
    dict (see
    ``Session.pipeline`` for the shapes): the ops go out in
    batches of ``depth`` on a single persistent socket and the
    replies come back aligned by position. Each op carries a
    dedup id from a fresh one-shot session, so a re-send after a
    redirect or a lost reply cannot apply twice — but the session
    is discarded when the call returns, so a retry of the whole
    call later is a new session and its writes are new writes.
    An empty list sends nothing and returns an empty list.
    """
    if not ops:
        return []
    with Session(node_addr, pool_size=0) as session:
        return session.pipeline(ops, depth=depth, timeout=timeout)


def request_many(node_addr: tuple[str, int], msgs: list[dict],
                 timeout: float = 12.0, depth: int = 50) -> list[dict]:
    """Send many idempotent requests pipelined over one connection.

    The messages go out in batches of ``depth`` on a single
    persistent socket and the replies come back aligned by position:
    the i-th reply answers the i-th message. A batch that hits a
    follower is re-sent once to the leader it names, like
    ``request`` follows a redirect; a batch that fails mid-way (a
    ``None`` reply) is returned as-is with an ``error`` response in
    that position, and the caller decides whether to retry it — the
    connection is gone by then, so a retry starts fresh.

    Only for idempotent messages: reads, and writes that carry a
    dedup session id (``client_id`` + ``request_id``) — a batch
    re-sent after a redirect or a lost reply repeats every message
    in it, so a write without a dedup id could apply twice, while
    one with an id returns the first attempt's result instead.
    ``Session.pipeline`` assigns one id per op and retries lost
    replies with the same ids for exactly this reason.
    """
    if not msgs:
        return []
    conn = PipelinedConnection(node_addr[0], node_addr[1],
                               timeout=timeout)
    host, port = node_addr
    replies: list[dict] = []
    try:
        for start in range(0, len(msgs), depth):
            batch = msgs[start:start + depth]
            batch_replies = _request_batch(conn, host, port, batch,
                                           timeout)
            replies.extend(batch_replies)
    finally:
        conn.close()
    return replies


def _request_batch(conn: PipelinedConnection, host: str, port: int,
                   batch: list[dict], timeout: float) -> list[dict]:
    """One pipelined batch, following a leader redirect once.

    A ``not_leader`` reply names the leader; the whole batch is
    re-sent to it on a fresh connection, since the follower answered
    nothing from the batch. After one redirect the replies are
    returned as they came back, redirect or not — the caller sees
    them. A ``None`` reply (the connection died mid-batch) becomes
    an ``error`` response in that position."""
    for _ in range(MAX_REDIRECTS):
        raw = conn.call_many(batch)
        responses = [
            r if r is not None else
            {"type": "client_response", "status": "error",
             "error": f"node {host}:{port} did not answer"}
            for r in raw
        ]
        leader = None
        for resp in responses:
            if (resp.get("status") == "not_leader"
                    and resp.get("leader_addr")):
                leader = resp["leader_addr"]
                break
        if leader is None:
            return responses
        host, port = leader[0], int(leader[1])
        conn.close()
        conn.host, conn.port = host, port
    return [{"type": "client_response", "status": "error",
             "error": "too many leader redirects"}] * len(batch)


def get_many(node_addr: tuple[str, int], keys: list[str],
             timeout: float = 12.0, depth: int = 50) -> list[dict]:
    """Read many keys with one pipelined connection.

    One ``get`` per key, sent in batches of ``depth`` without
    waiting between them; the replies come back in key order. Each
    reply is the plain ``get`` response (``status`` ``ok`` with the
    value, or ``ok`` with ``value`` ``None`` for a missing key) —
    a failed read is an ``error`` response in that position, never
    an exception, so a partial batch is still usable.
    """
    msgs = [{"type": "client", "op": "get", "key": key} for key in keys]
    return request_many(node_addr, msgs, timeout=timeout, depth=depth)


def mget(node_addr: tuple[str, int], keys: list[str],
         timeout: float = 12.0) -> dict:
    """Read many keys with one ``mget`` RPC, following leader
    redirects like ``request``.

    One request serves the whole batch through the leader's
    ReadIndex path, so the per-key cost is one state machine lookup
    instead of one dispatch each — the single-request equivalent of
    ``get_many``'s pipelined batch, without the round trips between
    requests. The reply is the plain ``mget`` response
    (``status`` ``ok`` with ``values`` aligned with ``keys``, None
    for a missing key); an empty list never goes on the wire and
    returns the server's error shape instead."""
    if not keys:
        return {"type": "client_response", "status": "error",
                "error": "mget takes a list of 1-1000 keys"}
    return request(node_addr, {"type": "client", "op": "mget",
                               "keys": list(keys)}, timeout=timeout)


def ttl(node_addr: tuple[str, int], key: str,
        timeout: float = 12.0) -> dict:
    """Ask how many more log entries ``key`` has left before it
    expires, following leader redirects like ``request``.

    One request serves the query through the leader's ReadIndex
    path, so the number reflects the committed state as of one
    read index. The reply is the plain ``ttl`` response
    (``status`` ``ok`` with ``ttl`` — the remaining entries in
    Redis's convention: -2 the key does not exist, -1 it exists
    with no deadline, otherwise the entries left — plus
    ``deadline``, the absolute log index at which the key is
    purged, or None without one)."""
    return request(node_addr, {"type": "client", "op": "ttl",
                               "key": key}, timeout=timeout)


def expiretime(node_addr: tuple[str, int], key: str,
               timeout: float = 12.0) -> dict:
    """Ask when ``key`` dies, as an absolute Unix time in
    seconds (v0.142.0), following leader redirects like
    ``request``.

    One request serves the query through the leader's
    ReadIndex path, so the answer reflects the committed
    state as of one read index. The reply is the plain
    ``expiretime`` response (``status`` ``ok`` with
    ``expiretime`` — Redis EXPIRETIME's convention: -2 the
    key does not exist, -1 it exists with no wall-clock
    deadline, otherwise the whole seconds of its wall
    deadline — plus ``wall_deadline``, the exact deadline or
    None, and ``deadline``, the key's log-entry deadline
    index or None, so a log-entry key's -1 still names its
    purge index)."""
    return request(node_addr, {"type": "client",
                               "op": "expiretime",
                               "key": key}, timeout=timeout)


def pexpiretime(node_addr: tuple[str, int], key: str,
                timeout: float = 12.0) -> dict:
    """Ask when ``key`` dies, as an absolute Unix time in
    milliseconds (v0.142.0), following leader redirects like
    ``request``.

    The reply is the plain ``pexpiretime`` response
    (``status`` ``ok`` with ``pexpiretime`` — Redis
    PEXPIRETIME's convention: -2 the key does not exist, -1
    it exists with no wall-clock deadline, otherwise its
    wall deadline in milliseconds — plus the exact
    ``wall_deadline`` and the log-entry ``deadline``, exactly
    as ``expiretime`` reports them)."""
    return request(node_addr, {"type": "client",
                               "op": "pexpiretime",
                               "key": key}, timeout=timeout)


def pttl(node_addr: tuple[str, int], key: str,
         timeout: float = 12.0) -> dict:
    """Ask how many more wall-clock milliseconds ``key`` has
    left before it expires (v0.143.0), following leader
    redirects like ``request``.

    One request serves the query through the leader's
    ReadIndex path, so the answer reflects the committed
    state as of one read index. The reply is the plain
    ``pttl`` response (``status`` ``ok`` with ``pttl`` —
    Redis PTTL's convention: -2 the key does not exist, -1
    it exists with no wall-clock deadline, otherwise the
    milliseconds left — plus ``wall_deadline``, the exact
    deadline or None, and ``deadline``, the key's log-entry
    deadline index or None, so a log-entry key's -1 still
    names its purge index)."""
    return request(node_addr, {"type": "client", "op": "pttl",
                               "key": key}, timeout=timeout)


def expire(node_addr: tuple[str, int], key: str, entries: int,
           nx: bool = False, xx: bool = False, gt: bool = False,
           lt: bool = False, timeout: float = 12.0) -> dict:
    """Set a deadline on an existing key, following leader redirects
    like ``request``.

    One request appends the expire entry, so the deadline is this
    entry's log index + ``entries`` — the same log-index units as a
    ``set`` with ``ttl_entries``. The reply is the plain expire
    response (``status`` ``ok`` with ``expire`` 1 when the key
    exists — plus ``deadline``, the absolute log index at which the
    key is purged — and 0 when it does not, like Redis's EXPIRE).
    The ``nx`` / ``xx`` / ``gt`` / ``lt`` condition flags
    (v0.145.0) are decided at apply time exactly as
    ``Session.expire`` documents them; a condition not met
    answers 0 with the recorded deadline named."""
    msg = {"type": "client", "op": "expire", "key": key,
           "ttl_entries": entries}
    for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                        ("lt", lt)):
        if flag:
            msg[field] = True
    return request(node_addr, msg, timeout=timeout)


def setex(node_addr: tuple[str, int], key: str, value: str,
          seconds: int, timeout: float = 12.0) -> dict:
    """Write one key with a wall-clock TTL, Redis SETEX, following
    leader redirects like ``request``.

    One request appends the setex entry, so the deadline is the
    leader's wall clock at log time + ``seconds`` — an absolute
    Unix time every replica applies, so the key dies everywhere at
    the same wall-clock moment (up to clock skew between nodes).
    The reply is the plain write response (``status`` ``ok`` with
    the entry's index and term)."""
    return request(node_addr, {"type": "client", "op": "setex",
                               "key": key, "value": value,
                               "seconds": seconds}, timeout=timeout)


def psetex(node_addr: tuple[str, int], key: str, value: str,
           milliseconds: int, timeout: float = 12.0) -> dict:
    """Write one key with a wall-clock TTL in milliseconds,
    Redis PSETEX (v0.147.0), following leader redirects like
    ``request``.

    One request appends the psetex entry, so the deadline is
    the leader's wall clock at log time + ``milliseconds`` —
    an absolute Unix time every replica applies, so the key
    dies everywhere at the same wall-clock moment (up to clock
    skew between nodes). The reply is the plain write response
    (``status`` ``ok`` with the entry's index and term), like
    ``setex``; read the deadline back through ``ttl`` /
    ``pttl``."""
    return request(node_addr, {"type": "client", "op": "psetex",
                               "key": key, "value": value,
                               "milliseconds": milliseconds},
                   timeout=timeout)


def expireat(node_addr: tuple[str, int], key: str, timestamp: int,
             nx: bool = False, xx: bool = False, gt: bool = False,
             lt: bool = False, timeout: float = 12.0) -> dict:
    """Set an absolute wall-clock deadline on an existing key,
    following leader redirects like ``request``.

    One request appends the expireat entry, so the deadline is the
    absolute Unix time ``timestamp`` (seconds) — fixed by the
    leader at log time, so every replica applies the same
    deadline. The reply is the plain expireat response (``status``
    ``ok`` with ``expireat`` 1 when the key exists — plus
    ``wall_deadline``, the absolute Unix time at which the key is
    purged — and 0 when it does not, like Redis's EXPIREAT). A
    timestamp already past deletes the key outright and still
    answers 1, with ``deleted`` set. The ``nx`` / ``xx`` /
    ``gt`` / ``lt`` condition flags (v0.145.0) are decided at
    apply time exactly as ``Session.expireat`` documents them;
    a condition not met answers 0, deletes nothing, and names
    the recorded deadline."""
    msg = {"type": "client", "op": "expireat", "key": key,
           "timestamp": timestamp}
    for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                        ("lt", lt)):
        if flag:
            msg[field] = True
    return request(node_addr, msg, timeout=timeout)


def pexpireat(node_addr: tuple[str, int], key: str,
              timestamp_ms: int, nx: bool = False,
              xx: bool = False, gt: bool = False,
              lt: bool = False, timeout: float = 12.0) -> dict:
    """Set an absolute wall-clock deadline on an existing key,
    following leader redirects like ``request``.

    One request appends the pexpireat entry, so the deadline is the
    absolute Unix time ``timestamp_ms`` (milliseconds) — the leader
    divides by 1000 before the entry is logged, so the deadline
    the replicas apply is still an absolute Unix time in seconds.
    The reply is the plain pexpireat response (``status`` ``ok``
    with ``pexpireat`` 1 when the key exists — plus
    ``wall_deadline``, the deadline in seconds — and 0 when it
    does not, like Redis's PEXPIREAT). A timestamp already past
    deletes the key outright and still answers 1, with ``deleted``
    set. The ``nx`` / ``xx`` / ``gt`` / ``lt`` condition flags
    (v0.145.0) are decided at apply time exactly as
    ``Session.pexpireat`` documents them."""
    msg = {"type": "client", "op": "pexpireat", "key": key,
           "timestamp_ms": timestamp_ms}
    for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                        ("lt", lt)):
        if flag:
            msg[field] = True
    return request(node_addr, msg, timeout=timeout)


def pexpire(node_addr: tuple[str, int], key: str,
            milliseconds: int, nx: bool = False,
            xx: bool = False, gt: bool = False,
            lt: bool = False, timeout: float = 12.0) -> dict:
    """Set a relative wall-clock deadline on an existing key,
    following leader redirects like ``request``.

    One request appends the pexpire entry, so the deadline is
    the leader's wall clock at log time + ``milliseconds`` —
    an absolute Unix time every replica applies, so the key
    dies everywhere at the same wall-clock moment (up to
    clock skew between nodes), Redis PEXPIRE. The reply is
    the plain pexpire response (``status`` ``ok`` with
    ``pexpire`` 1 when the key exists — plus
    ``wall_deadline``, the deadline in seconds — and 0 when
    it does not, like Redis's PEXPIRE). The ``nx`` / ``xx`` /
    ``gt`` / ``lt`` condition flags (v0.145.0) are decided at
    apply time exactly as ``Session.pexpire`` documents
    them; a condition not met answers 0 and names the
    recorded deadline."""
    msg = {"type": "client", "op": "pexpire", "key": key,
           "milliseconds": milliseconds}
    for field, flag in (("nx", nx), ("xx", xx), ("gt", gt),
                        ("lt", lt)):
        if flag:
            msg[field] = True
    return request(node_addr, msg, timeout=timeout)


def persist(node_addr: tuple[str, int], key: str,
            timeout: float = 12.0) -> dict:
    """Remove a key's deadline, Redis PERSIST, following
    leader redirects like ``request``.

    One request appends the persist entry, so whichever
    deadline kind is recorded at that point in the log —
    log-entry or wall-clock — is cleared on every replica
    and the key lives until deleted. The reply is the
    plain persist response (``status`` ``ok`` with
    ``persist`` 1 when a deadline was removed — plus
    ``deadline`` / ``wall_deadline``, the cleared purge
    index / absolute Unix time, each None when that kind
    was not recorded — and 0 when the key is missing or
    had no deadline, like Redis's PERSIST)."""
    return request(node_addr, {"type": "client", "op": "persist",
                               "key": key}, timeout=timeout)


def incr(node_addr: tuple[str, int], key: str, by: int = 1,
         timeout: float = 12.0) -> dict:
    """Atomically add ``by`` (default 1) to the key's integer value,
    following leader redirects like ``request``.

    One request appends the incr entry, so the new value is decided
    at the entry's position in the log — the single-request
    equivalent of a read-modify-write, without the race. The reply
    is the plain incr response (``status`` ``ok`` with the new
    value as a string, or ``incr_failed`` with a reason —
    ``not_an_integer`` when the current value is not an integer,
    ``overflow`` when the result would leave the signed 64-bit
    range — and the current value). A missing key counts as 0, so
    the first incr creates it at ``by``."""
    return request(node_addr, {"type": "client", "op": "incr",
                               "key": key, "by": by},
                   timeout=timeout)


def incrbyfloat(node_addr: tuple[str, int], key: str,
                by: float = 1.0, timeout: float = 12.0) -> dict:
    """Atomically add ``by`` (default 1.0) to the key's float value,
    following leader redirects like ``request``.

    One request appends the incrbyfloat entry, so the new value is
    decided at the entry's position in the log — the single-request
    equivalent of a read-modify-write, without the race. The reply
    is the plain incrbyfloat response (``status`` ``ok`` with the
    new value as a string, or ``incrbyfloat_failed`` with a reason —
    ``not_a_float`` when the current value is not a valid float,
    ``overflow`` when the result would be NaN or Infinity — and
    the current value). A missing key counts as 0, so the first
    incrbyfloat creates it at ``by``."""
    return request(node_addr, {"type": "client", "op": "incrbyfloat",
                               "key": key, "by": by},
                   timeout=timeout)


def setnx(node_addr: tuple[str, int], key: str, value: str,
          timeout: float = 12.0) -> dict:
    """Set the key only if it does not already exist, following
    leader redirects like ``request`` — Redis SETNX.

    One request appends the setnx entry, so the outcome is decided
    at the entry's position in the log: two concurrent setnx on
    the same key race in log order and exactly one wins. The reply
    is the plain setnx response (``status`` ``ok`` with ``setnx``
    1 when the key was created and 0 when it already existed —
    and the existing value is left untouched)."""
    return request(node_addr, {"type": "client", "op": "setnx",
                               "key": key, "value": value},
                   timeout=timeout)


def getset(node_addr: tuple[str, int], key: str, value: str,
           timeout: float = 12.0) -> dict:
    """Atomically set the key and return its old value, following
    leader redirects like ``request`` — Redis GETSET.

    One request appends the getset entry, so the old value is
    decided at the entry's position in the log: the reply is the
    plain getset response (``status`` ``ok`` with ``old_value``
    — the value the key held before this write, or None when the
    key did not exist — and the key holds ``value`` after). A
    getset always writes, even on a missing key, which it
    creates, and it keeps the key's TTL deadline, like a CAS."""
    return request(node_addr, {"type": "client", "op": "getset",
                               "key": key, "value": value},
                   timeout=timeout)


def append(node_addr: tuple[str, int], key: str, value: str,
           timeout: float = 12.0) -> dict:
    """Append ``value`` to the key's string value, following leader
    redirects like ``request`` — Redis APPEND.

    One request appends the append entry, so the new value and
    length are decided at the entry's position in the log: the
    reply is the plain append response (``status`` ``ok`` with
    the new ``value`` and its ``length`` — or ``append_failed``
    with reason ``wrongtype`` when the current value is not a
    string). A missing key is created holding just ``value``, and
    a successful append keeps the key's TTL deadline, like a
    CAS."""
    return request(node_addr, {"type": "client", "op": "append",
                               "key": key, "value": value},
                   timeout=timeout)


def strlen(node_addr: tuple[str, int], key: str,
           timeout: float = 12.0) -> dict:
    """Ask how long the string value at ``key`` is, following leader
    redirects like ``request`` — Redis STRLEN.

    One request serves the length through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is the
    plain strlen response (``status`` ``ok`` with ``length`` — 0
    when the key does not exist — plus the ``read_index`` /
    ``read_term`` the length was measured at)."""
    return request(node_addr, {"type": "client", "op": "strlen",
                               "key": key}, timeout=timeout)


def exists(node_addr: tuple[str, int], keys: list[str],
           timeout: float = 12.0) -> dict:
    """Ask how many of ``keys`` exist, following leader
    redirects like ``request`` — Redis EXISTS.

    One request serves the whole batch through the leader's
    ReadIndex path, so the count reflects the committed state
    as of one read index, exactly as linearizable as a
    ``get``; a key named twice counts twice when it exists.
    The reply is the plain exists response (``status`` ``ok``
    with ``exists`` plus the ``read_index`` / ``read_term``
    the count was measured at). A key list that is not
    1-1000 strings never goes on the wire and returns the
    server's error shape instead."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "exists takes a list of 1-1000 keys"}
    return request(node_addr, {"type": "client", "op": "exists",
                               "keys": list(keys)},
                   timeout=timeout)


def dbsize(node_addr: tuple[str, int],
           timeout: float = 12.0) -> dict:
    """Ask how many keys the store holds, following leader
    redirects like ``request`` — Redis DBSIZE.

    One request serves the count through the leader's
    ReadIndex path, so it reflects the committed state as of
    one read index, exactly as linearizable as a ``get``;
    every value kind counts once. The reply is the plain
    dbsize response (``status`` ``ok`` with ``dbsize`` plus
    the ``read_index`` / ``read_term`` the count was measured
    at)."""
    return request(node_addr, {"type": "client", "op": "dbsize"},
                   timeout=timeout)


def bigkeys(node_addr: tuple[str, int],
            timeout: float = 12.0) -> dict:
    """Ask for the largest key of each type, following
    leader redirects like ``request`` — redis-cli
    ``--bigkeys`` as one read instead of a client-side
    SCAN walk.

    One request serves the scan through the leader's
    ReadIndex path, so the keyspace measured is the
    committed one as of one read index, exactly as
    linearizable as a ``get``. The reply is the plain
    bigkeys response (``status`` ``ok`` with ``bigkeys``
    — ``keys`` plus a ``types`` entry per type name:
    ``count``, ``biggest``, ``size``, ``avg_size``, size
    being the type's own length, not bytes — plus the
    ``read_index`` / ``read_term``). The scan notes no
    access itself."""
    return request(node_addr, {"type": "client", "op": "bigkeys"},
                   timeout=timeout)


def memkeys(node_addr: tuple[str, int],
            timeout: float = 12.0) -> dict:
    """Ask for the largest key of each type by memory
    estimate, following leader redirects like ``request``
    — redis-cli ``--memkeys`` as one read instead of a
    client-side SCAN walk calling MEMORY USAGE per key.

    One request serves the scan through the leader's
    ReadIndex path, so the keyspace measured is the
    committed one as of one read index, exactly as
    linearizable as a ``get``. The reply is the plain
    memkeys response (``status`` ``ok`` with ``memkeys``
    — ``keys`` plus a ``types`` entry per type name:
    ``count``, ``biggest``, ``size``, ``avg_size``, size
    being the key's ``memory_usage`` estimate in bytes —
    plus the ``read_index`` / ``read_term``). The scan
    notes no access itself."""
    return request(node_addr, {"type": "client", "op": "memkeys"},
                   timeout=timeout)


def hotkeys(node_addr: tuple[str, int],
            timeout: float = 12.0) -> dict:
    """Ask for the most-accessed keys by LFU frequency,
    following leader redirects like ``request`` —
    redis-cli ``--hotkeys`` as one read instead of a
    client-side SCAN walk calling OBJECT FREQ per key.

    One request serves the scan through the leader's
    ReadIndex path, so the keyspace ranked is the
    committed one as of one read index, exactly as
    linearizable as a ``get``; the counters ranked are
    the serving node's local access metadata, never
    replicated, as OBJECT FREQ's are. The reply is the
    plain hotkeys response (``status`` ``ok`` with
    ``hotkeys`` — ``keys`` plus ``hot``, at most ten
    entries hottest first with ``key`` / ``freq`` /
    ``type``, only keys above the initial counter
    named — plus the ``read_index`` / ``read_term``).
    The scan notes no access itself."""
    return request(node_addr, {"type": "client", "op": "hotkeys"},
                   timeout=timeout)


def scan(node_addr: tuple[str, int], cursor: int = 0,
         match: str | None = None, count: int = 10,
         key_type: str | None = None,
         timeout: float = 12.0) -> dict:
    """Ask for one page of the keyspace, following leader
    redirects like ``request`` — Redis SCAN.

    One request serves the page through the leader's
    ReadIndex path, so it reflects the committed state as of
    one read index, exactly as linearizable as a ``get``:
    the keys from ``cursor`` on, at most ``count`` keys
    examined, filtered by the glob in ``match`` and the type
    name in ``key_type`` (Redis's TYPE) when given. The
    reply is the plain scan response (``status`` ``ok`` with
    ``cursor`` — 0 when the scan is done — and ``keys``,
    plus the ``read_index`` / ``read_term`` the page was
    measured at). A bad cursor, match, count, or key_type
    never goes on the wire and returns the server's error
    shape instead."""
    if not isinstance(cursor, int) or isinstance(cursor, bool) \
            or cursor < 0:
        return {"type": "client_response", "status": "error",
                "error": "scan cursor must be a "
                         "non-negative integer"}
    if match is not None and not isinstance(match, str):
        return {"type": "client_response", "status": "error",
                "error": "scan match must be a string"}
    if not isinstance(count, int) or isinstance(count, bool) \
            or count < 1 or count > 1000:
        return {"type": "client_response", "status": "error",
                "error": "scan count must be an integer "
                         "between 1 and 1000"}
    if key_type is not None and key_type not in (
            "string", "hash", "list", "set", "zset", "stream"):
        return {"type": "client_response", "status": "error",
                "error": "scan key_type must be one of "
                         "string, hash, list, set, zset, "
                         "stream"}
    msg: dict = {"type": "client", "op": "scan",
                 "cursor": cursor, "count": count}
    if match is not None:
        msg["match"] = match
    if key_type is not None:
        msg["key_type"] = key_type
    return request(node_addr, msg, timeout=timeout)


def scan_all(node_addr: tuple[str, int],
             match: str | None = None, count: int = 10,
             key_type: str | None = None,
             timeout: float = 12.0) -> dict:
    """Read every matching key by paging through the ``scan``
    RPC, following leader redirects like ``request``: each
    page examines at most ``count`` keys, then resumes from
    the page's ``cursor`` until a page answers cursor 0.
    The reply is one merged ``scan`` response — every
    matching key in sorted order, ``cursor`` 0 — plus
    ``pages``, how many RPCs the walk took. Each page is
    linearizable on its own, but the walk as a whole is not
    a snapshot: a key written or deleted mid-walk can be
    missed or appear once the cursor has passed it. An
    error on any page stops the walk and returns that error
    response instead of a partial list."""
    all_keys: list[str] = []
    cursor = 0
    pages = 0
    last_resp: dict = {}
    while True:
        resp = scan(node_addr, cursor=cursor, match=match,
                    count=count, key_type=key_type,
                    timeout=timeout)
        if resp.get("status") != "ok":
            return resp
        pages += 1
        all_keys.extend(resp.get("keys") or [])
        last_resp = resp
        cursor = resp.get("cursor")
        if cursor == 0:
            break
        if not isinstance(cursor, int):
            return {"type": "client_response", "status": "error",
                    "error": "scan page returned a "
                             "non-integer cursor"}
    last_resp = dict(last_resp)
    last_resp["keys"] = all_keys
    last_resp["pages"] = pages
    return last_resp


def randomkey(node_addr: tuple[str, int],
              timeout: float = 12.0) -> dict:
    """Ask for one key picked uniformly from the keyspace,
    following leader redirects like ``request`` — Redis
    RANDOMKEY.

    One request serves the pick through the leader's
    ReadIndex path, so the named key existed in the
    committed state as of one read index, exactly as
    linearizable as a ``get``; every value kind is equally
    likely. The reply is the plain randomkey response
    (``status`` ``ok`` with ``randomkey`` — None when the
    store is empty — plus the ``read_index`` / ``read_term``
    the pick was drawn at)."""
    return request(node_addr,
                   {"type": "client", "op": "randomkey"},
                   timeout=timeout)


def delete(node_addr: tuple[str, int], key: str,
           *more_keys: str, timeout: float = 12.0) -> dict:
    """Remove the named keys, following leader redirects
    like ``request`` — Redis DEL key [key ...].

    One replicated log entry removes them all at its
    position on every replica; the reply is the plain del
    response (``status`` ``ok`` with ``del``, how many
    actually went — a missing key counts 0, a key named
    twice counts once — plus the entry's ``index`` /
    ``term``). No session id rides along, so a caller that
    needs at-most-once against a lost reply uses
    ``Session.delete`` instead. More than 1000 keys, or a
    non-string one, never goes on the wire and returns
    the server's error shape instead."""
    keys = [key, *more_keys]
    if (len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "del takes a list of 1-1000 keys"}
    return request(node_addr, {"type": "client", "op": "del",
                               "keys": keys},
                   timeout=timeout)


def flushdb(node_addr: tuple[str, int],
            timeout: float = 12.0) -> dict:
    """Remove every key in the store, following leader
    redirects like ``request`` — Redis FLUSHDB.

    One replicated log entry empties the keyspace at its
    position on every replica; the reply is the plain
    flushdb response (``status`` ``ok`` with ``flushdb``,
    how many keys the entry removed, plus the entry's
    ``index`` / ``term``). No session id rides along, so a
    caller that needs at-most-once against a lost reply
    uses ``Session.flushdb`` instead."""
    return request(node_addr, {"type": "client", "op": "flushdb"},
                   timeout=timeout)


def unlink(node_addr: tuple[str, int], keys: list[str],
           timeout: float = 12.0) -> dict:
    """Remove the named keys, following leader redirects like
    ``request`` — Redis UNLINK.

    One replicated log entry removes them all at its position
    on every replica; the reply is the plain unlink response
    (``status`` ``ok`` with ``unlink``, how many actually
    went — a missing key counts 0, a key named twice counts
    once — plus the entry's ``index`` / ``term``). No session
    id rides along, so a caller that needs at-most-once
    against a lost reply uses ``Session.unlink`` instead. A
    key list that is not 1-1000 strings never goes on the
    wire and returns the server's error shape instead."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "unlink takes a list of 1-1000 keys"}
    return request(node_addr, {"type": "client", "op": "unlink",
                               "keys": list(keys)},
                   timeout=timeout)


def touch(node_addr: tuple[str, int], keys: list[str],
          timeout: float = 12.0) -> dict:
    """Touch ``keys``, following leader redirects like
    ``request`` — Redis TOUCH.

    One request serves the whole batch through the leader's
    ReadIndex path, so the count reflects the committed state
    as of one read index, exactly as linearizable as a
    ``get``; a key named twice counts twice when it exists.
    Like Redis, a touch also updates each present key's
    access clock on the serving node (OBJECT IDLETIME
    restarts from the touch); that metadata is local and
    never replicated, so no log entry is appended. The
    reply is the plain
    touch response (``status`` ``ok`` with ``touch`` plus
    the ``read_index`` / ``read_term`` the count was measured
    at). A key list that is not 1-1000 strings never goes on
    the wire and returns the server's error shape instead."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "touch takes a list of 1-1000 keys"}
    return request(node_addr, {"type": "client", "op": "touch",
                               "keys": list(keys)},
                   timeout=timeout)


def type(node_addr: tuple[str, int], key: str,
         timeout: float = 12.0) -> dict:
    """Ask the type of the value at ``key``, following leader
    redirects like ``request`` — Redis TYPE.

    One request serves the type through the leader's
    ReadIndex path, so it reflects the committed state as of
    one read index, exactly as linearizable as a ``get``.
    The reply is the plain type response (``status`` ``ok``
    with ``key_type`` — "none" when the key does not exist,
    else "string" / "hash" / "list" / "set" / "zset" / "stream",
    a geo set
    answering "zset" and a HyperLogLog "string" as Redis
    answers; the field is ``key_type`` because ``type``
    names the frame kind — plus the ``read_index`` /
    ``read_term`` the type was measured at)."""
    return request(node_addr, {"type": "client", "op": "type",
                               "key": key}, timeout=timeout)


def object_idletime(node_addr: tuple[str, int], key: str,
                    timeout: float = 12.0) -> dict:
    """Ask how long ``key`` has been idle, following leader
    redirects like ``request`` — Redis OBJECT IDLETIME.

    One request serves the answer through the leader's
    ReadIndex path, so the key's existence reflects the
    committed state as of one read index, exactly as
    linearizable as a ``get``; the idle time itself is the
    serving node's local access clock (whole seconds since
    it last noted a write or a served read for the key),
    never replicated. The reply is the plain object
    response (``status`` ``ok`` with ``idletime`` — None
    when the key does not exist — plus the ``read_index`` /
    ``read_term`` it was measured at). The query notes no
    access itself."""
    return request(node_addr, {"type": "client", "op": "object",
                               "sub": "IDLETIME", "key": key},
                   timeout=timeout)


def object_freq(node_addr: tuple[str, int], key: str,
                timeout: float = 12.0) -> dict:
    """Ask ``key``'s access frequency, following leader
    redirects like ``request`` — Redis OBJECT FREQ.

    One request serves the answer through the leader's
    ReadIndex path, like ``object_idletime``. The reply is
    the plain object response (``status`` ``ok`` with
    ``freq`` — the LFU logarithmic counter, 5 for a
    just-created key, or None when the key does not exist —
    plus the ``read_index`` / ``read_term``). Redis answers
    FREQ only under an LFU eviction policy; this store
    tracks the counter always and has no policy, so it
    always answers."""
    return request(node_addr, {"type": "client", "op": "object",
                               "sub": "FREQ", "key": key},
                   timeout=timeout)


def object_encoding(node_addr: tuple[str, int], key: str,
                    timeout: float = 12.0) -> dict:
    """Ask the internal encoding of the value at ``key``,
    following leader redirects like ``request`` — Redis
    OBJECT ENCODING.

    One request serves the answer through the leader's
    ReadIndex path, like ``object_idletime``, so the
    encoding names the value as of one read index. The
    reply is the plain object response (``status`` ``ok``
    with ``encoding`` — ``"raw"`` for a plain string, the
    marker-JSON blob name for a typed kind
    (``"hash-json"`` / ``"list-json"`` / ``"set-json"`` /
    ``"zset-json"`` / ``"geo-json"`` / ``"stream-json"``),
    ``"hll-registers"`` for a HyperLogLog, or None when
    the key does not exist — plus the ``read_index`` /
    ``read_term``). The names describe this store's
    actual blobs, not Redis's listpack / skiplist
    encodings; the query notes no access itself."""
    return request(node_addr, {"type": "client", "op": "object",
                               "sub": "ENCODING", "key": key},
                   timeout=timeout)


def object_refcount(node_addr: tuple[str, int], key: str,
                    timeout: float = 12.0) -> dict:
    """Ask the reference count of the value at ``key``,
    following leader redirects like ``request`` — Redis
    OBJECT REFCOUNT.

    One request serves the answer through the leader's
    ReadIndex path, like ``object_idletime``, so the
    count names the value as of one read index. The reply
    is the plain object response (``status`` ``ok`` with
    ``refcount`` — 1 when the key exists, None when it
    does not — plus the ``read_index`` / ``read_term``).
    It is always 1 for a present key: each key owns its
    value outright and nothing is shared, where Redis
    answers more only for shared objects; the query notes
    no access itself."""
    return request(node_addr, {"type": "client", "op": "object",
                               "sub": "REFCOUNT", "key": key},
                   timeout=timeout)


def memory_usage(node_addr: tuple[str, int], key: str,
                 samples: int | None = None,
                 timeout: float = 12.0) -> dict:
    """Ask how many bytes ``key`` approximately occupies,
    following leader redirects like ``request`` — Redis
    MEMORY USAGE.

    One request serves the answer through the leader's
    ReadIndex path, like ``object_refcount``, so the value
    measured is the committed one as of one read index,
    exactly as linearizable as a ``get``; the byte figure
    is the serving node's estimate of its own
    representation (key and value strings, dict/index
    overhead, any deadline, its local access-metadata
    entry), not an allocator or RSS figure. The reply is
    the plain memory response (``status`` ``ok`` with
    ``memory_usage`` — None when the key does not exist —
    plus the ``read_index`` / ``read_term``). ``samples``
    is Redis's SAMPLES count; validated, but it cannot
    change the answer for flat blob values, and a bad
    count never goes on the wire. The query notes no
    access itself."""
    if samples is not None and (
            not isinstance(samples, int)
            or isinstance(samples, bool) or samples < 0):
        return {"type": "client_response", "status": "error",
                "error": "memory usage samples must be a "
                         "non-negative integer"}
    msg: dict = {"type": "client", "op": "memory",
                 "sub": "USAGE", "key": key}
    if samples is not None:
        msg["samples"] = samples
    return request(node_addr, msg, timeout=timeout)


def memory_stats(node_addr: tuple[str, int],
                 timeout: float = 12.0) -> dict:
    """Ask for the keyspace-wide roll-up of the per-key
    size estimates, following leader redirects like
    ``request`` — Redis MEMORY STATS.

    One request serves the answer through the leader's
    ReadIndex path, like ``memory_usage``, so the keyspace
    totalled is the committed one as of one read index,
    exactly as linearizable as a ``get``; the figures are
    the serving node's estimates of its own representation
    (key/value strings as ``dataset.bytes``, dict/index,
    deadline, and local access-metadata charges as
    ``overhead.total``), not allocator or RSS figures, and
    the allocator/peak/fragmentation fields of Redis's
    reply are absent rather than invented. The reply is
    the plain memory response (``status`` ``ok`` with
    ``memory_stats`` — ``keys.count``,
    ``keys.bytes-per-key``, ``dataset.bytes``,
    ``overhead.total``, ``total.allocated`` — plus the
    ``read_index`` / ``read_term``). The query notes no
    access itself."""
    return request(node_addr, {"type": "client", "op": "memory",
                               "sub": "STATS"},
                   timeout=timeout)


def memory_doctor(node_addr: tuple[str, int],
                  timeout: float = 12.0) -> dict:
    """Ask for advice derived from the per-key size
    estimates, following leader redirects like
    ``request`` — Redis MEMORY DOCTOR.

    One request serves the answer through the leader's
    ReadIndex path, like ``memory_stats``, so the
    keyspace advised on is the committed one as of one
    read index, exactly as linearizable as a ``get``;
    the figures behind the advice are the serving
    node's estimates of its own representation
    (overhead's share with bytes-per-key, a dominant
    largest key, HyperLogLog register blobs), not
    allocator or RSS figures, and the fragmentation,
    peak, and allocator advice of Redis's doctor is
    absent rather than invented. The reply is the
    plain memory response (``status`` ``ok`` with
    ``memory_doctor`` — the advice text — plus the
    ``read_index`` / ``read_term``). The query notes no
    access itself."""
    return request(node_addr, {"type": "client", "op": "memory",
                               "sub": "DOCTOR"},
                   timeout=timeout)


def getdel(node_addr: tuple[str, int], key: str,
           timeout: float = 12.0) -> dict:
    """Atomically get a key's value and delete it, following leader
    redirects like ``request`` — Redis GETDEL.

    One request appends the getdel entry, so the value it returns
    is decided at the entry's position in the log: the reply is
    the plain getdel response (``status`` ``ok`` with ``value``
    — the value the key held, or None when it did not exist —
    and ``getdel`` 1 when the key was there and is now gone, 0
    when there was nothing to delete). The key takes its TTL
    deadline with it when it goes."""
    return request(node_addr, {"type": "client", "op": "getdel",
                               "key": key}, timeout=timeout)


def rename(node_addr: tuple[str, int], key: str, newkey: str,
           timeout: float = 12.0) -> dict:
    """Move ``key``'s value to ``newkey``, following leader
    redirects like ``request`` — Redis RENAME.

    One request appends the rename entry, so the move is decided
    at the entry's position in the log: the reply is the plain
    rename response (``status`` ``ok`` with ``rename`` 1, or
    ``rename_failed`` with reason ``no_such_key`` when the
    source did not exist). An existing ``newkey`` is
    overwritten, and the source's deadline moves with the
    value."""
    return request(node_addr, {"type": "client", "op": "rename",
                               "key": key, "newkey": newkey},
                   timeout=timeout)


def renamenx(node_addr: tuple[str, int], key: str, newkey: str,
             timeout: float = 12.0) -> dict:
    """Move ``key``'s value to ``newkey`` only when ``newkey``
    does not exist, following leader redirects like ``request``
    — Redis RENAMENX.

    One request appends the renamenx entry, so the outcome is
    decided at the entry's position in the log: the reply is
    the plain renamenx response (``status`` ``ok`` with
    ``renamenx`` 1 when the key moved, 0 when the destination
    already existed and neither key was touched, or
    ``renamenx_failed`` with reason ``no_such_key`` when the
    source did not exist)."""
    return request(node_addr, {"type": "client", "op": "renamenx",
                               "key": key, "newkey": newkey},
                   timeout=timeout)

def copy(node_addr: tuple[str, int], key: str, newkey: str,
         replace: bool = False, timeout: float = 12.0) -> dict:
    """Copy ``key``'s value to ``newkey``, following leader
    redirects like ``request`` — Redis COPY.

    One request appends the copy entry, so the outcome is
    decided at the entry's position in the log: the reply is
    the plain copy response (``status`` ``ok`` with ``copy`` 1
    when the value was copied, 0 when the source did not exist
    or the destination already existed without ``replace``).
    The source is untouched, and its deadline is copied with
    the value."""
    msg: dict = {"type": "client", "op": "copy",
                 "key": key, "newkey": newkey}
    if replace:
        msg["replace"] = True
    return request(node_addr, msg, timeout=timeout)



def dump(node_addr: tuple[str, int], key: str,
         timeout: float = 12.0) -> dict:
    """Serialize the value at ``key``, following leader
    redirects like ``request`` — Redis DUMP.

    One request serves the payload through the leader's
    ReadIndex path, so it reflects the committed state as of
    one read index, exactly as linearizable as a ``get``. The
    reply is the plain dump response (``status`` ``ok`` with
    ``serialized`` — the portable payload, or None when the key
    does not exist — plus the ``read_index`` / ``read_term``
    the payload was measured at)."""
    return request(node_addr, {"type": "client", "op": "dump",
                               "key": key}, timeout=timeout)


def sort(node_addr: tuple[str, int], key: str,
         by: str | None = None,
         limit: tuple[int, int] | None = None,
         get: list[str] | None = None,
         desc: bool = False, alpha: bool = False,
         store: str | None = None,
         timeout: float = 12.0) -> dict:
    """Order the elements of the list / members of the
    sorted set at ``key``, following leader redirects like
    ``request`` — Redis SORT.

    Without ``store``, one request serves the ordering
    through the leader's ReadIndex path, so it reflects the
    committed state as of one read index, exactly as
    linearizable as a ``get``; the reply is the plain sort
    response (``status`` ``ok`` with ``members`` — the flat
    ordered list, expanded through ``get`` patterns when
    given — plus the ``read_index`` / ``read_term`` it was
    measured at). With ``store`` naming a destination key,
    one request appends the sort entry instead, so the
    ordering is decided at the entry's position in the log
    and the result lands at the destination as a list; the
    reply carries ``sort`` — the number of elements stored
    — or ``sort_failed`` with reason ``wrongtype`` /
    ``not_a_number``. ``by`` / ``limit`` / ``get`` /
    ``desc`` / ``alpha`` mean what ``Session.sort``
    documents."""
    msg: dict = {"type": "client", "op": "sort", "key": key}
    if by is not None:
        msg["by"] = by
    if limit is not None:
        msg["limit_offset"], msg["limit_count"] = limit
    if get is not None:
        msg["get"] = list(get)
    if desc:
        msg["desc"] = True
    if alpha:
        msg["alpha"] = True
    if store is not None:
        msg["store"] = store
    return request(node_addr, msg, timeout=timeout)


def sort_ro(node_addr: tuple[str, int], key: str,
            by: str | None = None,
            limit: tuple[int, int] | None = None,
            get: list[str] | None = None,
            desc: bool = False, alpha: bool = False,
            timeout: float = 12.0) -> dict:
    """Order the elements / members at ``key`` read-only,
    following leader redirects like ``request`` — Redis
    SORT_RO (v0.141.0).

    Exactly ``sort`` without ``store``: one request serves
    the ordering through the leader's ReadIndex path, the
    reply carrying ``members`` plus the ``read_index`` /
    ``read_term`` it was measured at. There is no
    ``store`` parameter, so this form can never write —
    no log entry, no destination created or deleted —
    and the server refuses STORE on the ``sort_ro`` wire
    op outright. ``by`` / ``limit`` / ``get`` / ``desc``
    / ``alpha`` mean what ``Session.sort`` documents."""
    msg: dict = {"type": "client", "op": "sort_ro", "key": key}
    if by is not None:
        msg["by"] = by
    if limit is not None:
        msg["limit_offset"], msg["limit_count"] = limit
    if get is not None:
        msg["get"] = list(get)
    if desc:
        msg["desc"] = True
    if alpha:
        msg["alpha"] = True
    return request(node_addr, msg, timeout=timeout)


def restore(node_addr: tuple[str, int], key: str,
            serialized: str, ttl: int = 0,
            replace: bool = False,
            timeout: float = 12.0) -> dict:
    """Create ``key`` from a ``dump`` payload, following leader
    redirects like ``request`` — Redis RESTORE.

    One request appends the restore entry, so the outcome is
    decided at the entry's position in the log: the reply is
    the plain restore response (``status`` ``ok`` with
    ``restore`` 1 and the ``deadline`` recorded, or
    ``restore_failed`` with reason ``busykey`` when the key
    already existed without ``replace``). ``ttl`` counts log
    entries, 0 for no deadline."""
    msg: dict = {"type": "client", "op": "restore", "key": key,
                 "serialized": serialized, "ttl": ttl}
    if replace:
        msg["replace"] = True
    return request(node_addr, msg, timeout=timeout)


def getex(node_addr: tuple[str, int], key: str,
          ex: int | None = None, px: int | None = None,
          exat: int | None = None, pxat: int | None = None,
          persist: bool = False, timeout: float = 12.0) -> dict:
    """Get the value at ``key`` and optionally set, refresh, or
    clear its expiry in the same atomic operation, following
    leader redirects like ``request`` — Redis GETEX.

    One request appends the getex entry, so the value it returns
    and the deadline it sets are decided at the entry's position
    in the log: the reply is the plain getex response (``status``
    ``ok`` with ``value`` — the value the key held, or None when
    it did not exist — and ``getex`` 1 when the key was there, 0
    when there was nothing to get, plus ``deadline``, the key's
    deadline after the op, or None without one). At most one
    option: ``ex`` / ``px`` expire the key after that many
    further log entries (the store's log-entry units — the Redis
    seconds / milliseconds are read as log entries, since this
    store has no wall clock); ``exat`` / ``pxat`` expire it when
    the log reaches that absolute index; ``persist`` clears the
    deadline. With no option the value and the deadline are both
    left alone, and the value is never changed — a pure expiry
    change fires no watch event."""
    msg: dict = {"type": "client", "op": "getex", "key": key}
    if ex is not None:
        msg["ex"] = ex
    if px is not None:
        msg["px"] = px
    if exat is not None:
        msg["exat"] = exat
    if pxat is not None:
        msg["pxat"] = pxat
    if persist:
        msg["persist"] = True
    return request(node_addr, msg, timeout=timeout)


def getrange(node_addr: tuple[str, int], key: str, start: int,
             end: int, timeout: float = 12.0) -> dict:
    """Ask for the substring of the string value at ``key`` from
    ``start`` to ``end`` inclusive, following leader redirects
    like ``request`` — Redis GETRANGE.

    One request serves the substring through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is the
    plain getrange response (``status`` ``ok`` with ``value`` — the
    substring, "" when the key does not exist or the range holds
    nothing — plus the ``read_index`` / ``read_term`` it was
    measured at). A negative index counts back from the end of
    the string, and an index past either end is clamped."""
    return request(node_addr, {"type": "client", "op": "getrange",
                               "key": key, "start": start, "end": end},
                   timeout=timeout)


def setrange(node_addr: tuple[str, int], key: str, offset: int,
             value: str, timeout: float = 12.0) -> dict:
    """Overwrite part of the string value at ``key`` starting at
    ``offset``, following leader redirects like ``request`` —
    Redis SETRANGE.

    One request appends the setrange entry, so the new value and
    length are decided at the entry's position in the log: the
    reply is the plain setrange response (``status`` ``ok`` with
    the new ``value`` and its ``length`` — or ``setrange_failed``
    with reason ``wrongtype`` when the current value is not a
    string). A missing key counts as an empty string, and when
    the offset lies past the end the gap is padded with zero
    bytes; a successful setrange keeps the key's TTL deadline,
    like a CAS."""
    return request(node_addr, {"type": "client", "op": "setrange",
                               "key": key, "offset": offset,
                               "value": value}, timeout=timeout)


def setbit(node_addr: tuple[str, int], key: str, offset: int,
           bit: int, timeout: float = 12.0) -> dict:
    """Set the bit at ``offset`` in the string value at ``key`` to
    ``bit`` (0 or 1), following leader redirects like ``request`` —
    Redis SETBIT.

    One request appends the setbit entry, so the old bit it returns
    is decided at the entry's position in the log: the reply is the
    plain setbit response (``status`` ``ok`` with ``old_bit`` — the
    bit the key held, 0 when it was clear or the key did not exist —
    and the new ``value`` — or ``setbit_failed`` with reason
    ``wrongtype`` when the current value is not a byte string).
    Bit 0 is the most significant bit of the first byte; a missing
    key counts as an empty string, and when the offset lies past
    the end the gap is padded with zero bytes; a successful setbit
    keeps the key's TTL deadline, like a CAS."""
    return request(node_addr, {"type": "client", "op": "setbit",
                               "key": key, "offset": offset,
                               "bit": bit}, timeout=timeout)


def getbit(node_addr: tuple[str, int], key: str, offset: int,
           timeout: float = 12.0) -> dict:
    """Ask for the bit at ``offset`` in the string value at ``key``,
    following leader redirects like ``request`` — Redis GETBIT.

    One request serves the bit through the leader's ReadIndex path,
    so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    getbit response (``status`` ``ok`` with ``bit`` — 0 or 1 — plus
    the ``read_index`` / ``read_term`` it was measured at). Bit 0
    is the most significant bit of the first byte; a missing key
    holds no bits, so any offset of it is 0, and an offset past the
    end of the value is 0 too."""
    return request(node_addr, {"type": "client", "op": "getbit",
                               "key": key, "offset": offset},
                   timeout=timeout)


def bitcount(node_addr: tuple[str, int], key: str,
             start: int | None = None, end: int | None = None,
             mode: str | None = None, timeout: float = 12.0) -> dict:
    """Ask how many bits are set to 1 in the string value at
    ``key``, following leader redirects like ``request`` — Redis
    BITCOUNT.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is the
    plain bitcount response (``status`` ``ok`` with ``bitcount``
    — the number of set bits — plus the ``read_index`` /
    ``read_term`` it was measured at). A missing key counts 0.
    With ``start`` and ``end`` only that slice is counted —
    bytes in BYTE mode, bits in BIT mode, negative bounds
    counting back from the end and out-of-range bounds clamped,
    like a getrange — and a range with start past end counts 0.
    ``start`` and ``end`` come as a pair, and ``mode`` — when
    given — must be BYTE or BIT."""
    msg: dict = {"type": "client", "op": "bitcount", "key": key}
    if start is not None:
        msg["start"] = start
    if end is not None:
        msg["end"] = end
    if mode is not None:
        msg["mode"] = mode
    return request(node_addr, msg, timeout=timeout)


def bitop(node_addr: tuple[str, int], dest: str, operation: str,
          keys: list[str], timeout: float = 12.0) -> dict:
    """Combine the string values at ``keys`` bitwise and store the
    result at ``dest``, following leader redirects like
    ``request`` — Redis BITOP.

    One request appends the bitop entry, so the length it returns
    is decided at the entry's position in the log: the reply is the
    plain bitop response (``status`` ``ok`` with ``bitop`` — the
    length of the result — and the result ``value`` — or
    ``bitop_failed`` with reason ``wrongtype`` when a source value
    is not a byte string). ``operation`` is one of AND, OR, XOR,
    NOT (NOT takes exactly one source key); the result is as long
    as the longest input, missing keys count as empty strings, and
    a result of length 0 deletes the destination instead of
    storing an empty value, answering ``bitop`` 0. A successful
    bitop clears the destination's TTL deadline, like a plain
    set."""
    return request(node_addr, {"type": "client", "op": "bitop",
                               "key": dest, "operation": operation,
                               "keys": list(keys)}, timeout=timeout)


def geoadd(node_addr: tuple[str, int], key: str,
           members: list[tuple[float, float, str]],
           timeout: float = 12.0) -> dict:
    """Add ``members`` — (longitude, latitude, member) triples —
    to the geo set at ``key``, following leader redirects like
    ``request`` — Redis GEOADD.

    One request appends the geoadd entry, so the count it returns
    is decided at the entry's position in the log: the reply is the
    plain geoadd response (``status`` ``ok`` with ``geoadd`` — the
    number of members that did not exist before — or
    ``geoadd_failed`` with reason ``wrongtype`` when the current
    value is a plain string). A missing key is created as an empty
    geo set; at most 1000 members per call. A successful geoadd
    keeps the key's TTL deadline, like an hset."""
    return request(node_addr, {"type": "client", "op": "geoadd",
                               "key": key,
                               "members": [[lon, lat, member]
                                           for lon, lat, member
                                           in members]},
                   timeout=timeout)


def xadd(node_addr: tuple[str, int], key: str,
         fields: dict[str, str], id: str = "*",
         nomkstream: bool = False,
         trim_strategy: str | None = None,
         trim_threshold=None,
         trim_approximate: bool = False,
         trim_mode: str | None = None,
         timeout: float = 12.0) -> dict:
    """Append one entry to the stream at ``key``, following leader
    redirects like ``request`` — Redis XADD.

    One request appends the entry, so the ID it returns is decided
    at the entry's position in the log: the reply is the plain
    xadd response (``status`` ``ok`` with ``xadd`` — the ID the
    entry got — or ``xadd_failed`` with reason ``wrongtype`` when
    the current value is a plain string, or ``id_not_greater``
    when an explicit ID is equal to or smaller than the stream's
    top item). A missing key is created as an empty stream; at
    most 1000 fields per call. A successful xadd keeps the key's
    TTL deadline, like an hset. With ``nomkstream`` True (since
    v0.84.0) a missing key is not created: the reply is ok with
    ``xadd`` None, Redis's nil reply, and nothing is written.
    With an inline trim (since v0.85.0) — ``trim_strategy``
    "MAXLEN" or "MINID", the same trim XTRIM does, applied after
    the entry is appended — the reply also carries ``trimmed``,
    how many entries went, and a trim that empties the stream
    deletes the key outright, with ``deleted`` set; a bad trim
    never goes on the wire and returns the server's error shape
    instead."""
    trim_err, trim_strategy, trim_mode = _validate_trim_args(
        trim_strategy, trim_threshold, trim_approximate, trim_mode)
    if trim_err is not None:
        return {"type": "client_response", "status": "error",
                "error": trim_err}
    msg: dict = {"type": "client", "op": "xadd",
                 "key": key,
                 "pairs": [[f, v]
                           for f, v in fields.items()],
                 "id": id}
    if nomkstream:
        msg["nomkstream"] = True
    if trim_strategy is not None:
        msg["trim_strategy"] = trim_strategy
        msg["trim_threshold"] = trim_threshold
        if trim_approximate:
            msg["trim_approximate"] = True
        if trim_mode is not None:
            msg["trim_mode"] = trim_mode
    return request(node_addr, msg, timeout=timeout)


def xlen(node_addr: tuple[str, int], key: str,
         timeout: float = 12.0) -> dict:
    """Ask for the number of entries in the stream at ``key``,
    following leader redirects like ``request`` — Redis XLEN.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xlen response (``status`` ``ok`` with ``xlen`` — the number of
    entries, 0 when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). A plain
    string value is a client error, not a count."""
    return request(node_addr, {"type": "client", "op": "xlen",
                               "key": key},
                   timeout=timeout)


def xrange(node_addr: tuple[str, int], key: str,
           start: str = "-", end: str = "+",
           count: int | None = None,
           timeout: float = 12.0) -> dict:
    """Ask for the entries in the stream at ``key`` whose IDs fall
    in [``start``, ``end``], in ID order, following leader
    redirects like ``request`` — Redis XRANGE.

    One request serves the entries through the leader's ReadIndex
    path, so they reflect the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xrange response (``status`` ``ok`` with ``entries`` — the [id,
    {field: value}] pairs in ID order, an empty list when the key
    does not exist or no entry falls in the range — plus the
    ``read_index`` / ``read_term`` they were measured at).
    ``start`` and ``end`` are "-", "+", a bare millisecond, or a
    full "ms-seq", and ``count`` caps how many entries one call
    returns, like Redis's COUNT — None means no cap, 0 answers an
    empty list. A plain string value is a client error, not a
    list, and a bad bound or count never goes on the wire and
    returns the server's error shape instead."""
    if not isinstance(start, str):
        return {"type": "client_response", "status": "error",
                "error": "xrange start must be a string"}
    if not isinstance(end, str):
        return {"type": "client_response", "status": "error",
                "error": "xrange end must be a string"}
    if count is not None and (
            not isinstance(count, int) or isinstance(count, bool)
            or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xrange count must be a "
                         "non-negative integer"}
    msg: dict = {"type": "client", "op": "xrange", "key": key,
                 "start": start, "end": end}
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def xrevrange(node_addr: tuple[str, int], key: str,
              end: str = "+", start: str = "-",
              count: int | None = None,
              timeout: float = 12.0) -> dict:
    """Ask for the entries in the stream at ``key`` whose IDs fall
    in [``start``, ``end``], in reverse ID order, following leader
    redirects like ``request`` — Redis XREVRANGE.

    One request serves the entries through the leader's ReadIndex
    path, so they reflect the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xrevrange response (``status`` ``ok`` with ``entries`` — the
    [id, {field: value}] pairs in reverse ID order, an empty list
    when the key does not exist or no entry falls in the range —
    plus the ``read_index`` / ``read_term`` they were measured
    at). The arguments name the range the way Redis spells them,
    ``end`` first, then ``start`` — so the usual whole-stream
    call is ``xrevrange(addr, key)`` or ``xrevrange(addr, key,
    "+", "-")``, the mirror of ``xrange(addr, key, "-", "+")`` —
    and ``count`` caps how many entries one call returns, like
    Redis's COUNT — None means no cap, 0 answers an empty list —
    taken from the newest end. A plain string value is a client
    error, not a list, and a bad bound or count never goes on the
    wire and returns the server's error shape instead."""
    if not isinstance(end, str):
        return {"type": "client_response", "status": "error",
                "error": "xrevrange end must be a string"}
    if not isinstance(start, str):
        return {"type": "client_response", "status": "error",
                "error": "xrevrange start must be a string"}
    if count is not None and (
            not isinstance(count, int) or isinstance(count, bool)
            or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xrevrange count must be a "
                         "non-negative integer"}
    msg: dict = {"type": "client", "op": "xrevrange", "key": key,
                 "end": end, "start": start}
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def xread(node_addr: tuple[str, int], keys: list[str],
          ids: list[str], count: int | None = None,
          block: int | None = None,
          timeout: float | None = None) -> dict:
    """Ask for the entries appended to the streams at ``keys``
    after the matching ID in ``ids``, following leader redirects
    like ``request`` — Redis XREAD.

    One request serves the entries through the leader's ReadIndex
    path, so they reflect the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xread response (``status`` ``ok`` with ``streams`` — the [key,
    [[id, {field: value}], ...]] pairs for every stream that has
    an entry after its id, in the order the keys were given, an
    empty list when no stream has anything — plus the
    ``read_index`` / ``read_term`` they were measured at).
    Each id is "$" (only entries after the stream's top at the
    read index), a bare millisecond, or a full "ms-seq", and
    ``count`` caps how many entries one stream returns, like
    Redis's COUNT — None means no cap, 0 answers nothing for that
    stream. ``block`` waits that many milliseconds for a new entry
    when the first read finds none — 0 waits up to the server's 25s
    cap, like a watch — and the reply then carries ``timed_out``
    when the wait expired with no new entry. A plain string value
    is a client error, not a list, and a bad key, id, count, or
    block never goes on the wire and returns the server's error
    shape instead. ``timeout`` defaults to 12s, or the block plus
    10s headroom when a block is given, so a blocking read is
    never cut off by its own client timeout."""
    if (not isinstance(keys, list) or not keys
            or not all(isinstance(k, str) and k for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "xread keys must be a non-empty list of "
                         "non-empty strings"}
    if (not isinstance(ids, list) or len(ids) != len(keys)
            or not all(isinstance(i, str) for i in ids)):
        return {"type": "client_response", "status": "error",
                "error": "xread ids must be a list of one id "
                         "per key"}
    if count is not None and (
            not isinstance(count, int) or isinstance(count, bool)
            or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xread count must be a "
                         "non-negative integer"}
    if block is not None and (
            not isinstance(block, int) or isinstance(block, bool)
            or block < 0):
        return {"type": "client_response", "status": "error",
                "error": "xread block must be a non-negative "
                         "integer number of milliseconds"}
    msg: dict = {"type": "client", "op": "xread",
                 "keys": list(keys), "ids": list(ids)}
    if count is not None:
        msg["count"] = count
    if block is not None:
        msg["block"] = block
    if timeout is None:
        timeout = 12.0
        if block is not None:
            timeout = min(block / 1000.0, 25.0) + 10.0
    return request(node_addr, msg, timeout=timeout)


def xtrim(node_addr: tuple[str, int], key: str, strategy: str,
          threshold, approximate: bool = False,
          mode: str | None = None,
          timeout: float = 12.0) -> dict:
    """Trim the stream at ``key`` from the front, following leader
    redirects like ``request`` — Redis XTRIM.

    One request trims the stream, so the count it returns is
    decided at the entry's position in the log: the reply is the
    plain xtrim response (``status`` ``ok`` with ``xtrim`` — the
    number of entries removed, 0 when the key does not exist or
    nothing fell below the bound — or ``xtrim_failed`` with reason
    ``wrongtype`` when the current value is a plain string).
    ``strategy`` is "MAXLEN" (keep at most ``threshold`` entries,
    the newest ones — ``threshold`` a non-negative integer) or
    "MINID" (drop every entry with an ID below ``threshold`` — a
    bound a range bound can parse: "-", "+", a bare millisecond,
    or "ms-seq"). ``approximate`` ("~" in Redis) is accepted and
    ignored — this store trims exactly — and ``mode`` is KEEPREF,
    DELREF, or ACKED when one is given: those govern consumer-group
    references — DELREF, and no mode at all, drops the pending
    reference of a trimmed entry, KEEPREF keeps it, and ACKED
    (since v0.86.0) drops only entries already acked by every
    group, stopping at the first one some group has not acked.
    A bad strategy,
    threshold, or mode never goes on the wire and returns the
    server's error shape instead. A successful xtrim keeps the
    key's TTL deadline when entries remain, like an xadd, and a
    trim that empties the stream deletes the key, like an hdel
    that removes the last field."""
    if (not isinstance(strategy, str)
            or strategy.upper() not in ("MAXLEN", "MINID")):
        return {"type": "client_response", "status": "error",
                "error": "xtrim strategy must be \"MAXLEN\" "
                         "or \"MINID\""}
    strategy = strategy.upper()
    if strategy == "MAXLEN":
        if (not isinstance(threshold, int)
                or isinstance(threshold, bool)
                or threshold < 0):
            return {"type": "client_response", "status": "error",
                    "error": "xtrim MAXLEN threshold must be a "
                             "non-negative integer"}
    else:
        if not isinstance(threshold, str):
            return {"type": "client_response", "status": "error",
                    "error": "xtrim MINID threshold must be "
                             "a string"}
    if mode is not None and (
            not isinstance(mode, str)
            or mode.upper() not in ("KEEPREF", "DELREF", "ACKED")):
        return {"type": "client_response", "status": "error",
                "error": "xtrim mode must be \"KEEPREF\", "
                         "\"DELREF\", or \"ACKED\""}
    msg: dict = {"type": "client", "op": "xtrim", "key": key,
                 "strategy": strategy, "threshold": threshold}
    if approximate:
        msg["approximate"] = True
    if mode is not None:
        msg["mode"] = mode.upper()
    return request(node_addr, msg, timeout=timeout)


def xdel(node_addr: tuple[str, int], key: str, *ids: str,
         timeout: float = 12.0) -> dict:
    """Delete named entries from the stream at ``key``, following
    leader redirects like ``request`` — Redis XDEL.

    One request deletes the named entries, so the count it returns
    is decided at the entry's position in the log: the reply is the
    plain xdel response (``status`` ``ok`` with ``xdel`` — how many
    entries actually went, 0 when none of them was in the stream
    or the key does not exist — or ``xdel_failed`` with reason
    ``wrongtype`` when the current value is a plain string). An ID
    that is not in the stream simply does not count, and one named
    twice counts once. Unlike an xtrim that empties the stream, an
    xdel that takes the last entry leaves the key behind as an
    empty stream, with its top ID remembered, and the deleted
    entries stop being pending in every group. A bad ID list never
    goes on the wire and returns the server's error shape
    instead."""
    if (not ids or len(ids) > 1000
            or any(not isinstance(i, str) for i in ids)):
        return {"type": "client_response", "status": "error",
                "error": "xdel ids must be a list of 1 to 1000 "
                         "stream IDs"}
    for entry_id in ids:
        parts = entry_id.split("-")
        if (len(parts) != 2 or not parts[0].isdigit()
                or not parts[1].isdigit()
                or int(parts[0]) > 2 ** 64 - 1
                or int(parts[1]) > 2 ** 64 - 1
                or (int(parts[0]) == 0 and int(parts[1]) == 0)):
            return {"type": "client_response", "status": "error",
                    "error": "xdel ids must be explicit \"ms-seq\" "
                             "stream IDs greater than 0-0"}
    return request(node_addr, {"type": "client", "op": "xdel",
                               "key": key, "ids": list(ids)},
                   timeout=timeout)


def xgroup_create(node_addr: tuple[str, int], key: str, group: str,
                  start_id: str = "$", mkstream: bool = False,
                  entries_read: int | None = None,
                  timeout: float = 12.0) -> dict:
    """Create a consumer group on the stream at ``key``, following
    leader redirects like ``request`` — Redis XGROUP CREATE.

    One request appends the create entry, so whether the group
    exists is decided at the entry's position in the log: the reply
    is the plain xgroup_create response (``status`` ``ok`` with
    ``xgroup_create`` 1 — or ``xgroup_create_failed`` with reason
    ``no_group`` when the key does not exist and ``mkstream`` was
    not given, ``group_exists`` when the group already exists, or
    ``wrongtype`` when the current value is a plain string). The
    group starts reading from ``start_id`` — "$" (only entries
    appended after the group is created), "0" (from the very first
    entry), a bare millisecond, or a full "ms-seq" — and with
    ``mkstream`` a missing key is created as an empty stream, like
    an xadd creating its key. An optional ``entries_read`` sets
    the group's entries-read count, Redis's ENTRIESREAD option,
    so XINFO GROUPS reports it at once instead of only after a
    later SETID. A bad group name, start ID, or entries-read
    never goes on the wire and returns the server's error shape
    instead. A successful create keeps the key's TTL deadline,
    like an xadd."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xgroup_create group must be a non-empty "
                         "string"}
    if not isinstance(start_id, str):
        return {"type": "client_response", "status": "error",
                "error": "xgroup_create start_id must be a string"}
    if entries_read is not None and (
            not isinstance(entries_read, int)
            or isinstance(entries_read, bool)
            or entries_read < 0):
        return {"type": "client_response", "status": "error",
                "error": "xgroup_create entries_read must be a "
                         "non-negative integer"}
    msg: dict = {"type": "client", "op": "xgroup_create",
                 "key": key, "group": group, "start_id": start_id}
    if mkstream:
        msg["mkstream"] = True
    if entries_read is not None:
        msg["entries_read"] = entries_read
    return request(node_addr, msg, timeout=timeout)


def xreadgroup(node_addr: tuple[str, int], key: str, group: str,
               consumer: str, id: str = ">",
               count: int | None = None, noack: bool = False,
               block: int | None = None,
               claim_min_idle_ms: int | None = None,
               timeout: float | None = None) -> dict:
    """Read entries for one consumer of one group on the stream at
    ``key``, following leader redirects like ``request`` — Redis
    XREADGROUP.

    One request appends the read entry, so the entries it hands out
    are decided at the entry's position in the log: the reply is
    the plain xreadgroup response (``status`` ``ok`` with
    ``entries`` — the [id, {field: value}] pairs in ID order, an
    empty list when the group has nothing for this consumer — or
    ``xreadgroup_failed`` with reason ``no_group`` when the key or
    the group does not exist, or ``wrongtype`` when the current
    value is a plain string). With ``id`` ">" the group hands the
    consumer the entries appended after its last delivery and marks
    each one pending for that consumer; with any other ID ("0", a
    bare millisecond, or a full "ms-seq") it re-reads the
    consumer's own pending entries at or after the given ID, and
    each re-read raises that entry's delivery count by one, unless
    ``noack`` rides along: a NOACK re-read hands the entries back
    without raising the delivery count or re-stamping the delivery
    time, so it reads as a peek. With
    ``noack`` the entries are delivered without being recorded
    pending, though the last delivery still advances. ``count``
    caps how many entries one call returns, like Redis's COUNT —
    None means no cap, 0 answers an empty list. ``block`` waits
    that many milliseconds for a new entry when a ">" read has
    nothing to hand out yet — 0 waits up to the server's 25s cap,
    like a watch — and the reply then carries ``timed_out`` when
    the wait expired with no new entry; with any other ID the
    block is ignored and the read answers at once. A bad group,
    consumer, ID, count, or block never goes on the wire and
    returns the server's error shape instead. This is a write, not
    a read: a retry with the same session id returns the first
    attempt's entries instead of delivering them twice.
    ``timeout`` defaults to 12s, or the block plus 10s headroom
    when a block is given, so a blocking readgroup is never cut
    off by its own client timeout. ``claim_min_idle_ms`` — Redis
    8.4's XREADGROUP CLAIM — first claims the pending entries idle
    at least that many milliseconds, from any consumer, longest
    idle first, moving them to this consumer, and then reads new
    entries; COUNT is one shared budget across the claim and the
    new entries, and the reply carries ``claimed`` — one dict per
    claimed entry, with its idle at claim time and how many times
    it had been delivered before — alongside ``entries``, claimed
    first, then new. With an explicit ID the claim is ignored,
    like Redis, and NOACK does not apply to claimed entries."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup group must be a non-empty "
                         "string"}
    if not isinstance(consumer, str) or not consumer:
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup consumer must be a non-empty "
                         "string"}
    if not isinstance(id, str):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup id must be a string"}
    if count is not None and (
            not isinstance(count, int) or isinstance(count, bool)
            or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup count must be a "
                         "non-negative integer"}
    if block is not None and (
            not isinstance(block, int) or isinstance(block, bool)
            or block < 0):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup block must be a non-negative "
                         "integer number of milliseconds"}
    if claim_min_idle_ms is not None and (
            not isinstance(claim_min_idle_ms, int)
            or isinstance(claim_min_idle_ms, bool)
            or claim_min_idle_ms < 0):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup claim must be a "
                         "non-negative integer number of "
                         "milliseconds"}
    msg: dict = {"type": "client", "op": "xreadgroup",
                 "key": key, "group": group, "consumer": consumer,
                 "id": id}
    if count is not None:
        msg["count"] = count
    if noack:
        msg["noack"] = True
    if block is not None:
        msg["block"] = block
    if claim_min_idle_ms is not None:
        msg["claim_min_idle_ms"] = claim_min_idle_ms
    if timeout is None:
        timeout = 12.0
        if block is not None:
            timeout = min(block / 1000.0, 25.0) + 10.0
    return request(node_addr, msg, timeout=timeout)


def xreadgroup_multi(node_addr: tuple[str, int], streams: list,
                     group: str, consumer: str,
                     count: int | None = None,
                     noack: bool = False,
                     block: int | None = None,
                     claim_min_idle_ms: int | None = None,
                     timeout: float | None = None) -> dict:
    """Read entries for one consumer of one group across several
    streams in a single call, following leader redirects like
    ``request`` — Redis XREADGROUP with STREAMS.

    One request appends the read entry, so the entries it hands out
    are decided at the entry's position in the log: the reply is
    the plain xreadgroup_multi response (``status`` ``ok`` with
    ``streams`` — the [key, [[id, {field: value}], ...]] pairs for
    every stream that handed out at least one entry, in the order
    the streams were given — or ``xreadgroup_failed`` with reason
    ``no_group`` when a key or the group does not exist on some
    stream, or ``wrongtype`` when a stream's value is a plain
    string). Each stream reads like a single-stream xreadgroup —
    ">" hands out the entries appended after that group's last
    delivery on that stream, any other ID ("0", a bare
    millisecond, or a full "ms-seq") re-reads the consumer's own
    pending entries on that stream — and ``count`` is one shared
    budget across all the streams, in the order they were given.
    With ``noack`` the entries are delivered without being recorded
    pending, though each stream's last delivery still advances.
    With ``block`` the call waits that many milliseconds for a new
    entry on any of its ">" streams when no stream has anything to
    hand out yet — 0 waits up to the server's 25s cap, like a watch
    — and the reply then carries ``timed_out``; with explicit IDs
    only the block is ignored and the read answers at once. With
    ``claim_min_idle_ms`` a ">" read on each stream first claims
    the pending entries idle at least that many milliseconds —
    Redis 8.4's XREADGROUP CLAIM, from any consumer, longest idle
    first — and then reads new entries; COUNT is one shared budget
    across the claim and the new entries on every stream, and the
    reply carries ``claimed`` — one [key, [{id, idle_ms,
    deliveries}, ...]] pair per stream that claimed at least one
    entry, in the order the streams were given — alongside
    ``streams``, claimed first, then new. With an explicit ID on a
    stream the claim is ignored on that stream, like Redis, and
    NOACK does not apply to claimed entries. A bad group,
    consumer, stream list, count, block, or claim never goes on the
    wire and returns the server's error shape instead. This is a
    write, not a read: the whole call is one log entry, so the
    deliveries across streams are atomic, and a retry with the same
    session id returns the first attempt's streams instead of
    delivering them twice. There is no pipeline op on the
    multi-stream read."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup_multi group must be a "
                         "non-empty string"}
    if not isinstance(consumer, str) or not consumer:
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup_multi consumer must be a "
                         "non-empty string"}
    if (not isinstance(streams, list) or not streams
            or any(not isinstance(pair, (list, tuple))
                   or len(pair) != 2
                   or not isinstance(pair[0], str)
                   or not pair[0]
                   or not isinstance(pair[1], str)
                   for pair in streams)):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup_multi streams must be a "
                         "non-empty list of [key, id] pairs of "
                         "non-empty string key and string id"}
    if count is not None and (
            not isinstance(count, int) or isinstance(count, bool)
            or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup_multi count must be a "
                         "non-negative integer"}
    if block is not None and (
            not isinstance(block, int) or isinstance(block, bool)
            or block < 0):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup_multi block must be a "
                         "non-negative integer number of "
                         "milliseconds"}
    if claim_min_idle_ms is not None and (
            not isinstance(claim_min_idle_ms, int)
            or isinstance(claim_min_idle_ms, bool)
            or claim_min_idle_ms < 0):
        return {"type": "client_response", "status": "error",
                "error": "xreadgroup_multi claim must be a "
                         "non-negative integer number of "
                         "milliseconds"}
    msg: dict = {"type": "client", "op": "xreadgroup_multi",
                 "streams": [[k, i] for k, i in streams],
                 "group": group, "consumer": consumer}
    if count is not None:
        msg["count"] = count
    if noack:
        msg["noack"] = True
    if block is not None:
        msg["block"] = block
    if claim_min_idle_ms is not None:
        msg["claim_min_idle_ms"] = claim_min_idle_ms
    if timeout is None:
        timeout = 12.0
        if block is not None:
            timeout = min(block / 1000.0, 25.0) + 10.0
    return request(node_addr, msg, timeout=timeout)


def xack(node_addr: tuple[str, int], key: str, group: str,
         ids: list[str], timeout: float = 12.0) -> dict:
    """Acknowledge entries for a consumer group on the stream at
    ``key``, following leader redirects like ``request`` — Redis
    XACK.

    One request appends the ack entry, so how many entries actually
    went is decided at the entry's position in the log: the reply
    is the plain xack response (``status`` ``ok`` with ``xack`` —
    how many entries actually left the pending list, 0 when none
    of them was pending — or ``xack_failed`` with reason
    ``no_group`` when the key or the group does not exist, or
    ``wrongtype`` when the current value is a plain string). An ID
    that was never delivered, or was already acked, simply does
    not count. A bad group or ID list never goes on the wire and
    returns the server's error shape instead."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xack group must be a non-empty string"}
    if (not isinstance(ids, list) or not ids or len(ids) > 1000
            or any(not isinstance(i, str) for i in ids)):
        return {"type": "client_response", "status": "error",
                "error": "xack ids must be a list of 1 to 1000 "
                         "stream IDs"}
    return request(node_addr, {"type": "client", "op": "xack",
                               "key": key, "group": group,
                               "ids": list(ids)},
                   timeout=timeout)


def xclaim(node_addr: tuple[str, int], key: str, group: str,
           consumer: str, min_idle_ms: int, ids: list[str],
           justid: bool = False, force: bool = False,
           retrycount: int | None = None,
           timeout: float = 12.0) -> dict:
    """Claim pending entries for ``consumer`` in ``group`` on the
    stream at ``key``, following leader redirects like ``request``
    — Redis XCLAIM.

    One request appends the claim entry, so which entries move is
    decided at the entry's position in the log: the reply is the
    plain xclaim response (``status`` ``ok`` with ``entries`` —
    the [id, {field: value}] pairs claimed, in the order the IDs
    were given — or ``ids`` with JUSTID — or
    ``xclaim_failed`` with reason ``no_group`` when the key or
    the group does not exist, or ``wrongtype`` when the current
    value is a plain string). An ID that is not pending, or not
    idle at least ``min_idle_ms`` (unless FORCE), is simply
    skipped. With ``retrycount`` the claimed entries' delivery
    count is set to that number instead of rising by one. A bad
    group, consumer, ID list, minimum idle, or option never goes
    on the wire and returns the server's error shape instead. A
    successful claim keeps the key's TTL deadline, like an xadd.
    """
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xclaim group must be a non-empty string"}
    if not isinstance(consumer, str) or not consumer:
        return {"type": "client_response", "status": "error",
                "error": "xclaim consumer must be a non-empty "
                         "string"}
    if (not isinstance(ids, list) or not ids or len(ids) > 1000
            or any(not isinstance(i, str) for i in ids)):
        return {"type": "client_response", "status": "error",
                "error": "xclaim ids must be a list of 1 to 1000 "
                         "stream IDs"}
    if (not isinstance(min_idle_ms, int)
            or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
        return {"type": "client_response", "status": "error",
                "error": "xclaim min_idle_ms must be a non-negative "
                         "integer number of milliseconds"}
    if retrycount is not None and (
            not isinstance(retrycount, int)
            or isinstance(retrycount, bool) or retrycount < 0):
        return {"type": "client_response", "status": "error",
                "error": "xclaim retrycount must be a non-negative "
                         "integer"}
    msg: dict = {"type": "client", "op": "xclaim",
                 "key": key, "group": group, "consumer": consumer,
                 "min_idle_ms": min_idle_ms, "ids": list(ids)}
    if justid:
        msg["justid"] = True
    if force:
        msg["force"] = True
    if retrycount is not None:
        msg["retrycount"] = retrycount
    return request(node_addr, msg, timeout=timeout)


def xautoclaim(node_addr: tuple[str, int], key: str, group: str,
               consumer: str, min_idle_ms: int, start: str = "0-0",
               count: int | None = None, justid: bool = False,
               timeout: float = 12.0) -> dict:
    """Claim pending entries in bulk for ``consumer`` in ``group``
    on the stream at ``key``, following leader redirects like
    ``request`` — Redis XAUTOCLAIM.

    One request appends the claim entry, so which entries move is
    decided at the entry's position in the log: the reply is the
    plain xautoclaim response (``status`` ``ok`` with ``next`` —
    the ID to pass as ``start`` on the next call, "0-0" when the
    scan reached the end of the pending list — plus ``entries`` —
    the [id, {field: value}] pairs claimed, in ID order — or
    ``ids`` with JUSTID — and ``deleted``, the pending entries
    whose data was trimmed away and so dropped from the pending
    list — or ``xautoclaim_failed`` with reason ``no_group``
    when the key or the group does not exist, or ``wrongtype``
    when the current value is a plain string). COUNT caps how
    many pending entries one call examines (default 100), so a
    call can return fewer than COUNT claimed entries when the
    ones it examined were too fresh to take. An entry idle at
    least ``min_idle_ms`` moves to the consumer, its delivery
    count rising by one; an entry with no provable idle is
    skipped. A bad group, consumer, start, minimum idle, or
    count never goes on the wire and returns the server's error
    shape instead. A successful claim keeps the key's TTL
    deadline, like an xadd.
    """
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xautoclaim group must be a non-empty "
                         "string"}
    if not isinstance(consumer, str) or not consumer:
        return {"type": "client_response", "status": "error",
                "error": "xautoclaim consumer must be a non-empty "
                         "string"}
    if not isinstance(start, str) or not start:
        return {"type": "client_response", "status": "error",
                "error": "xautoclaim start must be a stream ID "
                         "string"}
    if (not isinstance(min_idle_ms, int)
            or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
        return {"type": "client_response", "status": "error",
                "error": "xautoclaim min_idle_ms must be a "
                         "non-negative integer number of "
                         "milliseconds"}
    if count is not None and (
            not isinstance(count, int)
            or isinstance(count, bool) or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xautoclaim count must be a non-negative "
                         "integer"}
    msg: dict = {"type": "client", "op": "xautoclaim",
                 "key": key, "group": group, "consumer": consumer,
                 "min_idle_ms": min_idle_ms, "start": start}
    if count is not None:
        msg["count"] = count
    if justid:
        msg["justid"] = True
    return request(node_addr, msg, timeout=timeout)


def xgroup_setid(node_addr: tuple[str, int], key: str, group: str,
                 id: str = "$", entries_read: int | None = None,
                 timeout: float = 12.0) -> dict:
    """Set a consumer group's last-delivered ID on the stream at
    ``key``, following leader redirects like ``request`` — Redis
    XGROUP SETID.

    One request appends the setid entry, so the new read position
    is decided at the entry's position in the log: the reply is
    the plain xgroup_setid response (``status`` ``ok`` with
    ``xgroup_setid`` 1 — or ``xgroup_setid_failed`` with reason
    ``no_group`` when the key or the group does not exist, or
    ``wrongtype`` when the current value is a plain string). The
    ID is "$" (the stream's top at apply time), "0" (from the
    very first entry), a bare millisecond, or a full "ms-seq" —
    even one past the stream's top — and ``entries_read`` sets
    the group's entries-read count, Redis's ENTRIESREAD option.
    The pending entries are untouched. A bad group, ID, or
    entries-read never goes on the wire and returns the server's
    error shape instead. A successful setid keeps the key's TTL
    deadline, like an xadd."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xgroup_setid group must be a non-empty "
                         "string"}
    if not isinstance(id, str):
        return {"type": "client_response", "status": "error",
                "error": "xgroup_setid id must be a string"}
    if entries_read is not None and (
            not isinstance(entries_read, int)
            or isinstance(entries_read, bool) or entries_read < 0):
        return {"type": "client_response", "status": "error",
                "error": "xgroup_setid entries_read must be a "
                         "non-negative integer"}
    msg: dict = {"type": "client", "op": "xgroup_setid",
                 "key": key, "group": group, "id": id}
    if entries_read is not None:
        msg["entries_read"] = entries_read
    return request(node_addr, msg, timeout=timeout)


def xgroup_destroy(node_addr: tuple[str, int], key: str, group: str,
                   timeout: float = 12.0) -> dict:
    """Destroy a consumer group on the stream at ``key``,
    following leader redirects like ``request`` — Redis XGROUP
    DESTROY.

    One request appends the destroy entry, so whether the group
    is gone is decided at the entry's position in the log: the
    reply is the plain xgroup_destroy response (``status``
    ``ok`` with ``xgroup_destroy`` 1 when the group existed and
    was destroyed, 0 when the stream exists but the group does
    not — or ``xgroup_destroy_failed`` with reason ``no_group``
    when the key does not exist, or ``wrongtype`` when the
    current value is a plain string). A bad group never goes on
    the wire and returns the server's error shape instead. A
    successful destroy keeps the key's TTL deadline, like an
    xadd."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xgroup_destroy group must be a "
                         "non-empty string"}
    return request(node_addr, {"type": "client",
                               "op": "xgroup_destroy",
                               "key": key, "group": group},
                   timeout=timeout)


def xgroup_delconsumer(node_addr: tuple[str, int], key: str,
                       group: str, consumer: str,
                       timeout: float = 12.0) -> dict:
    """Delete one consumer from a consumer group on the stream at
    ``key``, following leader redirects like ``request`` — Redis
    XGROUP DELCONSUMER.

    One request appends the delete entry, so how many pending
    entries the consumer held is decided at the entry's position
    in the log: the reply is the plain xgroup_delconsumer
    response (``status`` ``ok`` with ``xgroup_delconsumer`` —
    how many pending entries the consumer held, 0 when the
    consumer held none or did not exist at all — or
    ``xgroup_delconsumer_failed`` with reason ``no_group`` when
    the key or the group does not exist, or ``wrongtype`` when
    the current value is a plain string). A bad group or
    consumer never goes on the wire and returns the server's
    error shape instead. A successful delete keeps the key's TTL
    deadline, like an xadd."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xgroup_delconsumer group must be a "
                         "non-empty string"}
    if not isinstance(consumer, str) or not consumer:
        return {"type": "client_response", "status": "error",
                "error": "xgroup_delconsumer consumer must be a "
                         "non-empty string"}
    return request(node_addr, {"type": "client",
                               "op": "xgroup_delconsumer",
                               "key": key, "group": group,
                               "consumer": consumer},
                   timeout=timeout)


def xgroup_createconsumer(node_addr: tuple[str, int], key: str,
                          group: str, consumer: str,
                          timeout: float = 12.0) -> dict:
    """Create a consumer in a consumer group on the stream at
    ``key`` without handing it anything, following leader
    redirects like ``request`` — Redis XGROUP CREATECONSUMER.

    One request appends the create entry, so whether the consumer
    is new is decided at the entry's position in the log: the
    reply is the plain xgroup_createconsumer response (``status``
    ``ok`` with ``xgroup_createconsumer`` 1 when the consumer was
    created, 0 when it already existed — or
    ``xgroup_createconsumer_failed`` with reason ``no_group`` when
    the key or the group does not exist, or ``wrongtype`` when the
    current value is a plain string). A bad group or consumer
    never goes on the wire and returns the server's error shape
    instead. A successful create keeps the key's TTL deadline,
    like an xadd. XINFO CONSUMERS lists the new consumer at once,
    with pending 0 and an idle measured from its creation.
    """
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xgroup_createconsumer group must be a "
                         "non-empty string"}
    if not isinstance(consumer, str) or not consumer:
        return {"type": "client_response", "status": "error",
                "error": "xgroup_createconsumer consumer must be "
                         "a non-empty string"}
    return request(node_addr, {"type": "client",
                               "op": "xgroup_createconsumer",
                               "key": key, "group": group,
                               "consumer": consumer},
                   timeout=timeout)


def xpending(node_addr: tuple[str, int], key: str, group: str,
             timeout: float = 12.0) -> dict:
    """Ask for the pending-entries summary for ``group`` on the
    stream at ``key``, following leader redirects like ``request``
    — Redis XPENDING, summary form.

    One request serves the summary through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xpending response (``status`` ``ok`` with ``pending`` — the
    number of entries handed out and not yet acked — ``min_id`` /
    ``max_id`` — the smallest / largest pending ID, None when
    nothing is pending — and ``consumers`` — the [[consumer,
    count], ...] pairs sorted by consumer name — plus the
    ``read_index`` / ``read_term`` they were measured at). A
    missing key or group is a client error, not a summary of
    zeros, and a plain string value is one too. A bad group never
    goes on the wire and returns the server's error shape
    instead."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xpending group must be a non-empty "
                         "string"}
    return request(node_addr, {"type": "client", "op": "xpending",
                               "key": key, "group": group},
                   timeout=timeout)


def xpending_entries(node_addr: tuple[str, int], key: str, group: str,
                     start: str = "-", end: str = "+",
                     count: int | None = None,
                     consumer: str | None = None,
                     min_idle_ms: int | None = None,
                     timeout: float = 12.0) -> dict:
    """Ask for the individual pending entries of ``group`` on the
    stream at ``key``, following leader redirects like ``request``
    — Redis XPENDING, per-entry form.

    One request serves the list through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xpending response (``status`` ``ok`` with ``entries`` — one
    dict per entry handed out and not yet acked, in ID order, each
    with ``id``, ``consumer`` who holds it, ``idle`` the
    milliseconds since it was last delivered (None when it was
    never delivered through a delivery this version stamped), and
    ``deliveries`` how many times it has been handed out — plus
    the ``read_index`` / ``read_term`` they were measured at).
    ``start`` / ``end`` bound the IDs, ``count`` caps the list,
    ``consumer`` keeps only one consumer's entries, and
    ``min_idle_ms`` keeps only the entries idle at least that
    long. A missing key or group is a client error, not an empty
    list, and a plain string value is one too. A bad group, bound,
    count, consumer, or minimum idle never goes on the wire and
    returns the server's error shape instead."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xpending group must be a non-empty "
                         "string"}
    if not isinstance(start, str) or not isinstance(end, str):
        return {"type": "client_response", "status": "error",
                "error": "xpending start and end must be stream ID "
                         "bounds"}
    if count is not None and (
            not isinstance(count, int) or isinstance(count, bool)
            or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xpending count must be a non-negative "
                         "integer"}
    if consumer is not None and (
            not isinstance(consumer, str) or not consumer):
        return {"type": "client_response", "status": "error",
                "error": "xpending consumer must be a non-empty "
                         "string"}
    if min_idle_ms is not None and (
            not isinstance(min_idle_ms, int)
            or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
        return {"type": "client_response", "status": "error",
                "error": "xpending min_idle_ms must be a "
                         "non-negative integer"}
    msg: dict = {"type": "client", "op": "xpending_entries",
                 "key": key, "group": group,
                 "start": start, "end": end}
    if count is not None:
        msg["count"] = count
    if consumer is not None:
        msg["consumer"] = consumer
    if min_idle_ms is not None:
        msg["min_idle_ms"] = min_idle_ms
    return request(node_addr, msg, timeout=timeout)


def xinfo_stream(node_addr: tuple[str, int], key: str,
                 full: bool = False, count: int | None = None,
                 timeout: float = 12.0) -> dict:
    """Ask for the stream at ``key`` itself, following leader
    redirects like ``request`` — Redis XINFO STREAM.

    One request serves the report through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xinfo response (``status`` ``ok`` with ``length`` — the number
    of entries — ``last_generated_id`` — the top ID, "0-0" when
    the stream holds no entries yet — ``groups`` — how many
    consumer groups the stream has — ``entries_added`` — since
    v0.87.0 the count of entries ever appended —
    ``max_deleted_entry_id`` — since v0.88.0 the ID of the last
    entry a trim or delete took, "0-0" when nothing was ever
    deleted — and ``first_entry`` / ``last_entry`` — the [id,
    {field: value}] pairs at the ends of the stream, None when it
    holds no entries — plus the ``read_index`` / ``read_term``
    they were measured at). With ``full`` — since v0.92.0, Redis
    XINFO STREAM FULL — the reply carries the summary fields plus
    ``entries`` — every entry still in the stream, at most
    ``count`` of them when a count is given — and ``groups`` —
    one dict per group with ``name``, ``last_delivered_id``,
    ``entries_read``, ``lag``, ``pel`` and ``consumers`` with
    their pending lists. A missing key is a client error, not
    an empty report, and a plain string value is one too. A bad
    count never goes on the wire and returns the server's error
    shape instead."""
    if count is not None and (
            not isinstance(count, int) or isinstance(count, bool)
            or count < 0):
        return {"type": "client_response", "status": "error",
                "error": "xinfo count must be a non-negative "
                         "integer"}
    msg: dict = {"type": "client", "op": "xinfo",
                 "sub": "STREAM", "key": key}
    if full:
        msg["full"] = True
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def xinfo_groups(node_addr: tuple[str, int], key: str,
                 timeout: float = 12.0) -> dict:
    """Ask for the consumer groups on the stream at ``key``,
    following leader redirects like ``request`` — Redis XINFO
    GROUPS.

    One request serves the report through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xinfo response (``status`` ``ok`` with ``groups`` — one dict
    per group, sorted by group name, each with ``name``,
    ``last_delivered_id``, ``entries_read``, ``lag``, and
    ``pending`` — plus the ``read_index`` / ``read_term`` they
    were measured at). A missing key is a client error, not an
    empty list, and a plain string value is one too."""
    return request(node_addr, {"type": "client", "op": "xinfo",
                               "sub": "GROUPS", "key": key},
                   timeout=timeout)


def xinfo_consumers(node_addr: tuple[str, int], key: str, group: str,
                    timeout: float = 12.0) -> dict:
    """Ask for the consumers of ``group`` on the stream at ``key``,
    following leader redirects like ``request`` — Redis XINFO
    CONSUMERS.

    One request serves the report through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    xinfo response (``status`` ``ok`` with ``consumers`` — one
    dict per consumer, sorted by consumer name, each with
    ``name``, ``pending``, ``idle`` the milliseconds since
    that consumer was last handed an entry, and ``lag`` the
    entries in the stream past the newest entry ever handed
    to that consumer, counted from the entries-added counter
    since v0.89.0 — plus the
    ``read_index`` / ``read_term`` they were measured at). A
    missing key or group is a client error, not an empty list,
    and a plain string value is one too. A bad group never goes
    on the wire and returns the server's error shape
    instead."""
    if not isinstance(group, str) or not group:
        return {"type": "client_response", "status": "error",
                "error": "xinfo group must be a non-empty "
                         "string"}
    return request(node_addr, {"type": "client", "op": "xinfo",
                               "sub": "CONSUMERS", "key": key,
                               "group": group},
                   timeout=timeout)


def geodist(node_addr: tuple[str, int], key: str, member1: str,
            member2: str, unit: str = "m",
            timeout: float = 12.0) -> dict:
    """Ask for the distance between two members of the geo set at
    ``key``, following leader redirects like ``request`` — Redis
    GEODIST.

    One request serves the distance through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    geodist response (``status`` ``ok`` with ``distance`` — the
    haversine in ``unit``, ``m`` by default, or ``km``, ``mi``,
    ``ft`` — or None when the key does not exist or either member
    is not in the set). A plain string value is a client error,
    not a distance."""
    return request(node_addr, {"type": "client", "op": "geodist",
                               "key": key, "member1": member1,
                               "member2": member2, "unit": unit},
                   timeout=timeout)


def pfadd(node_addr: tuple[str, int], key: str, *elements: str,
          timeout: float = 12.0) -> dict:
    """Add ``elements`` to the HyperLogLog at ``key``, following
    leader redirects like ``request`` — Redis PFADD.

    One request appends the pfadd entry, so the pfadd flag and the
    estimate it returns are decided at the entry's position in the
    log: the reply is the plain pfadd response (``status`` ``ok``
    with ``pfadd`` — 1 when at least one register rose, 0 when
    every element was already counted — and ``estimate``, the
    cardinality estimate after the add — or ``pfadd_failed`` with
    reason ``wrongtype`` when the current value is a plain
    string). A missing key is created as an empty HLL; at most
    1000 elements per call. A successful pfadd keeps the key's
    TTL deadline, like a CAS."""
    return request(node_addr, {"type": "client", "op": "pfadd",
                               "key": key,
                               "elements": list(elements)},
                   timeout=timeout)


def pfcount(node_addr: tuple[str, int], key: str,
            timeout: float = 12.0) -> dict:
    """Ask for the HyperLogLog cardinality estimate at ``key``,
    following leader redirects like ``request`` — Redis PFCOUNT.

    One request serves the estimate through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    pfcount response (``status`` ``ok`` with ``estimate`` — the
    cardinality estimate, 0 when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). A plain
    string value is a client error, not an estimate."""
    return request(node_addr, {"type": "client", "op": "pfcount",
                               "key": key}, timeout=timeout)


def hset(node_addr: tuple[str, int], key: str,
         fields: dict[str, str], timeout: float = 12.0) -> dict:
    """Set ``fields`` — a dict of field to value — in the hash at
    ``key``, following leader redirects like ``request`` — Redis
    HSET.

    One request appends the hset entry, so the count it returns is
    decided at the entry's position in the log: the reply is the
    plain hset response (``status`` ``ok`` with ``hset`` — the
    number of fields that did not exist before — or
    ``hset_failed`` with reason ``wrongtype`` when the current
    value is a plain string). A missing key is created as an empty
    hash; at most 1000 pairs per call. A successful hset keeps the
    key's TTL deadline, like a CAS."""
    return request(node_addr, {"type": "client", "op": "hset",
                               "key": key,
                               "pairs": [[f, v]
                                         for f, v in fields.items()]},
                   timeout=timeout)


def lpush(node_addr: tuple[str, int], key: str,
          elements: list[str], timeout: float = 12.0) -> dict:
    """Prepend ``elements`` to the list at ``key``, following
    leader redirects like ``request`` — Redis LPUSH.

    One request appends the lpush entry, so the length it
    returns is decided at the entry's position in the log: the
    reply is the plain lpush response (``status`` ``ok`` with
    ``lpush`` — the list's new length — or ``lpush_failed``
    with reason ``wrongtype`` when the current value is not a
    list). Each element goes on the head in argument order, so
    lpush(k, ["a", "b", "c"]) leaves c at the head. A missing
    key is created as an empty list; at most 1000 elements per
    call. A successful lpush keeps the key's TTL deadline, like
    an hset."""
    return request(node_addr, {"type": "client", "op": "lpush",
                               "key": key,
                               "elements": list(elements)},
                   timeout=timeout)


def lrange(node_addr: tuple[str, int], key: str, start: int = 0,
           stop: int = -1, timeout: float = 12.0) -> dict:
    """Ask for the elements of the list at ``key`` between
    ``start`` and ``stop``, both inclusive, following leader
    redirects like ``request`` — Redis LRANGE.

    One request serves the slice through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain lrange response (``status`` ``ok`` with
    ``elements`` — head first, an empty list when the key does
    not exist or the range is empty — plus the ``read_index`` /
    ``read_term`` it was measured at). A non-list value is a
    client error, not a slice."""
    return request(node_addr, {"type": "client", "op": "lrange",
                               "key": key, "start": start,
                               "stop": stop},
                   timeout=timeout)

def rpush(node_addr: tuple[str, int], key: str,
          elements: list[str], timeout: float = 12.0) -> dict:
    """Append ``elements`` to the list at ``key``, following
    leader redirects like ``request`` — Redis RPUSH.

    One request appends the rpush entry, so the length it
    returns is decided at the entry's position in the log: the
    reply is the plain rpush response (``status`` ``ok`` with
    ``rpush`` — the list's new length — or ``rpush_failed``
    with reason ``wrongtype`` when the current value is not a
    list). Each element goes on the tail in argument order, so
    rpush(k, ["a", "b", "c"]) leaves c at the tail. A missing
    key is created as an empty list; at most 1000 elements per
    call. A successful rpush keeps the key's TTL deadline, like
    an lpush."""
    return request(node_addr, {"type": "client", "op": "rpush",
                               "key": key,
                               "elements": list(elements)},
                   timeout=timeout)


def lpop(node_addr: tuple[str, int], key: str,
         count: int | None = None, timeout: float = 12.0) -> dict:
    """Remove and return the head element(s) of the list at
    ``key``, following leader redirects like ``request`` —
    Redis LPOP.

    One request appends the lpop entry, so what pops is decided
    at the entry's position in the log: the reply is the plain
    lpop response (``status`` ``ok`` with ``lpop`` — the head
    element, or None for a missing key; with ``count`` given, a
    list of up to that many head elements instead — or
    ``lpop_failed`` with reason ``wrongtype`` when the current
    value is not a list). Popping the last element deletes the
    key; a pop that leaves elements behind keeps the key's TTL
    deadline, like an lpush."""
    msg: dict = {"type": "client", "op": "lpop", "key": key}
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def lmpop(node_addr: tuple[str, int], keys: list[str],
          where: str = "LEFT", count: int = 1,
          timeout: float = 12.0) -> dict:
    """Pop from the first non-empty list among ``keys``,
    following leader redirects like ``request`` — Redis LMPOP.

    Keys are tried in order, missing ones skipped, and the
    first key holding elements pops up to ``count`` (default
    1) — head first under ``where="LEFT"`` (the default), tail
    first under ``"RIGHT"``. One request appends the lmpop
    entry, so which key pops is decided at its log position:
    reply ``lmpop`` is [key, [element, ...]], or None when
    every key is missing, plus ``deleted`` when the last
    element took that key with it — or ``lmpop_failed`` /
    ``wrongtype`` when the first existing key is not a list.
    Bad keys, where, or count are answered locally and never
    go on the wire. A pop leaving elements keeps the deadline."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "lmpop takes a list of 1-1000 keys"}
    if (not isinstance(where, str)
            or where.upper() not in ("LEFT", "RIGHT")):
        return {"type": "client_response", "status": "error",
                "error": "lmpop where must be LEFT or RIGHT"}
    if (not isinstance(count, int) or isinstance(count, bool)
            or count < 1):
        return {"type": "client_response", "status": "error",
                "error": "lmpop count must be a positive integer"}
    return request(node_addr, {"type": "client", "op": "lmpop",
                               "keys": list(keys),
                               "where": where.upper(),
                               "count": count},
                   timeout=timeout)


def blmpop(node_addr: tuple[str, int], keys: list[str],
           timeout: float = 0, where: str = "LEFT",
           count: int = 1,
           request_timeout: float | None = None) -> dict:
    """Blocking pop from the first non-empty list among
    ``keys``, following leader redirects like ``request`` —
    Redis BLMPOP. Like ``lmpop``, but when every key is
    missing/empty the leader waits up to ``timeout`` seconds
    (0 waits up to the server's 25s cap) for an element to
    land on any candidate key. The reply carries ``blmpop``
    — [key, [element, ...]], or None when the wait expired
    — plus ``timed_out``, or ``blmpop_failed`` with reason
    ``wrongtype`` when the first existing key is not a list
    (answered at once, never waited on). Bad arguments are
    answered locally and never go on the wire.
    ``request_timeout`` defaults to the wait plus 10s
    headroom so a blocking pop is never cut off by its own
    client."""
    error = _validate_blmpop_args(keys, timeout, where, count)
    if error is not None:
        return error
    if request_timeout is None:
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        request_timeout = wait + 10.0
    return request(node_addr, {"type": "client", "op": "blmpop",
                               "keys": list(keys),
                               "timeout": float(timeout),
                               "where": where.upper(),
                               "count": count},
                   timeout=request_timeout)


def _blocking_list_pop(node_addr, op, keys, timeout,
                       request_timeout):
    """Shared BLPOP / BRPOP module body."""
    error = _validate_bzpop_args(op, keys, timeout)
    if error is not None:
        return error
    if request_timeout is None:
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        request_timeout = wait + 10.0
    return request(node_addr, {"type": "client", "op": op,
                               "keys": list(keys),
                               "timeout": float(timeout)},
                   timeout=request_timeout)


def blpop(node_addr: tuple[str, int], keys: list[str],
          timeout: float = 0,
          request_timeout: float | None = None) -> dict:
    """Blocking head pop from the first non-empty list among
    ``keys``, following leader redirects like ``request`` —
    Redis BLPOP. When every key is missing/empty the leader
    waits up to ``timeout`` seconds (0 waits up to the
    server's 25s cap) for an element to land on any
    candidate key. The reply carries ``blpop`` —
    [key, element], or None when the wait expired — plus
    ``timed_out``, or ``blpop_failed`` with reason
    ``wrongtype`` when the first existing key is not a list
    (answered at once, never waited on). Bad arguments are
    answered locally and never go on the wire.
    ``request_timeout`` defaults to the wait plus 10s
    headroom so a blocking pop is never cut off by its own
    client."""
    return _blocking_list_pop(node_addr, "blpop", keys, timeout,
                              request_timeout)


def brpop(node_addr: tuple[str, int], keys: list[str],
          timeout: float = 0,
          request_timeout: float | None = None) -> dict:
    """Blocking tail pop from the first non-empty list among
    ``keys``, following leader redirects like ``request`` —
    Redis BRPOP: ``blpop`` mirrored, the tail element pops
    and the reply carries ``brpop`` — [key, element], or
    None on expiry — plus ``timed_out``, or
    ``brpop_failed`` / ``wrongtype`` at once. Bad arguments
    are answered locally; ``request_timeout`` defaults to
    the wait plus 10s headroom."""
    return _blocking_list_pop(node_addr, "brpop", keys, timeout,
                              request_timeout)


def wait(node_addr: tuple[str, int], numreplicas: int,
         timeout_ms: int = 0,
         request_timeout: float | None = None) -> dict:
    """Block until at least ``numreplicas`` followers have
    acknowledged every write committed before the call, or
    ``timeout_ms`` expires (0 waits up to the server's 25s
    cap), following leader redirects like ``request`` —
    Redis WAIT. With no session watermark to name, the
    target is the leader's commit index at arrival. The
    reply carries ``wait`` (followers at the target, the
    leader never counting), ``timed_out``, and the
    ``index`` / ``term`` waited on. Bad arguments are
    answered locally and never go on the wire;
    ``request_timeout`` defaults to the wait plus 10s
    headroom so a WAIT is never cut off by its own client."""
    error = _validate_wait_args(numreplicas, timeout_ms)
    if error is not None:
        return error
    if request_timeout is None:
        wait_s = (25.0 if timeout_ms == 0
                  else min(timeout_ms / 1000.0, 25.0))
        request_timeout = wait_s + 10.0
    return request(node_addr, {"type": "client", "op": "wait",
                               "numreplicas": numreplicas,
                               "timeout_ms": timeout_ms},
                   timeout=request_timeout)


def waitaof(node_addr: tuple[str, int], numlocal: int,
            numreplicas: int, timeout_ms: int = 0,
            request_timeout: float | None = None) -> dict:
    """Block until every write committed before the call is
    fsynced on the leader (``numlocal`` 1) and on at least
    ``numreplicas`` followers, or ``timeout_ms`` expires
    (0 waits up to the server's 25s cap), following leader
    redirects like ``request`` — Redis WAITAOF. With no
    session watermark to name, the target is the leader's
    commit index at arrival. The reply carries ``waitaof``
    ([local, replicas]), ``timed_out``, ``index`` /
    ``term``, and the leader's ``durable_index``. Bad
    arguments are answered locally and never go on the
    wire; ``request_timeout`` defaults to the wait plus
    10s headroom so a WAITAOF is never cut off by its own
    client."""
    error = _validate_waitaof_args(numlocal, numreplicas,
                                   timeout_ms)
    if error is not None:
        return error
    if request_timeout is None:
        wait_s = (25.0 if timeout_ms == 0
                  else min(timeout_ms / 1000.0, 25.0))
        request_timeout = wait_s + 10.0
    return request(node_addr,
                   {"type": "client", "op": "waitaof",
                    "numlocal": numlocal,
                    "numreplicas": numreplicas,
                    "timeout_ms": timeout_ms},
                   timeout=request_timeout)


def info(node_addr: tuple[str, int], sections=None,
         timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` for a Redis-shaped INFO
    reply about itself — server, replication, persistence,
    keyspace, cluster, commandstats, and errorstats
    sections (the
    last, since v0.176.0, one ``cmdstat_<op>`` line per
    handled op with handler microseconds and, since
    v0.183.0, the lifetime histogram_p50_us /
    histogram_p95_us / histogram_p99_us percentiles,
    null in the overflow bucket); errorstats
    (v0.184.0) is one errorstat_<op>_<kind> count per
    non-ok outcome kind. Node-local,
    like Redis:
    a follower answers for itself (``role:slave``, its own
    commit index) instead of redirecting, so this is how
    replicas are compared. ``sections`` is None for every
    section, one name, or a list of names (case-insensitive;
    an unknown name matches nothing). The reply carries
    ``info`` (the Redis text form) plus ``sections`` (the
    same fields structured). Bad arguments are answered
    locally and never go on the wire."""
    error, normalized = _validate_info_args(sections)
    if error is not None:
        return error
    msg: dict = {"type": "client", "op": "info"}
    if normalized is not None:
        msg["sections"] = normalized
    return request(node_addr, msg, timeout=timeout)


def role(node_addr: tuple[str, int],
         timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` for Redis's compact ROLE
    reply about itself. Node-local, like ``info``: a
    follower answers for itself instead of redirecting, so
    this is how replicas are compared. The reply carries
    ``role`` in Redis's shape, log indexes as the offsets:
    ``["master", last_log_index, [[host, port,
    match_index], ...]]`` on the leader (learners
    included), ``["slave", leader_host, leader_port,
    state, last_log_index]`` elsewhere — state
    ``"connected"`` with a known leader, else ``"connect"``
    with ``""`` / 0, a candidate included, with
    ``raft_role`` alongside telling the truth."""
    return request(node_addr, {"type": "client", "op": "role"},
                   timeout=timeout)


def ping(node_addr: tuple[str, int], message=None,
         timeout: float = 12.0) -> dict:
    """Ping the node at ``node_addr``, Redis PING: no message
    answers ``"PONG"`` under ``ping``, a message answers it
    back verbatim. Node-local, like ``info`` / ``role``: a
    follower answers for itself instead of redirecting, so
    a PONG proves that node is up, not that it leads. The
    reply also carries ``node_id``, ``raft_role``, ``term``,
    ``leader_id``, and ``removed``. A non-string message is
    answered locally and never goes on the wire."""
    error = _validate_ping_echo_args("ping", message)
    if error is not None:
        return error
    msg: dict = {"type": "client", "op": "ping"}
    if message is not None:
        msg["message"] = message
    return request(node_addr, msg, timeout=timeout)


def echo(node_addr: tuple[str, int], message,
         timeout: float = 12.0) -> dict:
    """Echo ``message`` back from the node at ``node_addr``,
    Redis ECHO: the reply carries it verbatim under
    ``echo``, plus ``node_id``, ``raft_role``, ``term``,
    ``leader_id``, and ``removed``. Node-local like
    ``ping``: a follower answers for itself, proving
    liveness only. The message is required (an empty
    string counts); a missing or non-string one is
    answered locally and never goes on the wire."""
    error = _validate_ping_echo_args("echo", message)
    if error is not None:
        return error
    return request(node_addr,
                   {"type": "client", "op": "echo",
                    "message": message},
                   timeout=timeout)


def time(node_addr: tuple[str, int],
         timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` for its wall clock,
    Redis TIME: the reply carries ``time`` as ``[unix
    seconds, microseconds]`` (both integers), plus
    ``node_id``, ``raft_role``, ``term``, ``leader_id``, and
    ``removed``. Node-local, like ``ping`` / ``role``: a
    follower answers with its own clock instead of
    redirecting, so this is how clock skew between replicas
    is spotted."""
    return request(node_addr, {"type": "client", "op": "time"},
                   timeout=timeout)


def lastsave(node_addr: tuple[str, int],
             timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` when it last
    successfully wrote its snapshot, Redis LASTSAVE: the
    reply carries ``lastsave`` as Unix seconds, or None
    when that node has never written one, plus
    ``snapshot_index``, ``snapshot_term``,
    ``durable_index``, ``node_id``, ``raft_role``, ``term``,
    ``leader_id``, and ``removed``. Node-local, like
    ``time`` / ``ping``: a follower answers for its own
    snapshot instead of redirecting, so this is how
    per-replica compaction freshness is compared. Writes
    after the snapshot sit in the fsynced log, so an old
    LASTSAVE is compaction lag, not data at risk."""
    return request(node_addr,
                   {"type": "client", "op": "lastsave"},
                   timeout=timeout)


def latency_latest(node_addr: tuple[str, int],
                   timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` for its per-op latency
    table, Redis LATENCY LATEST: the reply carries
    ``latency_latest`` — per op that node has handled,
    sorted by name, lifetime calls / failed_calls / avg_us /
    max_us / last_us handler microseconds plus p50/p95/p99
    nearest-rank percentiles over only the retained recent
    samples (at most 16; ``samples`` says how many) and
    histogram_p50_us / histogram_p95_us / histogram_p99_us,
    the lifetime histogram percentiles as bucket upper
    bounds (None past the last bound), plus ``errors``,
    the per-op errorstats kind counts (sorted by kind,
    empty when nothing non-ok, wider than
    ``failed_calls``).
    Node-local, like ``info``: a follower reports its own
    handler times instead of redirecting, so this is how
    replicas are compared. The call itself is recorded
    after its reply, so a fresh node answers empty."""
    return request(node_addr,
                   {"type": "client", "op": "latency",
                    "sub": "LATEST"},
                   timeout=timeout)


def latency_reset(node_addr: tuple[str, int], events=None,
                  timeout: float = 12.0) -> dict:
    """Clear the per-op latency table on the node at
    ``node_addr``, Redis LATENCY RESET: every op, or only
    the named ``events`` (one op name or a list, matched
    case-insensitively; an unknown name resets nothing).
    The reply carries ``latency_reset``, how many op
    entries were cleared. Node-local, like
    ``latency_latest``: only that node's table clears. The
    reset itself is recorded after its reply, leaving its
    own ``latency`` entry behind. Bad arguments are
    answered locally and never go on the wire."""
    error, normalized = _validate_latency_events(events)
    if error is not None:
        return error
    msg: dict = {"type": "client", "op": "latency",
                 "sub": "RESET"}
    if normalized:
        msg["events"] = normalized
    return request(node_addr, msg, timeout=timeout)


def latency_doctor(node_addr: tuple[str, int],
                   timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` for latency advice
    over its per-op table, Redis LATENCY DOCTOR: the reply
    carries ``latency_doctor`` — text naming, with the
    LATEST figures quoted (lifetime histogram percentiles
    included), a slow recent p50, a tail spike, a lifetime
    histogram tail the window may have forgotten, a
    failed-call share worth reporting, or an ``unknown``
    op bucket, or a no-issue answer quoting the slowest
    p50, the failed share, and the slowest lifetime
    histogram p99. Node-local, like
    ``latency_latest``: a follower diagnoses its own
    handler times instead of redirecting. The call itself
    is recorded after its reply, so a fresh node examines
    an empty table."""
    return request(node_addr,
                   {"type": "client", "op": "latency",
                    "sub": "DOCTOR"},
                   timeout=timeout)


def latency_history(node_addr: tuple[str, int], events=None,
                    timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` for its retained slow
    calls, Redis LATENCY HISTORY: the reply carries
    ``latency_history`` — timestamped calls at or above
    10ms handler time, oldest first, at most 128 retained,
    each ``{"op", "at", "elapsed_us", "failed",
    "error_kind"}`` (that call's own errorstats kind, None
    for an ok slow call) — every
    op, or only the named ``events`` (one op name or a
    list, matched case-insensitively), plus since
    v0.192.0 ``latency_history_errors``, the sorted
    error-kind total over exactly the filtered entries
    (empty when ok-only, wider than the ``failed``
    flags), since v0.193.0
    ``latency_history_failed_calls``, how many of
    exactly the filtered entries actually failed (0
    when ok-only, narrower than the kind total), since
    v0.194.0 ``latency_history_peak_us``, the peak
    handler time over exactly the filtered entries (0
    when empty), since v0.195.0
    ``latency_history_from_at`` /
    ``latency_history_to_at``, the retained span of
    exactly the filtered entries in Unix seconds (both
    None when empty), since v0.196.0
    ``latency_history_count``, how many entries
    exactly the filtered view retains (0 when
    empty), since v0.197.0
    ``latency_history_total_us``, the summed handler
    time over exactly the filtered entries (0 when
    empty), and the threshold and cap. Empty means
    no slow call is retained there,
    not that none ever happened. Node-local, like
    ``latency_latest``: a follower reports its own slow
    calls instead of redirecting, so this is how when each
    replica stalled is compared. The call itself is
    recorded after its reply, so a fresh node answers
    empty. Bad arguments are answered locally and never go
    on the wire."""
    error, normalized = _validate_latency_events(events)
    if error is not None:
        return error
    msg: dict = {"type": "client", "op": "latency",
                 "sub": "HISTORY"}
    if normalized:
        msg["events"] = normalized
    return request(node_addr, msg, timeout=timeout)


def latency_graph(node_addr: tuple[str, int], events=None,
                  timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` for a sparkline of
    its retained slow calls, Redis LATENCY GRAPH: the
    reply carries ``latency_graph`` — the HISTORY ring
    bucketed by time into at most 32 buckets, ``sparkline``
    one ASCII character per bucket scaled by each
    bucket's peak handler time against the ring's peak
    (a space where no slow call is retained), with exact
    per-bucket count / max_us / errors (since v0.188.0
    the sorted per-kind errorstats counts of that
    bucket's retained calls, empty when ok-only) /
    failed_calls (since v0.189.0 that bucket's actual
    failed calls, narrower than errors), a top-level
    failed_calls total beside count (since v0.190.0)
    beside a top-level errors kind total (since
    v0.191.0, sorted by kind, empty when ok-only),
    and the span alongside —
    every op, or only the named ``events`` (one op name
    or a list, matched case-insensitively). Empty means
    no slow call is retained there, not that none ever
    happened. Node-local, like ``latency_history``: a
    follower graphs its own slow calls instead of
    redirecting, so this is how when each replica
    stalled is compared at a glance. The call itself is
    recorded after its reply, so a fresh node answers
    empty. Bad arguments are answered locally and never
    go on the wire."""
    error, normalized = _validate_latency_events(events)
    if error is not None:
        return error
    msg: dict = {"type": "client", "op": "latency",
                 "sub": "GRAPH"}
    if normalized:
        msg["events"] = normalized
    return request(node_addr, msg, timeout=timeout)


def bgsave(node_addr: tuple[str, int],
           timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` to snapshot its applied
    state in the background, Redis BGSAVE: the reply
    carries ``bgsave`` as ``"Background saving started"``
    and returns before the write lands, plus the pre-save
    ``snapshot_index``, ``last_applied``,
    ``durable_index``, ``node_id``, ``raft_role``,
    ``term``, ``leader_id``, and ``removed``. Node-local,
    like ``lastsave`` / ``time``: a follower snapshots its
    own disk instead of redirecting. A second BGSAVE while
    one runs is an error. Observe completion through
    ``lastsave`` and INFO's ``rdb_bgsave_in_progress`` /
    ``rdb_last_bgsave_status``."""
    return request(node_addr,
                   {"type": "client", "op": "bgsave"},
                   timeout=timeout)


def save(node_addr: tuple[str, int],
         timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` to snapshot its
    applied state synchronously, Redis SAVE: the reply
    carries ``save`` as ``"OK"`` and returns only once
    snapshot.json has landed on that node, plus the
    post-save ``snapshot_index``, ``snapshot_term``,
    ``last_applied``, the new ``lastsave`` stamp,
    ``durable_index``, ``node_id``, ``raft_role``,
    ``term``, ``leader_id``, and ``removed``. Node-local,
    like ``bgsave`` / ``lastsave``: a follower snapshots
    its own disk instead of redirecting. A failed write
    is an error reply and leaves the previous snapshot
    standing."""
    return request(node_addr,
                   {"type": "client", "op": "save"},
                   timeout=timeout)


def bgrewriteaof(node_addr: tuple[str, int],
                 timeout: float = 12.0) -> dict:
    """Ask the node at ``node_addr`` to rewrite its
    log.jsonl in the background, Redis BGREWRITEAOF: the
    reply carries ``bgrewriteaof`` as ``"Background append
    only file rewriting started"`` and returns before the
    write lands, plus the pre-rewrite ``snapshot_index``,
    ``log_length``, ``aof_current_size``, ``last_applied``,
    ``durable_index``, ``node_id``, ``raft_role``,
    ``term``, ``leader_id``, and ``removed``. Node-local,
    like ``bgsave`` / ``save``: a follower rewrites its own
    disk instead of redirecting. A second BGREWRITEAOF
    while one runs is an error. Observe completion through
    INFO's ``aof_rewrite_in_progress`` /
    ``aof_last_bgrewrite_status`` / ``aof_current_size``.
    Not a snapshot: coverage and LASTSAVE do not move."""
    return request(node_addr,
                   {"type": "client", "op": "bgrewriteaof"},
                   timeout=timeout)


def lmove(node_addr: tuple[str, int], source: str,
          destination: str, wherefrom: str = "LEFT",
          whereto: str = "LEFT",
          timeout: float = 12.0) -> dict:
    """Atomically move one element from the list at
    ``source`` to the list at ``destination``, following
    leader redirects like ``request`` — Redis LMOVE. Pop
    from the head (``wherefrom="LEFT"``, the default) or
    tail (``"RIGHT"``) of the source and push onto the head
    (``whereto="LEFT"``, the default) or tail (``"RIGHT"``)
    of the destination. One request appends the lmove
    entry, so which element moves is decided at its log
    position: the reply carries ``lmove`` — the element
    moved, or None when the source does not exist — plus
    ``deleted`` when the source's last element took it with
    it, or ``lmove_failed`` / ``wrongtype`` when the source,
    or (with an element to move) the destination, is not a
    list. Moving within one key rotates it and keeps its
    deadline. Bad directions are answered locally and never
    go on the wire."""
    for field, where in (("wherefrom", wherefrom),
                         ("whereto", whereto)):
        if (not isinstance(where, str)
                or where.upper() not in ("LEFT", "RIGHT")):
            return {"type": "client_response", "status": "error",
                    "error": f"lmove {field} must be LEFT or RIGHT"}
    return request(node_addr, {"type": "client", "op": "lmove",
                               "key": source,
                               "destination": destination,
                               "wherefrom": wherefrom.upper(),
                               "whereto": whereto.upper()},
                   timeout=timeout)


def blmove(node_addr: tuple[str, int], source: str,
           destination: str, timeout: float = 0,
           wherefrom: str = "LEFT", whereto: str = "LEFT",
           request_timeout: float | None = None) -> dict:
    """Blocking move of one element from the list at
    ``source`` to the list at ``destination``, following
    leader redirects like ``request`` — Redis BLMOVE.
    Like ``lmove``, but when the source is missing/empty
    the leader waits up to ``timeout`` seconds (0 waits
    up to the server's 25s cap) for an element to land on
    it. The reply carries ``blmove`` — the element moved,
    or None when the wait expired — plus ``timed_out``,
    or ``blmove_failed`` / ``wrongtype`` when the source
    (answered at once, never waited on), or with an
    element to move the destination, is not a list.
    Moving within one key rotates it and keeps its
    deadline. Bad arguments are answered locally and
    never go on the wire. ``request_timeout`` defaults to
    the wait plus 10s headroom so a blocking move is
    never cut off by its own client."""
    error = _validate_blmove_args(source, destination,
                                  timeout, wherefrom, whereto)
    if error is not None:
        return error
    if request_timeout is None:
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        request_timeout = wait + 10.0
    return request(node_addr, {"type": "client", "op": "blmove",
                               "key": source,
                               "destination": destination,
                               "timeout": float(timeout),
                               "wherefrom": wherefrom.upper(),
                               "whereto": whereto.upper()},
                   timeout=request_timeout)


def llen(node_addr: tuple[str, int], key: str,
         timeout: float = 12.0) -> dict:
    """Ask for the number of elements in the list at ``key``,
    following leader redirects like ``request`` — Redis LLEN.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain llen response (``status`` ``ok`` with ``llen`` —
    the element count, 0 when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). A
    non-list value is a client error, not a count."""
    return request(node_addr, {"type": "client", "op": "llen",
                               "key": key},
                   timeout=timeout)


def sadd(node_addr: tuple[str, int], key: str,
         members: list[str], timeout: float = 12.0) -> dict:
    """Add ``members`` to the set at ``key``, following leader
    redirects like ``request`` — Redis SADD. The reply is the
    plain sadd response (``status`` ``ok`` with ``sadd`` — how
    many members were newly added — or ``sadd_failed`` /
    ``wrongtype``). A missing key is created; at most 1000
    members per call; a successful add keeps the TTL deadline."""
    return request(node_addr, {"type": "client", "op": "sadd",
                               "key": key,
                               "members": list(members)},
                   timeout=timeout)


def smembers(node_addr: tuple[str, int], key: str,
             timeout: float = 12.0) -> dict:
    """Ask for every member of the set at ``key``, sorted,
    following leader redirects like ``request`` — Redis
    SMEMBERS. Served through the leader's ReadIndex path; the
    reply carries ``members`` (empty for a missing key) plus
    ``read_index`` / ``read_term``. A non-set value is a client
    error, not a member list."""
    return request(node_addr, {"type": "client", "op": "smembers",
                               "key": key},
                   timeout=timeout)


def srem(node_addr: tuple[str, int], key: str,
         members: list[str], timeout: float = 12.0) -> dict:
    """Remove ``members`` from the set at ``key``, following
    leader redirects like ``request`` — Redis SREM. The reply
    carries ``srem`` (how many were present), or
    ``srem_failed`` / ``wrongtype``. A missing key answers 0;
    removing the last member deletes the key; at most 1000
    members per call."""
    return request(node_addr, {"type": "client", "op": "srem",
                               "key": key,
                               "members": list(members)},
                   timeout=timeout)


def scard(node_addr: tuple[str, int], key: str,
          timeout: float = 12.0) -> dict:
    """Ask for the size of the set at ``key``, following leader
    redirects like ``request`` — Redis SCARD. Served through
    the leader's ReadIndex path; the reply carries ``scard``
    (0 for a missing key) plus ``read_index`` / ``read_term``.
    A non-set value is a client error, not a count."""
    return request(node_addr, {"type": "client", "op": "scard",
                               "key": key},
                   timeout=timeout)


def sismember(node_addr: tuple[str, int], key: str, member: str,
              timeout: float = 12.0) -> dict:
    """Ask whether ``member`` is in the set at ``key``,
    following leader redirects like ``request`` — Redis
    SISMEMBER. Served through the leader's ReadIndex path;
    the reply carries ``sismember`` (1 or 0) plus
    ``read_index`` / ``read_term``. A non-set value is a
    client error, not a 0."""
    return request(node_addr, {"type": "client",
                               "op": "sismember", "key": key,
                               "member": member},
                   timeout=timeout)


def _set_algebra_request(node_addr: tuple[str, int], op: str,
                         keys: list[str],
                         timeout: float = 12.0) -> dict:
    """Ask for the intersection / union / difference of the
    sets at ``keys``, sorted, following leader redirects like
    ``request`` — Redis SINTER / SUNION / SDIFF, by ``op``.
    Served through the leader's ReadIndex path; the reply
    carries ``members`` plus ``read_index`` / ``read_term``.
    A missing source counts as an empty set; at most 1000
    source keys per call. A non-set source is a client error,
    not a list. An empty list never goes on the wire and
    returns the server's error shape instead."""
    if not keys:
        return {"type": "client_response", "status": "error",
                "error": f"{op} takes a list of 1-1000 keys"}
    return request(node_addr, {"type": "client", "op": op,
                               "keys": list(keys)},
                   timeout=timeout)


def sinter(node_addr: tuple[str, int], keys: list[str],
           timeout: float = 12.0) -> dict:
    """Members present in every set at ``keys``, sorted —
    Redis SINTER. See _set_algebra_request."""
    return _set_algebra_request(node_addr, "sinter", keys, timeout)


def sunion(node_addr: tuple[str, int], keys: list[str],
           timeout: float = 12.0) -> dict:
    """Members present in any set at ``keys``, sorted —
    Redis SUNION. See _set_algebra_request."""
    return _set_algebra_request(node_addr, "sunion", keys, timeout)


def sdiff(node_addr: tuple[str, int], keys: list[str],
          timeout: float = 12.0) -> dict:
    """Members of the first set at ``keys`` held by no later
    source, sorted — Redis SDIFF. See _set_algebra_request."""
    return _set_algebra_request(node_addr, "sdiff", keys, timeout)


def _set_algebra_store_request(node_addr: tuple[str, int],
                               op: str, dest: str,
                               keys: list[str],
                               timeout: float = 12.0) -> dict:
    """Store the intersection / union / difference of the sets
    at ``keys`` at ``dest``, following leader redirects like
    ``request`` — Redis SINTERSTORE / SUNIONSTORE /
    SDIFFSTORE, by ``op``. One request appends the entry, so
    the count returned is decided at the entry's position in
    the log: the reply carries the op name (members in the
    stored set, plus ``deleted`` when an empty result took
    the destination with it), or ``<op>_failed`` /
    ``wrongtype`` when a source is not a set. A missing source
    counts as an empty set, the destination may be a source,
    at most 1000 source keys per call, and a successful store
    clears the destination's TTL deadline."""
    return request(node_addr, {"type": "client", "op": op,
                               "key": dest, "keys": list(keys)},
                   timeout=timeout)


def sinterstore(node_addr: tuple[str, int], dest: str,
                keys: list[str], timeout: float = 12.0) -> dict:
    """Store the intersection of the sets at ``keys`` at
    ``dest`` — Redis SINTERSTORE. See
    _set_algebra_store_request."""
    return _set_algebra_store_request(
        node_addr, "sinterstore", dest, keys, timeout)


def sunionstore(node_addr: tuple[str, int], dest: str,
                keys: list[str], timeout: float = 12.0) -> dict:
    """Store the union of the sets at ``keys`` at ``dest`` —
    Redis SUNIONSTORE. See _set_algebra_store_request."""
    return _set_algebra_store_request(
        node_addr, "sunionstore", dest, keys, timeout)


def sdiffstore(node_addr: tuple[str, int], dest: str,
               keys: list[str], timeout: float = 12.0) -> dict:
    """Store the difference of the sets at ``keys`` at
    ``dest`` — Redis SDIFFSTORE. See
    _set_algebra_store_request."""
    return _set_algebra_store_request(
        node_addr, "sdiffstore", dest, keys, timeout)


def spop(node_addr: tuple[str, int], key: str,
         count: int | None = None, timeout: float = 12.0) -> dict:
    """Remove and return random member(s) of the set at
    ``key``, following leader redirects like ``request`` —
    Redis SPOP. One request appends the spop entry, whose seed
    the leader fixes at log time, so every replica pops the
    same members: the reply carries ``spop`` — one member, or
    None for a missing key; with ``count`` given, a list of up
    to that many distinct members instead, an empty list for a
    missing key or a count of 0 — or ``spop_failed`` /
    ``wrongtype`` when the value is not a set. Popping the last
    member deletes the key; a pop that leaves members behind
    keeps the TTL deadline, like an srem."""
    msg: dict = {"type": "client", "op": "spop", "key": key}
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def smove(node_addr: tuple[str, int], source: str,
          destination: str, member: str,
          timeout: float = 12.0) -> dict:
    """Move ``member`` from the set at ``source`` to the set
    at ``destination``, following leader redirects like
    ``request`` — Redis SMOVE. One request appends the smove
    entry, so whether the member moves is decided at the
    entry's position in the log: the reply carries ``smove``
    — 1 when the member was in the source (and now is in the
    destination, created if it did not exist), 0 when the
    source does not exist or does not hold the member — or
    ``smove_failed`` / ``wrongtype`` when the source, or (with
    the member present) the destination, is not a set.
    Moving within one key answers 1 and changes nothing;
    removing the source's last member deletes the source."""
    return request(node_addr, {"type": "client", "op": "smove",
                               "key": source,
                               "destination": destination,
                               "member": member},
                   timeout=timeout)


def srandmember(node_addr: tuple[str, int], key: str,
                count: int | None = None,
                timeout: float = 12.0) -> dict:
    """Draw random member(s) of the set at ``key`` without
    removing them, following leader redirects like ``request``
    — Redis SRANDMEMBER. Served through the leader's ReadIndex
    path; with no count the reply carries ``member`` (one
    member, None when the key does not exist), with a count it
    carries ``members`` instead — a positive count draws
    distinct members, at most the size of the set, a negative
    count draws with replacement, 0 draws [] — plus
    ``read_index`` / ``read_term``. A non-set value is a client
    error, not a member. The draw happens at serve time, so
    two identical calls may answer different members."""
    msg: dict = {"type": "client", "op": "srandmember",
                 "key": key}
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def rpop(node_addr: tuple[str, int], key: str,
         count: int | None = None, timeout: float = 12.0) -> dict:
    """Remove and return the tail element(s) of the list at
    ``key``, following leader redirects like ``request`` —
    Redis RPOP.

    One request appends the rpop entry, so what pops is decided
    at the entry's position in the log: the reply is the plain
    rpop response (``status`` ``ok`` with ``rpop`` — the tail
    element, or None for a missing key; with ``count`` given, a
    list of up to that many tail elements, tail first, instead
    — or ``rpop_failed`` with reason ``wrongtype`` when the
    current value is not a list). Popping the last element
    deletes the key; a pop that leaves elements behind keeps
    the key's TTL deadline, like an lpush."""
    msg: dict = {"type": "client", "op": "rpop", "key": key}
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def lindex(node_addr: tuple[str, int], key: str, index: int,
           timeout: float = 12.0) -> dict:
    """Ask for the element at ``index`` in the list at ``key``,
    following leader redirects like ``request`` — Redis
    LINDEX: 0 is the head, -1 the tail.

    One request serves the element through the leader's
    ReadIndex path, so it reflects the committed state as of
    one read index, exactly as linearizable as a ``get``. The
    reply is the plain lindex response (``status`` ``ok`` with
    ``lindex`` — the element, None when the key does not exist
    or the index is out of range — plus the ``read_index`` /
    ``read_term`` it was measured at). A non-list value is a
    client error, not an element."""
    return request(node_addr, {"type": "client", "op": "lindex",
                               "key": key, "index": index},
                   timeout=timeout)



def lpos(node_addr: tuple[str, int], key: str, element: str,
         rank: int = 1, count: int | None = None,
         maxlen: int = 0, timeout: float = 12.0) -> dict:
    """Ask for the position of ``element`` in the list at
    ``key``, following leader redirects like ``request`` —
    Redis LPOS: ``rank`` names the first match to return
    (1 from the head, negative from the tail), ``count``
    asks for a list of up to that many indexes in search
    order (0 for all), ``maxlen`` caps the comparisons
    (0 scans the whole list).

    One request serves the position through the leader's
    ReadIndex path, so it reflects the committed state as of
    one read index, exactly as linearizable as a ``get``. The
    reply is the plain lpos response (``status`` ``ok`` with
    ``lpos`` — one index, None for a missing key or no match,
    or a list of indexes in the count form, empty when
    nothing matches — plus the ``read_index`` / ``read_term``
    it was measured at). A non-list value or a bad option is
    a client error, not a position."""
    msg: dict = {"type": "client", "op": "lpos", "key": key,
                 "element": element, "rank": rank,
                 "maxlen": maxlen}
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def lrem(node_addr: tuple[str, int], key: str, count: int,
         element: str, timeout: float = 12.0) -> dict:
    """Remove occurrences of ``element`` from the list at
    ``key``, following leader redirects — Redis LREM:
    ``count`` > 0 scans from the head, < 0 from the tail,
    0 removes all. Reply carries ``lrem`` (removed count,
    0 for a missing key or no match), or
    ``lrem_failed``/``wrongtype``. Removing the last element
    deletes the key; otherwise the deadline is kept."""
    return request(node_addr, {"type": "client", "op": "lrem",
                               "key": key, "count": count,
                               "element": element},
                   timeout=timeout)


def lset(node_addr: tuple[str, int], key: str, index: int,
         element: str, timeout: float = 12.0) -> dict:
    """Replace the element at ``index`` in the list at
    ``key``, following leader redirects — Redis LSET
    (0 the head, -1 the tail). Reply carries ``lset`` 1,
    or ``lset_failed`` with reason ``no_such_key`` /
    ``index_out_of_range`` / ``wrongtype``. The deadline
    is kept on success."""
    return request(node_addr, {"type": "client", "op": "lset",
                               "key": key, "index": index,
                               "element": element},
                   timeout=timeout)


def ltrim(node_addr: tuple[str, int], key: str, start: int,
          stop: int, timeout: float = 12.0) -> dict:
    """Keep only the inclusive ``start``..``stop`` slice of
    the list at ``key``, following leader redirects — Redis
    LTRIM (negatives from the tail, out-of-range clamps).
    Reply carries ``ltrim`` (the length left, 0 for a
    missing key or a range keeping nothing) and ``removed``,
    or ``ltrim_failed``/``wrongtype``. Trimming everything
    deletes the key; otherwise the deadline is kept."""
    return request(node_addr, {"type": "client", "op": "ltrim",
                               "key": key, "start": start,
                               "stop": stop},
                   timeout=timeout)


def linsert(node_addr: tuple[str, int], key: str, position: str,
            pivot: str, element: str,
            timeout: float = 12.0) -> dict:
    """Insert ``element`` BEFORE or AFTER the first occurrence
    of ``pivot`` in the list at ``key``, following leader
    redirects — Redis LINSERT. Reply carries ``linsert``
    (length after inserting, 0 for a missing key, -1 when
    the pivot is not found), or
    ``linsert_failed``/``wrongtype``. The deadline is kept on
    success."""
    return request(node_addr, {"type": "client", "op": "linsert",
                               "key": key, "position": position,
                               "pivot": pivot,
                               "element": element},
                   timeout=timeout)


def hget(node_addr: tuple[str, int], key: str, field: str,
         timeout: float = 12.0) -> dict:
    """Ask for the value of ``field`` in the hash at ``key``,
    following leader redirects like ``request`` — Redis HGET.

    One request serves the field through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    hget response (``status`` ``ok`` with ``value`` — the field's
    value, None when the key does not exist or the field is not
    set — plus the ``read_index`` / ``read_term`` it was measured
    at). A plain string value is a client error, not a field."""
    return request(node_addr, {"type": "client", "op": "hget",
                               "key": key, "field": field},
                   timeout=timeout)


def hdel(node_addr: tuple[str, int], key: str,
         fields: list[str], timeout: float = 12.0) -> dict:
    """Delete ``fields`` from the hash at ``key``, following leader
    redirects like ``request`` — Redis HDEL.

    One request appends the hdel entry, so the count it returns is
    decided at the entry's position in the log: the reply is the
    plain hdel response (``status`` ``ok`` with ``hdel`` — the
    number of fields actually removed, 0 for a missing key or a
    missing field — or ``hdel_failed`` with reason ``wrongtype``
    when the current value is a plain string). Removing the last
    field deletes the key outright; at most 1000 fields per call.
    An hdel that leaves fields behind keeps the key's TTL deadline,
    like an hset."""
    return request(node_addr, {"type": "client", "op": "hdel",
                               "key": key, "fields": list(fields)},
                   timeout=timeout)


def hgetall(node_addr: tuple[str, int], key: str,
            timeout: float = 12.0) -> dict:
    """Ask for every field and value in the hash at ``key``,
    following leader redirects like ``request`` — Redis HGETALL.

    One request serves the field map through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    hgetall response (``status`` ``ok`` with ``fields`` — the whole
    field map, an empty dict when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). A plain
    string value is a client error, not a field map."""
    return request(node_addr, {"type": "client", "op": "hgetall",
                               "key": key},
                   timeout=timeout)


def hlen(node_addr: tuple[str, int], key: str,
         timeout: float = 12.0) -> dict:
    """Ask for the number of fields in the hash at ``key``,
    following leader redirects like ``request`` — Redis HLEN.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    hlen response (``status`` ``ok`` with ``hlen`` — the number of
    fields, 0 when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). A plain
    string value is a client error, not a count."""
    return request(node_addr, {"type": "client", "op": "hlen",
                               "key": key},
                   timeout=timeout)


def zadd(node_addr: tuple[str, int], key: str,
         members: dict[str, float], timeout: float = 12.0) -> dict:
    """Add ``members`` — a dict of member to score — to the sorted
    set at ``key``, following leader redirects like ``request`` —
    Redis ZADD.

    One request appends the zadd entry, so the count it returns is
    decided at the entry's position in the log: the reply is the
    plain zadd response (``status`` ``ok`` with ``zadd`` — the
    number of members that did not exist before — or
    ``zadd_failed`` with reason ``wrongtype`` when the current
    value is a plain string). A missing key is created as an empty
    sorted set; at most 1000 pairs per call. A successful zadd
    keeps the key's TTL deadline, like a CAS."""
    return request(node_addr, {"type": "client", "op": "zadd",
                               "key": key,
                               "pairs": [[m, s]
                                         for m, s in members.items()]},
                   timeout=timeout)


def zrem(node_addr: tuple[str, int], key: str,
         members: list[str], timeout: float = 12.0) -> dict:
    """Delete ``members`` from the sorted set at ``key``,
    following leader redirects like ``request`` — Redis ZREM.

    One request appends the zrem entry, so the count it returns is
    decided at the entry's position in the log: the reply is the
    plain zrem response (``status`` ``ok`` with ``zrem`` — the
    number of members actually removed — plus ``deleted`` when
    the last member took the key with it — or ``zrem_failed``
    with reason ``wrongtype`` when the current value is a plain
    string). A missing key is a no-op answering 0; at most 1000
    members per call. A zrem that leaves members behind keeps
    the key's TTL deadline, like a zadd."""
    return request(node_addr, {"type": "client", "op": "zrem",
                               "key": key,
                               "members": list(members)},
                   timeout=timeout)


def zremrangebyscore(node_addr: tuple[str, int], key: str,
                     min_score="-inf", max_score="+inf",
                     timeout: float = 12.0) -> dict:
    """Delete the members of the sorted set at ``key`` whose
    scores fall in [``min_score``, ``max_score``], following
    leader redirects like ``request`` — Redis ZREMRANGEBYSCORE.

    One request appends the zremrangebyscore entry, so the count
    it returns is decided at the entry's position in the log: the
    reply is the plain zremrangebyscore response (``status``
    ``ok`` with ``zremrangebyscore`` — the number of members
    actually removed — plus ``deleted`` when the last member took
    the key with it — or ``zremrangebyscore_failed`` with reason
    ``wrongtype`` when the current value is a plain string). A
    missing key or a range matching nothing is a no-op answering
    0. The bounds are numbers or Redis bound strings: "-inf" /
    "+inf" for the ends, "(N" for an exclusive bound just past N.
    A zremrangebyscore that leaves members behind keeps the key's
    TTL deadline, like a zrem."""
    return request(node_addr, {"type": "client",
                               "op": "zremrangebyscore",
                               "key": key, "min": min_score,
                               "max": max_score},
                   timeout=timeout)


def zremrangebyrank(node_addr: tuple[str, int], key: str,
                    start: int = 0, stop: int = -1,
                    timeout: float = 12.0) -> dict:
    """Delete the members of the sorted set at ``key`` from
    ``start`` to ``stop`` inclusive, in score order, following
    leader redirects like ``request`` — Redis ZREMRANGEBYRANK.

    One request appends the zremrangebyrank entry, so the count
    it returns is decided at the entry's position in the log: the
    reply is the plain zremrangebyrank response (``status`` ``ok``
    with ``zremrangebyrank`` — the number of members actually
    removed — plus ``deleted`` when the last member took the key
    with it — or ``zremrangebyrank_failed`` with reason
    ``wrongtype`` when the current value is a plain string). A
    missing key or a range past the end is a no-op answering 0. A
    negative index counts back from the end of the set, and an
    index past either end is clamped to the set, like zrange. A
    zremrangebyrank that leaves members behind keeps the key's
    TTL deadline, like a zrem."""
    return request(node_addr, {"type": "client",
                               "op": "zremrangebyrank",
                               "key": key, "start": start,
                               "stop": stop},
                   timeout=timeout)


def zremrangebylex(node_addr: tuple[str, int], key: str,
                   min_name: str = "-", max_name: str = "+",
                   timeout: float = 12.0) -> dict:
    """Delete the members of the sorted set at ``key`` whose
    names fall in [``min_name``, ``max_name``], following
    leader redirects like ``request`` — Redis ZREMRANGEBYLEX.

    One request appends the zremrangebylex entry, so the count
    it returns is decided at the entry's position in the log: the
    reply is the plain zremrangebylex response (``status``
    ``ok`` with ``zremrangebylex`` — the number of members
    actually removed — plus ``deleted`` when the last member took
    the key with it — or ``zremrangebylex_failed`` with reason
    ``wrongtype`` when the current value is a plain string). A
    missing key or a range matching nothing is a no-op answering
    0. The bounds are Redis bound strings: "-" / "+" for the
    ends, "[name" for an inclusive bound at that member, "(name"
    for an exclusive bound just past it. A zremrangebylex that
    leaves members behind keeps the key's TTL deadline, like a
    zrem."""
    return request(node_addr, {"type": "client",
                               "op": "zremrangebylex",
                               "key": key, "min": min_name,
                               "max": max_name},
                   timeout=timeout)


def zincrby(node_addr: tuple[str, int], key: str, member: str,
            increment: float = 1.0, timeout: float = 12.0) -> dict:
    """Add ``increment`` to ``member``'s score in the sorted set
    at ``key``, following leader redirects like ``request`` —
    Redis ZINCRBY.

    One request appends the zincrby entry, so the new score it
    returns is decided at the entry's position in the log: the
    reply is the plain zincrby response (``status`` ``ok`` with
    ``zincrby`` — the member's new score — or
    ``zincrby_failed`` with reason ``wrongtype`` when the current
    value is a plain string, or ``overflow`` when the result
    would not be finite). A missing key is created as an empty
    sorted set and a missing member starts at 0, so the first
    zincrby creates the member at the increment. A successful
    zincrby keeps the key's TTL deadline, like a zadd."""
    return request(node_addr, {"type": "client", "op": "zincrby",
                               "key": key, "member": member,
                               "increment": increment},
                   timeout=timeout)


def zpopmin(node_addr: tuple[str, int], key: str, count: int = 1,
            timeout: float = 12.0) -> dict:
    """Remove and return the lowest-scored members of the sorted
    set at ``key``, following leader redirects like ``request``
    — Redis ZPOPMIN.

    One request appends the zpopmin entry, so the pairs it
    returns are decided at the entry's position in the log: the
    reply is the plain zpopmin response (``status`` ``ok`` with
    ``zpopmin`` — the [member, score] pairs popped, lowest
    first, at most ``count`` of them — plus ``deleted`` when the
    last member took the key with it — or ``zpopmin_failed``
    with reason ``wrongtype`` when the current value is a plain
    string). A missing key is a no-op answering an empty list.
    A zpopmin that leaves members behind keeps the key's TTL
    deadline, like a zrem."""
    return request(node_addr, {"type": "client", "op": "zpopmin",
                               "key": key, "count": count},
                   timeout=timeout)


def zpopmax(node_addr: tuple[str, int], key: str, count: int = 1,
            timeout: float = 12.0) -> dict:
    """Remove and return the highest-scored members of the sorted
    set at ``key``, following leader redirects like ``request``
    — Redis ZPOPMAX.

    One request appends the zpopmax entry, so the pairs it
    returns are decided at the entry's position in the log: the
    reply is the plain zpopmax response (``status`` ``ok`` with
    ``zpopmax`` — the [member, score] pairs popped, highest
    first, at most ``count`` of them — plus ``deleted`` when the
    last member took the key with it — or ``zpopmax_failed``
    with reason ``wrongtype`` when the current value is a plain
    string). A missing key is a no-op answering an empty list.
    A zpopmax that leaves members behind keeps the key's TTL
    deadline, like a zrem."""
    return request(node_addr, {"type": "client", "op": "zpopmax",
                               "key": key, "count": count},
                   timeout=timeout)


def zmpop(node_addr: tuple[str, int], keys: list[str],
          where: str = "MIN", count: int = 1,
          timeout: float = 12.0) -> dict:
    """Pop from the first non-empty sorted set among ``keys``,
    following leader redirects like ``request`` — Redis ZMPOP.

    The keys are tried in order, missing ones are skipped, and
    the first key holding members pops up to ``count`` of them
    (default 1) — lowest first under ``where="MIN"`` (the
    default), highest first under ``"MAX"``. One request
    appends the zmpop entry, so which key pops and which pairs
    it returns are decided at the entry's position in the log:
    the reply is the plain zmpop response (``status`` ``ok``
    with ``zmpop`` — [key, [[member, score], ...]], naming the
    key popped from, or None when every key is missing — plus
    ``deleted`` when the last member took that key with it —
    or ``zmpop_failed`` with reason ``wrongtype`` when the
    first existing key holds a plain string). Bad keys, where,
    or count are answered locally with an error and never go
    on the wire. A pop that leaves members behind keeps that
    key's TTL deadline, like a zpopmin."""
    if (not isinstance(keys, list) or not keys
            or len(keys) > 1000
            or any(not isinstance(k, str) for k in keys)):
        return {"type": "client_response", "status": "error",
                "error": "zmpop takes a list of 1-1000 keys"}
    if (not isinstance(where, str)
            or where.upper() not in ("MIN", "MAX")):
        return {"type": "client_response", "status": "error",
                "error": "zmpop where must be MIN or MAX"}
    if (not isinstance(count, int) or isinstance(count, bool)
            or count < 1):
        return {"type": "client_response", "status": "error",
                "error": "zmpop count must be a positive integer"}
    return request(node_addr, {"type": "client", "op": "zmpop",
                               "keys": list(keys),
                               "where": where.upper(),
                               "count": count},
                   timeout=timeout)


def bzmpop(node_addr: tuple[str, int], keys: list[str],
           timeout: float = 0, where: str = "MIN", count: int = 1,
           request_timeout: float | None = None) -> dict:
    """Blocking pop from the first non-empty sorted set among
    ``keys``, following leader redirects like ``request`` —
    Redis BZMPOP. Like ``zmpop``, but when every key is
    missing/empty the leader waits up to ``timeout`` seconds
    (0 waits up to the server's 25s cap) for a member to land
    on any candidate key. The reply carries ``bzmpop`` —
    [key, [[member, score], ...]], or None when the wait
    expired — plus ``timed_out``, or ``bzmpop_failed`` with
    reason ``wrongtype`` when the first existing key holds a
    plain string (answered at once, never waited on). Bad
    arguments are answered locally and never go on the wire.
    ``request_timeout`` defaults to the wait plus 10s headroom
    so a blocking pop is never cut off by its own client."""
    error = _validate_bzmpop_args(keys, timeout, where, count)
    if error is not None:
        return error
    if request_timeout is None:
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        request_timeout = wait + 10.0
    return request(node_addr, {"type": "client", "op": "bzmpop",
                               "keys": list(keys),
                               "timeout": float(timeout),
                               "where": where.upper(),
                               "count": count},
                   timeout=request_timeout)


def _bzpop(node_addr: tuple[str, int], op: str, keys: list[str],
           timeout: float = 0,
           request_timeout: float | None = None) -> dict:
    error = _validate_bzpop_args(op, keys, timeout)
    if error is not None:
        return error
    if request_timeout is None:
        wait = 25.0 if timeout == 0 else min(float(timeout), 25.0)
        request_timeout = wait + 10.0
    return request(node_addr, {"type": "client", "op": op,
                               "keys": list(keys),
                               "timeout": float(timeout)},
                   timeout=request_timeout)


def bzpopmin(node_addr: tuple[str, int], keys: list[str],
             timeout: float = 0,
             request_timeout: float | None = None) -> dict:
    """Blocking pop of the lowest-scored member of the first
    non-empty sorted set among ``keys``, following leader
    redirects like ``request`` — Redis BZPOPMIN. When every key
    is missing/empty the leader waits up to ``timeout`` seconds
    (0 waits up to the server's 25s cap) for a member to land
    on any candidate key. The reply carries ``bzpopmin`` —
    [key, member, score], or None when the wait expired — plus
    ``timed_out``, or ``bzpopmin_failed`` with reason
    ``wrongtype`` when the first existing key holds a plain
    string (answered at once, never waited on). Bad arguments
    are answered locally and never go on the wire.
    ``request_timeout`` defaults to the wait plus 10s headroom."""
    return _bzpop(node_addr, "bzpopmin", keys, timeout,
                  request_timeout)


def bzpopmax(node_addr: tuple[str, int], keys: list[str],
             timeout: float = 0,
             request_timeout: float | None = None) -> dict:
    """Blocking pop of the highest-scored member of the first
    non-empty sorted set among ``keys``, following leader
    redirects like ``request`` — Redis BZPOPMAX, ``bzpopmin``
    at the other end: the reply carries ``bzpopmax`` —
    [key, member, score], or None on expiry — plus
    ``timed_out``, or ``bzpopmax_failed`` / ``wrongtype``."""
    return _bzpop(node_addr, "bzpopmax", keys, timeout,
                  request_timeout)


def zrange(node_addr: tuple[str, int], key: str, start=None,
           stop=None, withscores: bool = False, by: str = "RANK",
           rev: bool = False, offset: int | None = None,
           count: int | None = None,
           timeout: float = 12.0) -> dict:
    """Ask for the members of the sorted set at ``key`` in a
    range, following leader redirects like ``request`` —
    Redis's unified ZRANGE: by rank by default (``start`` /
    ``stop`` indexes into score order), by score with
    ``by="SCORE"``, or by lex with ``by="LEX"``; ``rev`` reads
    in reverse (bound order swapped for score / lex, like
    Redis), ``offset`` / ``count`` are LIMIT (score / lex
    only), and ``withscores`` rides [member, score] pairs
    (never by lex). Bounds left out mean the whole range in
    the order read.

    One request serves the members through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zrange response (``status`` ``ok`` with ``members`` — the
    member names, or the [member, score] pairs with withscores,
    an empty list when the key does not exist or the range is
    empty — plus the ``read_index`` / ``read_term`` it was
    measured at). A plain string value is a client error, not a
    list."""
    msg: dict = {"type": "client", "op": "zrange", "key": key,
                 "withscores": withscores, "by": by, "rev": rev}
    if start is not None:
        msg["start"] = start
    if stop is not None:
        msg["stop"] = stop
    if offset is not None:
        msg["offset"] = offset
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def zrevrange(node_addr: tuple[str, int], key: str, start: int = 0,
              stop: int = -1, withscores: bool = False,
              timeout: float = 12.0) -> dict:
    """Ask for the members of the sorted set at ``key`` from
    ``start`` to ``stop`` inclusive, in reverse score order —
    highest score first — following leader redirects like
    ``request`` — Redis ZREVRANGE.

    One request serves the members through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zrevrange response (``status`` ``ok`` with ``members`` — the
    member names, or the [member, score] pairs with withscores,
    an empty list when the key does not exist or the range is
    empty — plus the ``read_index`` / ``read_term`` it was
    measured at). A plain string value is a client error, not a
    list."""
    return request(node_addr, {"type": "client", "op": "zrevrange",
                               "key": key, "start": start,
                               "stop": stop,
                               "withscores": withscores},
                   timeout=timeout)


def zscore(node_addr: tuple[str, int], key: str, member: str,
           timeout: float = 12.0) -> dict:
    """Ask for the score of ``member`` in the sorted set at
    ``key``, following leader redirects like ``request`` — Redis
    ZSCORE.

    One request serves the score through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zscore response (``status`` ``ok`` with ``score`` — the
    member's score, None when the key does not exist or the member
    is not in the set — plus the ``read_index`` / ``read_term`` it
    was measured at). A plain string value is a client error, not
    a score."""
    return request(node_addr, {"type": "client", "op": "zscore",
                               "key": key, "member": member},
                   timeout=timeout)


def zrank(node_addr: tuple[str, int], key: str, member: str,
          timeout: float = 12.0,
          withscore: bool = False) -> dict:
    """Ask for the 0-based rank of ``member`` in the sorted set at
    ``key``, in score order, following leader redirects like
    ``request`` — Redis ZRANK.

    One request serves the rank through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zrank response (``status`` ``ok`` with ``rank`` — the
    member's 0-based position, None when the key does not exist
    or the member is not in the set — plus the ``read_index`` /
    ``read_term`` it was measured at). With ``withscore``
    (Redis's WITHSCORE) it also carries ``score``, the member's
    score beside its rank, both None when the member is
    missing. A plain string value is a client error, not a
    rank."""
    return request(node_addr, {"type": "client", "op": "zrank",
                               "key": key, "member": member,
                               "withscore": withscore},
                   timeout=timeout)


def zrevrank(node_addr: tuple[str, int], key: str, member: str,
             timeout: float = 12.0,
             withscore: bool = False) -> dict:
    """Ask for the 0-based rank of ``member`` in the sorted set at
    ``key``, in reverse score order — highest score first, ties
    in reverse lexicographic order — following leader redirects
    like ``request`` — Redis ZREVRANK.

    One request serves the rank through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zrevrank response (``status`` ``ok`` with ``rank`` — the
    member's 0-based position from the top, None when the key
    does not exist or the member is not in the set — plus the
    ``read_index`` / ``read_term`` it was measured at). With
    ``withscore`` (Redis's WITHSCORE) it also carries ``score``,
    both None when the member is missing. A plain string value
    is a client error, not a rank."""
    return request(node_addr, {"type": "client", "op": "zrevrank",
                               "key": key, "member": member,
                               "withscore": withscore},
                   timeout=timeout)


def zcard(node_addr: tuple[str, int], key: str,
          timeout: float = 12.0) -> dict:
    """Ask for the number of members in the sorted set at ``key``,
    following leader redirects like ``request`` — Redis ZCARD.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zcard response (``status`` ``ok`` with ``zcard`` — the number
    of members, 0 when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). A plain
    string value is a client error, not a count."""
    return request(node_addr, {"type": "client", "op": "zcard",
                               "key": key},
                   timeout=timeout)


def zrangebyscore(node_addr: tuple[str, int], key: str,
                  min_score="-inf", max_score="+inf",
                  withscores: bool = False, offset: int = 0,
                  count: int | None = None,
                  timeout: float = 12.0) -> dict:
    """Ask for the members of the sorted set at ``key`` whose
    scores fall in [``min_score``, ``max_score``], in score
    order, following leader redirects like ``request`` — Redis
    ZRANGEBYSCORE.

    One request serves the members through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zrangebyscore response (``status`` ``ok`` with ``members`` —
    the member names, or the [member, score] pairs with
    withscores, an empty list when the key does not exist or the
    range matches nothing — plus the ``read_index`` /
    ``read_term`` it was measured at). The bounds are numbers or
    Redis bound strings: "-inf" / "+inf" for the ends, "(N" for
    an exclusive bound just past N. ``offset`` / ``count`` cap
    the page like Redis's LIMIT. A plain string value is a client
    error, not a list."""
    return request(node_addr, {"type": "client",
                               "op": "zrangebyscore",
                               "key": key, "min": min_score,
                               "max": max_score,
                               "withscores": withscores,
                               "offset": offset, "count": count},
                   timeout=timeout)


def zrevrangebyscore(node_addr: tuple[str, int], key: str,
                     max_score="+inf", min_score="-inf",
                     withscores: bool = False, offset: int = 0,
                     count: int | None = None,
                     timeout: float = 12.0) -> dict:
    """Ask for the members of the sorted set at ``key`` whose
    scores fall in [``min_score``, ``max_score``], in reverse
    score order — highest score first — following leader
    redirects like ``request`` — Redis ZREVRANGEBYSCORE.

    One request serves the members through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zrevrangebyscore response (``status`` ``ok`` with ``members``
    — the member names, or the [member, score] pairs with
    withscores, an empty list when the key does not exist or the
    range matches nothing — plus the ``read_index`` /
    ``read_term`` it was measured at). The bounds ride max first,
    like Redis's argument order, and parse the same way as
    ``zrangebyscore``'s. ``offset`` / ``count`` cap the page
    like Redis's LIMIT, counted into the reversed order. A plain
    string value is a client error, not a list."""
    return request(node_addr, {"type": "client",
                               "op": "zrevrangebyscore",
                               "key": key, "max": max_score,
                               "min": min_score,
                               "withscores": withscores,
                               "offset": offset, "count": count},
                   timeout=timeout)


def zcount(node_addr: tuple[str, int], key: str,
           min_score="-inf", max_score="+inf",
           timeout: float = 12.0) -> dict:
    """Ask for the number of members of the sorted set at ``key``
    whose scores fall in [``min_score``, ``max_score``],
    following leader redirects like ``request`` — Redis ZCOUNT.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    zcount response (``status`` ``ok`` with ``zcount`` — the
    number of members in the range, 0 when the key does not exist
    or the range matches nothing — plus the ``read_index`` /
    ``read_term`` it was measured at). The bounds are numbers or
    Redis bound strings: "-inf" / "+inf" for the ends, "(N" for
    an exclusive bound just past N. A plain string value is a
    client error, not a count."""
    return request(node_addr, {"type": "client", "op": "zcount",
                               "key": key, "min": min_score,
                               "max": max_score},
                   timeout=timeout)


def zmscore(node_addr: tuple[str, int], key: str,
            members: list[str], timeout: float = 12.0) -> dict:
    """Ask for the scores of several members of the sorted set at
    ``key`` in one call, following leader redirects like
    ``request`` — Redis ZMSCORE.

    One request serves the scores through the leader's ReadIndex
    path, so they reflect the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain zmscore response (``status`` ``ok`` with
    ``scores`` — one score per requested member, aligned with
    the request, None where a member is not in the set and None
    in every position when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). A plain
    string value is a client error, not a list."""
    return request(node_addr, {"type": "client", "op": "zmscore",
                               "key": key, "members": members},
                   timeout=timeout)


def zrangebylex(node_addr: tuple[str, int], key: str,
                min_name: str = "-", max_name: str = "+",
                offset: int = 0, count: int | None = None,
                timeout: float = 12.0) -> dict:
    """Ask for the members of the sorted set at ``key`` whose
    names fall in [``min_name``, ``max_name``], in lexicographic
    order, following leader redirects like ``request`` — Redis
    ZRANGEBYLEX.

    One request serves the members through the leader's ReadIndex
    path, so they reflect the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain zrangebylex response (``status`` ``ok`` with
    ``members`` — the member names in lexicographic order, an
    empty list when the key does not exist or the range matches
    nothing — plus the ``read_index`` / ``read_term`` it was
    measured at). The bounds are Redis bound strings: "-" / "+"
    for the ends, "[name" for an inclusive bound at that member,
    "(name" for an exclusive bound just past it. ``offset`` /
    ``count`` cap the page like Redis's LIMIT. A plain string
    value is a client error, not a list."""
    return request(node_addr, {"type": "client",
                               "op": "zrangebylex",
                               "key": key, "min": min_name,
                               "max": max_name,
                               "offset": offset, "count": count},
                   timeout=timeout)


def zrevrangebylex(node_addr: tuple[str, int], key: str,
                   max_name: str = "+", min_name: str = "-",
                   offset: int = 0, count: int | None = None,
                   timeout: float = 12.0) -> dict:
    """Ask for the members of the sorted set at ``key`` whose
    names fall in [``min_name``, ``max_name``], in reverse
    lexicographic order, following leader redirects like
    ``request`` — Redis ZREVRANGEBYLEX, the bounds riding max
    first like Redis.

    One request serves the members through the leader's ReadIndex
    path, so they reflect the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain zrevrangebylex response (``status`` ``ok`` with
    ``members`` — the member names in reverse lexicographic
    order, an empty list when the key does not exist or the
    range matches nothing — plus the ``read_index`` /
    ``read_term`` it was measured at). The bounds are Redis
    bound strings: "-" / "+" for the ends, "[name" for an
    inclusive bound at that member, "(name" for an exclusive
    bound just past it. ``offset`` / ``count`` cap the page
    from the highest end, like Redis's LIMIT. A plain string
    value is a client error, not a list."""
    return request(node_addr, {"type": "client",
                               "op": "zrevrangebylex",
                               "key": key, "max": max_name,
                               "min": min_name,
                               "offset": offset, "count": count},
                   timeout=timeout)


def zlexcount(node_addr: tuple[str, int], key: str,
              min_name: str = "-", max_name: str = "+",
              timeout: float = 12.0) -> dict:
    """Ask how many members of the sorted set at ``key`` fall in
    [``min_name``, ``max_name``], following leader redirects
    like ``request`` — Redis ZLEXCOUNT.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain zlexcount response (``status`` ``ok`` with
    ``zlexcount`` — the count, 0 when the key does not exist
    or the range matches nothing — plus the ``read_index`` /
    ``read_term`` it was measured at). The bounds are Redis
    bound strings: "-" / "+" for the ends, "[name" for an
    inclusive bound, "(name" for an exclusive bound just past
    it. A plain string value is a client error, not a count."""
    return request(node_addr, {"type": "client",
                               "op": "zlexcount",
                               "key": key, "min": min_name,
                               "max": max_name},
                   timeout=timeout)


def zrandmember(node_addr: tuple[str, int], key: str,
                count: int | None = None,
                withscores: bool = False,
                timeout: float = 12.0) -> dict:
    """Draw random member(s) of the sorted set at ``key``,
    following leader redirects like ``request`` — Redis
    ZRANDMEMBER.

    One request serves the draw through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. With no count
    the reply is the plain zrandmember response (``status``
    ``ok`` with ``member`` — one member, None when the key does
    not exist or the set is empty — plus the ``read_index`` /
    ``read_term`` it was measured at); with a count it carries
    ``members`` instead — a positive count draws distinct
    members, at most the size of the set, a negative count draws
    with replacement, 0 draws [], and withscores rides each
    drawn member along with its score as a [member, score] pair.
    A plain string value is a client error, not a member, and
    withscores without a count is one too. The draw happens at
    serve time, so two identical calls may answer different
    members, exactly as in Redis."""
    msg: dict = {"type": "client", "op": "zrandmember",
                 "key": key}
    if count is not None:
        msg["count"] = count
    if withscores:
        msg["withscores"] = True
    return request(node_addr, msg, timeout=timeout)


def zscan(node_addr: tuple[str, int], key: str, cursor: int = 0,
          match: str | None = None, count: int = 10,
          timeout: float = 12.0) -> dict:
    """Ask for one page of the sorted set at ``key``, following
    leader redirects like ``request`` — Redis ZSCAN.

    One request serves the page through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain zscan response (``status`` ``ok`` with ``cursor``
    — the offset to resume from, 0 when the scan is done —
    and ``pairs``, the [member, score] pairs on this page in
    score order — plus the ``read_index`` / ``read_term`` it
    was measured at). Start at cursor 0 and keep going until a
    reply answers cursor 0. A missing key answers cursor 0
    with an empty page. A bad cursor, match, or count never
    goes on the wire and returns the server's error shape
    instead. A plain string value is a client error, not a
    page."""
    if not isinstance(cursor, int) or isinstance(cursor, bool) \
            or cursor < 0:
        return {"type": "client_response", "status": "error",
                "error": "zscan cursor must be a non-negative "
                         "integer"}
    if match is not None and not isinstance(match, str):
        return {"type": "client_response", "status": "error",
                "error": "zscan match must be a string"}
    if not isinstance(count, int) or isinstance(count, bool) \
            or count < 1 or count > 1000:
        return {"type": "client_response", "status": "error",
                "error": "zscan count must be an integer between "
                         "1 and 1000"}
    msg: dict = {"type": "client", "op": "zscan", "key": key,
                 "cursor": cursor, "count": count}
    if match is not None:
        msg["match"] = match
    return request(node_addr, msg, timeout=timeout)


def zscan_all(node_addr: tuple[str, int], key: str,
              match: str | None = None, count: int = 10,
              timeout: float = 12.0) -> dict:
    """Read every member of the sorted set at ``key`` by paging
    through the ``zscan`` RPC: each page fetches at most
    ``count`` members examined, then resumes from the page's
    ``cursor`` until a page answers cursor 0. The reply is one
    merged ``zscan`` response — every [member, score] pair in
    score order, ``cursor`` 0 — plus ``pages``, how many RPCs
    the walk took. Each page is linearizable on its own, but
    the walk as a whole is not a snapshot: a member written or
    deleted mid-walk can be missed or appear once the cursor
    has passed it. An error on any page stops the walk and
    returns that error response instead of a partial list."""
    all_pairs: list[list] = []
    cursor = 0
    pages = 0
    last_resp: dict = {}
    while True:
        resp = zscan(node_addr, key, cursor=cursor, match=match,
                     count=count, timeout=timeout)
        if resp.get("status") != "ok":
            return resp
        pages += 1
        all_pairs.extend(resp.get("pairs") or [])
        last_resp = resp
        cursor = resp.get("cursor")
        if cursor == 0:
            break
        if not isinstance(cursor, int):
            return {"type": "client_response", "status": "error",
                    "error": "zscan page returned a non-integer "
                             "cursor"}
    last_resp = dict(last_resp)
    last_resp["pairs"] = all_pairs
    last_resp["pages"] = pages
    return last_resp


def zunionstore(node_addr: tuple[str, int], dest: str,
                keys: list[str], weights: list[float] | None = None,
                aggregate: str = "SUM",
                timeout: float = 12.0) -> dict:
    """Store the union of the sorted sets at ``keys`` at ``dest``,
    following leader redirects like ``request`` — Redis
    ZUNIONSTORE.

    One request appends the zunionstore entry, so the count it
    returns is decided at the entry's position in the log: the
    reply is the plain zunionstore response (``status`` ``ok``
    with ``zunionstore`` — the number of members in the stored
    set — plus ``deleted`` when an empty result took the
    destination with it — or ``zunionstore_failed`` with reason
    ``wrongtype`` when a source value is a plain string, or
    ``overflow`` when a combined score would not be finite).
    Every source contributes its members with their scores
    multiplied by its weight (1 when no weights are given), and
    the scores of a member present in several sources combine by
    ``aggregate`` — SUM by default, or MIN / MAX. A missing
    source counts as an empty set; at most 1000 source keys per
    call. A successful zunionstore clears the destination's TTL
    deadline, like a fresh set."""
    msg: dict = {"type": "client", "op": "zunionstore",
                 "key": dest, "keys": list(keys),
                 "aggregate": aggregate}
    if weights is not None:
        msg["weights"] = list(weights)
    return request(node_addr, msg, timeout=timeout)


def zinterstore(node_addr: tuple[str, int], dest: str,
                keys: list[str], weights: list[float] | None = None,
                aggregate: str = "SUM",
                timeout: float = 12.0) -> dict:
    """Store the intersection of the sorted sets at ``keys`` at
    ``dest``, following leader redirects like ``request`` — Redis
    ZINTERSTORE.

    One request appends the zinterstore entry, so the count it
    returns is decided at the entry's position in the log: the
    reply is the plain zinterstore response (``status`` ``ok``
    with ``zinterstore`` — the number of members in the stored
    set — plus ``deleted`` when an empty result took the
    destination with it — or ``zinterstore_failed`` with reason
    ``wrongtype`` when a source value is a plain string, or
    ``overflow`` when a combined score would not be finite).
    Only a member present in every source is kept, with its
    scores multiplied by each source's weight (1 when no weights
    are given) and combined by ``aggregate`` — SUM by default,
    or MIN / MAX. A missing source counts as an empty set, so an
    intersection with one is empty; at most 1000 source keys per
    call. A successful zinterstore clears the destination's TTL
    deadline, like a fresh set."""
    msg: dict = {"type": "client", "op": "zinterstore",
                 "key": dest, "keys": list(keys),
                 "aggregate": aggregate}
    if weights is not None:
        msg["weights"] = list(weights)
    return request(node_addr, msg, timeout=timeout)


def zrangestore(node_addr: tuple[str, int], dest: str, src: str,
                min_value=None, max_value=None,
                by: str = "rank", rev: bool = False,
                offset: int = 0, count: int | None = None,
                timeout: float = 12.0) -> dict:
    """Store a range of the sorted set at ``src`` at ``dest``,
    following leader redirects like ``request`` — Redis
    ZRANGESTORE.

    One request appends the zrangestore entry, so the count it
    returns is decided at the entry's position in the log: the
    reply is the plain zrangestore response (``status`` ``ok``
    with ``zrangestore`` — the number of members in the stored
    set — plus ``deleted`` when an empty result took the
    destination with it — or ``zrangestore_failed`` with reason
    ``wrongtype`` when the source value is a plain string).
    ``by`` names the range — "rank" (integer indexes, negative
    counting back from the end, clamped like a zrange), "score"
    (numbers or Redis bound strings, like a zrangebyscore), or
    "lex" (Redis bound strings, like a zrangebylex) — and bounds
    left out mean the whole range in that mode. With ``rev`` the
    range is taken in reverse order before LIMIT applies, so a
    LIMIT with REV takes the highest-scored members first — and
    unlike Redis, the bounds keep their low / high meaning with
    REV. ``offset`` counts into the selected members and
    ``count`` caps how many are stored, like a zrangebyscore
    LIMIT. A missing source counts as an empty set, and the
    destination may be the source itself. A successful
    zrangestore clears the destination's TTL deadline, like a
    fresh set."""
    msg: dict = {"type": "client", "op": "zrangestore",
                 "key": dest, "src": src, "by": by,
                 "rev": rev, "offset": offset}
    if min_value is not None:
        msg["min"] = min_value
    if max_value is not None:
        msg["max"] = max_value
    if count is not None:
        msg["count"] = count
    return request(node_addr, msg, timeout=timeout)


def zdiffstore(node_addr: tuple[str, int], dest: str,
               keys: list[str], timeout: float = 12.0) -> dict:
    """Store the difference of the sorted sets at ``keys`` at
    ``dest``, following leader redirects like ``request`` —
    Redis ZDIFFSTORE.

    One request appends the zdiffstore entry, so the count it
    returns is decided at the entry's position in the log: the
    reply is the plain zdiffstore response (``status`` ``ok``
    with ``zdiffstore`` — the number of members in the stored
    set — plus ``deleted`` when an empty result took the
    destination with it — or ``zdiffstore_failed`` with reason
    ``wrongtype`` when a source value is a plain string). A
    member of the first source is kept only when no later source
    holds it, with its score from the first source exactly as it
    stood — there are no weights or aggregate to combine, unlike
    a zunionstore. A missing source counts as an empty set, so a
    difference against one keeps the first set whole; at most
    1000 source keys per call. A successful zdiffstore clears
    the destination's TTL deadline, like a fresh set."""
    msg: dict = {"type": "client", "op": "zdiffstore",
                 "key": dest, "keys": list(keys)}
    return request(node_addr, msg, timeout=timeout)


def zdiff(node_addr: tuple[str, int], keys: list[str],
          withscores: bool = False, timeout: float = 12.0) -> dict:
    """Ask for the members of the first sorted set held by no
    later source, following leader redirects like ``request`` —
    Redis ZDIFF, the read-only counterpart of ZDIFFSTORE.

    One request serves the members through the leader's ReadIndex
    path, so they reflect the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is the
    plain zdiff response (``status`` ``ok`` with ``members`` —
    the member names, in score order, or the [member, score]
    pairs with withscores, an empty list when the first source
    does not exist or nothing survives the difference — plus
    the ``read_index`` / ``read_term`` it was measured at). A
    missing source counts as an empty set, so a difference
    against one keeps the first set whole; at most 1000 source
    keys per call. A plain string source is a client error, not
    a list. An empty list never goes on the wire and returns
    the server's error shape instead."""
    if not keys:
        return {"type": "client_response", "status": "error",
                "error": "zdiff takes a list of 1-1000 keys"}
    msg: dict = {"type": "client", "op": "zdiff",
                 "keys": list(keys), "withscores": withscores}
    return request(node_addr, msg, timeout=timeout)



def zunion(node_addr: tuple[str, int], keys: list[str],
           weights: list[float] | None = None,
           aggregate: str = "SUM", withscores: bool = False,
           timeout: float = 12.0) -> dict:
    """Ask for the union of the sorted sets at ``keys``,
    following leader redirects like ``request`` — Redis ZUNION,
    the read-only counterpart of ZUNIONSTORE. See
    _zcombine_request."""
    return _zcombine_request(node_addr, "zunion", keys, weights,
                             aggregate, withscores, timeout)


def zinter(node_addr: tuple[str, int], keys: list[str],
           weights: list[float] | None = None,
           aggregate: str = "SUM", withscores: bool = False,
           timeout: float = 12.0) -> dict:
    """Ask for the intersection of the sorted sets at ``keys``,
    following leader redirects like ``request`` — Redis ZINTER,
    the read-only counterpart of ZINTERSTORE. See
    _zcombine_request."""
    return _zcombine_request(node_addr, "zinter", keys, weights,
                             aggregate, withscores, timeout)


def _zcombine_request(node_addr: tuple[str, int], op: str,
                      keys: list[str],
                      weights: list[float] | None,
                      aggregate: str, withscores: bool,
                      timeout: float) -> dict:
    """Ask for the union / intersection of the sorted sets at
    ``keys``, combined exactly as the store forms combine:
    scores multiplied by each source's weight (1 when no
    weights are given) and combined by ``aggregate`` — SUM by
    default, or MIN / MAX. One request serves the members
    through the leader's ReadIndex path, so they reflect the
    committed state as of one read index, exactly as
    linearizable as a ``get``. The reply is the plain response
    (``status`` ``ok`` with ``members`` — member names in score
    order, or [member, score] pairs with withscores, an empty
    list when nothing combines — plus the ``read_index`` /
    ``read_term`` it was measured at). A missing source counts
    as an empty set; at most 1000 source keys per call. A plain
    string source, bad weights / aggregate / withscores, or a
    non-finite combined score is a client error, not a list. An
    empty key list never goes on the wire and returns the
    server's error shape instead."""
    if not keys:
        return {"type": "client_response", "status": "error",
                "error": f"{op} takes a list of 1-1000 keys"}
    msg: dict = {"type": "client", "op": op, "keys": list(keys),
                 "aggregate": aggregate, "withscores": withscores}
    if weights is not None:
        msg["weights"] = list(weights)
    return request(node_addr, msg, timeout=timeout)

def zintercard(node_addr: tuple[str, int], keys: list[str],
               limit: int = 0, timeout: float = 12.0) -> dict:
    """Ask how many members are present in every sorted set at
    ``keys``, following leader redirects like ``request`` —
    Redis ZINTERCARD, the counting counterpart of ZINTER.

    One request serves the count through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain zintercard response (``status`` ``ok`` with
    ``zintercard`` — the cardinality, 0 when any source does
    not exist or nothing is in every source — plus the
    ``read_index`` / ``read_term`` it was measured at). A
    positive ``limit`` caps the count: counting stops at the
    limit, so an answer equal to it means "at least limit";
    0 (the default) means no limit. At most 1000 source keys
    per call. A plain string source, or a bad limit, is a
    client error, not a count. An empty list never goes on the
    wire and returns the server's error shape instead."""
    if not keys:
        return {"type": "client_response", "status": "error",
                "error": "zintercard takes a list of 1-1000 keys"}
    msg: dict = {"type": "client", "op": "zintercard",
                 "keys": list(keys), "limit": limit}
    return request(node_addr, msg, timeout=timeout)


def hexists(node_addr: tuple[str, int], key: str, field: str,
            timeout: float = 12.0) -> dict:
    """Ask whether ``field`` is set in the hash at ``key``,
    following leader redirects like ``request`` — Redis HEXISTS.

    One request serves the answer through the leader's ReadIndex
    path, so it reflects the committed state as of one read index,
    exactly as linearizable as a ``get``. The reply is the plain
    hexists response (``status`` ``ok`` with ``hexists`` — 1 when
    the field is set, 0 when the key does not exist or the field
    is not set — plus the ``read_index`` / ``read_term`` it was
    measured at). A plain string value is a client error, not
    a 0."""
    return request(node_addr, {"type": "client", "op": "hexists",
                               "key": key, "field": field},
                   timeout=timeout)


def hkeys(node_addr: tuple[str, int], key: str,
          timeout: float = 12.0) -> dict:
    """Ask for every field name in the hash at ``key``,
    following leader redirects like ``request`` — Redis HKEYS.

    One request serves the field names through the leader's
    ReadIndex path, so they reflect the committed state as of
    one read index, exactly as linearizable as a ``get``. The
    reply is the plain hkeys response (``status`` ``ok`` with
    ``fields`` — the field names, sorted, an empty list when
    the key does not exist — plus the ``read_index`` /
    ``read_term`` it was measured at). A plain string value is
    a client error, not a list."""
    return request(node_addr, {"type": "client", "op": "hkeys",
                               "key": key},
                   timeout=timeout)


def hvals(node_addr: tuple[str, int], key: str,
          timeout: float = 12.0) -> dict:
    """Ask for every field value in the hash at ``key``,
    following leader redirects like ``request`` — Redis HVALS.

    One request serves the values through the leader's ReadIndex
    path, so they reflect the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain hvals response (``status`` ``ok`` with ``values``
    — the field values, in sorted field order, an empty list
    when the key does not exist — plus the ``read_index`` /
    ``read_term`` it was measured at). The values are aligned
    with ``hkeys`` — the value at position i is the value of
    the field at position i in the sorted field list. A plain
    string value is a client error, not a list."""
    return request(node_addr, {"type": "client", "op": "hvals",
                               "key": key},
                   timeout=timeout)


def hmget(node_addr: tuple[str, int], key: str,
          fields: list[str], timeout: float = 12.0) -> dict:
    """Ask for the values of ``fields`` in the hash at ``key``,
    following leader redirects like ``request`` — Redis HMGET.

    One request serves the values through the leader's ReadIndex
    path, so they reflect the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain hmget response (``status`` ``ok`` with ``values``
    — one value per requested field, aligned with the request,
    None in a position whose field is not set, and None in
    every position when the key does not exist — plus the
    ``read_index`` / ``read_term`` it was measured at). At most
    1000 fields per call. A plain string value is a client
    error, not a list."""
    return request(node_addr, {"type": "client", "op": "hmget",
                               "key": key, "fields": list(fields)},
                   timeout=timeout)


def hscan(node_addr: tuple[str, int], key: str, cursor: int = 0,
          match: str | None = None, count: int = 10,
          timeout: float = 12.0) -> dict:
    """Ask for one page of the hash at ``key``, following leader
    redirects like ``request`` — Redis HSCAN.

    One request serves the page through the leader's ReadIndex
    path, so it reflects the committed state as of one read
    index, exactly as linearizable as a ``get``. The reply is
    the plain hscan response (``status`` ``ok`` with ``cursor``
    — the offset to resume from, 0 when the scan is done —
    and ``pairs``, the [field, value] pairs on this page in
    sorted field order — plus the ``read_index`` /
    ``read_term`` it was measured at). Start at cursor 0 and
    keep going until a reply answers cursor 0. A missing key
    answers cursor 0 with an empty page. A bad cursor, match,
    or count never goes on the wire and returns the server's
    error shape instead. A plain string value is a client
    error, not a page."""
    if not isinstance(cursor, int) or isinstance(cursor, bool) \
            or cursor < 0:
        return {"type": "client_response", "status": "error",
                "error": "hscan cursor must be a non-negative "
                         "integer"}
    if match is not None and not isinstance(match, str):
        return {"type": "client_response", "status": "error",
                "error": "hscan match must be a string"}
    if not isinstance(count, int) or isinstance(count, bool) \
            or count < 1 or count > 1000:
        return {"type": "client_response", "status": "error",
                "error": "hscan count must be an integer between "
                         "1 and 1000"}
    msg: dict = {"type": "client", "op": "hscan", "key": key,
                 "cursor": cursor, "count": count}
    if match is not None:
        msg["match"] = match
    return request(node_addr, msg, timeout=timeout)


def hscan_all(node_addr: tuple[str, int], key: str,
              match: str | None = None, count: int = 10,
              timeout: float = 12.0) -> dict:
    """Read every field of the hash at ``key`` by paging through
    the ``hscan`` RPC: each page fetches at most ``count``
    fields examined, then resumes from the page's ``cursor``
    until a page answers cursor 0. The reply is one merged
    ``hscan`` response — every [field, value] pair in sorted
    field order, ``cursor`` 0 — plus ``pages``, how many RPCs
    the walk took. Each page is linearizable on its own, but
    the walk as a whole is not a snapshot: a field written or
    deleted mid-walk can be missed or appear once the cursor
    has passed it. An error on any page stops the walk and
    returns that error response instead of a partial list."""
    all_pairs: list[list[str]] = []
    cursor = 0
    pages = 0
    last_resp: dict = {}
    while True:
        resp = hscan(node_addr, key, cursor=cursor, match=match,
                     count=count, timeout=timeout)
        if resp.get("status") != "ok":
            return resp
        pages += 1
        all_pairs.extend(resp.get("pairs") or [])
        last_resp = resp
        cursor = resp.get("cursor")
        if cursor == 0:
            break
        if not isinstance(cursor, int):
            return {"type": "client_response", "status": "error",
                    "error": "hscan page returned a non-integer "
                             "cursor"}
    last_resp = dict(last_resp)
    last_resp["pairs"] = all_pairs
    last_resp["pages"] = pages
    return last_resp


def mset(node_addr: tuple[str, int], pairs: list,
         ttl_entries: int | None = None,
         timeout: float = 12.0) -> dict:
    """Write many keys with one ``mset`` RPC, following leader
    redirects like ``request``.

    One request appends a single log entry carrying the whole
    batch, so the batch applies atomically at one log position —
    the single-request equivalent of many ``set`` calls, without a
    round trip and an fsync per key. With ``ttl_entries`` the batch
    carries one deadline for every pair — this entry's index + the
    TTL — so the whole batch expires together at one log position,
    exactly like a single ``set`` with a TTL; without it every
    pair loses any deadline it had. The reply is the plain write
    response (``status`` ``ok`` with the entry's ``index`` /
    ``term``); an empty batch never goes on the wire and returns
    the server's error shape instead."""
    if not pairs:
        return {"type": "client_response", "status": "error",
                "error": "mset takes a list of 1-1000 [key, value] "
                         "pairs"}
    msg: dict = {"type": "client", "op": "mset",
                 "pairs": [[k, v] for k, v in pairs]}
    if ttl_entries is not None:
        msg["ttl_entries"] = ttl_entries
    return request(node_addr, msg, timeout=timeout)


def msetnx(node_addr: tuple[str, int], pairs: list,
           timeout: float = 12.0) -> dict:
    """Set many keys only if none exists, Redis MSETNX
    (v0.148.0), following leader redirects like ``request``.

    One request appends a single log entry carrying the whole
    batch, and the outcome is decided at that entry's
    position in the log: every pair is set and the reply
    carries ``msetnx`` 1, or one named key already existed,
    nothing was written, and it carries 0. A duplicate key
    inside the batch does not block itself and keeps its
    last value, as in Redis. No TTL. An empty batch never
    goes on the wire and returns the server's error shape
    instead."""
    if not pairs:
        return {"type": "client_response", "status": "error",
                "error": "msetnx takes a list of 1-1000 [key, value] "
                         "pairs"}
    return request(node_addr,
                   {"type": "client", "op": "msetnx",
                    "pairs": [[k, v] for k, v in pairs]},
                   timeout=timeout)


def keys(node_addr: tuple[str, int], prefix: str = "",
         limit: int = 1000, start_after: str | None = None,
         timeout: float = 12.0) -> dict:
    """Enumerate keys with one ``keys`` RPC, following leader
    redirects like ``request``.

    One request serves the whole scan through the leader's
    ReadIndex path, so the list reflects the committed state as of
    one read index — never a half-applied prefix. The reply is the
    plain ``keys`` response (``status`` ``ok`` with ``keys`` in
    sorted order, ``truncated`` True when more matched than the
    limit, and ``next_start_after`` — the last key returned — to
    resume the next page with). ``start_after`` is an exclusive
    lower bound on the sorted key order: pass the previous page's
    last key to fetch the next page. A bad prefix, limit, or
    cursor never goes on the wire and returns the server's error
    shape instead."""
    if not isinstance(prefix, str):
        return {"type": "client_response", "status": "error",
                "error": "keys prefix must be a string"}
    if not isinstance(limit, int) or isinstance(limit, bool) \
            or limit < 1 or limit > 1000:
        return {"type": "client_response", "status": "error",
                "error": "keys limit must be between 1 and 1000"}
    if start_after is not None and not isinstance(start_after, str):
        return {"type": "client_response", "status": "error",
                "error": "keys start_after must be a string"}
    msg: dict = {"type": "client", "op": "keys",
                 "prefix": prefix, "limit": limit}
    if start_after is not None:
        msg["start_after"] = start_after
    return request(node_addr, msg, timeout=timeout)


def keys_all(node_addr: tuple[str, int], prefix: str = "",
             limit: int = 1000, timeout: float = 12.0) -> dict:
    """Enumerate every key under ``prefix`` by paging through the
    ``keys`` RPC: each page fetches at most ``limit`` keys, then
    resumes from the page's ``next_start_after`` until a page
    comes back untruncated. The reply is one merged ``keys``
    response — every key in sorted order, ``truncated`` False —
    plus ``pages``, how many RPCs the walk took. Each page is
    linearizable on its own, but the walk as a whole is not a
    snapshot: a key written or deleted mid-walk can be missed or
    appear once the cursor has passed it. An error on any page
    stops the walk and returns that error response instead of a
    partial list."""
    all_keys: list[str] = []
    start_after: str | None = None
    pages = 0
    last_resp: dict = {}
    while True:
        resp = keys(node_addr, prefix=prefix, limit=limit,
                    start_after=start_after, timeout=timeout)
        if resp.get("status") != "ok":
            return resp
        pages += 1
        all_keys.extend(resp.get("keys") or [])
        last_resp = resp
        if not resp.get("truncated"):
            break
        start_after = resp.get("next_start_after")
        if start_after is None:
            return {"type": "client_response", "status": "error",
                    "error": "keys page truncated without a "
                             "next_start_after cursor"}
    last_resp = dict(last_resp)
    last_resp["keys"] = all_keys
    last_resp["pages"] = pages
    return last_resp


def request(node_addr: tuple[str, int], msg: dict, timeout: float = 12.0,
            pool: ConnectionPool | None = None) -> dict:
    """Send one client request, following leader redirects.

    Pass a ``ConnectionPool`` to reuse persistent connections; with
    no pool every request opens a fresh TCP connection, as before.
    A redirect reuses the same pool — the leader's address just
    becomes another pooled host."""
    host, port = node_addr
    for _ in range(MAX_REDIRECTS):
        resp = send_rpc(host, port, msg, timeout=timeout, pool=pool)
        if resp is None:
            return {"type": "client_response", "status": "error",
                    "error": f"node {host}:{port} did not answer"}
        if resp.get("status") == "not_leader" and resp.get("leader_addr"):
            host, port = resp["leader_addr"][0], int(resp["leader_addr"][1])
            continue
        return resp
    return {"type": "client_response", "status": "error",
            "error": "too many leader redirects"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="raftkv client")
    parser.add_argument("--node", required=True,
                        help="any cluster node as host:port")
    parser.add_argument("--timeout", type=float, default=12.0)
    sub = parser.add_subparsers(dest="op", required=True)
    p_set = sub.add_parser("set")
    p_set.add_argument("key")
    p_set.add_argument("value")
    p_set.add_argument("--ttl-entries", type=int, default=None,
                       help="expire the key after this many further "
                            "log entries: the key lives until the log "
                            "reaches this entry's index + ttl-entries "
                            "(a distance in the log, not seconds)")
    g_set = p_set.add_mutually_exclusive_group()
    g_set.add_argument("--nx", action="store_true",
                       help="set only when the key does not exist "
                            "(Redis NX): prints 1 when the key was "
                            "written, 0 when it already existed")
    g_set.add_argument("--xx", action="store_true",
                       help="set only when the key exists (Redis "
                            "XX): prints 1 when the key was written, "
                            "0 when it did not exist")
    p_set.add_argument("--keepttl", action="store_true",
                       help="keep the key's existing TTL instead of "
                            "clearing it (Redis KEEPTTL)")
    p_set.add_argument("--get", action="store_true",
                       help="return the old value the key held before "
                            "this write (Redis SET GET): prints the old "
                            "value, or (nil) when the key was absent or "
                            "a conditional set lost")
    g_ex = p_set.add_mutually_exclusive_group()
    g_ex.add_argument("--ex", type=int, default=None,
                      help="expire the key this many seconds after "
                           "the write (Redis SET EX): the leader "
                           "fixes the absolute deadline at log time, "
                           "so every replica applies the same one")
    g_ex.add_argument("--px", type=int, default=None,
                      help="expire the key this many milliseconds "
                           "after the write (Redis SET PX): the same "
                           "wall-clock deadline as --ex, in "
                           "milliseconds")
    g_ex.add_argument("--exat", type=int, default=None,
                      help="expire the key at this Unix time in "
                           "seconds (Redis SET EXAT): the timestamp "
                           "itself is the deadline, recorded as-is "
                           "by the leader, so every replica applies "
                           "the same one")
    g_ex.add_argument("--pxat", type=int, default=None,
                      help="expire the key at this Unix time in "
                           "milliseconds (Redis SET PXAT): the same "
                           "absolute deadline as --exat, in "
                           "milliseconds")
    p_set.add_argument("--client-id", default=None,
                       help="session id for at-most-once writes: a retry "
                            "with the same client id + request id returns "
                            "the first attempt's result instead of writing "
                            "twice")
    p_set.add_argument("--request-id", default=None,
                       help="id of this write within the client session")
    p_mset = sub.add_parser(
        "mset",
        help="write many keys with one request: mset k1 v1 k2 v2 "
             "... appends one log entry carrying the whole batch, "
             "so the batch applies atomically")
    p_mset.add_argument("pairs", nargs="+",
                        help="alternating keys and values: k1 v1 k2 v2 ...")
    p_mset.add_argument("--ttl-entries", type=int, default=None,
                        help="expire every key in the batch after this "
                             "many further log entries: the deadline is "
                             "this entry's index + ttl-entries, so the "
                             "whole batch expires together (a distance "
                             "in the log, not seconds)")
    p_mset.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_mset.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_msetnx = sub.add_parser(
        "msetnx",
        help="set many keys only if none exists, Redis MSETNX: "
             "msetnx k1 v1 k2 v2 ... appends one log entry and "
             "prints 1 when every pair was set, 0 when one key "
             "already existed and nothing was written")
    p_msetnx.add_argument("pairs", nargs="+",
                          help="alternating keys and values: "
                               "k1 v1 k2 v2 ...")
    p_msetnx.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a "
                               "retry with the same client id + request "
                               "id returns the first attempt's result "
                               "instead of writing twice")
    p_msetnx.add_argument("--request-id", default=None,
                          help="id of this write within the client "
                               "session")
    p_pipe = sub.add_parser(
        "pipeline",
        help="send many writes pipelined over one connection: "
             "reads JSON ops (one per line) from stdin — "
             '{"op": "set", "key": k, "value": v}, '
             '{"op": "del", "keys": [k1, k2]}, or '
             '{"op": "cas", "key": k, "expected": e, "value": v} '
             "— and prints one JSON response per line, in order")
    p_pipe.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: ops "
                             "retried with the same client id and "
                             "request ids return the first attempt's "
                             "result instead of writing twice")
    p_get = sub.add_parser("get")
    p_get.add_argument("key")
    p_get.add_argument("--client-id", default=None,
                       help="session id for a read-your-writes read")
    p_get.add_argument("--min-index", type=int, default=0,
                       help="index of the client's last acknowledged "
                            "write: the serving node waits until it has "
                            "applied that far before answering")
    p_get.add_argument("--session-term", type=int, default=0,
                       help="term of the entry at --min-index, checked "
                            "against the serving node's log")
    p_get.add_argument("--min-read-index", type=int, default=0,
                       help="applied index of the newest state a previous "
                            "read of this session returned: the serving "
                            "node waits until it has applied that far, so "
                            "the read never goes backwards to older state")
    p_get.add_argument("--read-term", type=int, default=0,
                       help="term of the entry at --min-read-index, "
                            "checked against the serving node's log")
    p_get.add_argument("--stale", action="store_true",
                       help="allow a follower holding a fresh leader "
                            "lease to serve the read from its applied "
                            "state: bounded staleness (at most ~one "
                            "heartbeat behind the leader), no redirect "
                            "hop. Ignored when a session watermark is "
                            "given — that read still goes to the leader")
    p_ttl = sub.add_parser(
        "ttl",
        help="how many more log entries until this key expires: "
             "prints the remaining entries (-2 the key does not "
             "exist, -1 it exists with no deadline)")
    p_ttl.add_argument("key")
    p_expiretime = sub.add_parser(
        "expiretime",
        help="when this key dies, as an absolute Unix time in "
             "seconds, Redis EXPIRETIME: prints the deadline "
             "(-2 the key does not exist, -1 it exists with no "
             "wall-clock deadline — a key expiring by log "
             "position has no Unix time to print)")
    p_expiretime.add_argument("key")
    p_pexpiretime = sub.add_parser(
        "pexpiretime",
        help="when this key dies, as an absolute Unix time in "
             "milliseconds, Redis PEXPIRETIME: prints the "
             "deadline (-2 the key does not exist, -1 it "
             "exists with no wall-clock deadline)")
    p_pexpiretime.add_argument("key")
    p_pttl = sub.add_parser(
        "pttl",
        help="how many more wall-clock milliseconds until this "
             "key expires, Redis PTTL: prints the milliseconds "
             "left (-2 the key does not exist, -1 it exists "
             "with no wall-clock deadline — a key expiring by "
             "log position has no wall-clock duration to "
             "print)")
    p_pttl.add_argument("key")
    p_expire = sub.add_parser(
        "expire",
        help="set a deadline on an existing key: prints 1 when the "
             "key exists (its deadline is now this entry's log "
             "index + entries) and 0 when it does not, like Redis's "
             "EXPIRE — a missing key is a no-op, not an error")
    p_expire.add_argument("key")
    p_expire.add_argument("entries", type=int,
                          help="log entries until the key is purged: "
                               "the deadline is this entry's log "
                               "index + entries (1-1000000)")
    p_expire.add_argument("--nx", action="store_true",
                        help="set the deadline only when the key "
                             "has none, Redis NX")
    p_expire.add_argument("--xx", action="store_true",
                        help="set the deadline only when the key "
                             "already has one, Redis XX (may "
                             "combine with --gt / --lt)")
    p_expire.add_argument("--gt", action="store_true",
                        help="set the deadline only when it is "
                             "greater than the recorded one of "
                             "the same kind, Redis GT")
    p_expire.add_argument("--lt", action="store_true",
                        help="set the deadline only when it is "
                             "less than the recorded one of the "
                             "same kind, Redis LT (a key with no "
                             "deadline counts as infinite)")
    p_expire.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a "
                               "retry with the same client id + request "
                               "id returns the first attempt's result "
                               "instead of writing twice")
    p_expire.add_argument("--request-id", default=None,
                          help="id of this write within the client "
                               "session")
    p_setex = sub.add_parser(
        "setex",
        help="set a key with a wall-clock TTL, Redis SETEX: "
             "prints OK; the key dies SECONDS wall-clock seconds "
             "after the leader logs the entry, at the same absolute "
             "deadline on every replica (up to clock skew)")
    p_setex.add_argument("key")
    p_setex.add_argument("value")
    p_setex.add_argument("seconds", type=int,
                         help="wall-clock seconds until the key is "
                              "purged (1-1000000)")
    p_setex.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a "
                              "retry with the same client id + request "
                              "id returns the first attempt's result "
                              "instead of writing twice")
    p_setex.add_argument("--request-id", default=None,
                         help="id of this write within the client "
                              "session")
    p_psetex = sub.add_parser(
        "psetex",
        help="set a key with a wall-clock TTL in milliseconds, "
             "Redis PSETEX: prints OK; the key dies "
             "MILLISECONDS wall-clock milliseconds after the "
             "leader logs the entry, at the same absolute "
             "deadline on every replica (up to clock skew)")
    p_psetex.add_argument("key")
    p_psetex.add_argument("value")
    p_psetex.add_argument("milliseconds", type=int,
                          help="wall-clock milliseconds until "
                               "the key is purged "
                               "(1-1000000000)")
    p_psetex.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a "
                               "retry with the same client id + request "
                               "id returns the first attempt's result "
                               "instead of writing twice")
    p_psetex.add_argument("--request-id", default=None,
                          help="id of this write within the client "
                               "session")
    p_expireat = sub.add_parser(
        "expireat",
        help="set an absolute wall-clock deadline on an existing "
             "key, Redis EXPIREAT: prints 1 when the key exists "
             "(it dies when the wall clock reaches TIMESTAMP, "
             "Unix seconds) and 0 when it does not; a timestamp "
             "already past deletes the key outright and still "
             "prints 1")
    p_expireat.add_argument("key")
    p_expireat.add_argument("timestamp", type=int,
                            help="absolute Unix time in seconds at "
                                 "which the key is purged")
    p_expireat.add_argument("--nx", action="store_true",
                        help="set the deadline only when the key "
                             "has none, Redis NX")
    p_expireat.add_argument("--xx", action="store_true",
                        help="set the deadline only when the key "
                             "already has one, Redis XX (may "
                             "combine with --gt / --lt)")
    p_expireat.add_argument("--gt", action="store_true",
                        help="set the deadline only when it is "
                             "greater than the recorded one of "
                             "the same kind, Redis GT")
    p_expireat.add_argument("--lt", action="store_true",
                        help="set the deadline only when it is "
                             "less than the recorded one of the "
                             "same kind, Redis LT (a key with no "
                             "deadline counts as infinite)")
    p_expireat.add_argument("--client-id", default=None,
                            help="session id for at-most-once writes: a "
                                 "retry with the same client id + request "
                                 "id returns the first attempt's result "
                                 "instead of writing twice")
    p_expireat.add_argument("--request-id", default=None,
                            help="id of this write within the client "
                                 "session")
    p_pexpireat = sub.add_parser(
        "pexpireat",
        help="set an absolute wall-clock deadline on an existing "
             "key, Redis PEXPIREAT: prints 1 when the key exists "
             "(it dies when the wall clock reaches TIMESTAMP_MS, "
             "Unix milliseconds) and 0 when it does not; a "
             "timestamp already past deletes the key outright and "
             "still prints 1")
    p_pexpireat.add_argument("key")
    p_pexpireat.add_argument("timestamp_ms", type=int,
                             help="absolute Unix time in milliseconds "
                                  "at which the key is purged")
    p_pexpireat.add_argument("--nx", action="store_true",
                        help="set the deadline only when the key "
                             "has none, Redis NX")
    p_pexpireat.add_argument("--xx", action="store_true",
                        help="set the deadline only when the key "
                             "already has one, Redis XX (may "
                             "combine with --gt / --lt)")
    p_pexpireat.add_argument("--gt", action="store_true",
                        help="set the deadline only when it is "
                             "greater than the recorded one of "
                             "the same kind, Redis GT")
    p_pexpireat.add_argument("--lt", action="store_true",
                        help="set the deadline only when it is "
                             "less than the recorded one of the "
                             "same kind, Redis LT (a key with no "
                             "deadline counts as infinite)")
    p_pexpireat.add_argument("--client-id", default=None,
                             help="session id for at-most-once writes: a "
                                  "retry with the same client id + request "
                                  "id returns the first attempt's result "
                                  "instead of writing twice")
    p_pexpireat.add_argument("--request-id", default=None,
                             help="id of this write within the client "
                                  "session")
    p_pexpire = sub.add_parser(
        "pexpire",
        help="set a relative wall-clock deadline on an existing "
             "key, Redis PEXPIRE: prints 1 when the key exists "
             "(it dies MILLISECONDS wall-clock milliseconds "
             "after the leader logs the entry, at the same "
             "absolute deadline on every replica) and 0 when "
             "it does not")
    p_pexpire.add_argument("key")
    p_pexpire.add_argument("milliseconds", type=int,
                           help="wall-clock milliseconds until "
                                "the key is purged "
                                "(1-1000000000)")
    p_pexpire.add_argument("--nx", action="store_true",
                        help="set the deadline only when the key "
                             "has none, Redis NX")
    p_pexpire.add_argument("--xx", action="store_true",
                        help="set the deadline only when the key "
                             "already has one, Redis XX (may "
                             "combine with --gt / --lt)")
    p_pexpire.add_argument("--gt", action="store_true",
                        help="set the deadline only when it is "
                             "greater than the recorded one of "
                             "the same kind, Redis GT")
    p_pexpire.add_argument("--lt", action="store_true",
                        help="set the deadline only when it is "
                             "less than the recorded one of the "
                             "same kind, Redis LT (a key with no "
                             "deadline counts as infinite)")
    p_pexpire.add_argument("--client-id", default=None,
                           help="session id for at-most-once writes: a "
                                "retry with the same client id + request "
                                "id returns the first attempt's result "
                                "instead of writing twice")
    p_pexpire.add_argument("--request-id", default=None,
                           help="id of this write within the client "
                                "session")
    p_persist = sub.add_parser(
        "persist",
        help="remove a key's deadline, Redis PERSIST: prints 1 "
             "when a deadline was removed (whichever kind was "
             "recorded, log-entry or wall-clock) and 0 when the "
             "key is missing or had none")
    p_persist.add_argument("key")
    p_persist.add_argument("--client-id", default=None,
                           help="session id for at-most-once writes: a "
                                "retry with the same client id + request "
                                "id returns the first attempt's result "
                                "instead of writing twice")
    p_persist.add_argument("--request-id", default=None,
                           help="id of this write within the client "
                                "session")
    p_mget = sub.add_parser(
        "mget",
        help="read many keys with one request: prints the values as "
             "one JSON list, null for a missing key, in key order")
    p_mget.add_argument("keys", nargs="+",
                        help="keys to read, in order")
    p_keys = sub.add_parser(
        "keys",
        help="list keys in the store, sorted: prints them as one "
             "JSON list, optionally restricted to a prefix and "
             "capped at --limit (default 1000)")
    p_keys.add_argument("--prefix", default="",
                        help="only keys starting with PREFIX "
                             "(default: all keys)")
    p_keys.add_argument("--limit", type=int, default=1000,
                        help="at most this many keys (1-1000, "
                             "default 1000)")
    p_keys.add_argument("--start-after", default=None,
                        help="resume past this key: only keys "
                             "strictly after it in sorted order are "
                             "returned — pass the last key of the "
                             "previous page to page through a large "
                             "keyspace")
    p_del = sub.add_parser(
        "del",
        help="remove the named keys and print how many went, "
             "Redis DEL; one replicated log entry removes "
             "them all on every replica (a missing key counts "
             "0, a key named twice counts once)")
    p_del.add_argument("keys", nargs="+",
                       help="keys to remove, in order")
    p_del.add_argument("--client-id", default=None,
                       help="session id for at-most-once "
                            "writes: a retry with the same "
                            "client id + request id returns "
                            "the first attempt's count "
                            "instead of deleting again")
    p_del.add_argument("--request-id", default=None,
                       help="id of this write within the "
                            "client session")
    p_cas = sub.add_parser(
        "cas",
        help="compare-and-swap: set key to value only if its current "
             "value equals expected (fails distinctly on a missing key)")
    p_cas.add_argument("key")
    p_cas.add_argument("expected")
    p_cas.add_argument("value")
    p_cas.add_argument("--client-id", default=None,
                       help="session id for at-most-once writes: a retry "
                            "with the same client id + request id returns "
                            "the first attempt's result instead of writing "
                            "twice")
    p_cas.add_argument("--request-id", default=None,
                       help="id of this write within the client session")
    p_incr = sub.add_parser(
        "incr",
        help="atomically add BY (default 1) to the key's integer value "
             "and print the new value; a missing key counts as 0, a "
             "non-integer value or a 64-bit overflow fails")
    p_incr.add_argument("key")
    p_incr.add_argument("by", nargs="?", type=int, default=1,
                        help="amount to add (default 1, may be negative)")
    p_incr.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_incr.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_incrbyfloat = sub.add_parser(
        "incrbyfloat",
        help="atomically add BY (default 1.0) to the key's float value "
             "and print the new value; a missing key counts as 0, a "
             "non-float value or a non-finite result fails")
    p_incrbyfloat.add_argument("key")
    p_incrbyfloat.add_argument("by", nargs="?", type=float, default=1.0,
                               help="amount to add (default 1.0, may be "
                                    "negative)")
    p_incrbyfloat.add_argument("--client-id", default=None,
                               help="session id for at-most-once writes: a retry "
                                    "with the same client id + request id returns "
                                    "the first attempt's result instead of writing "
                                    "twice")
    p_incrbyfloat.add_argument("--request-id", default=None,
                               help="id of this write within the client session")
    p_setnx = sub.add_parser(
        "setnx",
        help="set the key only if it does not already exist and "
             "print 1 when it was set, 0 when the key already "
             "existed (its value is left untouched)")
    p_setnx.add_argument("key")
    p_setnx.add_argument("value")
    p_setnx.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_setnx.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_getset = sub.add_parser(
        "getset",
        help="atomically set the key and print its old value "
             "(or (nil) when the key did not exist); the key holds "
             "the new value after")
    p_getset.add_argument("key")
    p_getset.add_argument("value")
    p_getset.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a retry "
                               "with the same client id + request id returns "
                               "the first attempt's result instead of writing "
                               "twice")
    p_getset.add_argument("--request-id", default=None,
                          help="id of this write within the client session")
    p_append = sub.add_parser(
        "append",
        help="append value to the string at key and print the new "
             "length; a missing key is created holding just value, "
             "and a non-string value fails")
    p_append.add_argument("key")
    p_append.add_argument("value")
    p_append.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a retry "
                               "with the same client id + request id returns "
                               "the first attempt's result instead of writing "
                               "twice")
    p_append.add_argument("--request-id", default=None,
                          help="id of this write within the client session")
    p_strlen = sub.add_parser(
        "strlen",
        help="print the length of the string at key (0 when the key "
             "does not exist); a non-string value fails")
    p_strlen.add_argument("key")
    p_exists = sub.add_parser(
        "exists",
        help="print how many of the named keys exist (a key "
             "named twice counts twice)")
    p_exists.add_argument("keys", nargs="+",
                          help="keys to check, in order")
    sub.add_parser(
        "dbsize",
        help="print how many keys the store holds, Redis "
             "DBSIZE; a linearizable read like exists, so a "
             "follower redirects to the leader instead of "
             "reporting its own possibly-lagging count")
    sub.add_parser(
        "bigkeys",
        help="print the largest key of each type (count, "
             "biggest key, its size in the type's own "
             "length, average size), redis-cli --bigkeys "
             "as one read; a linearizable read like "
             "dbsize, so a follower redirects to the leader")
    sub.add_parser(
        "memkeys",
        help="print the largest key of each type by memory "
             "estimate (count, biggest key, its size in "
             "estimated bytes, average size), redis-cli "
             "--memkeys as one read; a linearizable read "
             "like bigkeys, so a follower redirects to "
             "the leader")
    sub.add_parser(
        "hotkeys",
        help="print the most-accessed keys by LFU "
             "frequency (at most ten, hottest first, "
             "only keys above the initial counter), "
             "redis-cli --hotkeys as one read; a "
             "linearizable read like memkeys, so a "
             "follower redirects to the leader")
    p_scan = sub.add_parser(
        "scan",
        help="print one page of the keyspace as JSON "
             "({\"cursor\": next, \"keys\": [...]}), Redis SCAN: "
             "start at cursor 0 and pass each reply's cursor "
             "back until it answers 0; a linearizable read "
             "like dbsize, so a follower redirects to the "
             "leader")
    p_scan.add_argument("cursor", type=int,
                        help="offset into the sorted keyspace to "
                             "resume from (0 starts the scan)")
    p_scan.add_argument("--match",
                        help="glob pattern to filter key names "
                             "(*, ?, [abc])")
    p_scan.add_argument("--count", type=int, default=10,
                        help="keys examined per page "
                             "(default 10, at most 1000)")
    p_scan.add_argument("--type", dest="key_type", default=None,
                        choices=["string", "hash", "list", "set",
                                 "zset", "stream"],
                        help="only keys of this type, Redis's "
                             "TYPE filter")
    sub.add_parser(
        "randomkey",
        help="print one key picked uniformly from the "
             "keyspace, Redis RANDOMKEY ((nil) when empty); a "
             "linearizable read like dbsize, so a follower "
             "redirects to the leader instead of picking from "
             "its own possibly-lagging keyspace")
    p_flushdb = sub.add_parser(
        "flushdb",
        help="remove every key in the store and print how "
             "many were removed, Redis FLUSHDB; one "
             "replicated log entry empties the keyspace on "
             "every replica")
    p_flushdb.add_argument("--client-id", default=None,
                           help="session id for at-most-once "
                                "writes: a retry with the same "
                                "client id + request id returns "
                                "the first attempt's count "
                                "instead of flushing again")
    p_flushdb.add_argument("--request-id", default=None,
                           help="id of this write within the "
                                "client session")
    p_unlink = sub.add_parser(
        "unlink",
        help="remove the named keys and print how many went, "
             "Redis UNLINK; one replicated log entry removes "
             "them all on every replica (a missing key counts "
             "0, a key named twice counts once)")
    p_unlink.add_argument("keys", nargs="+",
                          help="keys to remove, in order")
    p_unlink.add_argument("--client-id", default=None,
                          help="session id for at-most-once "
                               "writes: a retry with the same "
                               "client id + request id returns "
                               "the first attempt's count "
                               "instead of unlinking again")
    p_unlink.add_argument("--request-id", default=None,
                          help="id of this write within the "
                               "client session")
    p_touch = sub.add_parser(
        "touch",
        help="touch the named keys and print how many exist "
             "(a key named twice counts twice; Redis TOUCH — "
             "each present key's access clock on the serving "
             "node restarts from the touch)")
    p_touch.add_argument("keys", nargs="+",
                         help="keys to touch, in order")
    p_type = sub.add_parser(
        "type",
        help="print the type of the value at key: none, string, "
             "hash, list, zset, or stream (a geo set prints zset and "
             "a HyperLogLog prints string, as Redis TYPE does)")
    p_type.add_argument("key")
    p_object = sub.add_parser(
        "object",
        help="print a key's object metadata: idletime (whole "
             "seconds since the serving node last noted an "
             "access), freq (the LFU counter, 5 for a new "
             "key), encoding (the value's internal "
             "encoding name, e.g. raw or hash-json), or "
             "refcount (1 for a present key — each key "
             "owns its value, nothing is shared); (nil) "
             "when the key does not exist — Redis OBJECT "
             "IDLETIME/FREQ/ENCODING/REFCOUNT")
    p_object.add_argument("sub",
                          choices=("idletime", "freq",
                                   "encoding", "refcount"),
                          help="which metadata to print")
    p_object.add_argument("key")
    p_memory = sub.add_parser(
        "memory",
        help="print a key's approximate size in bytes, "
             "Redis MEMORY USAGE ((nil) when the key does "
             "not exist), with stats the keyspace-wide "
             "roll-up, Redis MEMORY STATS, or with doctor "
             "advice derived from those estimates, Redis "
             "MEMORY DOCTOR; the estimates "
             "are the serving node's own representation, "
             "and a linearizable read like object, so a "
             "follower redirects to the leader")
    p_memory.add_argument("sub",
                          choices=("usage", "stats",
                                   "doctor"),
                          help="which memory query to print")
    p_memory.add_argument("key", nargs="?", default=None,
                          help="the key to measure (usage "
                               "only; stats and doctor "
                               "take no key)")
    p_memory.add_argument("--samples", type=int, default=None,
                          help="Redis's SAMPLES count "
                               "(default 5, 0 samples "
                               "everything); accepted but "
                               "cannot change the figure "
                               "for flat blob values")
    p_getdel = sub.add_parser(
        "getdel",
        help="atomically print the value at key and delete it "
             "(or (nil) when the key did not exist)")
    p_getdel.add_argument("key")
    p_getdel.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a retry "
                               "with the same client id + request id returns "
                               "the first attempt's result instead of writing "
                               "twice")
    p_getdel.add_argument("--request-id", default=None,
                          help="id of this write within the client session")
    for _op, _help in (
            ("rename",
             "move key to newkey, overwriting newkey when it "
             "exists (prints OK); a missing key fails"),
            ("renamenx",
             "move key to newkey only when newkey does not "
             "exist (prints 1 when it moved, 0 when newkey "
             "already existed); a missing key fails")):
        _p = sub.add_parser(_op, help=_help)
        _p.add_argument("key")
        _p.add_argument("newkey")
        _p.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a "
                             "retry with the same client id + "
                             "request id returns the first "
                             "attempt's result instead of writing "
                             "twice")
        _p.add_argument("--request-id", default=None,
                        help="id of this write within the client "
                             "session")

    p_copy = sub.add_parser(
        "copy",
        help="copy key to newkey, leaving key in place (prints "
             "1 when copied, 0 when key is missing or newkey "
             "already exists without --replace)")
    p_copy.add_argument("key")
    p_copy.add_argument("newkey")
    p_copy.add_argument("--replace", action="store_true",
                        help="overwrite newkey when it exists "
                             "(Redis COPY ... REPLACE)")
    p_copy.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a "
                             "retry with the same client id + "
                             "request id returns the first "
                             "attempt's result instead of writing "
                             "twice")
    p_copy.add_argument("--request-id", default=None,
                        help="id of this write within the client "
                             "session")
    p_dump = sub.add_parser(
        "dump",
        help="print the serialized value at key, for restore "
             "(or (nil) when the key does not exist)")
    p_dump.add_argument("key")
    p_sort = sub.add_parser(
        "sort",
        help="print the elements of the list / members of "
             "the sorted set at key, ordered, as a JSON "
             "list (Redis SORT); numeric "
             "by member value unless --alpha or --by; with "
             "--store, store the result as a list at that "
             "key and print how many elements were stored")
    p_sort.add_argument("key")
    p_sort.add_argument("--by", default=None, metavar="PATTERN",
                        help="weight pattern: * stands for the "
                             "member, key->field reads a hash "
                             "field, nosort keeps the "
                             "source's own order")
    p_sort.add_argument("--limit", nargs=2, type=int,
                        default=None, metavar=("OFFSET", "COUNT"),
                        help="window the ordered members; a "
                             "negative count means all from "
                             "the offset")
    p_sort.add_argument("--get", action="append", default=None,
                        dest="get_patterns", metavar="PATTERN",
                        help="expand each member through this "
                             "pattern (# is the member itself); "
                             "repeatable")
    p_sort.add_argument("--desc", action="store_true",
                        help="reverse the order (Redis DESC)")
    p_sort.add_argument("--alpha", action="store_true",
                        help="order lexicographically (Redis "
                             "ALPHA)")
    p_sort.add_argument("--store", default=None,
                        metavar="DESTINATION",
                        help="store the ordered result as a "
                             "list at DESTINATION instead of "
                             "printing it (Redis STORE); an "
                             "empty result deletes DESTINATION")
    p_sort.add_argument("--client-id", default=None,
                        help="session id for at-most-once "
                             "dedup of a --store write")
    p_sort.add_argument("--request-id", default=None,
                        help="id of this write within the "
                             "client session")
    p_sort_ro = sub.add_parser(
        "sort-ro",
        help="print the elements of the list / members of "
             "the sorted set at key, ordered, as a JSON "
             "list (Redis SORT_RO); like sort, but "
             "read-only — there is no --store, so it can "
             "never write")
    p_sort_ro.add_argument("key")
    p_sort_ro.add_argument("--by", default=None,
                           metavar="PATTERN",
                           help="weight pattern: * stands "
                                "for the member, key->field "
                                "reads a hash field, nosort "
                                "keeps the source's own order")
    p_sort_ro.add_argument("--limit", nargs=2, type=int,
                           default=None,
                           metavar=("OFFSET", "COUNT"),
                           help="window the ordered members; "
                                "a negative count means all "
                                "from the offset")
    p_sort_ro.add_argument("--get", action="append",
                           default=None, dest="get_patterns",
                           metavar="PATTERN",
                           help="expand each member through "
                                "this pattern (# is the member "
                                "itself); repeatable")
    p_sort_ro.add_argument("--desc", action="store_true",
                           help="reverse the order (Redis "
                                "DESC)")
    p_sort_ro.add_argument("--alpha", action="store_true",
                           help="order lexicographically "
                                "(Redis ALPHA)")
    p_restore = sub.add_parser(
        "restore",
        help="create key from a dump payload (prints OK); ttl "
             "counts log entries, 0 for no deadline; an "
             "existing key fails without --replace")
    p_restore.add_argument("key")
    p_restore.add_argument("ttl", type=int,
                           help="log entries until the key "
                                "expires, 0 for none")
    p_restore.add_argument("serialized",
                           help="a payload printed by dump")
    p_restore.add_argument("--replace", action="store_true",
                           help="overwrite key when it exists "
                                "(Redis RESTORE ... REPLACE)")
    p_restore.add_argument("--client-id", default=None,
                           help="session id for at-most-once "
                                "writes: a retry with the same "
                                "client id + request id returns "
                                "the first attempt's result "
                                "instead of writing twice")
    p_restore.add_argument("--request-id", default=None,
                           help="id of this write within the "
                                "client session")
    p_getex = sub.add_parser(
        "getex",
        help="print the value at key and optionally set, refresh, "
             "or clear its expiry in one atomic operation (or "
             "(nil) when the key did not exist); at most one "
             "expiry option")
    p_getex.add_argument("key")
    g_getex = p_getex.add_mutually_exclusive_group()
    g_getex.add_argument("--ex", type=int, default=None,
                         help="expire the key after this many further "
                              "log entries")
    g_getex.add_argument("--px", type=int, default=None,
                         help="expire the key after this many further "
                              "log entries")
    g_getex.add_argument("--exat", type=int, default=None,
                         help="expire the key when the log reaches "
                              "this index")
    g_getex.add_argument("--pxat", type=int, default=None,
                         help="expire the key when the log reaches "
                              "this index")
    g_getex.add_argument("--persist", action="store_true",
                         help="clear the key's expiry")
    p_getex.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_getex.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_getrange = sub.add_parser(
        "getrange",
        help="print the substring of the string at key from start "
             "to end inclusive (negative indexes count back from "
             "the end, out-of-range indexes are clamped); empty "
             "when the key does not exist or the range holds "
             "nothing")
    p_getrange.add_argument("key")
    p_getrange.add_argument("start", type=int,
                            help="first character, 0-based; negative "
                                 "counts back from the end")
    p_getrange.add_argument("end", type=int,
                            help="last character, inclusive; negative "
                                 "counts back from the end")
    p_setrange = sub.add_parser(
        "setrange",
        help="overwrite the string at key starting at offset with "
             "value and print the new length; a missing key "
             "counts as empty, and a gap past the end is padded "
             "with zero bytes")
    p_setrange.add_argument("key")
    p_setrange.add_argument("offset", type=int,
                            help="character to start overwriting at, "
                                 "0-based, at most 1000000")
    p_setrange.add_argument("value")
    p_setrange.add_argument("--client-id", default=None,
                            help="session id for at-most-once writes: a retry "
                                 "with the same client id + request id returns "
                                 "the first attempt's result instead of writing "
                                 "twice")
    p_setrange.add_argument("--request-id", default=None,
                            help="id of this write within the client session")
    p_setbit = sub.add_parser(
        "setbit",
        help="set the bit at offset in the string at key to 0 or 1 "
             "and print the old bit value; a missing key counts "
             "as empty, and a gap past the end is padded with "
             "zero bytes")
    p_setbit.add_argument("key")
    p_setbit.add_argument("offset", type=int,
                          help="bit to set, 0-based, at most 1000000; "
                               "bit 0 is the most significant bit of "
                               "the first byte")
    p_setbit.add_argument("bit", type=int,
                          help="the bit to set: 0 or 1")
    p_setbit.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a retry "
                               "with the same client id + request id returns "
                               "the first attempt's result instead of writing "
                               "twice")
    p_setbit.add_argument("--request-id", default=None,
                          help="id of this write within the client session")
    p_getbit = sub.add_parser(
        "getbit",
        help="print the bit at offset in the string at key (0 or 1); "
             "0 when the key does not exist or the offset lies "
             "past the end")
    p_getbit.add_argument("key")
    p_getbit.add_argument("offset", type=int,
                          help="bit to read, 0-based; bit 0 is the most "
                               "significant bit of the first byte")
    p_bitcount = sub.add_parser(
        "bitcount",
        help="print how many bits are set to 1 in the string at "
             "key; 0 when the key does not exist; with start and "
             "end only that slice is counted, bytes by default "
             "or bits with --mode BIT")
    p_bitcount.add_argument("key")
    p_bitcount.add_argument("start", type=int, nargs="?",
                            default=None,
                            help="first byte (or bit, with --mode "
                                 "BIT) to count, 0-based; negative "
                                 "counts back from the end")
    p_bitcount.add_argument("end", type=int, nargs="?",
                            default=None,
                            help="last byte (or bit, with --mode "
                                 "BIT) to count, inclusive; negative "
                                 "counts back from the end")
    p_bitcount.add_argument("--mode", default=None,
                            choices=("BYTE", "BIT"),
                            help="whether start and end name bytes "
                                 "(default) or bits")
    p_bitop = sub.add_parser(
        "bitop",
        help="combine the string values at key ... bitwise (AND, "
             "OR, XOR, NOT) and store the result at dest, printing "
             "the length of the result; a missing key counts as "
             "empty, and an empty result deletes dest")
    p_bitop.add_argument("operation",
                         help="the bitwise operation: AND, OR, XOR, "
                              "or NOT (NOT takes exactly one key)")
    p_bitop.add_argument("key",
                         help="destination key to store the result at")
    p_bitop.add_argument("keys", nargs="+",
                         help="source keys to combine (at most 1000)")
    p_bitop.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_bitop.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_geoadd = sub.add_parser(
        "geoadd",
        help="add members with positions to the geo set at key "
             "and print the number of members that did not exist "
             "before; a missing key is created as an empty geo set")
    p_geoadd.add_argument("key")
    p_geoadd.add_argument("triples", nargs="+",
                          help="longitude latitude member triples: "
                               "lon1 lat1 m1 lon2 lat2 m2 ... "
                               "(at most 1000 members)")
    p_geoadd.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a retry "
                               "with the same client id + request id returns "
                               "the first attempt's result instead of writing "
                               "twice")
    p_geoadd.add_argument("--request-id", default=None,
                          help="id of this write within the client session")
    p_geodist = sub.add_parser(
        "geodist",
        help="print the distance between two members of the geo "
             "set at key, in metres by default; (nil) when the key "
             "does not exist or either member is not in the set")
    p_geodist.add_argument("key")
    p_geodist.add_argument("member1")
    p_geodist.add_argument("member2")
    p_geodist.add_argument("--unit", default="m",
                           choices=("m", "km", "mi", "ft"),
                           help="the unit to measure in (default m)")
    p_xadd = sub.add_parser(
        "xadd",
        help="append an entry to the stream at key and print the "
             "ID the entry got; a missing key is created as an "
             "empty stream unless --nomkstream is given, in which "
             "case a missing key answers (nil) and creates "
             "nothing")
    p_xadd.add_argument("key")
    p_xadd.add_argument("id",
                        help="the entry ID: \"*\" to auto-generate, "
                             "\"ms-seq\" for an explicit ID, or "
                             "\"ms-*\" for an auto sequence")
    p_xadd.add_argument("pairs", nargs="+",
                        help="field value pairs: f1 v1 f2 v2 ... "
                             "(at most 1000 pairs)")
    p_xadd.add_argument("--nomkstream", action="store_true",
                        help="refuse to create the stream: a "
                             "missing key answers (nil) and writes "
                             "nothing")
    p_xadd.add_argument("--maxlen", default=None,
                        help="inline MAXLEN trim: keep at most this "
                             "many entries, the newest ones (a "
                             "leading \"~\" or \"=\" asks for "
                             "approximate or exact trimming, like "
                             "xtrim)")
    p_xadd.add_argument("--minid", default=None,
                        help="inline MINID trim: drop every entry "
                             "with an ID below this bound (\"-\", "
                             "\"+\", a bare millisecond, or "
                             "\"ms-seq\"; a leading \"~\" or \"=\" "
                             "asks for approximate or exact "
                             "trimming, like xtrim)")
    p_xadd.add_argument("--trim-mode", default=None,
                        choices=("KEEPREF", "DELREF", "ACKED"),
                        help="consumer-group reference mode for the "
                             "inline trim: DELREF (the default) "
                             "drops the pending reference of a "
                             "trimmed entry, KEEPREF keeps it, "
                             "ACKED drops only entries acked by "
                             "every group")
    p_xadd.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_xadd.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_xlen = sub.add_parser(
        "xlen",
        help="print the number of entries in the stream at key "
             "(0 when the key does not exist)")
    p_xlen.add_argument("key")
    p_xrange = sub.add_parser(
        "xrange",
        help="print the entries in the stream at key in an ID "
             "range as JSON ([[id, {field: value}], ...]); start "
             "and end are \"-\", \"+\", a bare millisecond, or "
             "\"ms-seq\" ([] when the key does not exist or no "
             "entry falls in the range)")
    p_xrange.add_argument("key")
    p_xrange.add_argument("start",
                          help="the first ID in the range: \"-\" for "
                               "the start of the stream, a bare "
                               "millisecond, or \"ms-seq\"")
    p_xrange.add_argument("end",
                          help="the last ID in the range: \"+\" for "
                               "the end of the stream, a bare "
                               "millisecond, or \"ms-seq\"")
    p_xrange.add_argument("--count", type=int, default=None,
                          help="at most this many entries "
                               "(default: no cap)")
    p_xrevrange = sub.add_parser(
        "xrevrange",
        help="print the entries in the stream at key in an ID "
             "range, newest first, as JSON ([[id, {field: value}], "
             "...]); end and start are \"-\", \"+\", a bare "
             "millisecond, or \"ms-seq\" ([] when the key does not "
             "exist or no entry falls in the range)")
    p_xrevrange.add_argument("key")
    p_xrevrange.add_argument("end",
                             help="the last ID in the range: \"+\" for "
                                  "the end of the stream, a bare "
                                  "millisecond, or \"ms-seq\"")
    p_xrevrange.add_argument("start",
                             help="the first ID in the range: \"-\" for "
                                  "the start of the stream, a bare "
                                  "millisecond, or \"ms-seq\"")
    p_xrevrange.add_argument("--count", type=int, default=None,
                             help="at most this many entries, taken "
                                  "from the newest end "
                                  "(default: no cap)")
    p_xread = sub.add_parser(
        "xread",
        help="print the entries appended to one or more streams "
             "after one ID per stream, as JSON ([[key, [[id, "
             "{field: value}], ...]], ...]); an ID of \"$\" means "
             "only entries appended after this call")
    p_xread.add_argument("streams", nargs="+",
                         help="key id pairs: k1 0-0 k2 $ ... (one "
                              "ID per key, in the same order)")
    p_xread.add_argument("--count", type=int, default=None,
                         help="at most this many entries per stream "
                              "(default: no cap)")
    p_xread.add_argument("--block", type=int, default=None,
                         help="wait up to this many milliseconds "
                              "for a new entry when there is none "
                              "yet (0 waits up to 25s)")
    p_xtrim = sub.add_parser(
        "xtrim",
        help="trim the stream at key from the front and print the "
             "number of entries removed (0 when the key does not "
             "exist or nothing fell below the bound); MAXLEN keeps "
             "at most N entries, MINID drops every entry below an "
             "ID")
    p_xtrim.add_argument("key")
    p_xtrim.add_argument("strategy", choices=("MAXLEN", "MINID"),
                         help="MAXLEN keeps at most the threshold "
                              "newest entries; MINID drops every "
                              "entry with an ID below the threshold")
    p_xtrim.add_argument("threshold",
                         help="for MAXLEN, a non-negative integer "
                              "(a leading \"~\" or \"=\" asks for "
                              "approximate or exact trimming); "
                              "for MINID, \"-\", \"+\", a bare "
                              "millisecond, or \"ms-seq\"")
    p_xtrim.add_argument("--approx", action="store_true",
                         help="approximate trimming (accepted for "
                              "compatibility; this store trims "
                              "exactly)")
    p_xtrim.add_argument("--mode", default=None,
                         choices=("KEEPREF", "DELREF", "ACKED"),
                         help="consumer-group reference mode: DELREF "
                              "(the default) drops the pending "
                              "reference of a trimmed entry, KEEPREF "
                              "keeps it, ACKED drops only entries "
                              "acked by every group")
    p_xtrim.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_xtrim.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_xdel = sub.add_parser(
        "xdel",
        help="delete named entries from the stream at key and print "
             "how many actually went (0 when none of them was in "
             "the stream or the key does not exist)")
    p_xdel.add_argument("key")
    p_xdel.add_argument("ids", nargs="+",
                        help="the entry IDs to delete: "
                             "ms-seq ms-seq ... (at most 1000)")
    p_xdel.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_xdel.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_xgroup_create = sub.add_parser(
        "xgroup_create",
        help="create a consumer group on the stream at key and "
             "print OK; the group starts reading from the start ID")
    p_xgroup_create.add_argument("key")
    p_xgroup_create.add_argument("group")
    p_xgroup_create.add_argument("start_id", nargs="?", default="$",
                                 help="\"$\" (only entries appended "
                                      "after the group is created), "
                                      "\"0\" (from the very first "
                                      "entry), a bare millisecond, or "
                                      "\"ms-seq\" (default $)")
    p_xgroup_create.add_argument("--mkstream", action="store_true",
                                 help="create the stream when the key "
                                      "does not exist yet")
    p_xgroup_create.add_argument("--entries-read", type=int,
                                 default=None,
                                 help="set the group's entries-read "
                                      "count (Redis ENTRIESREAD)")
    p_xgroup_create.add_argument("--client-id", default=None,
                                 help="session id for at-most-once writes: "
                                      "a retry with the same client id + "
                                      "request id returns the first "
                                      "attempt's result instead of writing "
                                      "twice")
    p_xgroup_create.add_argument("--request-id", default=None,
                                 help="id of this write within the client "
                                      "session")
    p_xreadgroup = sub.add_parser(
        "xreadgroup",
        help="read entries for one consumer of one group on the "
             "stream at key and print them as JSON ([[id, {field: "
             "value}], ...]); \">\" hands out new entries, any "
             "other ID re-reads the consumer's own pending entries")
    p_xreadgroup.add_argument("key")
    p_xreadgroup.add_argument("group")
    p_xreadgroup.add_argument("consumer")
    p_xreadgroup.add_argument("id", nargs="?", default=">",
                              help="\">\" (new entries, past the "
                                   "group's last delivery), \"0\", a bare "
                                   "millisecond, or \"ms-seq\" (default >)")
    p_xreadgroup.add_argument("--count", type=int, default=None,
                              help="at most this many entries "
                                   "(default: no cap)")
    p_xreadgroup.add_argument("--noack", action="store_true",
                              help="deliver without recording the "
                                   "entries pending")
    p_xreadgroup.add_argument("--block", type=int, default=None,
                              help="wait up to this many milliseconds "
                                   "for a new entry when a \">\" read "
                                   "has nothing to hand out yet (0 "
                                   "waits up to the server's 25s cap)")
    p_xreadgroup.add_argument("--claim", type=int, default=None,
                              help="with \">\" only, first claim the "
                                   "pending entries idle at least "
                                   "this many milliseconds, longest "
                                   "idle first, then read new entries "
                                   "(COUNT is one shared budget)")
    p_xreadgroup.add_argument("--client-id", default=None,
                              help="session id for at-most-once writes: a "
                                   "retry with the same client id + request "
                                   "id returns the first attempt's result "
                                   "instead of writing twice")
    p_xreadgroup.add_argument("--request-id", default=None,
                              help="id of this write within the client "
                                   "session")
    p_xreadgroup_multi = sub.add_parser(
        "xreadgroup-multi",
        help="read entries for one consumer of one group across "
             "several streams in one call and print them as JSON "
             "([[key, [[id, {field: value}], ...]], ...]); \\\">\\\" "
             "hands out new entries, any other ID re-reads the "
             "consumer's own pending entries on that stream")
    p_xreadgroup_multi.add_argument("group")
    p_xreadgroup_multi.add_argument("consumer")
    p_xreadgroup_multi.add_argument("streams", nargs="+",
                                    help="key id pairs: k1 > k2 0 ... "
                                         "(one ID per key, in the same "
                                         "order)")
    p_xreadgroup_multi.add_argument("--count", type=int, default=None,
                                    help="at most this many entries "
                                         "across all the streams "
                                         "(default: no cap)")
    p_xreadgroup_multi.add_argument("--noack", action="store_true",
                                    help="deliver without recording "
                                         "the entries pending")
    p_xreadgroup_multi.add_argument("--block", type=int, default=None,
                                    help="wait up to this many "
                                         "milliseconds for a new entry "
                                         "on any \">\" stream when no "
                                         "stream has anything to hand "
                                         "out yet (0 waits up to the "
                                         "server's 25s cap)")
    p_xreadgroup_multi.add_argument("--claim", type=int, default=None,
                                    help="with a new-entry read only, "
                                         "first claim the pending entries "
                                         "idle at least this many "
                                         "milliseconds on each such "
                                         "stream, longest idle first, "
                                         "then read new entries (COUNT "
                                         "is one shared budget)")
    p_xreadgroup_multi.add_argument("--client-id", default=None,
                                    help="session id for at-most-once "
                                         "writes: a retry with the same "
                                         "client id + request id returns "
                                         "the first attempt's result "
                                         "instead of writing twice")
    p_xreadgroup_multi.add_argument("--request-id", default=None,
                                    help="id of this write within the "
                                         "client session")
    p_xack = sub.add_parser(
        "xack",
        help="acknowledge entries for a consumer group on the stream "
             "at key and print how many entries actually left the "
             "pending list (0 when none of them was pending)")
    p_xack.add_argument("key")
    p_xack.add_argument("group")
    p_xack.add_argument("ids", nargs="+",
                        help="the entry IDs to acknowledge: "
                             "ms-seq ms-seq ... (at most 1000)")
    p_xack.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_xack.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_xclaim = sub.add_parser(
        "xclaim",
        help="claim pending entries for a consumer of a group on the "
             "stream at key and print them as JSON ([[id, {field: "
             "value}], ...], or just the IDs with --justid); entries "
             "idle at least min-idle-ms move to the new consumer")
    p_xclaim.add_argument("key")
    p_xclaim.add_argument("group")
    p_xclaim.add_argument("consumer")
    p_xclaim.add_argument("min_idle_ms", type=int,
                          help="minimum idle milliseconds before an "
                               "entry can be taken over")
    p_xclaim.add_argument("ids", nargs="+",
                          help="the entry IDs to claim: "
                               "ms-seq ms-seq ... (at most 1000)")
    p_xclaim.add_argument("--justid", action="store_true",
                          help="print only the claimed IDs, not the "
                               "entries")
    p_xclaim.add_argument("--force", action="store_true",
                          help="claim regardless of idle time")
    p_xclaim.add_argument("--retrycount", type=int, default=None,
                          help="set the claimed entries' delivery "
                               "count to this instead of raising it "
                               "by one")
    p_xclaim.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a "
                               "retry with the same client id + request "
                               "id returns the first attempt's result "
                               "instead of writing twice")
    p_xclaim.add_argument("--request-id", default=None,
                          help="id of this write within the client "
                               "session")
    p_xautoclaim = sub.add_parser(
        "xautoclaim",
        help="claim pending entries in bulk for a consumer of a "
             "group on the stream at key and print the next cursor "
             "plus the claimed entries as JSON; entries idle at "
             "least min-idle-ms move to the new consumer")
    p_xautoclaim.add_argument("key")
    p_xautoclaim.add_argument("group")
    p_xautoclaim.add_argument("consumer")
    p_xautoclaim.add_argument("min_idle_ms", type=int,
                              help="minimum idle milliseconds before "
                                   "an entry can be taken over")
    p_xautoclaim.add_argument("start", nargs="?", default="0-0",
                              help="the pending ID to resume after: "
                                   "\"0-0\" (from the very first "
                                   "pending entry), a bare "
                                   "millisecond, or \"ms-seq\" "
                                   "(default 0-0)")
    p_xautoclaim.add_argument("--count", type=int, default=None,
                              help="how many pending entries one call "
                                   "examines (default 100)")
    p_xautoclaim.add_argument("--justid", action="store_true",
                              help="print only the claimed IDs, not "
                                   "the entries")
    p_xautoclaim.add_argument("--client-id", default=None,
                              help="session id for at-most-once writes: "
                                   "a retry with the same client id + "
                                   "request id returns the first "
                                   "attempt's result instead of writing "
                                   "twice")
    p_xautoclaim.add_argument("--request-id", default=None,
                              help="id of this write within the client "
                                   "session")
    p_xgroup_setid = sub.add_parser(
        "xgroup_setid",
        help="set a consumer group's last-delivered ID on the "
             "stream at key and print OK; the group reads from "
             "the new ID on its next \">\" read")
    p_xgroup_setid.add_argument("key")
    p_xgroup_setid.add_argument("group")
    p_xgroup_setid.add_argument("id", nargs="?", default="$",
                                help="\"$\" (the stream's top), "
                                     "\"0\" (from the very first "
                                     "entry), a bare millisecond, or "
                                     "\"ms-seq\" (default $)")
    p_xgroup_setid.add_argument("--entries-read", type=int,
                                default=None,
                                help="set the group's entries-read "
                                     "count (Redis ENTRIESREAD)")
    p_xgroup_setid.add_argument("--client-id", default=None,
                                help="session id for at-most-once writes: "
                                     "a retry with the same client id + "
                                     "request id returns the first "
                                     "attempt's result instead of writing "
                                     "twice")
    p_xgroup_setid.add_argument("--request-id", default=None,
                                help="id of this write within the client "
                                     "session")
    p_xgroup_destroy = sub.add_parser(
        "xgroup_destroy",
        help="destroy a consumer group on the stream at key and "
             "print 1 when the group existed and was destroyed, "
             "0 when it did not exist")
    p_xgroup_destroy.add_argument("key")
    p_xgroup_destroy.add_argument("group")
    p_xgroup_destroy.add_argument("--client-id", default=None,
                                  help="session id for at-most-once "
                                       "writes: a retry with the same "
                                       "client id + request id returns "
                                       "the first attempt's result "
                                       "instead of writing twice")
    p_xgroup_destroy.add_argument("--request-id", default=None,
                                  help="id of this write within the "
                                       "client session")
    p_xgroup_delconsumer = sub.add_parser(
        "xgroup_delconsumer",
        help="delete a consumer from a consumer group on the "
             "stream at key and print how many pending entries "
             "the consumer held (0 when it held none or did not "
             "exist)")
    p_xgroup_delconsumer.add_argument("key")
    p_xgroup_delconsumer.add_argument("group")
    p_xgroup_delconsumer.add_argument("consumer")
    p_xgroup_delconsumer.add_argument("--client-id", default=None,
                                      help="session id for at-most-once "
                                           "writes: a retry with the same "
                                           "client id + request id returns "
                                           "the first attempt's result "
                                           "instead of writing twice")
    p_xgroup_delconsumer.add_argument("--request-id", default=None,
                                      help="id of this write within the "
                                           "client session")
    p_xgroup_createconsumer = sub.add_parser(
        "xgroup_createconsumer",
        help="create a consumer in a consumer group on the stream "
             "at key without handing it anything, and print 1 when "
             "it was created, 0 when it already existed")
    p_xgroup_createconsumer.add_argument("key")
    p_xgroup_createconsumer.add_argument("group")
    p_xgroup_createconsumer.add_argument("consumer")
    p_xgroup_createconsumer.add_argument("--client-id", default=None,
                                         help="session id for "
                                              "at-most-once writes: a "
                                              "retry with the same "
                                              "client id + request id "
                                              "returns the first "
                                              "attempt's result "
                                              "instead of writing "
                                              "twice")
    p_xgroup_createconsumer.add_argument("--request-id", default=None,
                                         help="id of this write within "
                                              "the client session")
    p_xpending = sub.add_parser(
        "xpending",
        help="print the pending-entries summary for a consumer "
             "group on the stream at key as JSON "
             "({pending, min_id, max_id, consumers}); with start "
             "end count, print the individual pending entries "
             "instead, one dict per entry ({id, consumer, idle, "
             "deliveries})")
    p_xpending.add_argument("key")
    p_xpending.add_argument("group")
    p_xpending.add_argument("start", nargs="?",
                            help="first ID of the per-entry range "
                                 "(\"-\", a bare millisecond, or a "
                                 "full ms-seq)")
    p_xpending.add_argument("end", nargs="?",
                            help="last ID of the per-entry range "
                                 "(\"+\", a bare millisecond, or a "
                                 "full ms-seq)")
    p_xpending.add_argument("count", nargs="?", type=int,
                            help="at most this many pending entries")
    p_xpending.add_argument("--consumer", default=None,
                            help="keep only the entries one "
                                 "consumer holds")
    p_xpending.add_argument("--idle", type=int, default=None,
                            help="keep only the entries idle at "
                                 "least this many milliseconds")
    p_xinfo = sub.add_parser(
        "xinfo",
        help="print stream introspection as JSON: STREAM reports "
             "the stream itself ({length, last_generated_id, "
             "groups, first_entry, last_entry}), or with --full "
             "the whole stream ({length, last_generated_id, "
             "entries_added, max_deleted_entry_id, entries, "
             "groups} with each group's pel and consumers), "
             "GROUPS one dict per consumer group, CONSUMERS one "
             "dict per consumer of the group")
    p_xinfo.add_argument("sub", choices=["STREAM", "GROUPS",
                                         "CONSUMERS"],
                         help="which report: STREAM, GROUPS, or "
                              "CONSUMERS")
    p_xinfo.add_argument("key")
    p_xinfo.add_argument("group", nargs="?",
                         help="consumer group, for CONSUMERS only")
    p_xinfo.add_argument("--full", action="store_true",
                         help="STREAM only: report the whole stream "
                              "— its entries and its groups with "
                              "their pending lists and consumers")
    p_xinfo.add_argument("--count", type=int, default=None,
                         help="STREAM --full only: at most this many "
                              "entries in the report")
    p_pfadd = sub.add_parser(
        "pfadd",
        help="add elements to the HyperLogLog at key and print 1 "
             "when at least one register rose (the HLL was "
             "modified) or 0 when every element was already "
             "counted; a missing key is created as an empty HLL")
    p_pfadd.add_argument("key")
    p_pfadd.add_argument("elements", nargs="+",
                         help="elements to add (at most 1000)")
    p_pfadd.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_pfadd.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_pfcount = sub.add_parser(
        "pfcount",
        help="print the HyperLogLog cardinality estimate at key; "
             "0 when the key does not exist")
    p_pfcount.add_argument("key")
    p_hset = sub.add_parser(
        "hset",
        help="set fields in the hash at key and print the number of "
             "fields that did not exist before; a missing key is "
             "created as an empty hash")
    p_hset.add_argument("key")
    p_hset.add_argument("pairs", nargs="+",
                        help="field value pairs: f1 v1 f2 v2 ... "
                             "(at most 1000 pairs)")
    p_hset.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_hset.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_lpush = sub.add_parser(
        "lpush",
        help="prepend elements to the list at key (each goes on "
             "the head in argument order) and print the list's "
             "new length; a missing key is created as an empty "
             "list")
    p_lpush.add_argument("key")
    p_lpush.add_argument("elements", nargs="+",
                         help="elements to push (at most 1000)")
    p_lpush.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_lpush.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_lrange = sub.add_parser(
        "lrange",
        help="print the elements of the list at key between "
             "start and stop, both inclusive (negative indexes "
             "count back from the tail), as a JSON list")
    p_lrange.add_argument("key")
    p_lrange.add_argument("start", type=int)
    p_lrange.add_argument("stop", type=int)
    p_rpush = sub.add_parser(
        "rpush",
        help="append elements to the list at key (each goes on "
             "the tail in argument order) and print the list's "
             "new length; a missing key is created as an empty "
             "list")
    p_rpush.add_argument("key")
    p_rpush.add_argument("elements", nargs="+",
                         help="elements to push (at most 1000)")
    p_rpush.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_rpush.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_lpop = sub.add_parser(
        "lpop",
        help="remove and print the head element of the list at "
             "key ((nil) when the key does not exist); with a "
             "count, remove and print up to that many head "
             "elements as a JSON list; popping the last element "
             "deletes the key")
    p_lpop.add_argument("key")
    p_lpop.add_argument("count", nargs="?", type=int, default=None,
                        help="how many head elements to pop "
                             "(0 or more)")
    p_lpop.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_lpop.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_lmpop = sub.add_parser(
        "lmpop",
        help="pop elements from the first non-empty list among "
             "KEYS (missing keys are skipped) and print "
             "[key, [element, ...]] as JSON, or (nil) when "
             "every key is missing; popping the last element "
             "deletes that key")
    p_lmpop.add_argument("keys", nargs="+",
                         help="candidate keys in order: k1 k2 ... "
                              "(at most 1000 keys)")
    p_lmpop.add_argument("--where", choices=["LEFT", "RIGHT"],
                         default="LEFT",
                         help="pop from the head (LEFT, the "
                              "default) or the tail (RIGHT)")
    p_lmpop.add_argument("--count", type=int, default=1,
                         help="how many elements to pop "
                              "(default 1)")
    p_lmpop.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_lmpop.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_blmpop = sub.add_parser(
        "blmpop",
        help="blocking pop from the first non-empty list "
             "among KEYS, waiting up to TIMEOUT seconds (0 "
             "waits up to the server cap) for an element to "
             "arrive; prints [key, [element, ...]] as JSON, "
             "or (nil) when the wait expires; popping the "
             "last element deletes that key")
    p_blmpop.add_argument("block_timeout", type=float,
                          metavar="timeout",
                          help="seconds to wait (0 = server cap)")
    p_blmpop.add_argument("keys", nargs="+",
                          help="candidate keys in order: k1 k2 ... "
                               "(at most 1000 keys)")
    p_blmpop.add_argument("--where", choices=["LEFT", "RIGHT"],
                          default="LEFT",
                          help="pop from the head (LEFT, the "
                               "default) or the tail (RIGHT)")
    p_blmpop.add_argument("--count", type=int, default=1,
                          help="how many elements to pop "
                               "(default 1)")
    p_blmpop.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a retry "
                               "with the same client id + request id returns "
                               "the first attempt's result instead of writing "
                               "twice")
    p_blmpop.add_argument("--request-id", default=None,
                          help="id of this write within the client session")
    for _op, _end in (("blpop", "head"), ("brpop", "tail")):
        _p = sub.add_parser(
            _op,
            help=f"blocking pop of the {_end} element from "
                 "the first non-empty list among KEYS, "
                 "waiting up to TIMEOUT seconds (0 waits up "
                 "to the server cap) for an element to "
                 "arrive; prints [key, element] as JSON, or "
                 "(nil) when the wait expires; popping the "
                 "last element deletes that key")
        _p.add_argument("block_timeout", type=float,
                        metavar="timeout",
                        help="seconds to wait (0 = server cap)")
        _p.add_argument("keys", nargs="+",
                        help="candidate keys in order: k1 k2 ... "
                             "(at most 1000 keys)")
        _p.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
        _p.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_wait = sub.add_parser(
        "wait",
        help="block until NUMREPLICAS followers have "
             "acknowledged every write committed before the "
             "call, or TIMEOUT milliseconds expire (0 waits "
             "up to the server cap); prints how many "
             "followers had acknowledged when it answered")
    p_wait.add_argument("numreplicas", type=int,
                        help="followers that must acknowledge "
                             "(0 answers at once)")
    p_wait.add_argument("timeout_ms", type=int,
                        metavar="timeout",
                        help="milliseconds to wait "
                             "(0 = server cap)")
    p_waitaof = sub.add_parser(
        "waitaof",
        help="block until every write committed before the "
             "call is fsynced on the leader (NUMLOCAL 1) "
             "and on NUMREPLICAS followers, or TIMEOUT "
             "milliseconds expire (0 waits up to the server "
             "cap); prints [local, replicas] as JSON")
    p_waitaof.add_argument("numlocal", type=int,
                           help="1 to require the leader's "
                                "own fsync, 0 not to")
    p_waitaof.add_argument("numreplicas", type=int,
                           help="followers that must have "
                                "fsynced (0 answers at once "
                                "for the replica leg)")
    p_waitaof.add_argument("timeout_ms", type=int,
                           metavar="timeout",
                           help="milliseconds to wait "
                                "(0 = server cap)")
    p_info = sub.add_parser(
        "info",
        help="print a Redis-shaped INFO reply about the "
             "--node itself (server, replication, "
             "persistence, keyspace, cluster, "
             "commandstats, errorstats sections); "
             "node-local, so a follower reports itself "
             "instead of redirecting; name sections to "
             "print only those")
    p_info.add_argument("sections", nargs="*",
                        help="sections to print (default: all)")
    sub.add_parser(
        "role",
        help="print Redis's compact ROLE reply about the "
             "--node itself as JSON: [\"master\", offset, "
             "[[host, port, offset], ...]] on the leader, "
             "[\"slave\", leader host, leader port, state, "
             "offset] elsewhere, offsets being log indexes; "
             "node-local, so a follower reports itself "
             "instead of redirecting")
    p_ping = sub.add_parser(
        "ping",
        help="ping the --node itself, Redis PING: prints "
             "PONG, or the message back when one is given; "
             "node-local, so a follower answers for itself "
             "instead of redirecting — liveness only, not "
             "leadership")
    p_ping.add_argument("message", nargs="?",
                        help="message to echo back instead "
                             "of PONG")
    p_echo = sub.add_parser(
        "echo",
        help="echo a message back from the --node itself, "
             "Redis ECHO; node-local, so a follower "
             "answers for itself instead of redirecting")
    p_echo.add_argument("message",
                        help="message to echo back")
    sub.add_parser(
        "time",
        help="print the --node's own wall clock as JSON, "
             "Redis TIME: [unix seconds, microseconds]; "
             "node-local, so a follower reports its own "
             "clock instead of redirecting")
    sub.add_parser(
        "lastsave",
        help="print when the --node last successfully wrote "
             "its snapshot, Redis LASTSAVE: unix seconds, "
             "or null when it never has; node-local, so a "
             "follower reports its own snapshot instead of "
             "redirecting")
    p_latency = sub.add_parser(
        "latency",
        help="print the --node's per-op latency table as "
             "JSON, Redis LATENCY LATEST (lifetime calls and "
             "handler microseconds plus p50/p95/p99 over the "
             "retained recent samples and lifetime histogram "
             "percentiles), or with reset clear "
             "it, Redis LATENCY RESET, printing how many op "
             "entries were cleared (name ops to clear only "
             "those), or with doctor print advice over the "
             "table, Redis LATENCY DOCTOR (slow recent p50, "
             "tail spike, lifetime histogram tail, "
             "failed-call share, unknown ops), "
             "or with history print the retained timestamped "
             "slow calls as JSON, Redis LATENCY HISTORY "
             "(only calls at or above 10ms, capped; name ops "
             "to filter to those), or with graph print that "
             "ring as an ASCII sparkline bucketed by time, "
             "Redis LATENCY GRAPH (name ops to filter to "
             "those); node-local, so a follower "
             "reports its own handler times instead of "
             "redirecting")
    p_latency.add_argument("sub",
                           choices=("latest", "reset", "doctor",
                                    "history", "graph"),
                           help="which latency query to print")
    p_latency.add_argument("events", nargs="*",
                           help="op names to clear (reset) or "
                                "filter to (history, graph); "
                                "default: every op")
    sub.add_parser(
        "bgsave",
        help="snapshot the --node's applied state in the "
             "background, Redis BGSAVE: prints Background "
             "saving started and returns before the write "
             "lands; node-local, so a follower snapshots "
             "its own disk instead of redirecting")
    sub.add_parser(
        "save",
        help="snapshot the --node's applied state "
             "synchronously, Redis SAVE: prints OK only "
             "once the snapshot has landed on that node; "
             "node-local, so a follower snapshots its own "
             "disk instead of redirecting")
    sub.add_parser(
        "bgrewriteaof",
        help="rewrite the --node's log.jsonl in the "
             "background, Redis BGREWRITEAOF: prints "
             "Background append only file rewriting started "
             "and returns before the write lands, dropping "
             "entries a snapshot already covers; node-local, "
             "so a follower rewrites its own disk instead of "
             "redirecting")
    p_lmove = sub.add_parser(
        "lmove",
        help="atomically move one element from the list at "
             "source to the list at destination and print it "
             "((nil) when the source does not exist); "
             "WHEREFROM and WHERETO are LEFT or RIGHT "
             "(default LEFT); taking the source's last "
             "element deletes the source")
    p_lmove.add_argument("key", help="source key")
    p_lmove.add_argument("destination", help="destination key")
    p_lmove.add_argument("wherefrom", nargs="?",
                         choices=["LEFT", "RIGHT"],
                         default="LEFT",
                         help="pop from the head (LEFT, the "
                              "default) or the tail (RIGHT)")
    p_lmove.add_argument("whereto", nargs="?",
                         choices=["LEFT", "RIGHT"],
                         default="LEFT",
                         help="push onto the head (LEFT, the "
                              "default) or the tail (RIGHT)")
    p_lmove.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_lmove.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    p_blmove = sub.add_parser(
        "blmove",
        help="blocking move of one element from the list "
             "at source to the list at destination, waiting "
             "up to TIMEOUT seconds (0 waits up to the "
             "server cap) for an element to arrive on the "
             "source; prints the element, or (nil) when "
             "the wait expires; WHEREFROM and WHERETO are "
             "LEFT or RIGHT (default LEFT); taking the "
             "source's last element deletes the source")
    p_blmove.add_argument("block_timeout", type=float,
                          metavar="timeout",
                          help="seconds to wait (0 = server cap)")
    p_blmove.add_argument("key", help="source key")
    p_blmove.add_argument("destination",
                          help="destination key")
    p_blmove.add_argument("wherefrom", nargs="?",
                          choices=["LEFT", "RIGHT"],
                          default="LEFT",
                          help="pop from the head (LEFT, the "
                               "default) or the tail (RIGHT)")
    p_blmove.add_argument("whereto", nargs="?",
                          choices=["LEFT", "RIGHT"],
                          default="LEFT",
                          help="push onto the head (LEFT, the "
                               "default) or the tail (RIGHT)")
    p_blmove.add_argument("--client-id", default=None,
                          help="session id for at-most-once writes: a retry "
                               "with the same client id + request id returns "
                               "the first attempt's result instead of writing "
                               "twice")
    p_blmove.add_argument("--request-id", default=None,
                          help="id of this write within the client session")
    p_llen = sub.add_parser(
        "llen",
        help="print the number of elements in the list at key "
             "(0 when the key does not exist)")
    p_llen.add_argument("key")
    p_sadd = sub.add_parser(
        "sadd",
        help="add members to the set at key and print how many "
             "were newly added; a missing key is created")
    p_sadd.add_argument("key")
    p_sadd.add_argument("members", nargs="+",
                        help="members to add (at most 1000)")
    p_sadd.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_sadd.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_smembers = sub.add_parser(
        "smembers",
        help="print every member of the set at key, sorted, as "
             "a JSON list ([] when the key does not exist)")
    p_smembers.add_argument("key")
    p_srem = sub.add_parser(
        "srem",
        help="remove members from the set at key and print how "
             "many were present; removing the last deletes it")
    p_srem.add_argument("key")
    p_srem.add_argument("members", nargs="+",
                        help="members to remove (at most 1000)")
    p_srem.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_srem.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_scard = sub.add_parser(
        "scard",
        help="print the size of the set at key "
             "(0 when the key does not exist)")
    p_scard.add_argument("key")
    p_sismember = sub.add_parser(
        "sismember",
        help="print 1 when member is in the set at key, else 0")
    p_sismember.add_argument("key")
    p_sismember.add_argument("member")
    for _op, _help in (
            ("sinter", "print the members present in every set "
                       "at the keys, sorted, as a JSON list"),
            ("sunion", "print the members present in any set "
                       "at the keys, sorted, as a JSON list"),
            ("sdiff", "print the members of the first set held "
                      "by no later set, sorted, as a JSON list")):
        _p = sub.add_parser(_op, help=_help)
        _p.add_argument("keys", nargs="+",
                        help="source keys (at most 1000; a "
                             "missing key counts as empty)")
    for _op, _help in (
            ("sinterstore", "store the members present in every "
                            "set at KEYS at the destination key "
                            "and print how many were stored; an "
                            "empty result deletes it"),
            ("sunionstore", "store the members present in any "
                            "set at KEYS at the destination key "
                            "and print how many were stored; an "
                            "empty result deletes it"),
            ("sdiffstore", "store the members of the first set "
                           "at KEYS held by no later set at the "
                           "destination key and print how many "
                           "were stored; an empty result "
                           "deletes it")):
        _p = sub.add_parser(_op, help=_help)
        _p.add_argument("key", help="destination key")
        _p.add_argument("keys", nargs="+",
                        help="source keys (at most 1000; a "
                             "missing key counts as empty)")
        _p.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
        _p.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_spop = sub.add_parser(
        "spop",
        help="remove and print a random member of the set at "
             "key ((nil) when the key does not exist); with a "
             "count, remove and print up to that many distinct "
             "members as a JSON list; popping the last member "
             "deletes the key")
    p_spop.add_argument("key")
    p_spop.add_argument("count", nargs="?", type=int, default=None,
                        help="how many members to pop "
                             "(0 or more)")
    p_spop.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_spop.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_smove = sub.add_parser(
        "smove",
        help="move member from the set at source to the set "
             "at destination and print 1 when it moved, 0 "
             "when the source does not hold it; removing the "
             "source's last member deletes the source")
    p_smove.add_argument("key", help="source key")
    p_smove.add_argument("destination", help="destination key")
    p_smove.add_argument("member")
    p_smove.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_smove.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_srandmember = sub.add_parser(
        "srandmember",
        help="print a random member of the set at key without "
             "removing it, or with a count a list of random "
             "members (a positive count draws distinct members, "
             "a negative count draws with replacement)")
    p_srandmember.add_argument("key")
    p_srandmember.add_argument("count", nargs="?", type=int,
                               default=None,
                               help="how many members to draw "
                                    "(default: one member, printed "
                                    "bare)")
    p_rpop = sub.add_parser(
        "rpop",
        help="remove and print the tail element of the list at "
             "key ((nil) when the key does not exist); with a "
             "count, remove and print up to that many tail "
             "elements, tail first, as a JSON list; popping the "
             "last element deletes the key")
    p_rpop.add_argument("key")
    p_rpop.add_argument("count", nargs="?", type=int, default=None,
                        help="how many tail elements to pop "
                             "(0 or more)")
    p_rpop.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_rpop.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_lindex = sub.add_parser(
        "lindex",
        help="print the element at index in the list at key "
             "(0 is the head, -1 the tail; (nil) when the key "
             "does not exist or the index is out of range)")
    p_lindex.add_argument("key")
    p_lindex.add_argument("index", type=int)
    p_lpos = sub.add_parser(
        "lpos",
        help="print the index of element in the list at key "
             "(--rank N names the first match to return, "
             "negative searching from the tail; --count N "
             "prints up to that many indexes as a JSON list, "
             "0 for all; --maxlen N caps the comparisons, "
             "0 scans the whole list; (nil) when the key does "
             "not exist or nothing matches)")
    p_lpos.add_argument("key")
    p_lpos.add_argument("element")
    p_lpos.add_argument("--rank", type=int, default=1,
                        help="rank of the first match to return "
                             "(non-zero; negative searches from "
                             "the tail)")
    p_lpos.add_argument("--count", type=int, default=None,
                        help="how many matching indexes to "
                             "return as a JSON list (0 for all)")
    p_lpos.add_argument("--maxlen", type=int, default=0,
                        help="compare at most this many elements "
                             "(0 scans the whole list)")

    p_lrem = sub.add_parser(
        "lrem",
        help="remove occurrences of element from the list at "
             "key and print how many were removed (count > 0 "
             "scans from the head, < 0 from the tail, 0 "
             "removes all); removing the last element deletes "
             "the key")
    p_lrem.add_argument("key")
    p_lrem.add_argument("count", type=int)
    p_lrem.add_argument("element")
    p_lrem.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_lrem.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_lset = sub.add_parser(
        "lset",
        help="replace the element at index in the list at key "
             "(0 is the head, -1 the tail) and print OK")
    p_lset.add_argument("key")
    p_lset.add_argument("index", type=int)
    p_lset.add_argument("element")
    p_lset.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_lset.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_ltrim = sub.add_parser(
        "ltrim",
        help="keep only the inclusive start..stop slice of the "
             "list at key (negative indexes count back from "
             "the tail, out-of-range indexes clamp) and print "
             "OK; trimming everything deletes the key")
    p_ltrim.add_argument("key")
    p_ltrim.add_argument("start", type=int)
    p_ltrim.add_argument("stop", type=int)
    p_ltrim.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_ltrim.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_linsert = sub.add_parser(
        "linsert",
        help="insert element BEFORE or AFTER the first "
             "occurrence of pivot in the list at key and print "
             "the length after inserting (0 for a missing key, "
             "-1 when the pivot is not in the list)")
    p_linsert.add_argument("key")
    p_linsert.add_argument("position", type=str.upper,
                           choices=("BEFORE", "AFTER"))
    p_linsert.add_argument("pivot")
    p_linsert.add_argument("element")
    p_linsert.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_linsert.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_hget = sub.add_parser(
        "hget",
        help="print the value of field in the hash at key (or (nil) "
             "when the key does not exist or the field is not set)")
    p_hget.add_argument("key")
    p_hget.add_argument("field")
    p_hdel = sub.add_parser(
        "hdel",
        help="delete fields from the hash at key and print the number "
             "of fields actually removed; removing the last field "
             "deletes the key")
    p_hdel.add_argument("key")
    p_hdel.add_argument("fields", nargs="+",
                        help="fields to delete: f1 f2 ... "
                             "(at most 1000 fields)")
    p_hdel.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_hdel.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_hgetall = sub.add_parser(
        "hgetall",
        help="print every field and value in the hash at key as JSON "
             "({} when the key does not exist)")
    p_hgetall.add_argument("key")
    p_hlen = sub.add_parser(
        "hlen",
        help="print the number of fields in the hash at key "
             "(0 when the key does not exist)")
    p_hlen.add_argument("key")
    p_hexists = sub.add_parser(
        "hexists",
        help="print 1 when field is set in the hash at key, 0 when "
             "the key does not exist or the field is not set")
    p_hexists.add_argument("key")
    p_hexists.add_argument("field")
    p_hkeys = sub.add_parser(
        "hkeys",
        help="print every field name in the hash at key as JSON "
             "([] when the key does not exist)")
    p_hkeys.add_argument("key")
    p_hvals = sub.add_parser(
        "hvals",
        help="print every field value in the hash at key as JSON, "
             "in sorted field order ([] when the key does not "
             "exist)")
    p_hvals.add_argument("key")
    p_hmget = sub.add_parser(
        "hmget",
        help="print the values of fields in the hash at key as "
             "JSON, aligned with the requested fields (null per "
             "missing field, all null when the key does not "
             "exist)")
    p_hmget.add_argument("key")
    p_hmget.add_argument("fields", nargs="+",
                         help="fields to read: f1 f2 ... "
                              "(at most 1000 fields)")
    p_hscan = sub.add_parser(
        "hscan",
        help="print one page of the hash at key as JSON "
             "({\"cursor\": next, \"pairs\": [[field, value], ...]}): "
             "start at cursor 0 and pass each reply's cursor back "
             "until it answers 0")
    p_hscan.add_argument("key")
    p_hscan.add_argument("cursor", type=int,
                         help="offset into the sorted field list to "
                              "resume from (0 starts the scan)")
    p_hscan.add_argument("--match",
                         help="glob pattern to filter field names "
                              "(*, ?, [abc])")
    p_hscan.add_argument("--count", type=int, default=10,
                         help="fields examined per page "
                              "(default 10, at most 1000)")
    p_zadd = sub.add_parser(
        "zadd",
        help="add members with scores to the sorted set at key and "
             "print the number of members that did not exist "
             "before; a missing key is created as an empty "
             "sorted set")
    p_zadd.add_argument("key")
    p_zadd.add_argument("pairs", nargs="+",
                        help="member score pairs: m1 1.5 m2 2 ... "
                             "(at most 1000 pairs)")
    p_zadd.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zadd.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zrem = sub.add_parser(
        "zrem",
        help="delete members from the sorted set at key and print "
             "the number of members actually removed; removing "
             "the last member deletes the key")
    p_zrem.add_argument("key")
    p_zrem.add_argument("members", nargs="+",
                        help="members to delete: m1 m2 ... "
                             "(at most 1000 members)")
    p_zrem.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zrem.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zrange = sub.add_parser(
        "zrange",
        help="print the members of the sorted set at key in a "
             "range as JSON ([] when the key does not exist or "
             "the range is empty): by rank by default (start / "
             "stop indexes into score order), --byscore for a "
             "score range, --bylex for a lex range, --rev to "
             "read in reverse (bounds then ride max first, "
             "like Redis), --limit OFFSET COUNT with --byscore "
             "/ --bylex, --withscores for [member, score] pairs "
             "(not with --bylex); bounds left out mean the "
             "whole range")
    p_zrange.add_argument("key")
    p_zrange.add_argument("start", nargs="?", default=None,
                          help="first bound: a rank index "
                               "(negative counts back from the "
                               "end), a score bound with "
                               "--byscore (\"-inf\", \"(N\" "
                               "excludes N), or a lex bound "
                               "with --bylex (\"-\", \"[name\", "
                               "\"(name\" excludes it); with "
                               "--rev it is the high bound")
    p_zrange.add_argument("stop", nargs="?", default=None,
                          help="last bound, same forms as start; "
                               "with --rev it is the low bound")
    p_zrange.add_argument("--byscore", action="store_true",
                          help="start / stop are score bounds")
    p_zrange.add_argument("--bylex", action="store_true",
                          help="start / stop are lex bounds")
    p_zrange.add_argument("--rev", action="store_true",
                          help="read in reverse order")
    p_zrange.add_argument("--limit", nargs=2, type=int,
                          metavar=("OFFSET", "COUNT"),
                          help="return at most COUNT members "
                               "starting at OFFSET (a negative "
                               "COUNT means no cap); only with "
                               "--byscore / --bylex")
    p_zrange.add_argument("--withscores", action="store_true",
                          help="print [member, score] pairs instead of "
                               "bare member names (not with "
                               "--bylex)")
    p_zrevrange = sub.add_parser(
        "zrevrange",
        help="print the members of the sorted set at key from start "
             "to stop inclusive, in reverse score order — highest "
             "score first — as JSON ([] when the key does not "
             "exist or the range is empty)")
    p_zrevrange.add_argument("key")
    p_zrevrange.add_argument("start", type=int, nargs="?", default=0,
                             help="first index, 0-based, negative counts "
                                  "back from the end of the reversed "
                                  "order (default 0)")
    p_zrevrange.add_argument("stop", type=int, nargs="?", default=-1,
                             help="last index inclusive, 0-based, negative "
                                  "counts back from the end of the "
                                  "reversed order (default -1)")
    p_zrevrange.add_argument("--withscores", action="store_true",
                             help="print [member, score] pairs instead of "
                                  "bare member names")
    p_zscore = sub.add_parser(
        "zscore",
        help="print the score of member in the sorted set at key (or "
             "(nil) when the key does not exist or the member is "
             "not in the set)")
    p_zscore.add_argument("key")
    p_zscore.add_argument("member")
    p_zrank = sub.add_parser(
        "zrank",
        help="print the 0-based rank of member in the sorted set at "
             "key, in score order (or (nil) when the key does not "
             "exist or the member is not in the set); --withscore "
             "prints the [rank, score] pair as JSON instead")
    p_zrank.add_argument("key")
    p_zrank.add_argument("member")
    p_zrank.add_argument("--withscore", action="store_true",
                         help="print [rank, score] as JSON instead "
                              "of the bare rank")
    p_zrevrank = sub.add_parser(
        "zrevrank",
        help="print the 0-based rank of member in the sorted set at "
             "key, in reverse score order — highest score first "
             "(or (nil) when the key does not exist or the member "
             "is not in the set); --withscore prints the "
             "[rank, score] pair as JSON instead")
    p_zrevrank.add_argument("key")
    p_zrevrank.add_argument("member")
    p_zrevrank.add_argument("--withscore", action="store_true",
                            help="print [rank, score] as JSON "
                                 "instead of the bare rank")
    p_zcard = sub.add_parser(
        "zcard",
        help="print the number of members in the sorted set at key "
             "(0 when the key does not exist)")
    p_zcard.add_argument("key")
    p_zrangebyscore = sub.add_parser(
        "zrangebyscore",
        help="print the members of the sorted set at key whose "
             "scores fall in [min, max], in score order, as JSON "
             "([] when the key does not exist or the range matches "
             "nothing)")
    p_zrangebyscore.add_argument("key")
    p_zrangebyscore.add_argument("min",
                                 help="lowest score, a number or "
                                      "\"-inf\"; \"(N\" excludes N")
    p_zrangebyscore.add_argument("max",
                                 help="highest score, a number or "
                                      "\"+inf\"; \"(N\" excludes N")
    p_zrangebyscore.add_argument("--withscores", action="store_true",
                                 help="print [member, score] pairs "
                                      "instead of bare member names")
    p_zrangebyscore.add_argument("--limit", nargs=2, type=int,
                                 metavar=("OFFSET", "COUNT"),
                                 help="return at most COUNT members "
                                      "starting at OFFSET (a negative "
                                      "COUNT means no cap)")
    p_zrevrangebyscore = sub.add_parser(
        "zrevrangebyscore",
        help="print the members of the sorted set at key whose "
             "scores fall in [min, max], highest score first, as "
             "JSON ([] when the key does not exist or the range "
             "matches nothing)")
    p_zrevrangebyscore.add_argument("key")
    p_zrevrangebyscore.add_argument("max",
                                    help="highest score, a number or "
                                         "\"+inf\"; \"(N\" excludes N")
    p_zrevrangebyscore.add_argument("min",
                                    help="lowest score, a number or "
                                         "\"-inf\"; \"(N\" excludes N")
    p_zrevrangebyscore.add_argument("--withscores", action="store_true",
                                    help="print [member, score] pairs "
                                         "instead of bare member names")
    p_zrevrangebyscore.add_argument("--limit", nargs=2, type=int,
                                    metavar=("OFFSET", "COUNT"),
                                    help="return at most COUNT members "
                                         "starting at OFFSET (a negative "
                                         "COUNT means no cap)")
    p_zcount = sub.add_parser(
        "zcount",
        help="print the number of members of the sorted set at key "
             "whose scores fall in [min, max] (0 when the key does "
             "not exist or the range matches nothing)")
    p_zcount.add_argument("key")
    p_zcount.add_argument("min",
                          help="lowest score, a number or \"-inf\"; "
                               "\"(N\" excludes N")
    p_zcount.add_argument("max",
                          help="highest score, a number or \"+inf\"; "
                               "\"(N\" excludes N")
    p_zmscore = sub.add_parser(
        "zmscore",
        help="print the scores of the named members of the sorted "
             "set at key, in request order, as JSON (null where a "
             "member is not in the set, all null when the key does "
             "not exist)")
    p_zmscore.add_argument("key")
    p_zmscore.add_argument("members", nargs="+",
                           help="member names, at least one")
    p_zrangebylex = sub.add_parser(
        "zrangebylex",
        help="print the members of the sorted set at key whose "
             "names fall in [min, max], in lexicographic order, as "
             "JSON ([] when the key does not exist or the range "
             "matches nothing)")
    p_zrangebylex.add_argument("key")
    p_zrangebylex.add_argument("min",
                               help="lowest name, \"-\" for the "
                                    "lowest there is; \"[name\" "
                                    "includes it, \"(name\" excludes it")
    p_zrangebylex.add_argument("max",
                               help="highest name, \"+\" for the "
                                    "highest there is; \"[name\" "
                                    "includes it, \"(name\" excludes it")
    p_zrangebylex.add_argument("--limit", nargs=2, type=int,
                               metavar=("OFFSET", "COUNT"),
                               help="return at most COUNT members "
                                    "starting at OFFSET (a negative "
                                    "COUNT means no cap)")
    p_zrevrangebylex = sub.add_parser(
        "zrevrangebylex",
        help="print the members of the sorted set at key whose "
             "names fall in [min, max], in reverse lexicographic "
             "order, as JSON ([] when the key does not exist or "
             "the range matches nothing)")
    p_zrevrangebylex.add_argument("key")
    p_zrevrangebylex.add_argument("max",
                                  help="highest name, \"+\" for the "
                                       "highest there is; \"[name\" "
                                       "includes it, \"(name\" "
                                       "excludes it")
    p_zrevrangebylex.add_argument("min",
                                  help="lowest name, \"-\" for the "
                                       "lowest there is; \"[name\" "
                                       "includes it, \"(name\" "
                                       "excludes it")
    p_zrevrangebylex.add_argument("--limit", nargs=2, type=int,
                                  metavar=("OFFSET", "COUNT"),
                                  help="return at most COUNT members "
                                       "starting at OFFSET from the "
                                       "highest end (a negative "
                                       "COUNT means no cap)")
    p_zlexcount = sub.add_parser(
        "zlexcount",
        help="print the number of members of the sorted set at "
             "key whose names fall in [min, max] (0 when the key "
             "does not exist or the range matches nothing)")
    p_zlexcount.add_argument("key")
    p_zlexcount.add_argument("min",
                             help="lowest name, \"-\" for the "
                                  "lowest there is; \"[name\" "
                                  "includes it, \"(name\" excludes it")
    p_zlexcount.add_argument("max",
                             help="highest name, \"+\" for the "
                                  "highest there is; \"[name\" "
                                  "includes it, \"(name\" excludes it")
    p_zrandmember = sub.add_parser(
        "zrandmember",
        help="print a random member of the sorted set at key, or "
             "with a count a list of random members (a positive "
             "count draws distinct members, a negative count "
             "draws with replacement); --withscores prints "
             "[member, score] pairs")
    p_zrandmember.add_argument("key")
    p_zrandmember.add_argument("count", nargs="?", type=int,
                               default=None,
                               help="how many members to draw "
                                    "(default: one member, printed "
                                    "bare)")
    p_zrandmember.add_argument("--withscores", action="store_true",
                               help="print each drawn member with "
                                    "its score (needs a count)")
    p_zscan = sub.add_parser(
        "zscan",
        help="print one page of the sorted set at key as JSON "
             "({\"cursor\": next, \"pairs\": [[member, score], ...]}): "
             "start at cursor 0 and pass each reply's cursor back "
             "until it answers 0")
    p_zscan.add_argument("key")
    p_zscan.add_argument("cursor", type=int,
                         help="offset into the score-ordered member "
                              "list to resume from (0 starts the scan)")
    p_zscan.add_argument("--match",
                         help="glob pattern to filter member names "
                              "(*, ?, [abc])")
    p_zscan.add_argument("--count", type=int, default=10,
                         help="members examined per page "
                              "(default 10, at most 1000)")
    p_zunionstore = sub.add_parser(
        "zunionstore",
        help="store the union of the sorted sets at KEYS at the "
             "destination key and print the number of members in "
             "the stored set; a missing source counts as an empty "
             "set, and an empty result deletes the destination")
    p_zunionstore.add_argument("key",
                               help="destination key")
    p_zunionstore.add_argument("keys", nargs="+",
                               help="source keys: k1 k2 ... "
                                    "(at most 1000 keys)")
    p_zunionstore.add_argument("--weights", nargs="+", type=float,
                               default=None, metavar="WEIGHT",
                               help="one weight per source key, "
                                    "multiplying its scores "
                                    "(default 1 each)")
    p_zunionstore.add_argument("--aggregate",
                               choices=["SUM", "MIN", "MAX"],
                               default="SUM",
                               help="how to combine a member's "
                                    "scores across sources "
                                    "(default SUM)")
    p_zunionstore.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zunionstore.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zinterstore = sub.add_parser(
        "zinterstore",
        help="store the intersection of the sorted sets at KEYS at "
             "the destination key and print the number of members "
             "in the stored set; only a member present in every "
             "source is kept, a missing source counts as an empty "
             "set, and an empty result deletes the destination")
    p_zinterstore.add_argument("key",
                               help="destination key")
    p_zinterstore.add_argument("keys", nargs="+",
                               help="source keys: k1 k2 ... "
                                    "(at most 1000 keys)")
    p_zinterstore.add_argument("--weights", nargs="+", type=float,
                               default=None, metavar="WEIGHT",
                               help="one weight per source key, "
                                    "multiplying its scores "
                                    "(default 1 each)")
    p_zinterstore.add_argument("--aggregate",
                               choices=["SUM", "MIN", "MAX"],
                               default="SUM",
                               help="how to combine a member's "
                                    "scores across sources "
                                    "(default SUM)")
    p_zinterstore.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zinterstore.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zrangestore = sub.add_parser(
        "zrangestore",
        help="store a range of the sorted set at SRC at the "
             "destination key and print the number of members in "
             "the stored set; members keep their scores, a missing "
             "source counts as an empty set, and an empty result "
             "deletes the destination")
    p_zrangestore.add_argument("key",
                               help="destination key")
    p_zrangestore.add_argument("src",
                               help="source key")
    p_zrangestore.add_argument("min", nargs="?", default=None,
                               help="lowest rank / score / member "
                                    "in the range (default the start "
                                    "of the set)")
    p_zrangestore.add_argument("max", nargs="?", default=None,
                               help="highest rank / score / member "
                                    "in the range (default the end "
                                    "of the set)")
    p_zrangestore.add_argument("--by",
                               choices=["RANK", "SCORE", "LEX"],
                               default="RANK",
                               help="how to read min and max: rank "
                                    "indexes (default), score bounds, "
                                    "or member-name bounds")
    p_zrangestore.add_argument("--rev", action="store_true",
                               help="take the range in reverse order "
                                    "before LIMIT applies, so a LIMIT "
                                    "takes the highest-scored members "
                                    "first; the bounds keep their low "
                                    "/ high meaning")
    p_zrangestore.add_argument("--limit", nargs=2, type=int,
                               default=None, metavar=("OFFSET",
                                                      "COUNT"),
                               help="skip OFFSET members of the range "
                                    "and store at most COUNT "
                                    "(a negative COUNT means no cap)")
    p_zrangestore.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zrangestore.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zdiffstore = sub.add_parser(
        "zdiffstore",
        help="store the difference of the sorted sets at KEYS at "
             "the destination key and print the number of members "
             "in the stored set; a member of the first source is "
             "kept only when no later source holds it, a missing "
             "source counts as an empty set, and an empty result "
             "deletes the destination")
    p_zdiffstore.add_argument("key",
                              help="destination key")
    p_zdiffstore.add_argument("keys", nargs="+",
                              help="source keys: k1 k2 ... "
                                   "(at most 1000 keys)")
    p_zdiffstore.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zdiffstore.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zdiff = sub.add_parser(
        "zdiff",
        help="print the members of the first sorted set held by "
             "no later source, in score order, as JSON ([] when "
             "the first source does not exist or nothing survives "
             "the difference; a missing source counts as an empty "
             "set)")
    p_zdiff.add_argument("keys", nargs="+",
                         help="source keys: k1 k2 ... "
                              "(at most 1000 keys)")
    p_zdiff.add_argument("--withscores", action="store_true",
                         help="print [member, score] pairs instead "
                              "of bare member names")
    for _op, _help in (
            ("zunion",
             "print the union of the sorted sets at KEYS, in "
             "score order, as JSON ([] when no source holds a "
             "member; a missing source counts as an empty set)"),
            ("zinter",
             "print the intersection of the sorted sets at "
             "KEYS — only members present in every source — in "
             "score order, as JSON ([] when nothing is in every "
             "source; a missing source counts as an empty set)")):
        _p = sub.add_parser(_op, help=_help)
        _p.add_argument("keys", nargs="+",
                        help="source keys: k1 k2 ... "
                             "(at most 1000 keys)")
        _p.add_argument("--weights", nargs="+", type=float,
                        default=None, metavar="WEIGHT",
                        help="one weight per source key, "
                             "multiplying its scores "
                             "(default 1 each)")
        _p.add_argument("--aggregate",
                        choices=["SUM", "MIN", "MAX"],
                        default="SUM",
                        help="how to combine a member's scores "
                             "across sources (default SUM)")
        _p.add_argument("--withscores", action="store_true",
                        help="print [member, score] pairs "
                             "instead of bare member names")
    p_zintercard = sub.add_parser(
        "zintercard",
        help="print how many members are present in every "
             "sorted set at KEYS (0 when any source does not "
             "exist or nothing is in every source; a missing "
             "source counts as an empty set)")
    p_zintercard.add_argument("keys", nargs="+",
                              help="source keys: k1 k2 ... "
                                   "(at most 1000 keys)")
    p_zintercard.add_argument("--limit", type=int, default=0,
                              help="stop counting at this "
                                   "cardinality and print it "
                                   "(0, the default, means no "
                                   "limit)")
    p_zremrangebyscore = sub.add_parser(
        "zremrangebyscore",
        help="delete the members of the sorted set at key whose "
             "scores fall in [min, max] and print the number of "
             "members actually removed; removing the last member "
             "deletes the key")
    p_zremrangebyscore.add_argument("key")
    p_zremrangebyscore.add_argument("min",
                                    help="lowest score, a number or "
                                         "\"-inf\"; \"(N\" excludes N")
    p_zremrangebyscore.add_argument("max",
                                    help="highest score, a number or "
                                         "\"+inf\"; \"(N\" excludes N")
    p_zremrangebyscore.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zremrangebyscore.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zremrangebyrank = sub.add_parser(
        "zremrangebyrank",
        help="delete the members of the sorted set at key from "
             "start to stop inclusive, in score order, and print "
             "the number of members actually removed; removing "
             "the last member deletes the key")
    p_zremrangebyrank.add_argument("key")
    p_zremrangebyrank.add_argument("start", type=int, nargs="?",
                                   default=0,
                                   help="first rank, 0-based, negative "
                                        "counts back from the end "
                                        "(default 0)")
    p_zremrangebyrank.add_argument("stop", type=int, nargs="?",
                                   default=-1,
                                   help="last rank inclusive, 0-based, "
                                        "negative counts back from the "
                                        "end (default -1)")
    p_zremrangebyrank.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zremrangebyrank.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zremrangebylex = sub.add_parser(
        "zremrangebylex",
        help="delete the members of the sorted set at key whose "
             "names fall in [min, max] and print the number of "
             "members actually removed; removing the last member "
             "deletes the key")
    p_zremrangebylex.add_argument("key")
    p_zremrangebylex.add_argument("min", nargs="?", default="-",
                                  help="lowest member name, a bound "
                                       "string: \"-\" for the lowest, "
                                       "\"[name\" includes name, "
                                       "\"(name\" excludes it")
    p_zremrangebylex.add_argument("max", nargs="?", default="+",
                                  help="highest member name, a bound "
                                       "string: \"+\" for the highest, "
                                       "\"[name\" includes name, "
                                       "\"(name\" excludes it")
    p_zremrangebylex.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zremrangebylex.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zincrby = sub.add_parser(
        "zincrby",
        help="add INCREMENT (default 1.0) to MEMBER's score in the "
             "sorted set at key and print the member's new score; "
             "a missing key is created as an empty sorted set and "
             "a missing member starts at 0")
    p_zincrby.add_argument("key")
    p_zincrby.add_argument("member")
    p_zincrby.add_argument("increment", type=float, nargs="?",
                           default=1.0,
                           help="amount to add to the member's score "
                                "(default 1.0)")
    p_zincrby.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zincrby.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zpopmin = sub.add_parser(
        "zpopmin",
        help="remove and return the lowest-scored members of the "
             "sorted set at key as [member, score] pairs (at most "
             "COUNT of them, default 1); popping the last member "
             "deletes the key")
    p_zpopmin.add_argument("key")
    p_zpopmin.add_argument("count", type=int, nargs="?", default=1,
                           help="how many members to pop (default 1)")
    p_zpopmin.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zpopmin.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zpopmax = sub.add_parser(
        "zpopmax",
        help="remove and return the highest-scored members of the "
             "sorted set at key as [member, score] pairs (at most "
             "COUNT of them, default 1); popping the last member "
             "deletes the key")
    p_zpopmax.add_argument("key")
    p_zpopmax.add_argument("count", type=int, nargs="?", default=1,
                           help="how many members to pop (default 1)")
    p_zpopmax.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zpopmax.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_zmpop = sub.add_parser(
        "zmpop",
        help="pop members from the first non-empty sorted set "
             "among KEYS (missing keys are skipped) and print "
             "[key, [[member, score], ...]] as JSON, or (nil) "
             "when every key is missing; popping the last "
             "member deletes that key")
    p_zmpop.add_argument("keys", nargs="+",
                         help="candidate keys in order: k1 k2 ... "
                              "(at most 1000 keys)")
    p_zmpop.add_argument("--where", choices=["MIN", "MAX"],
                         default="MIN",
                         help="pop the lowest-scored members "
                              "(MIN, the default) or the "
                              "highest-scored (MAX)")
    p_zmpop.add_argument("--count", type=int, default=1,
                         help="how many members to pop "
                              "(default 1)")
    p_zmpop.add_argument("--client-id", default=None,
                        help="session id for at-most-once writes: a retry "
                             "with the same client id + request id returns "
                             "the first attempt's result instead of writing "
                             "twice")
    p_zmpop.add_argument("--request-id", default=None,
                        help="id of this write within the client session")
    p_bzmpop = sub.add_parser(
        "bzmpop",
        help="blocking pop from the first non-empty sorted set "
             "among KEYS, waiting up to TIMEOUT seconds (0 waits "
             "up to the server cap) for a member to arrive; "
             "prints [key, [[member, score], ...]] as JSON, or "
             "(nil) when the wait expires")
    p_bzmpop.add_argument("block_timeout", type=float,
                          metavar="timeout",
                          help="seconds to wait (0 = server cap)")
    p_bzmpop.add_argument("keys", nargs="+",
                          help="candidate keys in order: k1 k2 ... "
                               "(at most 1000 keys)")
    p_bzmpop.add_argument("--where", choices=["MIN", "MAX"],
                          default="MIN",
                          help="pop the lowest-scored members "
                               "(MIN, the default) or the "
                               "highest-scored (MAX)")
    p_bzmpop.add_argument("--count", type=int, default=1,
                          help="how many members to pop "
                               "(default 1)")
    p_bzmpop.add_argument("--client-id", default=None,
                         help="session id for at-most-once writes: a retry "
                              "with the same client id + request id returns "
                              "the first attempt's result instead of writing "
                              "twice")
    p_bzmpop.add_argument("--request-id", default=None,
                         help="id of this write within the client session")
    for _bzpop_name, _bzpop_end in (("bzpopmin", "lowest"),
                                    ("bzpopmax", "highest")):
        p_bzpop = sub.add_parser(
            _bzpop_name,
            help=f"blocking pop of the {_bzpop_end}-scored member "
                 "of the first non-empty sorted set among KEYS, "
                 "waiting up to TIMEOUT seconds (0 waits up to "
                 "the server cap) for a member to arrive; prints "
                 "[key, member, score] as JSON, or (nil) when "
                 "the wait expires")
        p_bzpop.add_argument("block_timeout", type=float,
                             metavar="timeout",
                             help="seconds to wait (0 = server cap)")
        p_bzpop.add_argument("keys", nargs="+",
                             help="candidate keys in order: "
                                  "k1 k2 ... (at most 1000 keys)")
        p_bzpop.add_argument("--client-id", default=None,
                             help="session id for at-most-once "
                                  "writes: a retry with the same "
                                  "client id + request id returns "
                                  "the first attempt's result "
                                  "instead of writing twice")
        p_bzpop.add_argument("--request-id", default=None,
                             help="id of this write within the "
                                  "client session")
    p_add = sub.add_parser("add-server",
                           help="add a server to the cluster (Raft §6)")
    p_add.add_argument("server_id")
    p_add.add_argument("addr", help="the new server as host:port")
    p_add_learner = sub.add_parser(
        "add-learner",
        help="add a server as a non-voting learner: it catches up "
             "through replication and serves stale reads, but never "
             "votes, never stands for election, and never counts "
             "toward a quorum")
    p_add_learner.add_argument("server_id")
    p_add_learner.add_argument("addr", help="the new learner as host:port")
    p_remove_learner = sub.add_parser(
        "remove-learner",
        help="remove a learner from the cluster")
    p_remove_learner.add_argument("server_id")
    p_promote_learner = sub.add_parser(
        "promote-learner",
        help="promote a caught-up learner to a voter in one joint "
             "transition: no remove-learner and no second catch-up, "
             "the learner moves into the voting config atomically")
    p_promote_learner.add_argument("server_id")
    p_watch = sub.add_parser(
        "watch",
        help="long-poll for committed changes to a key (or key prefix): "
             "waits up to --timeout for the first change and prints "
             "each event as one JSON line; run again to keep watching")
    p_watch.add_argument("key")
    p_watch.add_argument("--prefix", action="store_true",
                         help="watch every key starting with KEY")
    p_watch.add_argument("--timeout", type=float, default=5.0,
                         help="seconds to wait for the first event "
                              "(default 5, max 25)")
    p_remove = sub.add_parser("remove-server",
                              help="remove a server from the cluster")
    p_remove.add_argument("server_id")
    p_ms = sub.add_parser(
        "membership-status",
        help="show the cluster membership as this node sees it: the "
             "current config, and any change in flight — which server, "
             "which phase, and whether its entries have committed")
    p_ms.add_argument("--json", action="store_true",
                      help="print the membership object as JSON "
                           "instead of the human-readable summary")
    # A zrange score bound of "-inf" (or "-infinity") looks like
    # an option to argparse, which would reject the exact bound
    # Redis spells that way: swap it for a placeholder no shell
    # argv can contain, parse, then swap it back below.
    argv = list(sys.argv[1:] if argv is None else argv)
    if "zrange" in argv:
        argv = ["\x00-inf" if tok in ("-inf", "-infinity")
                else tok for tok in argv]
    args = parser.parse_args(argv)
    if getattr(args, "op", None) == "zrange":
        for field in ("start", "stop"):
            raw = getattr(args, field, None)
            if isinstance(raw, str) and raw.startswith("\x00-"):
                setattr(args, field, raw[1:])
    # Subcommand names keep their hyphens (add-server), but the wire
    # protocol and the server use underscores (add_server): normalize
    # once here so every branch below can compare against the
    # underscored form.
    op = args.op.replace("-", "_")

    host, _, port = args.node.rpartition(":")
    if op == "watch":
        # A watch is a long-poll, not a client-protocol op: any node
        # serves it, so no redirect following, and the RPC timeout
        # must outlive the watch timeout or the client gives up first.
        resp = send_rpc(host, int(port),
                        {"type": "watch", "key": args.key,
                         "prefix": args.prefix, "timeout": args.timeout},
                        timeout=args.timeout + 5.0)
        if resp is None:
            print(f"error: node {args.node} did not answer",
                  file=sys.stderr)
            return 1
        if resp.get("status") == "error":
            print(f"error: {resp.get('error') or resp}", file=sys.stderr)
            return 1
        for event in resp.get("events") or []:
            print(json.dumps(event))
        return 0
    if op == "membership_status":
        # A status read, not a client-protocol op: any node serves
        # it, so no redirect following, and the answer is the node's
        # own view of the membership — which may lag the leader's
        # during a transition, by design.
        resp = membership_status((host, int(port)))
        if resp.get("status") == "error":
            print(f"error: {resp.get('error') or resp}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(resp.get("membership") or {},
                             sort_keys=True))
        else:
            for line in _format_membership_status(resp):
                print(line)
        return 0
    if op == "pipeline":
        # Many writes pipelined over one connection: one JSON op
        # per stdin line, one JSON response per stdout line, in
        # order. A line that is not JSON, or not an object, is
        # passed through as-is — Session.pipeline rejects it
        # client-side and its position comes back an error
        # response, so a bad line never aborts the batch.
        ops = []
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                ops.append(json.loads(line))
            except ValueError:
                ops.append(line)
        with Session((host, int(port)),
                     client_id=args.client_id) as session:
            for resp in session.pipeline(ops):
                print(json.dumps(resp))
        return 0
    msg: dict = {"type": "client", "op": op}
    if op in ("set", "get", "cas", "ttl", "pttl",
              "expiretime", "pexpiretime", "expire", "incr",
              "incrbyfloat",
              "setnx", "getset", "append", "strlen", "type", "object",
              "memory",
              "getdel", "rename", "renamenx", "copy", "dump", "sort",
              "sort_ro",
              "restore", "getex", "getrange", "setrange", "setbit", "getbit",
              "bitop", "bitcount",
              "pfadd", "pfcount", "hset", "hget", "hdel", "hgetall",
              "sadd", "smembers", "srem", "scard",
              "sismember", "spop", "srandmember", "smove",
              "sinterstore", "sunionstore",
              "sdiffstore",
              "lpush", "rpush", "lpop", "rpop", "lmove", "blmove", "lrem", "lset", "ltrim", "linsert",
              "lrange", "llen", "lindex", "lpos",
              "hlen", "hexists", "hkeys", "hvals", "hmget", "hscan",
              "geoadd", "geodist",
              "zadd", "zrem", "zremrangebyscore", "zremrangebyrank",
              "zremrangebylex",
              "zincrby", "zpopmin", "zpopmax",
              "zrange", "zrevrange", "zscore",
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
              "xgroup_create", "xreadgroup", "xack", "xclaim",
              "xautoclaim",
              "xpending",
              "xinfo",
              "xgroup_setid", "xgroup_destroy", "xgroup_delconsumer",
              "xgroup_createconsumer",
              "setex", "psetex", "expireat",
              "pexpireat", "pexpire", "persist"):
        msg["key"] = args.key
        if op == "object":
            msg["sub"] = args.sub.upper()
        if op == "memory":
            msg["sub"] = args.sub.upper()
            if args.sub in ("stats", "doctor"):
                if args.key is not None:
                    parser.error(
                        f"memory {args.sub} takes no key")
                if args.samples is not None:
                    parser.error(
                        f"memory {args.sub} takes no "
                        "--samples")
                del msg["key"]
            elif args.key is None:
                parser.error("memory usage takes a key")
            if args.samples is not None:
                msg["samples"] = args.samples
    elif op in ("mset", "msetnx"):
        if len(args.pairs) % 2:
            parser.error(f"{op} takes alternating keys and "
                         "values: k1 v1 k2 v2 ...")
        msg["pairs"] = [[args.pairs[i], args.pairs[i + 1]]
                        for i in range(0, len(args.pairs), 2)]
    elif op == "mget":
        msg["keys"] = args.keys
    elif op in ("exists", "touch", "unlink", "del"):
        msg["keys"] = args.keys
    elif op in ("sinter", "sunion", "sdiff"):
        msg["keys"] = args.keys
    elif op in ("zdiff", "zunion", "zinter"):
        msg["keys"] = args.keys
        msg["withscores"] = args.withscores
    elif op == "zintercard":
        msg["keys"] = args.keys
        msg["limit"] = args.limit
    elif op in ("zmpop", "lmpop"):
        msg["keys"] = args.keys
        msg["where"] = args.where
        msg["count"] = args.count
    elif op in ("bzmpop", "blmpop"):
        msg["keys"] = args.keys
        msg["timeout"] = args.block_timeout
        msg["where"] = args.where
        msg["count"] = args.count
    elif op in ("bzpopmin", "bzpopmax", "blpop", "brpop"):
        msg["keys"] = args.keys
        msg["timeout"] = args.block_timeout
    elif op in ("wait", "waitaof"):
        if op == "waitaof":
            msg["numlocal"] = args.numlocal
        msg["numreplicas"] = args.numreplicas
        msg["timeout_ms"] = args.timeout_ms
    elif op == "info":
        if args.sections:
            msg["sections"] = args.sections
    elif op == "latency":
        msg["sub"] = args.sub.upper()
        if args.events:
            if args.sub not in ("reset", "history", "graph"):
                parser.error(
                    f"latency {args.sub} takes no events")
            msg["events"] = args.events
    elif op in ("ping", "echo"):
        if args.message is not None:
            msg["message"] = args.message
    elif op == "scan":
        msg["cursor"] = args.cursor
        if args.match is not None:
            msg["match"] = args.match
        msg["count"] = args.count
        if args.key_type is not None:
            msg["key_type"] = args.key_type
    elif op == "keys":
        msg["prefix"] = args.prefix
        msg["limit"] = args.limit
        if args.start_after is not None:
            msg["start_after"] = args.start_after
    elif op == "add_server":
        msg["server_id"] = args.server_id
        ahost, _, aport = args.addr.rpartition(":")
        msg["addr"] = [ahost, int(aport)]
    elif op == "add_learner":
        msg["server_id"] = args.server_id
        ahost, _, aport = args.addr.rpartition(":")
        msg["addr"] = [ahost, int(aport)]
    elif op == "remove_server":
        msg["server_id"] = args.server_id
    elif op == "remove_learner":
        msg["server_id"] = args.server_id
    elif op == "promote_learner":
        msg["server_id"] = args.server_id
    if op == "set":
        msg["value"] = args.value
        if args.ttl_entries is not None:
            msg["ttl_entries"] = args.ttl_entries
        if args.nx:
            msg["nx"] = True
        if args.xx:
            msg["xx"] = True
        if args.keepttl:
            msg["keepttl"] = True
        if args.get:
            msg["get"] = True
        if args.ex is not None:
            msg["ex"] = args.ex
        if args.px is not None:
            msg["px"] = args.px
        if args.exat is not None:
            msg["exat"] = args.exat
        if args.pxat is not None:
            msg["pxat"] = args.pxat
    if op == "mset":
        if args.ttl_entries is not None:
            msg["ttl_entries"] = args.ttl_entries
    if op == "cas":
        msg["expected"] = args.expected
        msg["value"] = args.value
    if op == "expire":
        msg["ttl_entries"] = args.entries
        for field in ("nx", "xx", "gt", "lt"):
            if getattr(args, field):
                msg[field] = True
    if op == "setex":
        msg["value"] = args.value
        msg["seconds"] = args.seconds
    if op == "psetex":
        msg["value"] = args.value
        msg["milliseconds"] = args.milliseconds
    if op == "expireat":
        msg["timestamp"] = args.timestamp
        for field in ("nx", "xx", "gt", "lt"):
            if getattr(args, field):
                msg[field] = True
    if op == "pexpireat":
        msg["timestamp_ms"] = args.timestamp_ms
        for field in ("nx", "xx", "gt", "lt"):
            if getattr(args, field):
                msg[field] = True
    if op == "pexpire":
        msg["milliseconds"] = args.milliseconds
        for field in ("nx", "xx", "gt", "lt"):
            if getattr(args, field):
                msg[field] = True
    if op == "incr":
        msg["by"] = args.by
    if op == "incrbyfloat":
        msg["by"] = args.by
    if op == "setnx":
        msg["value"] = args.value
    if op == "getset":
        msg["value"] = args.value
    if op == "append":
        msg["value"] = args.value
    if op in ("rename", "renamenx", "copy"):
        msg["newkey"] = args.newkey
    if op == "copy" and args.replace:
        msg["replace"] = True
    if op in ("sort", "sort_ro"):
        if args.by is not None:
            msg["by"] = args.by
        if args.limit is not None:
            msg["limit_offset"], msg["limit_count"] = args.limit
        if args.get_patterns is not None:
            msg["get"] = args.get_patterns
        if args.desc:
            msg["desc"] = True
        if args.alpha:
            msg["alpha"] = True
        # sort-ro has no --store argument at all, so there
        # is nothing to forward: the CLI form cannot write.
        if op == "sort" and args.store is not None:
            msg["store"] = args.store
    if op == "restore":
        msg["ttl"] = args.ttl
        msg["serialized"] = args.serialized
        if args.replace:
            msg["replace"] = True
    if op == "getrange":
        msg["start"] = args.start
        msg["end"] = args.end
    if op == "getex":
        if args.ex is not None:
            msg["ex"] = args.ex
        if args.px is not None:
            msg["px"] = args.px
        if args.exat is not None:
            msg["exat"] = args.exat
        if args.pxat is not None:
            msg["pxat"] = args.pxat
        if args.persist:
            msg["persist"] = True
    if op == "setrange":
        msg["offset"] = args.offset
        msg["value"] = args.value
    if op == "setbit":
        msg["offset"] = args.offset
        msg["bit"] = args.bit
    if op == "getbit":
        msg["offset"] = args.offset
    if op == "bitcount":
        if args.start is not None:
            msg["start"] = args.start
        if args.end is not None:
            msg["end"] = args.end
        if args.mode is not None:
            msg["mode"] = args.mode
    if op == "bitop":
        msg["operation"] = args.operation
        msg["keys"] = args.keys
    if op == "geoadd":
        if len(args.triples) % 3:
            parser.error("geoadd takes longitude latitude member "
                         "triples: lon1 lat1 m1 lon2 lat2 m2 ...")
        members = []
        for i in range(0, len(args.triples), 3):
            try:
                lon = float(args.triples[i])
                lat = float(args.triples[i + 1])
            except ValueError:
                parser.error("geoadd longitude and latitude must be "
                             "numbers")
            members.append([lon, lat, args.triples[i + 2]])
        msg["members"] = members
    if op == "geodist":
        msg["member1"] = args.member1
        msg["member2"] = args.member2
        msg["unit"] = args.unit
    if op == "xadd":
        if len(args.pairs) % 2:
            parser.error("xadd takes alternating fields and values: "
                         "f1 v1 f2 v2 ...")
        msg["id"] = args.id
        msg["pairs"] = [[args.pairs[i], args.pairs[i + 1]]
                        for i in range(0, len(args.pairs), 2)]
        if args.nomkstream:
            msg["nomkstream"] = True
        if args.maxlen is not None and args.minid is not None:
            parser.error("xadd takes at most one inline trim: "
                         "--maxlen or --minid")
        if args.maxlen is not None:
            threshold = args.maxlen
            if threshold.startswith(("~", "=")):
                if threshold.startswith("~"):
                    msg["trim_approximate"] = True
                threshold = threshold[1:]
            try:
                msg["trim_threshold"] = int(threshold)
            except ValueError:
                parser.error("xadd --maxlen threshold must be a "
                             "non-negative integer")
            msg["trim_strategy"] = "MAXLEN"
        if args.minid is not None:
            threshold = args.minid
            if threshold.startswith(("~", "=")):
                if threshold.startswith("~"):
                    msg["trim_approximate"] = True
                threshold = threshold[1:]
            msg["trim_threshold"] = threshold
            msg["trim_strategy"] = "MINID"
        if args.trim_mode is not None:
            if (args.maxlen is None and args.minid is None):
                parser.error("xadd --trim-mode needs an inline "
                             "trim: --maxlen or --minid")
            msg["trim_mode"] = args.trim_mode
    if op == "xrange":
        msg["start"] = args.start
        msg["end"] = args.end
        if args.count is not None:
            msg["count"] = args.count
    if op == "xrevrange":
        msg["end"] = args.end
        msg["start"] = args.start
        if args.count is not None:
            msg["count"] = args.count
    if op == "xread":
        if len(args.streams) % 2:
            parser.error("xread takes key id pairs: k1 0-0 k2 $ ...")
        msg["keys"] = args.streams[0::2]
        msg["ids"] = args.streams[1::2]
        if args.count is not None:
            msg["count"] = args.count
        if args.block is not None:
            msg["block"] = args.block
    if op == "xtrim":
        threshold = args.threshold
        if threshold.startswith(("~", "=")):
            if threshold.startswith("~"):
                msg["approximate"] = True
            threshold = threshold[1:]
        elif args.approx:
            msg["approximate"] = True
        if args.strategy == "MAXLEN":
            try:
                msg["threshold"] = int(threshold)
            except ValueError:
                parser.error("xtrim MAXLEN threshold must be a "
                             "non-negative integer")
        else:
            msg["threshold"] = threshold
        msg["strategy"] = args.strategy
        if args.mode is not None:
            msg["mode"] = args.mode
    if op == "xdel":
        msg["ids"] = args.ids
    if op == "xgroup_create":
        msg["group"] = args.group
        msg["start_id"] = args.start_id
        if args.mkstream:
            msg["mkstream"] = True
        if args.entries_read is not None:
            msg["entries_read"] = args.entries_read
    if op == "xreadgroup":
        msg["group"] = args.group
        msg["consumer"] = args.consumer
        msg["id"] = args.id
        if args.count is not None:
            msg["count"] = args.count
        if args.noack:
            msg["noack"] = True
        if args.block is not None:
            msg["block"] = args.block
        if args.claim is not None:
            msg["claim_min_idle_ms"] = args.claim
    if op == "xreadgroup_multi":
        if len(args.streams) % 2:
            parser.error("xreadgroup-multi takes key id pairs: "
                         "k1 > k2 0 ...")
        msg["streams"] = [[args.streams[i], args.streams[i + 1]]
                          for i in range(0, len(args.streams), 2)]
        msg["group"] = args.group
        msg["consumer"] = args.consumer
        if args.count is not None:
            msg["count"] = args.count
        if args.noack:
            msg["noack"] = True
        if args.block is not None:
            msg["block"] = args.block
        if args.claim is not None:
            msg["claim_min_idle_ms"] = args.claim
    if op == "xack":
        msg["group"] = args.group
        msg["ids"] = args.ids
    if op == "xclaim":
        msg["group"] = args.group
        msg["consumer"] = args.consumer
        msg["min_idle_ms"] = args.min_idle_ms
        msg["ids"] = args.ids
        if args.justid:
            msg["justid"] = True
        if args.force:
            msg["force"] = True
        if args.retrycount is not None:
            msg["retrycount"] = args.retrycount
    if op == "xautoclaim":
        msg["group"] = args.group
        msg["consumer"] = args.consumer
        msg["min_idle_ms"] = args.min_idle_ms
        msg["start"] = args.start
        if args.count is not None:
            msg["count"] = args.count
        if args.justid:
            msg["justid"] = True
    if op == "xgroup_setid":
        msg["group"] = args.group
        msg["id"] = args.id
        if args.entries_read is not None:
            msg["entries_read"] = args.entries_read
    if op == "xgroup_destroy":
        msg["group"] = args.group
    if op == "xgroup_delconsumer":
        msg["group"] = args.group
        msg["consumer"] = args.consumer
    if op == "xgroup_createconsumer":
        msg["group"] = args.group
        msg["consumer"] = args.consumer
    if op == "xpending":
        msg["group"] = args.group
        if args.start is not None:
            # Per-entry form: a start bound turns the summary
            # into the list of individual pending entries.
            msg["op"] = "xpending_entries"
            msg["start"] = args.start
            msg["end"] = args.end if args.end is not None else "+"
            if args.count is not None:
                msg["count"] = args.count
            if args.consumer is not None:
                msg["consumer"] = args.consumer
            if args.idle is not None:
                msg["min_idle_ms"] = args.idle
    if op == "xinfo":
        msg["sub"] = args.sub
        if args.sub == "CONSUMERS":
            if args.group is None:
                parser.error("xinfo CONSUMERS takes a group")
            msg["group"] = args.group
        if args.sub == "STREAM":
            if args.full:
                msg["full"] = True
            if args.count is not None:
                msg["count"] = args.count
        elif args.full or args.count is not None:
            parser.error("xinfo --full / --count are only for STREAM")
    if op in ("pfadd", "lpush", "rpush"):
        msg["elements"] = args.elements
    if op in ("sadd", "srem"):
        msg["members"] = args.members
    if op == "sismember":
        msg["member"] = args.member
    if op == "smove":
        msg["destination"] = args.destination
        msg["member"] = args.member
    if op in ("lmove", "blmove"):
        msg["destination"] = args.destination
        msg["wherefrom"] = args.wherefrom
        msg["whereto"] = args.whereto
        if op == "blmove":
            msg["timeout"] = args.block_timeout
    if op in ("lpop", "rpop", "spop",
              "srandmember") and args.count is not None:
        msg["count"] = args.count
    if op == "lindex":
        msg["index"] = args.index
    if op == "lpos":
        msg["element"] = args.element
        msg["rank"] = args.rank
        if args.count is not None:
            msg["count"] = args.count
        msg["maxlen"] = args.maxlen
    if op == "lrem":
        msg["count"] = args.count
        msg["element"] = args.element
    if op == "lset":
        msg["index"] = args.index
        msg["element"] = args.element
    if op == "ltrim":
        msg["start"] = args.start
        msg["stop"] = args.stop
    if op == "linsert":
        msg["position"] = args.position
        msg["pivot"] = args.pivot
        msg["element"] = args.element
    if op == "lrange":
        msg["start"] = args.start
        msg["stop"] = args.stop
    if op == "hset":
        if len(args.pairs) % 2:
            parser.error("hset takes alternating fields and values: "
                         "f1 v1 f2 v2 ...")
        msg["pairs"] = [[args.pairs[i], args.pairs[i + 1]]
                        for i in range(0, len(args.pairs), 2)]
    if op == "hget":
        msg["field"] = args.field
    if op == "hexists":
        msg["field"] = args.field
    if op == "hdel":
        msg["fields"] = args.fields
    if op == "hmget":
        msg["fields"] = args.fields
    if op == "hscan":
        msg["cursor"] = args.cursor
        if args.match is not None:
            msg["match"] = args.match
        msg["count"] = args.count
    if op == "zadd":
        if len(args.pairs) % 2:
            parser.error("zadd takes alternating members and scores: "
                         "m1 1.5 m2 2 ...")
        pairs = []
        for i in range(0, len(args.pairs), 2):
            try:
                score = float(args.pairs[i + 1])
            except ValueError:
                parser.error("zadd score must be a number: "
                             f"{args.pairs[i + 1]!r}")
            pairs.append([args.pairs[i], score])
        msg["pairs"] = pairs
    if op == "zrange":
        if args.byscore and args.bylex:
            parser.error("zrange takes at most one of --byscore "
                         "and --bylex")
        by = ("SCORE" if args.byscore
              else "LEX" if args.bylex else "RANK")
        msg["by"] = by
        msg["rev"] = args.rev
        msg["withscores"] = args.withscores
        if by == "RANK":
            for field, raw, fallback in (
                    ("start", args.start, 0),
                    ("stop", args.stop, -1)):
                if raw is None:
                    msg[field] = fallback
                else:
                    try:
                        msg[field] = int(raw)
                    except ValueError:
                        parser.error(
                            f"zrange {field} must be an integer "
                            f"rank: {raw!r}")
        else:
            if args.start is not None:
                msg["start"] = args.start
            if args.stop is not None:
                msg["stop"] = args.stop
        if args.limit is not None:
            msg["offset"], msg["count"] = args.limit
    if op == "zrevrange":
        msg["start"] = args.start
        msg["stop"] = args.stop
        msg["withscores"] = args.withscores
    if op == "zscore":
        msg["member"] = args.member
    if op in ("zrank", "zrevrank"):
        msg["member"] = args.member
        msg["withscore"] = args.withscore
    if op == "zrangebyscore":
        msg["min"] = args.min
        msg["max"] = args.max
        msg["withscores"] = args.withscores
        if args.limit is not None:
            msg["offset"], msg["count"] = args.limit
    if op == "zrevrangebyscore":
        msg["max"] = args.max
        msg["min"] = args.min
        msg["withscores"] = args.withscores
        if args.limit is not None:
            msg["offset"], msg["count"] = args.limit
    if op == "zcount":
        msg["min"] = args.min
        msg["max"] = args.max
    if op == "zmscore":
        msg["members"] = args.members
    if op == "zrangebylex":
        msg["min"] = args.min
        msg["max"] = args.max
        if args.limit is not None:
            msg["offset"], msg["count"] = args.limit
    if op == "zrevrangebylex":
        msg["max"] = args.max
        msg["min"] = args.min
        if args.limit is not None:
            msg["offset"], msg["count"] = args.limit
    if op == "zlexcount":
        msg["min"] = args.min
        msg["max"] = args.max
    if op == "zrandmember":
        if args.count is not None:
            msg["count"] = args.count
        if args.withscores:
            msg["withscores"] = True
    if op == "zscan":
        msg["cursor"] = args.cursor
        if args.match is not None:
            msg["match"] = args.match
        msg["count"] = args.count
    if op in ("zunionstore", "zinterstore", "zunion", "zinter"):
        msg["keys"] = args.keys
        if args.weights is not None:
            if len(args.weights) != len(args.keys):
                parser.error(f"{op} takes one weight per source "
                             f"key: {len(args.keys)} keys, "
                             f"{len(args.weights)} weights")
            msg["weights"] = args.weights
        msg["aggregate"] = args.aggregate
    if op == "zrangestore":
        msg["src"] = args.src
        msg["by"] = args.by
        msg["rev"] = args.rev
        if args.by == "RANK":
            # Rank bounds are integers: convert here, on the
            # client, so a non-integer is a usage error, not a
            # log entry — score and lex bounds ride as strings
            # for the server's own parsers.
            try:
                if args.min is not None:
                    msg["min"] = int(args.min)
                if args.max is not None:
                    msg["max"] = int(args.max)
            except ValueError:
                parser.error("zrangestore with --by RANK takes "
                             "integer min and max")
        else:
            if args.min is not None:
                msg["min"] = args.min
            if args.max is not None:
                msg["max"] = args.max
        if args.limit is not None:
            msg["offset"], msg["count"] = args.limit
    if op in ("zdiffstore", "sinterstore", "sunionstore",
              "sdiffstore"):
        msg["keys"] = args.keys
    if op == "zrem":
        msg["members"] = args.members
    if op == "zremrangebyscore":
        msg["min"] = args.min
        msg["max"] = args.max
    if op == "zremrangebyrank":
        msg["start"] = args.start
        msg["stop"] = args.stop
    if op == "zremrangebylex":
        msg["min"] = args.min
        msg["max"] = args.max
    if op == "zincrby":
        msg["member"] = args.member
        msg["increment"] = args.increment
    if op in ("zpopmin", "zpopmax"):
        msg["count"] = args.count
    if op in ("set", "del", "flushdb", "unlink", "cas", "mset", "msetnx", "expire",
              "incr",
              "incrbyfloat", "setnx",
              "getset", "append", "getdel", "rename", "renamenx",
              "copy", "sort", "restore", "getex", "setrange",
              "setbit", "bitop", "pfadd", "geoadd", "hset", "hdel", "sadd",
              "srem", "spop", "smove", "sinterstore", "sunionstore", "sdiffstore",
              "lpush", "rpush", "lpop", "rpop", "lmpop", "blmpop", "blpop", "brpop", "lmove", "blmove", "lrem", "lset", "ltrim", "linsert",
              "zadd", "zrem", "zremrangebyscore", "zremrangebyrank",
              "zremrangebylex",
              "zincrby", "zpopmin", "zpopmax", "zmpop", "bzmpop",
              "bzpopmin", "bzpopmax",
              "zunionstore", "zinterstore",
              "zrangestore", "zdiffstore",
              "setex", "psetex",
              "expireat",
              "pexpireat", "pexpire", "persist", "xadd", "xtrim", "xdel", "xgroup_create",
              "xreadgroup", "xreadgroup_multi", "xack", "xclaim",
              "xautoclaim",
              "xgroup_setid",
              "xgroup_destroy", "xgroup_delconsumer") \
            and args.request_id \
            and (op != "sort" or args.store is not None):
        # A request id without an explicit client id still dedups
        # within the default "cli" session; the same id retried from
        # another session is a different write.
        msg["client_id"] = args.client_id or "cli"
        msg["request_id"] = args.request_id
    if op == "get":
        # A read-your-writes read from the shell: --min-index names
        # the last write the reader saw acknowledged (its index, from
        # the write response), --session-term its term. A monotonic
        # read adds --min-read-index / --read-term, the applied
        # index a previous read returned; the read carries the
        # higher of the two watermarks, with the term of whichever
        # index wins.
        if args.client_id:
            msg["client_id"] = args.client_id
        if args.min_read_index > args.min_index:
            msg["min_commit_index"] = args.min_read_index
            msg["session_term"] = args.read_term
        elif args.min_index:
            msg["min_commit_index"] = args.min_index
            msg["session_term"] = args.session_term
        if args.stale:
            msg["stale_ok"] = True
    # A blocking xread waits on the server up to block ms (0 waits
    # up to the server's 25s cap), so the request timeout must
    # outlast the wait — plus headroom for the leadership
    # confirmation and the reply — or the CLI would cut its own
    # read off. A blocking xreadgroup waits the same way, plus
    # the commit wait for its delivery entry, and a blocking
    # multi-stream readgroup waits the same way too.
    timeout = args.timeout
    if op in ("xread", "xreadgroup", "xreadgroup_multi") \
            and args.block is not None:
        timeout = max(timeout, min(args.block / 1000.0, 25.0) + 10.0)
    if op in ("bzmpop", "bzpopmin", "bzpopmax", "blmpop",
              "blpop", "brpop", "blmove"):
        wait = (25.0 if args.block_timeout == 0
                else min(args.block_timeout, 25.0))
        timeout = max(timeout, wait + 10.0)
    if op in ("wait", "waitaof"):
        wait_s = (25.0 if args.timeout_ms == 0
                  else min(args.timeout_ms / 1000.0, 25.0))
        timeout = max(timeout, wait_s + 10.0)
    resp = request((host, int(port)), msg, timeout=timeout)
    status = resp.get("status")
    if status == "ok":
        if op == "get":
            print(resp.get("value") if resp.get("value") is not None else "(nil)")
        elif op == "ttl":
            print(resp.get("ttl"))
        elif op in ("expiretime", "pexpiretime", "pttl"):
            print(resp.get(op))
        elif op == "expire":
            print(resp.get("expire"))
        elif op == "expireat":
            print(resp.get("expireat"))
        elif op == "pexpireat":
            print(resp.get("pexpireat"))
        elif op == "pexpire":
            print(resp.get("pexpire"))
        elif op == "persist":
            print(resp.get("persist"))
        elif op == "incr":
            print(resp.get("value"))
        elif op == "incrbyfloat":
            print(resp.get("value"))
        elif op == "setnx":
            print(resp.get("setnx"))
        elif op == "msetnx":
            print(resp.get("msetnx"))
        elif op == "getset":
            old = resp.get("old_value")
            print(old if old is not None else "(nil)")
        elif op == "append":
            print(resp.get("length"))
        elif op == "strlen":
            print(resp.get("length"))
        elif op == "exists":
            print(resp.get("exists"))
        elif op == "dbsize":
            print(resp.get("dbsize"))
        elif op == "bigkeys":
            report = resp.get("bigkeys", {})
            print(f"keys: {report.get('keys')}")
            for name, entry in report.get("types", {}).items():
                biggest = entry.get("biggest")
                print(f"biggest {name}: "
                      f"{biggest!r} size {entry.get('size')} "
                      f"(count {entry.get('count')}, "
                      f"avg size {entry.get('avg_size'):.2f})"
                      if biggest is not None else
                      f"biggest {name}: (none) "
                      f"(count 0, avg size 0.00)")
        elif op == "memkeys":
            report = resp.get("memkeys", {})
            print(f"keys: {report.get('keys')}")
            for name, entry in report.get("types", {}).items():
                biggest = entry.get("biggest")
                print(f"biggest {name}: "
                      f"{biggest!r} size {entry.get('size')} "
                      f"bytes (count {entry.get('count')}, "
                      f"avg size {entry.get('avg_size'):.2f})"
                      if biggest is not None else
                      f"biggest {name}: (none) "
                      f"(count 0, avg size 0.00)")
        elif op == "hotkeys":
            report = resp.get("hotkeys", {})
            print(f"keys: {report.get('keys')}")
            hot = report.get("hot", [])
            if not hot:
                print("hot: (none)")
            for entry in hot:
                print(f"hot {entry.get('key')!r} "
                      f"freq {entry.get('freq')} "
                      f"type {entry.get('type')}")
        elif op == "scan":
            print(json.dumps({"cursor": resp.get("cursor"),
                              "keys": resp.get("keys")}))
        elif op == "randomkey":
            picked = resp.get("randomkey")
            print(picked if picked is not None else "(nil)")
        elif op == "flushdb":
            print(resp.get("flushdb"))
        elif op == "unlink":
            print(resp.get("unlink"))
        elif op == "del":
            print(resp.get("del"))
        elif op == "touch":
            print(resp.get("touch"))
        elif op == "type":
            print(resp.get("key_type"))
        elif op == "object":
            value = resp.get(args.sub)
            print(value if value is not None else "(nil)")
        elif op == "memory":
            if args.sub == "doctor":
                print(resp.get("memory_doctor"))
            elif args.sub == "stats":
                for name, value in resp.get(
                        "memory_stats", {}).items():
                    print(f"{name}: {value}")
            else:
                usage = resp.get("memory_usage")
                print(usage if usage is not None else "(nil)")
        elif op == "getdel":
            old = resp.get("value")
            print(old if old is not None else "(nil)")
        elif op == "renamenx":
            print(resp.get("renamenx"))
        elif op == "copy":
            print(resp.get("copy"))
        elif op == "dump":
            payload = resp.get("serialized")
            print(payload if payload is not None else "(nil)")
        elif op in ("sort", "sort_ro"):
            if op == "sort" and args.store is not None:
                print(resp.get("sort"))
            else:
                print(json.dumps(resp.get("members")))
        elif op == "getex":
            value = resp.get("value")
            print(value if value is not None else "(nil)")
        elif op == "getrange":
            print(resp.get("value") or "")
        elif op == "setrange":
            print(resp.get("length"))
        elif op == "setbit":
            print(resp.get("old_bit"))
        elif op == "getbit":
            print(resp.get("bit"))
        elif op == "bitcount":
            print(resp.get("bitcount"))
        elif op == "bitop":
            print(resp.get("bitop"))
        elif op == "geoadd":
            print(resp.get("geoadd"))
        elif op == "xadd":
            print(resp.get("xadd")
                  if resp.get("xadd") is not None else "(nil)")
        elif op == "xlen":
            print(resp.get("xlen"))
        elif op == "xrange":
            print(json.dumps(resp.get("entries")))
        elif op == "xrevrange":
            print(json.dumps(resp.get("entries")))
        elif op == "xread":
            print(json.dumps(resp.get("streams")))
        elif op == "xtrim":
            print(resp.get("xtrim"))
        elif op == "xdel":
            print(resp.get("xdel"))
        elif op == "xreadgroup":
            print(json.dumps(resp.get("entries")))
        elif op == "xreadgroup_multi":
            print(json.dumps(resp.get("streams")))
        elif op == "xack":
            print(resp.get("xack"))
        elif op == "xclaim":
            if args.justid:
                print(json.dumps(resp.get("ids")))
            else:
                print(json.dumps(resp.get("entries")))
        elif op == "xautoclaim":
            # The cursor rides along with the claim, so the CLI
            # prints the whole reply — next, the claimed entries
            # (or just their IDs with --justid), and the deleted
            # IDs — as one JSON object.
            print(json.dumps({
                "next": resp.get("next"),
                "entries": (resp.get("ids") if args.justid
                            else resp.get("entries")),
                "deleted": resp.get("deleted")}))
        elif op == "xgroup_destroy":
            print(resp.get("xgroup_destroy"))
        elif op == "xgroup_delconsumer":
            print(resp.get("xgroup_delconsumer"))
        elif op == "xgroup_createconsumer":
            print(resp.get("xgroup_createconsumer"))
        elif op == "xpending":
            if args.start is not None:
                print(json.dumps(resp.get("entries")))
            else:
                print(json.dumps({"pending": resp.get("pending"),
                                  "min_id": resp.get("min_id"),
                                  "max_id": resp.get("max_id"),
                                  "consumers":
                                      resp.get("consumers")}))
        elif op == "xinfo":
            if args.sub == "GROUPS":
                print(json.dumps(resp.get("groups")))
            elif args.sub == "CONSUMERS":
                print(json.dumps(resp.get("consumers")))
            elif args.full:
                print(json.dumps({
                    "length": resp.get("length"),
                    "last_generated_id":
                        resp.get("last_generated_id"),
                    "entries_added": resp.get("entries_added"),
                    "max_deleted_entry_id":
                        resp.get("max_deleted_entry_id"),
                    "entries": resp.get("entries"),
                    "groups": resp.get("groups")}))
            else:
                print(json.dumps({
                    "length": resp.get("length"),
                    "last_generated_id":
                        resp.get("last_generated_id"),
                    "groups": resp.get("groups"),
                    "entries_added": resp.get("entries_added"),
                    "max_deleted_entry_id":
                        resp.get("max_deleted_entry_id"),
                    "first_entry": resp.get("first_entry"),
                    "last_entry": resp.get("last_entry")}))
        elif op == "geodist":
            dist = resp.get("distance")
            print(dist if dist is not None else "(nil)")
        elif op == "pfadd":
            print(resp.get("pfadd"))
        elif op == "pfcount":
            print(resp.get("estimate"))
        elif op == "lpush":
            print(resp.get("lpush"))
        elif op == "rpush":
            print(resp.get("rpush"))
        elif op == "lpop":
            popped = resp.get("lpop")
            if isinstance(popped, list):
                print(json.dumps(popped))
            else:
                print(popped if popped is not None else "(nil)")
        elif op == "rpop":
            popped = resp.get("rpop")
            if isinstance(popped, list):
                print(json.dumps(popped))
            else:
                print(popped if popped is not None else "(nil)")
        elif op == "wait":
            print(resp.get("wait"))
        elif op == "waitaof":
            print(json.dumps(resp.get("waitaof")))
        elif op == "info":
            # The Redis text form, CRLF and all, minus the
            # trailing blank line print would double.
            print((resp.get("info") or "").rstrip("\r\n"))
        elif op == "role":
            print(json.dumps(resp.get("role")))
        elif op in ("ping", "echo"):
            print(resp.get(op))
        elif op == "time":
            print(json.dumps(resp.get("time")))
        elif op == "lastsave":
            print(json.dumps(resp.get("lastsave")))
        elif op == "latency":
            if args.sub == "reset":
                print(resp.get("latency_reset"))
            elif args.sub == "doctor":
                print(resp.get("latency_doctor"))
            elif args.sub == "history":
                print(json.dumps(resp.get("latency_history")))
            elif args.sub == "graph":
                graph = resp.get("latency_graph") or {}
                print(graph.get("sparkline")
                      or "(no slow calls retained)")
                print(f"{graph.get('count', 0)} slow call(s) "
                      f"at or above "
                      f"{graph.get('threshold_us')} us, "
                      f"{graph.get('failed_calls', 0)} "
                      f"failed, peak "
                      f"{graph.get('peak_us', 0)} us, "
                      f"{graph.get('from_at')} to "
                      f"{graph.get('to_at')} "
                      f"({len(graph.get('buckets') or [])} "
                      f"bucket(s) of "
                      f"{graph.get('bucket_seconds'):g}s)")
                kinded = [
                    f"#{i} " + ", ".join(
                        f"{kind}={n}"
                        for kind, n in
                        (bucket.get("errors") or {}).items())
                    for i, bucket in enumerate(
                        graph.get("buckets") or [])
                    if bucket.get("errors")]
                if kinded:
                    print("error kinds by bucket: "
                          + "; ".join(kinded))
                failed = [
                    f"#{i} {bucket['failed_calls']}"
                    for i, bucket in enumerate(
                        graph.get("buckets") or [])
                    if bucket.get("failed_calls")]
                if failed:
                    print("failed calls by bucket: "
                          + "; ".join(failed))
                if graph.get("errors"):
                    print("error kinds total: "
                          + ", ".join(
                              f"{kind}={n}"
                              for kind, n in
                              graph["errors"].items()))
            else:
                print(json.dumps(resp.get("latency_latest")))
        elif op == "bgsave":
            print(resp.get("bgsave"))
        elif op == "save":
            print(resp.get("save"))
        elif op == "bgrewriteaof":
            print(resp.get("bgrewriteaof"))
        elif op in ("lmpop", "blmpop", "blpop", "brpop"):
            popped = resp.get(op)
            print(json.dumps(popped) if popped is not None
                  else "(nil)")
        elif op in ("lmove", "blmove"):
            moved = resp.get(op)
            print(moved if moved is not None else "(nil)")
        elif op == "llen":
            print(resp.get("llen"))
        elif op == "sadd":
            print(resp.get("sadd"))
        elif op == "smembers":
            print(json.dumps(resp.get("members")))
        elif op == "srem":
            print(resp.get("srem"))
        elif op == "scard":
            print(resp.get("scard"))
        elif op == "sismember":
            print(resp.get("sismember"))
        elif op == "spop":
            popped = resp.get("spop")
            if isinstance(popped, list):
                print(json.dumps(popped))
            else:
                print(popped if popped is not None else "(nil)")
        elif op == "smove":
            print(resp.get("smove"))
        elif op == "srandmember":
            if "members" in resp:
                print(json.dumps(resp.get("members")))
            else:
                member = resp.get("member")
                print(member if member is not None else "(nil)")
        elif op == "lindex":
            element = resp.get("lindex")
            print(element if element is not None else "(nil)")
        elif op == "lpos":
            position = resp.get("lpos")
            if isinstance(position, list):
                print(json.dumps(position))
            else:
                print(position if position is not None
                      else "(nil)")
        elif op == "lrem":
            print(resp.get("lrem"))
        elif op == "lset":
            print("OK")
        elif op == "ltrim":
            print("OK")
        elif op == "linsert":
            print(resp.get("linsert"))
        elif op == "lrange":
            print(json.dumps(resp.get("elements")))
        elif op == "hset":
            print(resp.get("hset"))
        elif op == "hget":
            value = resp.get("value")
            print(value if value is not None else "(nil)")
        elif op == "hdel":
            print(resp.get("hdel"))
        elif op == "hgetall":
            print(json.dumps(resp.get("fields")))
        elif op == "hlen":
            print(resp.get("hlen"))
        elif op == "hexists":
            print(resp.get("hexists"))
        elif op == "hkeys":
            print(json.dumps(resp.get("fields")))
        elif op == "hvals":
            print(json.dumps(resp.get("values")))
        elif op == "hmget":
            print(json.dumps(resp.get("values")))
        elif op == "hscan":
            print(json.dumps({"cursor": resp.get("cursor"),
                              "pairs": resp.get("pairs")}))
        elif op == "zadd":
            print(resp.get("zadd"))
        elif op == "zrem":
            print(resp.get("zrem"))
        elif op == "zremrangebyscore":
            print(resp.get("zremrangebyscore"))
        elif op == "zremrangebyrank":
            print(resp.get("zremrangebyrank"))
        elif op == "zremrangebylex":
            print(resp.get("zremrangebylex"))
        elif op == "zincrby":
            print(resp.get("zincrby"))
        elif op == "zpopmin":
            print(json.dumps(resp.get("zpopmin")))
        elif op == "zpopmax":
            print(json.dumps(resp.get("zpopmax")))
        elif op == "zmpop":
            popped = resp.get("zmpop")
            print(json.dumps(popped) if popped is not None
                  else "(nil)")
        elif op == "bzmpop":
            popped = resp.get("bzmpop")
            print(json.dumps(popped) if popped is not None
                  else "(nil)")
        elif op in ("bzpopmin", "bzpopmax"):
            popped = resp.get(op)
            print(json.dumps(popped) if popped is not None
                  else "(nil)")
        elif op == "zrange":
            print(json.dumps(resp.get("members")))
        elif op == "zrevrange":
            print(json.dumps(resp.get("members")))
        elif op == "zscore":
            score = resp.get("score")
            print(score if score is not None else "(nil)")
        elif op in ("zrank", "zrevrank"):
            rank = resp.get("rank")
            if rank is None:
                print("(nil)")
            elif args.withscore:
                print(json.dumps([rank, resp.get("score")]))
            else:
                print(rank)
        elif op == "zcard":
            print(resp.get("zcard"))
        elif op == "zrangebyscore":
            print(json.dumps(resp.get("members")))
        elif op == "zrevrangebyscore":
            print(json.dumps(resp.get("members")))
        elif op == "zcount":
            print(resp.get("zcount"))
        elif op == "zmscore":
            print(json.dumps(resp.get("scores")))
        elif op == "zrangebylex":
            print(json.dumps(resp.get("members")))
        elif op == "zrevrangebylex":
            print(json.dumps(resp.get("members")))
        elif op == "zlexcount":
            print(resp.get("zlexcount"))
        elif op == "zrandmember":
            if "members" in resp:
                print(json.dumps(resp.get("members")))
            else:
                member = resp.get("member")
                print(member if member is not None else "(nil)")
        elif op == "zscan":
            print(json.dumps({"cursor": resp.get("cursor"),
                              "pairs": resp.get("pairs")}))
        elif op == "zunionstore":
            print(resp.get("zunionstore"))
        elif op == "zinterstore":
            print(resp.get("zinterstore"))
        elif op == "zrangestore":
            print(resp.get("zrangestore"))
        elif op == "zdiffstore":
            print(resp.get("zdiffstore"))
        elif op in ("sinterstore", "sunionstore", "sdiffstore"):
            print(resp.get(op))
        elif op in ("sinter", "sunion", "sdiff",
                    "zdiff", "zunion", "zinter"):
            print(json.dumps(resp.get("members")))
        elif op == "zintercard":
            print(resp.get("zintercard"))
        elif op == "mget":
            print(json.dumps(resp.get("values")))
        elif op == "keys":
            print(json.dumps(resp.get("keys")))
        elif op == "set" and args.get:
            # A GET set prints the old value, like getset does —
            # (nil) when the key was absent or a conditional set
            # lost — instead of OK or the 1/0 a plain or
            # conditional set prints.
            old = resp.get("old_value")
            print(old if old is not None else "(nil)")
        elif op == "set" and (args.nx or args.xx):
            # A conditional set prints whether it wrote, like
            # setnx does — a plain set prints OK below.
            print(resp.get("set"))
        else:
            print("OK")
        return 0
    print(f"error: {resp.get('error') or resp}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
