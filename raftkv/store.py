"""The key-value state machine that sits on top of Raft.

Raft guarantees every node applies the same committed log entries in the
same order, so this state machine is intentionally trivial and
deterministic: applying the same command log always produces the same
state. All it needs to be is correct and idempotent under replay — a node
re-applies its committed prefix after a restart, so ``apply`` must be a
pure function of (current state, command).
"""

import base64
import bisect
import fnmatch
import hashlib
import json
import math
import random
import re
import sys
import time

# Signed 64-bit bounds, the range Redis's INCR/INCRBY works in: a
# value outside it is not an integer Redis can count, and a result
# outside it is an overflow, not a bigger number.
_INT64_MIN = -(2 ** 63)
_INT64_MAX = 2 ** 63 - 1

# HyperLogLog (PFADD / PFCOUNT), Redis-style probabilistic
# cardinality. Precision 14: 2**14 = 16384 registers, one byte each
# (a register holds a rho of 0..51, so a byte is plenty) — about
# 16 KiB per key, standard error ~1.04/sqrt(m) ≈ 0.81%. The
# registers ride in _data as a latin-1 string — the same string
# keyspace every other value lives in, so snapshots, the sorted
# index, TTL expiry, and `get` all treat an HLL key like any other
# key (Redis stores its HLL the same way, as a string-encoded blob
# in the keyspace) — with a marker prefix so a PFADD / PFCOUNT can
# tell an HLL apart from a plain string and answer WRONGTYPE on the
# latter instead of counting bytes as registers. The hash is SHA-256
# of the element's UTF-8 bytes: deterministic across processes and
# nodes — Python's hash() is salted per process, so it could never
# be used here: every node applying the same log must compute the
# same registers, and a replay after restart must rebuild the
# identical blob. The tradeoff is the precision itself: a smaller p
# would halve the memory per step but double the error, a larger p
# the reverse — 14 is Redis's default, and the estimate is good to
# under 1% once the cardinality is past a few thousand.
HLL_PRECISION = 14
HLL_REGISTERS = 1 << HLL_PRECISION
HLL_PREFIX = "\x00raftkv-hll\x00"
HLL_VALUE_LENGTH = len(HLL_PREFIX) + HLL_REGISTERS

# Largest number of source keys one ``bitop`` may carry. The keys
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit (and replicate that growth to
# every node). 1,000 keys is far past a real use of one BITOP call
# — a client combining more splits the batch, like an mget client
# splits a batch past 1000 keys — so it only rejects nonsense,
# never a real use — the same scale as the pfadd cap above, for the
# same reason.
BITOP_MAX_KEYS = 1000

# Hashes (HSET / HGET), Redis-style field-value maps. A hash rides in
# _data as a JSON object with a marker prefix, the same trick the HLL
# uses — one string in the same keyspace every other value lives in,
# so snapshots, the sorted index, TTL expiry, and `get` all treat a
# hash key like any other key — with the prefix so an HSET / HGET can
# tell a hash apart from a plain string and answer WRONGTYPE on the
# latter instead of parsing bytes as fields. The JSON is dumped with
# sorted keys and no spaces, so the encoding is a pure function of
# the fields: every node applying the same log computes the same
# bytes, and a replay after restart rebuilds the identical blob. A
# plain string can only pass as a hash by being hand-built with the
# exact prefix and a valid JSON object of string fields — the same
# class of collision the HLL marker has — so HSET / HGET trust the
# shape. The honest limit is the encoding itself: a plain `get` on
# a hash key returns the encoded blob, not a field, and the string
# ops (append, setrange, strlen) see the blob as a plain string,
# exactly as they see an HLL blob.
HASH_PREFIX = "\x00raftkv-hash\x00"

# DUMP / RESTORE serialization. Every value kind rides in _data as
# one immutable string blob, so a dump is that blob, portable:
# ``raftkv-dump-v1:<base64url of the blob's UTF-8 bytes, padding
# stripped>:<first 16 hex of its SHA-256>``. The checksum is the
# integrity gate Redis's RDB payload gets from its CRC64: a
# truncated or edited payload fails to restore instead of landing
# as a silently different value. It is not a signature -- anyone
# can mint a payload for a value they choose, exactly as anyone
# can SET that value -- and it is not Redis's RDB format, so a
# payload does not cross between the two stores.
DUMP_PREFIX = "raftkv-dump-v1:"


def serialize_value(value: str) -> str:
    """Serialize one stored value blob for DUMP (see DUMP_PREFIX)."""
    raw = value.encode("utf-8", "surrogatepass")
    body = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    return f"{DUMP_PREFIX}{body}:{hashlib.sha256(raw).hexdigest()[:16]}"


def deserialize_value(payload) -> str:
    """The value blob a DUMP payload carries. Raises ValueError
    when the payload is not one this store minted intact: wrong
    shape, undecodable body, checksum mismatch, or bytes that are
    not the UTF-8 a blob encodes as."""
    if not isinstance(payload, str) or not payload.startswith(DUMP_PREFIX):
        raise ValueError("bad dump payload")
    body, sep, check = payload[len(DUMP_PREFIX):].rpartition(":")
    if not sep or len(check) != 16:
        raise ValueError("bad dump payload")
    try:
        raw = base64.urlsafe_b64decode(
            body + "=" * (-len(body) % 4))
    except Exception:
        raise ValueError("bad dump payload") from None
    # Canonical form only: the body must be exactly what
    # serialize_value would mint for these bytes, so alternate
    # encodings of the same bytes do not sneak past the checksum.
    if base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=") != body:
        raise ValueError("bad dump payload")
    if hashlib.sha256(raw).hexdigest()[:16] != check:
        raise ValueError("bad dump payload")
    try:
        return raw.decode("utf-8", "surrogatepass")
    except UnicodeDecodeError:
        raise ValueError("bad dump payload") from None


def is_hash(value) -> bool:
    """Whether ``value`` is a hash blob: a string carrying the
    marker prefix and a JSON object of string fields behind it. A
    plain string can only pass this by being hand-built to the exact
    shape — the same class of collision the HLL check has — so an
    HSET / HGET trusts the shape."""
    if not isinstance(value, str) or not value.startswith(HASH_PREFIX):
        return False
    try:
        fields = json.loads(value[len(HASH_PREFIX):])
    except (ValueError, TypeError):
        return False
    return (isinstance(fields, dict)
            and all(isinstance(f, str) and isinstance(v, str)
                    for f, v in fields.items()))


def _hash_fields(value: str) -> dict[str, str]:
    """The field map behind a hash blob. Only called on values
    ``is_hash`` already accepted, so the JSON is a dict of strings
    and the parse cannot fail."""
    return json.loads(value[len(HASH_PREFIX):])


def _hash_value(fields: dict[str, str]) -> str:
    """A field map as a stored blob: the marker prefix plus the
    fields as JSON, keys sorted and no spaces, so the same fields
    always encode to the same bytes on every node."""
    return HASH_PREFIX + json.dumps(fields, sort_keys=True,
                                    separators=(",", ":"))


# Lists (LPUSH / RPUSH / LPOP / RPOP / LRANGE / LLEN / LINDEX),
# Redis-style
# ordered string sequences. A
# list rides in _data as a JSON array with a marker prefix, the
# same trick the hash uses — one string in the same keyspace
# every other value lives in, so snapshots, the sorted index,
# TTL expiry, copy/rename, and DUMP/RESTORE all treat a list key
# like any other key — with the prefix so a list op can
# tell a list apart from a plain string and answer WRONGTYPE on
# the latter instead of parsing bytes as elements. The JSON is
# dumped with no spaces, so the encoding is a pure function of
# the elements in order: every node applying the same log
# computes the same bytes, and a replay after restart rebuilds
# the identical blob. A plain string can only pass as a list by
# being hand-built with the exact prefix and a valid JSON array
# of strings — the same class of collision the hash marker has.
# The honest limit is the encoding itself: a plain `get` on a
# list key returns the encoded blob, not an element, and the
# string ops see the blob as a plain string, exactly as they
# see a hash blob; and every push re-encodes the whole list, so
# a push is O(list) — fine at this scale, not a quicklist.
LIST_PREFIX = "\x00raftkv-list\x00"


def is_list(value) -> bool:
    """Whether ``value`` is a list blob: a string carrying the
    marker prefix and a JSON array of strings behind it. A plain
    string can only pass this by being hand-built to the exact
    shape — the same class of collision the hash check has — so
    a list op trusts the shape."""
    if not isinstance(value, str) or not value.startswith(LIST_PREFIX):
        return False
    try:
        items = json.loads(value[len(LIST_PREFIX):])
    except (ValueError, TypeError):
        return False
    return (isinstance(items, list)
            and all(isinstance(e, str) for e in items))


def _list_items(value: str) -> list[str]:
    """The elements behind a list blob, head first. Only called
    on values ``is_list`` already accepted, so the JSON is a list
    of strings and the parse cannot fail."""
    return json.loads(value[len(LIST_PREFIX):])


def _list_value(items: list[str]) -> str:
    """An element list as a stored blob: the marker prefix plus
    the elements as JSON, no spaces, so the same elements in
    the same order always encode to the same bytes on every
    node."""
    return LIST_PREFIX + json.dumps(items, separators=(",", ":"))


# Sets (SADD / SMEMBERS), Redis-style unordered unique string
# members. A set rides in _data as a JSON array with a marker
# prefix, the same trick the list uses, so snapshots, TTL expiry,
# copy/rename, and DUMP/RESTORE treat a set key like any other
# key. The array is stored sorted and deduplicated, so the
# encoding is a pure function of the members: every node applying
# the same log computes the same bytes, and SMEMBERS / SORT
# nosort answer in member-name order deterministically (Redis
# promises no order; a replica read must). The honest limit is
# the encoding itself: a plain `get` returns the blob, and every
# add re-encodes the whole set, O(set) — fine at this scale, not
# a hash table.
SET_PREFIX = "\x00raftkv-set\x00"


def is_set(value) -> bool:
    """Whether ``value`` is a set blob: a string carrying the
    marker prefix and a JSON array of strings behind it. A plain
    string can only pass this by being hand-built to the exact
    shape — the same class of collision the list check has."""
    if not isinstance(value, str) or not value.startswith(SET_PREFIX):
        return False
    try:
        members = json.loads(value[len(SET_PREFIX):])
    except (ValueError, TypeError):
        return False
    return (isinstance(members, list)
            and all(isinstance(m, str) for m in members))


def _set_members(value: str) -> list[str]:
    """The members behind a set blob, sorted. Only called on
    values ``is_set`` already accepted."""
    return sorted(set(json.loads(value[len(SET_PREFIX):])))


def _set_value(members) -> str:
    """A member collection as a stored blob: the marker prefix
    plus the members as a sorted, deduplicated JSON array, no
    spaces, so the same members always encode to the same bytes
    on every node."""
    return SET_PREFIX + json.dumps(sorted(set(members)),
                                   separators=(",", ":"))


# Geo (GEOADD / GEODIST), Redis-style member positions. A geo set
# rides in _data as a JSON object with a marker prefix, the same
# trick the hash uses — one string in the same keyspace every other
# value lives in, so snapshots, the sorted index, TTL expiry, and
# `get` all treat a geo key like any other key — with the prefix so
# a GEOADD / GEODIST can tell a geo set apart from a plain string
# and answer WRONGTYPE on the latter instead of parsing bytes as
# coordinates. The JSON maps member names to [lon, lat] pairs,
# dumped with sorted keys and no spaces, so the encoding is a pure
# function of the members: every node applying the same log
# computes the same bytes. The honest limit is the encoding
# itself: positions are stored as plain longitude/latitude pairs,
# not as Redis's 52-bit geohash scores in a sorted set, so there
# is no radius search yet (GEORADIUS / GEOSEARCH would need the
# geohash ordering) — and a distance computed here is the exact
# haversine over the stored coordinates, which can differ from
# Redis's by a fraction of a metre, since Redis quantizes each
# coordinate through its geohash first. A plain `get` on a geo key
# returns the encoded blob, not a member, exactly as it does for a
# hash key.
GEO_PREFIX = "\x00raftkv-geo\x00"

# Largest number of members one ``geoadd`` may carry. The members
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit — the same scale as the pfadd
# cap, for the same reason.
GEOADD_MAX_MEMBERS = 1000

# Redis's coordinate ranges: longitude -180..180, latitude
# -85.05112878..85.05112878 (the latitude of the Mercator
# projection's edge — beyond it the geohash math breaks down, and
# Redis rejects it, so this does too).
GEO_LON_MIN = -180.0
GEO_LON_MAX = 180.0
GEO_LAT_MIN = -85.05112878
GEO_LAT_MAX = 85.05112878

# The Earth's radius Redis's GEODIST uses, in metres — the WGS-84
# equatorial radius. Distances in other units are the metre
# distance divided by the unit's metres, so every unit agrees on
# the same underlying distance.
GEO_EARTH_RADIUS_M = 6372797.560856
GEO_UNIT_METRES = {"m": 1.0, "km": 1000.0, "mi": 1609.344,
                   "ft": 0.3048}


def is_geo(value) -> bool:
    """Whether ``value`` is a geo blob: a string carrying the
    marker prefix and a JSON object of member to [lon, lat] pairs
    behind it. A plain string can only pass this by being
    hand-built to the exact shape — the same class of collision
    the hash check has — so a GEOADD / GEODIST trusts the shape."""
    if not isinstance(value, str) or not value.startswith(GEO_PREFIX):
        return False
    try:
        members = json.loads(value[len(GEO_PREFIX):])
    except (ValueError, TypeError):
        return False
    return (isinstance(members, dict)
            and all(isinstance(m, str) and isinstance(p, list)
                    and len(p) == 2
                    and all(isinstance(c, (int, float))
                            and not isinstance(c, bool) for c in p)
                    for m, p in members.items()))


def _geo_members(value: str) -> dict[str, list[float]]:
    """The member map behind a geo blob. Only called on values
    ``is_geo`` already accepted, so the JSON is a dict of member
    to [lon, lat] pairs and the parse cannot fail."""
    return json.loads(value[len(GEO_PREFIX):])


def _geo_value(members: dict[str, list[float]]) -> str:
    """A member map as a stored blob: the marker prefix plus the
    members as JSON, keys sorted and no spaces, so the same
    members always encode to the same bytes on every node."""
    return GEO_PREFIX + json.dumps(members, sort_keys=True,
                                   separators=(",", ":"))


def geo_distance(lon1: float, lat1: float, lon2: float,
                 lat2: float) -> float:
    """The great-circle distance between two points, in metres —
    the haversine formula over Redis's Earth radius. Two
    identical points are 0, antipodes are half the circumference;
    the formula is a pure function of the coordinates, so every
    node applying the same log computes the same distance."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (math.sin(dphi / 2) ** 2
         + math.cos(phi1) * math.cos(phi2)
         * math.sin(dlambda / 2) ** 2)
    return 2 * GEO_EARTH_RADIUS_M * math.asin(math.sqrt(a))


# Sorted sets (ZADD / ZRANGE), Redis-style scored member sets. A
# sorted set rides in _data as a JSON object with a marker prefix,
# the same trick the hash and the geo set use — one string in the
# same keyspace every other value lives in, so snapshots, the
# sorted index, TTL expiry, and `get` all treat a sorted-set key
# like any other key — with the prefix so a ZADD / ZRANGE can tell
# a sorted set apart from a plain string and answer WRONGTYPE on
# the latter instead of parsing bytes as scores. The JSON maps
# member names to scores (numbers), dumped with sorted keys and
# no spaces, so the encoding is a pure function of the members:
# every node applying the same log computes the same bytes. The
# ordering a ZRANGE serves is score first, member name second —
# Redis's order, so two members with the same score come back in
# lexicographic order — and it is computed from the map at read
# time, not stored: the blob holds the scores, the sort is a pure
# function of them. The honest limit is the encoding itself: a
# plain `get` on a sorted-set key returns the encoded blob, not
# a member, exactly as it does for a hash key, and a member's
# score is a JSON number — a float that round-trips through
# json.dumps / json.loads, so a score like 0.1 + 0.2 reads back
# with full repr precision, the same as incrbyfloat's floats.
ZSET_PREFIX = "\x00raftkv-zset\x00"

# Largest number of members one ``zadd`` may carry. The members
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit — the same scale as the geoadd
# cap, for the same reason.
ZADD_MAX_MEMBERS = 1000

# Largest number of members one ``zrem`` may carry. The members
# ride in one log entry and one frame, so an unbounded list would
# let one entry grow without limit — the same scale as the zadd
# cap, for the same reason.
ZREM_MAX_MEMBERS = 1000

# Largest number of members one ``zmscore`` may carry. The
# members ride in one request and one reply, so an unbounded
# list would let one call grow without limit — the same scale
# as the zadd cap, for the same reason.
ZMSCORE_MAX_MEMBERS = 1000

# Largest number of source keys one ``zunionstore`` /
# ``zinterstore`` may carry. The keys ride in one log entry and
# one frame, so an unbounded list would let one entry grow without
# limit — the same scale as the bitop cap, for the same reason.
ZUNIONSTORE_MAX_KEYS = 1000

# Largest number of source keys one ``sinter`` / ``sunion`` /
# ``sdiff`` (or their STORE forms) may carry. The keys ride in one request and the
# reply in one frame, so an unbounded list would let one call
# grow without limit — the same scale as the zunionstore cap,
# for the same reason.
SET_ALGEBRA_MAX_KEYS = 1000

# Largest number of GET patterns one ``sort`` may carry. The
# patterns ride in one request and multiply the reply (one value
# per pattern per element returned), so an unbounded list would
# let one call grow without limit — the same scale as the zmscore
# cap, for the same reason.
SORT_MAX_GET_PATTERNS = 1000


def is_zset(value) -> bool:
    """Whether ``value`` is a sorted-set blob: a string carrying
    the marker prefix and a JSON object of member to score pairs
    behind it, every score a finite number (a bool is not one).
    A plain string can only pass this by being hand-built to the
    exact shape — the same class of collision the hash check has
    — so a ZADD / ZRANGE trusts the shape."""
    if not isinstance(value, str) or not value.startswith(ZSET_PREFIX):
        return False
    try:
        members = json.loads(value[len(ZSET_PREFIX):])
    except (ValueError, TypeError):
        return False
    return (isinstance(members, dict)
            and all(isinstance(m, str) and isinstance(s, (int, float))
                    and not isinstance(s, bool) and math.isfinite(s)
                    for m, s in members.items()))


def _zset_members(value: str) -> dict[str, float]:
    """The member map behind a sorted-set blob. Only called on
    values ``is_zset`` already accepted, so the JSON is a dict of
    member to finite score and the parse cannot fail."""
    return json.loads(value[len(ZSET_PREFIX):])


def _zset_value(members: dict[str, float]) -> str:
    """A member map as a stored blob: the marker prefix plus the
    members as JSON, keys sorted and no spaces, so the same
    members always encode to the same bytes on every node."""
    return ZSET_PREFIX + json.dumps(members, sort_keys=True,
                                    separators=(",", ":"))


def _zset_ordered(members: dict[str, float]) -> list[tuple[str, float]]:
    """The members of a sorted set in Redis order — score first,
    member name second, so ties break lexicographically — as
    (member, score) pairs. A pure function of the map, so every
    node orders the same members the same way."""
    return sorted(members.items(), key=lambda item: (item[1], item[0]))


def _parse_zscore_bound(value) -> tuple[float, bool]:
    """One ZRANGEBYSCORE / ZCOUNT bound as (score, exclusive):
    a number is an inclusive bound at that score, a string is
    parsed the way Redis parses it — "-inf" / "+inf" (and "inf")
    for the ends, "(N" for an exclusive bound just past N, "N"
    for an inclusive one. A bool is not a number, and "nan" is
    not a score: both are a ValueError, like a bad zrange bound.
    An infinite score is legal — it can only come from an inf
    spelling or an overflowing number, both of which Redis reads
    as the end of the range — so only NaN is rejected."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise ValueError(
            "zrangebyscore bounds must be numbers or strings")
    if isinstance(value, (int, float)):
        score = float(value)
        if math.isnan(score):
            raise ValueError(
                "zrangebyscore bounds must not be NaN")
        return score, False
    text = value
    exclusive = text.startswith("(")
    if exclusive:
        text = text[1:]
    lowered = text.lower()
    if lowered in ("-inf", "-infinity"):
        return math.inf * -1, exclusive
    if lowered in ("+inf", "inf", "+infinity", "infinity"):
        return math.inf, exclusive
    try:
        score = float(text)
    except ValueError:
        raise ValueError(
            f"zrangebyscore bound {value!r} is not a number")
    if math.isnan(score):
        raise ValueError(
            "zrangebyscore bounds must not be NaN")
    return score, exclusive


def _zset_in_score_range(
        ordered: list[tuple[str, float]], low: float,
        low_exclusive: bool, high: float,
        high_exclusive: bool) -> list[tuple[str, float]]:
    """The (member, score) pairs of ``ordered`` — already in
    score order — whose scores fall in the range: at least
    ``low`` (strictly past it when ``low_exclusive``) and at
    most ``high`` (strictly below it when ``high_exclusive``).
    A range whose low sits past its high matches nothing, like
    Redis answering an empty list instead of an error. A pure
    function of the list and the bounds."""
    out = []
    for member, score in ordered:
        if score < low or (score == low and low_exclusive):
            continue
        if score > high or (score == high and high_exclusive):
            continue
        out.append((member, score))
    return out


def _parse_zlex_bound(value) -> tuple[tuple[int, str], bool]:
    """One ZRANGEBYLEX bound as ((rank, text), exclusive): a
    string parsed the way Redis parses it — \"-\" for the lowest
    member there is, \"+\" for the highest, \"[name\" for an
    inclusive bound at that member name, \"(name\" for an
    exclusive bound just past it. The rank orders the ends
    against real names — 0 for \"-\", 1 for a member name, 2 for
    \"+\" — so a bound of \"+\" as the low end sits past every
    member and matches nothing, the way Redis answers an empty
    list instead of an error, and a bound of \"-\" as the high
    end sits before every member the same way. Anything else —
    a non-string, or a string starting with anything but \"-\",
    \"+\", \"[\", \"(\" — is a ValueError, like a bad zrangebyscore
    bound. A pure function of the bound."""
    if not isinstance(value, str):
        raise ValueError(
            "zrangebylex bounds must be strings")
    if value == "-":
        return (0, ""), False
    if value == "+":
        return (2, ""), False
    exclusive = value.startswith("(")
    if value.startswith("[") or exclusive:
        return (1, value[1:]), exclusive
    raise ValueError(
        f"zrangebylex bound {value!r} must be \"-\", \"+\", "
        "\"[name\", or \"(name\"")


def _zset_in_lex_range(
        names: list[str], low: tuple[int, str],
        low_exclusive: bool, high: tuple[int, str],
        high_exclusive: bool) -> list[str]:
    """The member names of ``names`` — already in lexicographic
    order — that fall in the range: at least ``low`` (strictly
    past it when ``low_exclusive``) and at most ``high``
    (strictly below it when ``high_exclusive``). The bounds ride
    as (rank, text) pairs from ``_parse_zlex_bound``, and a
    member name rides as (1, name), so the ends order against
    real names — a low of \"+\" sits past every member and a high
    of \"-\" before every member, and either makes the range
    match nothing, like Redis answering an empty list instead
    of an error. A pure function of the list and the bounds."""
    out = []
    for name in names:
        key = (1, name)
        if key < low or (key == low and low_exclusive):
            continue
        if key > high or (key == high and high_exclusive):
            continue
        out.append(name)
    return out


# Streams (XADD), Redis-style append-only logs. A stream rides in
# _data as a JSON object with a marker prefix, the same trick the
# hash and the geo set use — one string in the same keyspace every
# other value lives in, so snapshots, the sorted index, TTL expiry,
# and `get` all treat a stream key like any other key — with the
# prefix so an XADD can tell a stream apart from a plain string
# and answer WRONGTYPE on the latter instead of appending to it.
# The JSON is {"last": "ms-seq", "entries": [["ms-seq", {field:
# value, ...}], ...]}: the entries in ID order, "last" the
# greatest ID appended, dumped with sorted keys and no spaces, so
# the encoding is a pure function of the entries and every node
# applying the same log computes the same bytes. Since v0.87.0
# the JSON also carries an optional "entries_added" — the count
# of entries ever appended, advanced by one at xadd apply time,
# so it survives trims and deletes that shrink "entries" (and a
# stream created before v0.87.0 carries no counter until its next
# append, when it starts from the entries still present — the
# entries it lost to trims before the upgrade are not counted).
# Since v0.88.0 it also carries an optional
# "max_deleted_entry_id" — the ID of the last entry a trim or
# delete took, "0-0" when nothing was ever deleted — advanced at
# apply time whenever a trim or delete drops an entry, to the
# greatest ID among the ones that went, so it never moves
# backwards when an older entry goes after a newer one already
# did. A stream created before v0.88.0 carries no field until
# its first delete after the upgrade, and reports "0-0" until
# then — the entries it lost before the upgrade are not
# knowable, like the pre-v0.87.0 counter.
# A stream deleted outright — trimmed to empty, or DEL'd — loses
# both counters with the key, like Redis, so a fresh stream starts
# at 0 again. XINFO STREAM reports them as "entries_added" and
# "max_deleted_entry_id". A plain `get` on
# a stream key returns the encoded blob, not an entry, exactly as
# it does for a hash key. XTRIM (v0.66.0) trims the entries from
# the front — MAXLEN keeps at most N, MINID drops every entry
# below an ID — and the top ID ("last") never moves when entries
# are trimmed, so an xadd after a trim still refuses an ID at or
# below the old top; trimming the last entry deletes the key,
# like an hdel that removes the last field. XRANGE / XLEN
# (v0.64.0) read the entries back; XREAD (v0.65.0) reads the
# entries appended after one ID per stream, blocking for new ones
# when asked. XREADGROUP (v0.67.0) adds consumer groups to the
# same blob: an optional "groups" key mapping a group name to
# {"last_delivered": "ms-seq" or None, "pending": {"ms-seq":
# {"consumer": name, "deliveries": n, "delivered_ms": ms}}} — the
# last entry the group was handed (None when it was created on an
# empty stream with "$", so every later entry counts as new), and
# the pending entries list: every entry handed out and not yet
# acked, with which consumer holds it, how many times it has been
# delivered, and — since v0.71.0 — the wall-clock millisecond of
# its last delivery, so XPENDING in per-entry form can report how
# long each entry has been idle. Since v0.72.0 XCLAIM can move a
# pending entry to another consumer once it has been idle long
# enough, re-stamping that same delivery time. Since v0.69.0 a group may also
# carry "entries_read", the count an XGROUP SETID ... ENTRIESREAD
# set — XGROUP SETID moves last_delivered (and optionally
# entries_read), XGROUP DESTROY drops the whole group, and XGROUP
# DELCONSUMER drops one consumer and its pending entries. Since
# v0.70.0 a group may also carry "consumers", a map of consumer
# name to {"last_seen_ms": n} — the wall-clock millisecond of the
# last delivery that consumer was handed, fixed by the leader at
# log time (like an xadd auto ID), so XINFO CONSUMERS can report
# how long each consumer has been idle. Since v0.74.0 the record
# also carries "last_delivered_id" — the newest entry ID ever
# handed to that consumer, so XINFO CONSUMERS can report the
# consumer's lag: the entries in the stream past that ID. Since
# v0.89.0 the group may also carry "entries_upto" — the number of
# entries appended at or before its last_delivered, and each
# consumer record may carry one too, the number appended at or
# before that consumer's last_delivered_id — so XINFO GROUPS and
# XINFO CONSUMERS can report the lag from the entries-added
# counter (entries_added minus entries_upto) instead of counting
# the entries still in the stream, which undercounts whenever a
# trim or delete took entries the group or consumer never read.
# The count is maintained where last_delivered moves: a create
# sets it from the start ID ("$" the entries added so far, "0"
# zero), a ">" delivery advances it past the entries it handed
# out, and a SETID recomputes it from the ID it moved to — a
# group or consumer from before v0.89.0 carries no count, and
# reads like one whose lag is derived from the counters when
# they can prove it and counted from the surviving entries when
# they cannot. A
# consumer only appears there
# once it has been handed at least one entry: a readgroup that
# hands out nothing writes nothing at all, so a consumer that
# only ever polled an empty group is not listed. The groups ride
# in the same blob, so they survive snapshots and replay exactly
# like the entries — a group created before a snapshot is still
# there after one — and the blob stays a pure function of
# (entries, groups), so every node computes the same bytes. A
# stream created before groups existed carries no "groups" key at
# all, and reads like one with no groups.
STREAM_PREFIX = "\x00raftkv-stream\x00"

# Largest number of fields one ``xadd`` may carry. The pairs ride
# in one log entry and one frame, so an unbounded list would let
# one entry grow without limit — the same scale as the hset cap,
# for the same reason.
XADD_MAX_FIELDS = 1000

# Largest number of IDs one ``xack`` may carry. The IDs ride in
# one log entry and one frame, so an unbounded list would let one
# entry grow without limit — the same scale as the xadd cap, for
# the same reason.
XACK_MAX_IDS = 1000

# Largest number of IDs one ``xdel`` may carry, for the same
# reason: the IDs ride in one log entry and one frame.
XDEL_MAX_IDS = 1000
XREADGROUP_MULTI_MAX_STREAMS = 1000

# How many pending entries one ``xautoclaim`` examines when the
# caller gives no COUNT — Redis's default of 100. The count bounds
# the work per call, not the claims: a call can return fewer than
# this many claimed entries when the ones it examined were too
# fresh to take.
XAUTOCLAIM_DEFAULT_COUNT = 100

# A stream ID is two 64-bit halves, milliseconds and sequence,
# Redis's shape: each half is an unsigned 64-bit integer, and 0-0
# is not a valid ID — the first entry in a stream is never 0-0, so
# an ID of 0-0 is smaller than every real entry.
STREAM_ID_MAX = 2 ** 64 - 1


def _parse_stored_stream_id(id_str) -> tuple[int, int]:
    """Parse a stored stream ID — "ms-seq" with both halves digits,
    0-0 allowed: a group's last_delivered can be 0-0 (created with
    start "0", deliver from the very first entry), where an entry
    ID never is. Raises ValueError on any other shape, on a half
    past 2**64 - 1, or on a non-string. Unlike
    ``parse_stream_id``, "*" and "ms-*" are not IDs here — a
    stored ID is always fully explicit."""
    if not isinstance(id_str, str):
        raise ValueError("stored stream id must be a string")
    parts = id_str.split("-")
    if (len(parts) != 2 or not parts[0].isdigit()
            or not parts[1].isdigit()):
        raise ValueError("stored stream id must be \"ms-seq\"")
    ms = int(parts[0])
    seq = int(parts[1])
    if ms > STREAM_ID_MAX or seq > STREAM_ID_MAX:
        raise ValueError(
            "stored stream id halves must be at most 2**64 - 1")
    return ms, seq


def parse_stream_id(id_str) -> tuple[int | str, int | None]:
    """Parse a stream ID: "*" (auto-generate), "ms-*" (auto
    sequence), or "ms-seq" (explicit) — returning ("*", None) for
    a fully automatic ID, (ms, None) for "ms-*", and (ms, seq) for
    an explicit ID. Raises ValueError on any other shape, on a
    half past 2**64 - 1, or on the 0-0 ID, which is smaller than
    every real entry. A leading zero is fine — "007-01" parses as
    (7, 1) — since the parts are integers, not strings."""
    if not isinstance(id_str, str):
        raise ValueError("stream id must be a string")
    if id_str == "*":
        return "*", None
    parts = id_str.split("-")
    if (len(parts) != 2 or not parts[0].isdigit()
            or (parts[1] != "*" and not parts[1].isdigit())):
        raise ValueError(
            "stream id must be \"*\", \"ms-seq\", or \"ms-*\"")
    ms = int(parts[0])
    if ms > STREAM_ID_MAX:
        raise ValueError(
            "stream id milliseconds must be at most 2**64 - 1")
    if parts[1] == "*":
        return ms, None
    seq = int(parts[1])
    if seq > STREAM_ID_MAX:
        raise ValueError(
            "stream id sequence must be at most 2**64 - 1")
    if ms == 0 and seq == 0:
        raise ValueError("stream id must be greater than 0-0")
    return ms, seq


def parse_stream_range_bound(bound: str) -> tuple[int, int]:
    """Parse one XRANGE bound — "-", "+", a bare millisecond, or a
    full "ms-seq" — returning the (ms, seq) pair the bound names.
    "-" is the start of the stream (0, 0), "+" the end
    (2**64 - 1, 2**64 - 1), and a bare millisecond names that
    millisecond with sequence 0, like Redis. Raises ValueError
    on any other shape, on a half past 2**64 - 1, or on a
    non-string. Unlike ``parse_stream_id``, 0-0 is a legal bound:
    it names the very start, and no real entry is ever 0-0, so a
    range from 0-0 covers every entry. A leading zero is fine —
    "007" parses as (7, 0) — since the parts are integers, not
    strings."""
    if not isinstance(bound, str):
        raise ValueError("stream range bound must be a string")
    if bound == "-":
        return 0, 0
    if bound == "+":
        return STREAM_ID_MAX, STREAM_ID_MAX
    parts = bound.split("-")
    if (len(parts) not in (1, 2) or not parts[0]
            or not parts[0].isdigit()):
        raise ValueError(
            "stream range bound must be \"-\", \"+\", \"ms\", or "
            "\"ms-seq\"")
    ms = int(parts[0])
    if ms > STREAM_ID_MAX:
        raise ValueError(
            "stream range bound milliseconds must be at most "
            "2**64 - 1")
    if len(parts) == 1:
        return ms, 0
    if not parts[1].isdigit():
        raise ValueError(
            "stream range bound must be \"-\", \"+\", \"ms\", or "
            "\"ms-seq\"")
    seq = int(parts[1])
    if seq > STREAM_ID_MAX:
        raise ValueError(
            "stream range bound sequence must be at most "
            "2**64 - 1")
    return ms, seq


def _entries_appended_up_to(stream, id_str):
    """The number of entries appended at or before ``id_str`` —
    the entries still in the stream at or below it, plus the ones
    a trim or delete took at or below it — or None when the
    stream's counters cannot prove the second half. The taken
    entries are ``entries_added`` minus the entries still present,
    and every one of them counts when the greatest ID ever taken
    (``max_deleted_entry_id``) is at or below ``id_str`` — and
    there are none to add when nothing was ever taken — but when
    entries past ``id_str`` were taken, the split between the
    taken entries at or below it and past it is not recorded, so
    the count is unknown and the caller falls back to counting
    the surviving entries. A stream created before v0.87.0
    carries no ``entries_added`` and reports the entries still
    present as the count, so the taken half reads as zero — the
    same approximation XINFO STREAM already makes for it — and
    one created before v0.88.0 carries no ``max_deleted_entry_id``,
    so a taken half past ``id_str`` reads as unknown rather than
    guessed. Pure read: no state change."""
    entries = stream["entries"]
    upto = _parse_stored_stream_id(id_str)
    surviving = sum(1 for eid, _fields in entries
                    if parse_stream_id(eid) <= upto)
    added = stream.get("entries_added", len(entries))
    taken = added - len(entries)
    if taken <= 0:
        return surviving
    max_deleted = stream.get("max_deleted_entry_id")
    if (max_deleted is not None
            and _parse_stored_stream_id(max_deleted) <= upto):
        return surviving + taken
    return None


def _lag_after(stream, entries_added, last_id, entries_upto):
    """The lag past ``last_id`` — the entries appended after it
    that have not been read yet — counted from the entries-added
    counter: ``entries_added`` minus the entries appended at or
    before ``last_id``. That count is ``entries_upto`` when the
    group or consumer carries one, else derived from the stream's
    counters when they can prove it, else the entries still in
    the stream past the ID — the count that undercounts whenever
    a trim or delete took entries past the ID that were never
    read. ``last_id`` None means nothing was ever delivered, so
    every entry added counts. Clamped at 0, so a count that runs
    past the entries added never reads negative. Pure read: no
    state change."""
    if last_id is None:
        return entries_added
    upto = entries_upto
    if upto is None:
        upto = _entries_appended_up_to(stream, last_id)
    if upto is not None:
        return max(0, entries_added - upto)
    after = _parse_stored_stream_id(last_id)
    return sum(1 for eid, _fields in stream["entries"]
               if parse_stream_id(eid) > after)


def _stamp_consumer_delivery(state, consumer, seen_ms,
                             delivered_id=None, stream=None):
    """Record that ``consumer`` was handed an entry at wall-clock
    millisecond ``seen_ms`` — fixed by the leader at log time, like
    an xadd auto ID — in the group's "consumers" map:
    ``last_seen_ms`` is replaced, and ``last_delivered_id`` keeps
    the greatest entry ID ever handed to that consumer, so a
    re-read or a claim of an older entry never moves it backwards
    — XINFO CONSUMERS reads the consumer's lag off it. A
    ``delivered_id`` of None leaves the last-delivered ID alone,
    so a stamp that names no entry still records the sighting.
    A record written before v0.74.0 carries no last-delivered ID;
    stamping it adds one, and until then its lag reads None.
    Since v0.89.0 the stamp also keeps ``entries_upto`` — the
    number of entries appended at or before the consumer's newest
    delivery, so XINFO CONSUMERS can count its lag from the
    entries-added counter: when the delivery is the group's
    newest, that is the group's own ``entries_upto``, and
    otherwise it is derived from the stream's counters when they
    can prove it (``stream`` carries them) — a delivery the
    counters cannot place leaves the count where it was, so the
    lag falls back to the surviving entries rather than guessing.
    The count never moves backwards: a delivery only ever hands
    the consumer entries at or past what it was handed before."""
    consumers = state.setdefault("consumers", {})
    record = consumers.get(consumer)
    if record is None:
        record = {}
        consumers[consumer] = record
    record["last_seen_ms"] = seen_ms
    if delivered_id is not None:
        previous = record.get("last_delivered_id")
        if (previous is None
                or _parse_stored_stream_id(delivered_id)
                > _parse_stored_stream_id(previous)):
            record["last_delivered_id"] = delivered_id
            if (delivered_id == state["last_delivered"]
                    and "entries_upto" in state):
                record["entries_upto"] = state["entries_upto"]
            elif stream is not None:
                derived = _entries_appended_up_to(stream,
                                                  delivered_id)
                if derived is not None:
                    record["entries_upto"] = derived


def _xreadgroup_deliver(entries, state, consumer, id_str, count,
                        noack, seen_ms, stream=None):
    """Hand out entries for one stream to one consumer of one
    group — the shared delivery step of a single-stream xreadgroup
    and a multi-stream one. With ``id`` ">" the entries appended
    after the group's last delivery — None means the group was
    created on an empty stream with "$", so every entry is new; a
    bare (0, 0) floor is the same thing, since no real entry is
    ever 0-0 — in ID order, at most ``count`` of them, each
    recorded pending for that consumer (delivery count 1) unless
    ``noack`` rides along, which still advances last_delivered
    but records nothing pending. With any other ID the consumer's
    own pending entries at or after it, in ID order, each re-read
    raising its delivery count by one — unless ``noack`` rides
    along: a NOACK re-read hands the entries back without touching
    the pending record at all, so the delivery count stays where
    the last real delivery left it and the delivery stamp is not
    re-stamped, and the entry's idle keeps running from that
    delivery. An entry trimmed away under KEEPREF is still pending
    but its data is gone, so a re-read skips it: there is nothing
    left to return for it. Mutates the group's pending list and
    last delivery, and returns the handed [(id, fields)] pairs in
    delivery order. It does not stamp the consumer's last-seen
    time or write the stream blob back — the caller does that once
    per stream, with the newest entry handed. ``count`` is the
    budget for this stream alone: a caller sharing one budget
    across streams passes what is left of it. Since v0.89.0 a
    ">" delivery also advances the group's ``entries_upto`` — the
    entries appended at or before its new last delivery, so XINFO
    GROUPS can count the lag from the entries-added counter:
    derived from the stream's counters when they can prove it
    (``stream`` carries them — a peek passes none, so a peek
    advances nothing), and otherwise carried forward from the
    count the group already held plus the entries this delivery
    handed out. A re-read never moves it: it hands out entries
    the group was already carried past."""
    if id_str == ">":
        # New entries: everything after the group's last
        # delivery.
        last = state["last_delivered"]
        after = ((0, 0) if last is None
                 else _parse_stored_stream_id(last))
        chosen = [(eid, fields) for eid, fields in entries
                  if parse_stream_id(eid) > after]
        if count is not None:
            chosen = chosen[:count]
        if chosen:
            if not noack:
                for eid, _fields in chosen:
                    info = {"consumer": consumer,
                            "deliveries": 1}
                    if seen_ms is not None:
                        info["delivered_ms"] = seen_ms
                    state["pending"][eid] = info
            state["last_delivered"] = chosen[-1][0]
            if stream is not None:
                derived = _entries_appended_up_to(
                    stream, chosen[-1][0])
                if derived is not None:
                    state["entries_upto"] = derived
                elif "entries_upto" in state:
                    state["entries_upto"] += len(chosen)
        return chosen
    # Pending entries: the consumer's own unacked ones, at or
    # after the given ID.
    start = parse_stream_range_bound(id_str)
    by_id = {eid: fields for eid, fields in entries}
    chosen = []
    for eid in sorted(state["pending"], key=parse_stream_id):
        if parse_stream_id(eid) < start:
            continue
        info = state["pending"][eid]
        if info["consumer"] != consumer:
            continue
        if eid not in by_id:
            continue
        if count is not None and len(chosen) >= count:
            break
        chosen.append((eid, by_id[eid]))
        if not noack:
            info["deliveries"] += 1
            if seen_ms is not None:
                info["delivered_ms"] = seen_ms
    return chosen


def _claimable_pending(pending, by_id, claim_min_idle_ms, seen_ms):
    """The pending entries idle long enough to claim, as
    (idle_ms, id) pairs — longest idle first, ID order breaking
    ties, so the order is deterministic across replicas. Only an
    entry with a delivery stamp can prove its idle: one whose
    deliveries all came from replays of pre-v0.71.0 log entries
    carries no stamp and is skipped, like an xclaim without
    FORCE — and one whose data is gone, trimmed away under
    KEEPREF, is skipped too, since there is nothing left to
    return for it. ``seen_ms`` None claims nothing: without the
    leader-fixed now there is nothing to measure idle against.
    Pure read: no state change — the caller does the claiming."""
    if claim_min_idle_ms is None or seen_ms is None:
        return []
    claimable = []
    for eid, info in pending.items():
        if eid not in by_id:
            continue
        delivered_ms = info.get("delivered_ms")
        if delivered_ms is None:
            continue
        idle = seen_ms - delivered_ms
        if idle < claim_min_idle_ms:
            continue
        claimable.append((idle, eid))
    claimable.sort(key=lambda item: (-item[0],
                                     parse_stream_id(item[1])))
    return claimable


def _is_group_map(groups) -> bool:
    """Whether ``groups`` is a well-formed consumer-group map:
    a dict of non-empty group name to {"last_delivered": "ms-seq"
    or None, "pending": {"ms-seq": {"consumer": name,
    "deliveries": n, "delivered_ms": ms}}} — the last entry handed
    to the group (None when it was created on an empty stream with
    "$"), and the pending entries: every entry handed out and not
    yet acked, with which consumer holds it, how many times it has
    been delivered (at least 1 — an entry with 0 deliveries was
    never handed out), and — since v0.71.0 — the wall-clock
    millisecond of its last delivery, absent for an entry whose
    deliveries all came from replays of pre-v0.71.0 log entries,
    which carry no stamp. Since v0.69.0 a group may also carry
    "entries_read" — the count an XGROUP SETID ... ENTRIESREAD
    set, a non-negative integer, absent when no SETID ever set
    it. Since v0.89.0 a group may also carry "entries_upto" — the
    number of entries appended at or before its last_delivered,
    a non-negative integer, absent for a group from before
    v0.89.0 or one created at an ID the counters cannot place.
    Since v0.70.0 a group may also carry "consumers" — a map
    of consumer name to {"last_seen_ms": n, "last_delivered_id":
    "ms-seq"} — the wall-clock millisecond of that consumer's
    last delivery, a non-negative integer, and the newest entry
    ID ever handed to that consumer, absent for a consumer whose
    deliveries all came from replays of pre-v0.74.0 log entries,
    which carry no last-delivered ID — and since v0.89.0 the
    record may also carry "entries_upto", the number of entries
    appended at or before that newest entry, a non-negative
    integer, absent when the counters could not place the
    delivery. A plain string can only pass
    this by being hand-built to the exact shape — the same class of
    collision the hash check has — so an XREADGROUP trusts the
    shape."""
    if not isinstance(groups, dict):
        return False
    for name, group in groups.items():
        if not isinstance(name, str) or not name:
            return False
        if (not isinstance(group, dict)
                or not {"last_delivered", "pending"} <= set(group)
                or not set(group) <= {"last_delivered", "pending",
                                      "entries_read", "consumers",
                                      "entries_upto"}):
            return False
        last = group["last_delivered"]
        if last is not None:
            try:
                _parse_stored_stream_id(last)
            except ValueError:
                return False
        if "entries_read" in group:
            entries_read = group["entries_read"]
            if (not isinstance(entries_read, int)
                    or isinstance(entries_read, bool)
                    or entries_read < 0):
                return False
        if "entries_upto" in group:
            entries_upto = group["entries_upto"]
            if (not isinstance(entries_upto, int)
                    or isinstance(entries_upto, bool)
                    or entries_upto < 0):
                return False
        if "consumers" in group:
            consumers = group["consumers"]
            if not isinstance(consumers, dict):
                return False
            for consumer, seen in consumers.items():
                if not isinstance(consumer, str) or not consumer:
                    return False
                if (not isinstance(seen, dict)
                        or not {"last_seen_ms"} <= set(seen)
                        or not set(seen) <= {"last_seen_ms",
                                             "last_delivered_id",
                                             "entries_upto"}):
                    return False
                last_seen = seen["last_seen_ms"]
                if (not isinstance(last_seen, int)
                        or isinstance(last_seen, bool)
                        or last_seen < 0):
                    return False
                if "last_delivered_id" in seen:
                    try:
                        _parse_stored_stream_id(
                            seen["last_delivered_id"])
                    except ValueError:
                        return False
                if "entries_upto" in seen:
                    entries_upto = seen["entries_upto"]
                    if (not isinstance(entries_upto, int)
                            or isinstance(entries_upto, bool)
                            or entries_upto < 0):
                        return False
        pending = group["pending"]
        if not isinstance(pending, dict):
            return False
        for entry_id, info in pending.items():
            try:
                _parse_stored_stream_id(entry_id)
            except ValueError:
                return False
            if (not isinstance(info, dict)
                    or not {"consumer", "deliveries"} <= set(info)
                    or not set(info) <= {"consumer", "deliveries",
                                         "delivered_ms"}):
                return False
            if (not isinstance(info["consumer"], str)
                    or not info["consumer"]):
                return False
            deliveries = info["deliveries"]
            if (not isinstance(deliveries, int)
                    or isinstance(deliveries, bool)
                    or deliveries < 1):
                return False
            if "delivered_ms" in info:
                delivered_ms = info["delivered_ms"]
                if (not isinstance(delivered_ms, int)
                        or isinstance(delivered_ms, bool)
                        or delivered_ms < 0):
                    return False
    return True


def is_stream(value) -> bool:
    """Whether ``value`` is a stream blob: a string carrying the
    marker prefix and a JSON object with "last" and "entries" —
    and, since v0.67.0, an optional "groups" consumer-group map,
    and since v0.87.0 an optional "entries_added" — the count of
    entries ever appended, a non-negative integer — and since
    v0.88.0 an optional "max_deleted_entry_id" — the ID of the
    last entry a trim or delete took, an explicit "ms-seq" ID
    (0-0 allowed, it means nothing was ever deleted) — behind it.
    A plain string can only pass this by being hand-built to the
    exact shape — the same class of collision the hash check has
    — so an XADD trusts the shape. A stream created before groups
    existed carries no "groups" key, and reads like one with no
    groups; one created before v0.87.0 carries no "entries_added"
    key, and reads like one whose count is the entries still
    present; one created before v0.88.0 carries no
    "max_deleted_entry_id" key, and reads like one from which
    nothing was ever deleted."""
    if not isinstance(value, str) or not value.startswith(STREAM_PREFIX):
        return False
    try:
        data = json.loads(value[len(STREAM_PREFIX):])
    except (ValueError, TypeError):
        return False
    if (not isinstance(data, dict)
            or not {"last", "entries"} <= set(data)
            or not set(data) <= {"last", "entries", "groups",
                                 "entries_added",
                                 "max_deleted_entry_id"}):
        return False
    last = data["last"]
    if last is not None:
        try:
            _, last_seq = parse_stream_id(last)
        except ValueError:
            return False
        if last_seq is None:
            # A stored top ID is always fully explicit — "ms-*"
            # is a request, never a stored ID.
            return False
    entries = data["entries"]
    if not (isinstance(entries, list)
            and all(isinstance(e, list) and len(e) == 2
                    and isinstance(e[0], str)
                    and isinstance(e[1], dict)
                    and all(isinstance(f, str)
                            and isinstance(v, str)
                            for f, v in e[1].items())
                    for e in entries)):
        return False
    if "entries_added" in data:
        added = data["entries_added"]
        if (not isinstance(added, int) or isinstance(added, bool)
                or added < 0):
            return False
    if "max_deleted_entry_id" in data:
        deleted = data["max_deleted_entry_id"]
        if not isinstance(deleted, str):
            return False
        try:
            _, deleted_seq = parse_stream_id(deleted)
        except ValueError:
            return False
        if deleted_seq is None:
            # A recorded deletion is always fully explicit —
            # "ms-*" is a request, never a stored ID.
            return False
    if "groups" in data and not _is_group_map(data["groups"]):
        return False
    return True


def _stream_data(value: str) -> dict:
    """The {"last": ..., "entries": ...} dict behind a stream blob
    — with the optional "groups", "entries_added", and
    "max_deleted_entry_id" keys when the stream has them. Only
    called on values ``is_stream`` already accepted, so the JSON
    is a dict with a valid last ID and a list of [id, fields]
    entries and the parse cannot fail."""
    return json.loads(value[len(STREAM_PREFIX):])


def _stream_value(stream: dict) -> str:
    """A stream dict as a stored blob: the marker prefix plus the
    JSON, keys sorted and no spaces, so the same entries always
    encode to the same bytes on every node."""
    return STREAM_PREFIX + json.dumps(stream, sort_keys=True,
                                      separators=(",", ":"))


def _acked_by_every_group(entry_id: str, groups: dict) -> bool:
    """Whether every consumer group has acked ``entry_id``: the
    group read it — its ID is at or below the group's
    last_delivered — and it is no longer pending there, since an
    ack removes it from the pending list. A group whose
    last_delivered is None has read nothing yet, so nothing is
    acked by it; a group created with SETID past the entry counts
    it as read, exactly as Redis does. With no groups at all the
    answer is vacuously True."""
    entry = _parse_stored_stream_id(entry_id)
    for group in groups.values():
        last = group["last_delivered"]
        if last is None or entry > _parse_stored_stream_id(last):
            return False
        if entry_id in group["pending"]:
            return False
    return True


def _note_deleted(stream: dict, deleted_ids) -> None:
    """Record the greatest ID among ``deleted_ids`` as the
    stream's ``max_deleted_entry_id`` (since v0.88.0) — the ID of
    the last entry a trim or delete took, "0-0" when nothing was
    ever deleted — taking the max of the new IDs and the recorded
    one, since a delete can take an older entry after a newer one
    already went: an xdel of a middle entry after the head was
    trimmed, or a trim that only reaches older entries because a
    newer one was deleted first. A stream created before v0.88.0
    carries no field and starts from "0-0": the entries it lost
    to trims before the upgrade are not knowable, like the
    pre-v0.87.0 entries-added counter. Nothing to record when the
    list is empty."""
    if not deleted_ids:
        return
    newest = max(_parse_stored_stream_id(i) for i in deleted_ids)
    current = stream.get("max_deleted_entry_id")
    if (current is None
            or newest > _parse_stored_stream_id(current)):
        stream["max_deleted_entry_id"] = f"{newest[0]}-{newest[1]}"


def _trim_stream(stream: dict, strategy: str, threshold,
                 mode: str | None) -> int:
    """Trim ``stream``'s entries from the front, in place, the
    way XTRIM does — MAXLEN keeps at most ``threshold`` entries
    (the newest ones), MINID drops every entry with an ID below
    ``threshold`` — and answer how many entries went. The top ID
    ("last") never moves: trimming removes entries, it does not
    rewind the stream. A trimmed entry stops being pending in
    every group under DELREF, and no mode at all — the default —
    while KEEPREF keeps the pending reference even though the
    entry's data is gone. ACKED drops only entries already acked
    by every group, and stops at the first entry some group has
    not acked, so a later acked entry behind an unacked one stays
    — the trim is a prefix, never a hole in the middle. A dropped
    entry is acked everywhere by definition, so it is pending
    nowhere and there are no references left to drop. The caller
    decides what an empty stream means — XTRIM deletes the key,
    and an inline XADD trim deletes it too, since the stream is
    gone either way."""
    entries = stream["entries"]
    if strategy == "MAXLEN":
        removed = max(0, len(entries) - threshold)
    else:
        min_id = parse_stream_range_bound(threshold)
        removed = 0
        for entry_id, _fields in entries:
            if parse_stream_id(entry_id) < min_id:
                removed += 1
            else:
                break
    if mode == "ACKED":
        acked = 0
        for entry_id, _fields in entries[:removed]:
            if _acked_by_every_group(entry_id,
                                     stream.get("groups", {})):
                acked += 1
            else:
                break
        removed = acked
    if removed:
        if mode not in ("KEEPREF", "ACKED"):
            gone = {entry_id for entry_id, _f in entries[:removed]}
            for group in stream.get("groups", {}).values():
                pending = group["pending"]
                for entry_id in list(pending):
                    if entry_id in gone:
                        del pending[entry_id]
        # The greatest ID among the entries that went is the new
        # max-deleted-entry-id (since v0.88.0): the removed
        # entries are a prefix in ID order, so the last one is
        # the greatest — and it never moves backwards, since a
        # newer deletion already recorded stays recorded.
        _note_deleted(stream,
                      [entry_id for entry_id, _f in entries[:removed]])
        stream["entries"] = entries[removed:]
    return removed


def _next_seq_at(ms: int, seq: int) -> tuple[int, int]:
    """(ms, seq + 1), rolling into the next millisecond when the
    sequence would pass 2**64 - 1 — like Redis, which never lets
    a sequence overflow its half of the ID."""
    if seq >= STREAM_ID_MAX:
        return ms + 1, 0
    return ms, seq + 1


def _auto_stream_id(auto_ms: int, last_ms: int | None,
                    last_seq: int | None) -> tuple[int, int]:
    """The ID an auto-generated ("*") xadd gets: the leader's
    millisecond when it is past the stream's last one, else the
    last millisecond with the next sequence — so the ID is always
    greater than the last one, however far behind the leader's
    clock the stream's top has run. A bare 0 millisecond on an
    empty stream is 0-1, since 0-0 is not a valid ID."""
    if last_ms is None:
        return (0, 1) if auto_ms == 0 else (auto_ms, 0)
    if auto_ms > last_ms:
        return auto_ms, 0
    return _next_seq_at(last_ms, last_seq)


def _is_integer_string(s: str) -> bool:
    """Whether ``s`` is a Redis-style integer: an optional sign
    followed by digits only. ``int()`` alone is too lenient — it
    accepts whitespace and underscores ("1_0", " 1"), which Redis
    rejects — so the shape is checked first and ``int()`` only
    parses what already looks like an integer."""
    if s.startswith(("+", "-")):
        s = s[1:]
    return bool(s) and s.isdigit()


_FLOAT_RE = re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")


def _parse_float_string(s: str) -> float | None:
    """Parse ``s`` as a Redis-style float, or None when it is not
    one. ``float()`` alone is too lenient — it accepts "inf",
    "nan", whitespace, and underscores, which Redis rejects — so
    the shape is checked first and ``float()`` only parses what
    already looks like a number. The result is still checked for
    finiteness by the caller: "1e999" has the right shape but no
    finite value."""
    if not _FLOAT_RE.match(s):
        return None
    return float(s)


def _format_float(value: float) -> str:
    """Format a float the way Redis formats an INCRBYFLOAT result:
    the shortest string that round-trips, with a trailing ".0"
    dropped so an integral result reads "2", not "2.0" — the same
    "%.17Lg" output Redis produces for one."""
    s = repr(value)
    if s.endswith(".0"):
        s = s[:-2]
    return s


def is_hll(value) -> bool:
    """Whether ``value`` is a HyperLogLog blob: a string of exactly
    the HLL length carrying the marker prefix. A plain string can
    only pass this by being hand-built to the exact length with
    the exact prefix — the same class of collision Redis's own
    encoding check has — so a PFADD / PFCOUNT trusts the shape."""
    return (isinstance(value, str)
            and len(value) == HLL_VALUE_LENGTH
            and value.startswith(HLL_PREFIX))


def _hll_registers(value: str) -> bytearray:
    """The register bytes behind an HLL blob, as a mutable
    bytearray — the prefix stripped, the rest decoded latin-1,
    one byte per register. Only called on values ``is_hll``
    already accepted, so every character is at most U+00FF and
    the decode cannot fail."""
    return bytearray(value[len(HLL_PREFIX):].encode("latin-1"))


def _hll_value(registers) -> str:
    """Registers as a stored blob: the marker prefix plus the
    registers encoded latin-1, one byte each."""
    return HLL_PREFIX + bytes(registers).decode("latin-1")


def _hll_add(registers: bytearray, element: str) -> bool:
    """Hash one element into ``registers``: the top
    ``HLL_PRECISION`` bits of the SHA-256 pick the register, the
    remaining bits give rho — the position of the first 1-bit,
    1..51 — and the register keeps the largest rho it has seen.
    Returns True when a register rose, False when the element was
    already counted (or hashed no higher than what was there):
    that is what PFADD answers 1 or 0 on. Pure function of
    (registers, element): the same elements in any order build
    the same registers, which is what makes the op replay-safe."""
    digest = hashlib.sha256(element.encode("utf-8")).digest()
    x = int.from_bytes(digest[:8], "big")
    j = x >> (64 - HLL_PRECISION)
    w = x & ((1 << (64 - HLL_PRECISION)) - 1)
    rho = (64 - HLL_PRECISION) - w.bit_length() + 1 if w else \
        (64 - HLL_PRECISION) + 1
    if rho > registers[j]:
        registers[j] = rho
        return True
    return False


def hll_estimate(registers) -> int:
    """The cardinality estimate for a register set: the standard
    HyperLogLog raw estimate — alpha * m**2 / sum(2**-register) —
    with the small-range correction (linear counting off the empty
    registers, while the estimate is under 2.5 * m) and the
    large-range correction (for a 64-bit hash, past 2**64 / 30 —
    unreachable in practice, but the formula is the honest one).
    Rounded to the nearest integer: the estimate is a float, and
    callers compare integers. Pure function of the registers."""
    m = len(registers)
    alpha = 0.7213 / (1 + 1.079 / m)
    estimate = alpha * m * m / sum(2.0 ** -r for r in registers)
    if estimate <= 2.5 * m:
        zeros = sum(1 for r in registers if r == 0)
        if zeros:
            estimate = m * math.log(m / zeros)
    elif estimate > (1 << 64) / 30.0:
        estimate = -(1 << 64) * math.log(
            1.0 - estimate / (1 << 64))
    return int(round(estimate))


class KVStore:
    def __init__(self) -> None:
        self._data: dict[str, str] = {}
        # Sorted index of the store's keys, maintained on every
        # write: a ``set`` of a new key inserts it in sorted order
        # (bisect finds the position in O(log n)); a ``del``
        # removes it; a ``set`` of a key already present and a CAS
        # touch no index entry, since the key is already there.
        # A scan then seeks to its cursor with bisect and walks
        # forward, so one page costs O(page + log n) instead of
        # sorting the whole matching keyspace per page. The index
        # is derived state, exactly like ``_data``: replaying the
        # log rebuilds it entry by entry, and ``load`` rebuilds it
        # from the snapshot state, so every node holding the same
        # log computes the same index.
        self._keys: list[str] = []
        # Expiry deadlines, in log-index units: ``_expiry[key]`` is
        # the log index at which the key stops existing. A ``set``
        # carrying ``ttl_entries`` (see ``apply``) records
        # ``index + ttl_entries`` here; when the node applies any
        # entry at index ``i`` it first drops every key whose
        # deadline is <= ``i`` (see ``expire_up_to``). The unit is
        # deliberately log entries, not wall-clock seconds: every
        # node applies the same log in the same order, so every
        # node computes the same deadline and purges the key at
        # the same log position — replicas can never disagree
        # about whether a key is alive, which a wall-clock TTL
        # (clocks skew, apply times differ) could never promise.
        # The honest limit is the unit itself: on a quiet cluster
        # a key can live arbitrarily long in wall-clock time, and
        # on a busy cluster it can expire quickly — the TTL is a
        # distance in the log, not a duration. Derived state like
        # ``_keys``: replaying the log rebuilds it entry by entry,
        # and ``load`` restores it from the snapshot.
        self._expiry: dict[str, int] = {}
        # Wall-clock expiry deadlines, the opt-in variant of the
        # same idea: ``_wall_expiry[key]`` is the absolute Unix
        # time (``time.time()`` seconds) at which the key stops
        # existing, fixed once by the leader when the ``setex``
        # entry was logged — or when a ``set`` carried EX / PX /
        # EXAT / PXAT — and stored in the entry itself — or
        # when an ``expireat`` / ``pexpireat`` entry fixed one
        # on a key that already exists — so every replica
        # applies the same deadline, and replaying the log or
        # installing a snapshot restores it exactly.
        # The leader's clock is the only one that matters for
        # the deadline; each node enforces it against its own
        # clock (a background sweep plus a purge before serving
        # a read — see RaftNode), so two nodes' clocks may
        # disagree briefly about whether a key is alive, the
        # way a wall-clock TTL always can. That is the honest
        # limit of this variant, and why it is opt-in: the
        # log-entry deadline above stays the default, and the
        # two kinds never mix on one key — a fresh ``set`` (with
        # or without a log TTL) drops the wall deadline, and a
        # ``setex`` drops the log deadline, so a key holds at
        # most one kind at a time. Derived state like ``_expiry``:
        # replaying the log rebuilds it entry by entry, and
        # ``load`` restores it from the snapshot.
        self._wall_expiry: dict[str, float] = {}
        # Last-access metadata for OBJECT IDLETIME / FREQ:
        # ``_access[key]`` is ``[last_access, freq, last_decay]``
        # — monotonic-clock seconds of the last noted access,
        # the LFU logarithmic counter (Redis's, starting at
        # LFU_INIT_VAL 5), and the monotonic time the counter
        # was last decayed. Unlike ``_data`` and the deadlines
        # this is LOCAL metadata, never replicated and never in
        # a snapshot, exactly like Redis's LRU/LFU clock: two
        # nodes applying the same log stamp their writes at
        # their own apply times, a read notes access only on
        # the node that served it, and a snapshot install
        # restamps every key (see ``load``), the way a Redis
        # restart resets its clock. It must never feed an
        # ``apply`` result — results stay pure functions of
        # (state, command) for dedup — so it is updated around
        # ``apply``, not inside it. Both halves are tracked at
        # once, where Redis's 24 metadata bits hold one or the
        # other depending on the eviction policy: this store
        # has no maxmemory policy to gate either query on, so
        # IDLETIME and FREQ both answer, at the cost of one
        # small entry per key. There is still no eviction;
        # this is reporting metadata only.
        self._access: dict[str, list] = {}
        # The LFU counter grows probabilistically (see
        # ``note_access``); a per-store generator keeps that
        # randomness out of apply results and lets tests seed
        # or bypass it.
        self._access_rng = random.Random()

    # Sentinel for "key absent": distinct from any value a client can
    # store, so a CAS against a missing key is distinguishable from a
    # CAS against a stored value (including an empty string).
    _MISSING = object()

    def apply(self, command: dict, index: int | None = None) -> dict | None:
        """Apply one committed log command (see
        ``_apply_command``), then note the access locally for
        OBJECT IDLETIME / FREQ: every key the command names
        that exists afterwards was accessed by the write —
        created, updated, or merely looked up by a losing
        conditional, the way Redis's lookupKeyWrite updates
        the LRU clock before the command decides — and a
        named key that no longer exists (deleted, popped
        empty, renamed away) drops its metadata with it. A
        rename carries the source's entry to the new name,
        like Redis moving the object itself. The noting is
        deliberately outside ``_apply_command``: access
        metadata is local and clock-based, so it must never
        change the result, which stays a pure function of
        (state, command) on every node."""
        rename_entry = None
        if command.get("op") in ("rename", "renamenx"):
            rename_entry = self._access.get(command.get("key"))
        # A sort ... STORE looks up its BY/GET pattern
        # targets per member inside ``sort``; collect the
        # keys it actually looked up so they note access
        # too (v0.140.0), the way the read form's serving
        # node notes them. Collection only: the set never
        # feeds the result.
        sort_accessed: set[str] = set()
        result = self._apply_command(
            command, index, sort_accessed=sort_accessed)
        self._note_command_access(
            command, rename_entry,
            sort_accessed if result is not None
            and result.get("status") == "ok" else None)
        return result

    def _note_command_access(self, command: dict,
                             rename_entry,
                             sort_accessed=None) -> None:
        """Note one applied command's accesses (see
        ``apply``). Candidate keys come from the fields
        commands name keys in: ``key`` / ``newkey`` /
        ``destination`` (smove / lmove / blmove) / ``src`` (copy) / ``store``
        (sort ... STORE), the ``keys`` list (bitop and the
        store forms), an mset's / msetnx's ``pairs`` (only
        theirs — an hset's pairs are fields, a zadd's
        members), and an
        xreadgroup_multi's ``streams`` pairs. A sort ...
        STORE also notes the BY/GET pattern target keys it
        actually looked up (``sort_accessed``, collected by
        ``sort``; None when the sort failed, so a failed
        sort notes no target), each distinct target once
        per entry however many members or patterns named
        it, and not again when it is already the source or
        destination candidate — one entry, one access per
        key. Anything that
        is not a string, and any key absent afterwards, is
        skipped or dropped, so a malformed or failed command
        notes nothing it should not — a destination the
        sort deleted (empty result) drops its metadata
        even when a BY lookup read it before the delete."""
        candidates: list[str] = []
        for field in ("key", "newkey", "destination", "src",
                      "store"):
            value = command.get(field)
            if isinstance(value, str):
                candidates.append(value)
        keys = command.get("keys")
        if isinstance(keys, list):
            candidates.extend(k for k in keys
                              if isinstance(k, str))
        if command.get("op") in ("mset", "msetnx"):
            pairs = command.get("pairs")
            if isinstance(pairs, list):
                candidates.extend(
                    pair[0] for pair in pairs
                    if isinstance(pair, (list, tuple)) and pair
                    and isinstance(pair[0], str))
        streams = command.get("streams")
        if isinstance(streams, list):
            candidates.extend(
                pair[0] for pair in streams
                if isinstance(pair, (list, tuple)) and pair
                and isinstance(pair[0], str))
        if sort_accessed:
            candidates.extend(
                key for key in sorted(sort_accessed)
                if key not in candidates)
        if (rename_entry is not None
                and command.get("key") not in self._data
                and isinstance(command.get("newkey"), str)
                and command["newkey"] in self._data):
            # The object moved; its clock and counter move
            # with it instead of starting over.
            self._access[command["newkey"]] = rename_entry
        now = time.monotonic()
        for key in candidates:
            if key in self._data:
                self.note_access(key, now=now)
            else:
                self._access.pop(key, None)

    def _apply_command(self, command: dict,
                       index: int | None = None,
                       sort_accessed=None) -> dict | None:
        """Apply one committed log command. Commands are dicts like
        {"op": "set", "key": "k", "value": "v"}, {"op": "mset",
        "pairs": [["k1", "v1"], ["k2", "v2"]]}, or {"op": "del",
        "keys": ["k1", "k2"]} (a pre-v0.169.0 del names one
        "key" instead).

        ``index`` is the log index of the entry being applied: a
        ``set`` carrying ``ttl_entries`` (a positive number of log
        entries) records a deadline of ``index + ttl_entries`` for
        the key, so the key lives for exactly that many further
        entries and is purged when the log reaches the deadline
        (see ``expire_up_to``). A TTL without a log position is
        meaningless, so a ``set`` with ``ttl_entries`` and no
        index raises; callers that apply commands outside a log
        (unit tests, mostly) pass no TTL. A ``set`` carrying a
        ``wall_deadline`` — SET ... EX / PX / EXAT / PXAT, fixed
        by the leader at log time — records a wall-clock deadline
        instead, and drops any log-entry deadline, so a key still
        holds at most one kind of TTL; a ``wall_deadline``
        already past at log time (``delete_now``) deletes the key
        outright instead of recording it. A plain ``set`` without
        a TTL clears
        any deadline the key had — like Redis, a fresh SET drops
        the old TTL — and so do an ``mset`` without a TTL and
        ``del``. A ``set`` carrying NX or XX is
        conditional instead of unconditional: NX writes only
        when the key does not exist, XX only when it does, and
        a losing set writes nothing at all — the value and any
        deadline stay exactly as they were — and answers ``set``
        0, while a winning one answers ``set`` 1. A ``set``
        carrying KEEPTTL preserves whatever deadline the key
        had (log-entry or wall-clock) instead of clearing it
        like a plain set; a set carrying ``ttl_entries`` records
        a fresh deadline instead, and drops the wall one, so a
        key still holds at most one kind of TTL. A ``set``
        carrying GET answers with the old value the key held
        at this exact point in the log — None when the key was
        absent — alongside ``set`` 1, so one round trip both
        swaps the value and reports what it replaced, like
        Redis SET ... GET; a losing conditional set answers
        ``old_value`` None, because the condition failed and
        there is no old value to report. GET changes nothing
        about the write itself: a winning GET set clears the
        deadline like a plain set (or keeps it with KEEPTTL),
        and a losing one writes nothing at all. An ``mset`` carrying
        ``ttl_entries`` sets the same deadline (its entry's
        index + the TTL) on every pair it touches, so the whole
        batch expires together. A successful CAS keeps the key's
        deadline, and so does a successful incr, an incrbyfloat,
        a getset, an hset, and an hdel that leaves fields behind:        all five are updates of the value, not fresh sets, so
        none must resurrect a key that is about to expire. (An
        hdel that removes the last field deletes the key, and
        the deadline goes with it.) A bitop is a fresh set of its
        destination, so it clears the destination's deadline, like
        a plain set — and when every input is empty it deletes the
        destination outright, deadline and all. A zunionstore /
        zinterstore is a fresh set of its destination too, like a
        bitop — it clears the destination's deadline, and when the
        result is empty it deletes the destination outright,
        deadline and all. A zrangestore / zdiffstore is a fresh
        set of its destination the same way, as is a
        sinterstore / sunionstore / sdiffstore. A ``sort``
        carrying ``store`` is a fresh set of its destination
        too — the ordered result lands there as a list, any
        deadline it had cleared, and an empty result deletes
        the destination outright, deadline and all. A
        ``setex`` / ``psetex`` carries an absolute wall-clock deadline
        (``wall_deadline``, fixed by the leader before the entry
        was logged) instead of a log distance: it is recorded
        the same way, purged by the wall-clock path (see
        ``expire_wall_up_to``) instead of the log path, and a
        plain ``set`` clears it just as it clears a log deadline.

        Returns a result dict for commands whose outcome depends on the
        state at apply time — currently "set", "cas", "expire", "expireat",
        "pexpireat", "pexpire", "persist", "incr", "incrbyfloat", "setnx", "msetnx", "getset", "append", "getdel",
        "setrange", "getex", "setbit", "bitop", "pfadd", "hset", "hdel", "sadd", "srem",
        "sinterstore", "sunionstore", "sdiffstore", "spop", "smove",
        "lpush",
        "rpush", "lpop", "rpop", "lmpop", "blmpop", "blpop", "brpop", "lmove", "blmove", "lrem", "lset", "ltrim", "linsert",
        "rename", "renamenx", "copy", "sort", "restore",
        "geoadd", "zadd", "zrem", "zremrangebyscore",
        "zremrangebyrank", "zremrangebylex", "zunionstore",
        "zinterstore", "zrangestore", "zdiffstore", "xadd", "xtrim", "xdel", "xgroup_create", "xreadgroup",
        "xreadgroup_multi", "xack",
        "xclaim", "xautoclaim", "xgroup_setid", "xgroup_destroy",
        "xgroup_delconsumer", "xgroup_createconsumer", "flushdb",
        "unlink", and "del" (how many of the named keys went).
        The result is
        what the leader hands back to the waiting client and what the
        dedup table caches for retries, so it must be a pure function
        of (state before, command): every node applying the same log
        computes the same result.
        """
        op = command.get("op")
        if op == "set":
            # A plain set writes unconditionally, but a set may
            # also carry Redis's conditional flags, decided here,
            # at this exact point in the log, like a CAS: NX sets
            # only when the key does not exist, XX only when it
            # does — a losing set writes nothing, leaves the value
            # and any deadline untouched, and answers ``set`` 0,
            # while a winning one answers ``set`` 1. KEEPTTL
            # preserves whatever deadline the key had (log-entry
            # or wall-clock) instead of clearing it like a plain
            # set; without it a fresh set is a new life for the
            # key and both deadlines are dropped, and a set
            # carrying ``ttl_entries`` records a fresh deadline
            # instead. GET answers with the old value alongside
            # ``set`` 1 — None when the key was absent — and a
            # losing conditional set answers ``old_value`` None.
            # The flags were validated on the leader
            # before the entry was logged — NX and XX never
            # together, KEEPTTL never with a TTL, GET a bare
            # boolean — so by apply time they are well-formed.
            key = command["key"]
            get = bool(command.get("get"))
            if command.get("nx") and key in self._data:
                # A losing conditional set answers nil for the
                # old value, like Redis: the condition failed,
                # so there is no old value to report.
                result = {"type": "client_response", "status": "ok",
                          "set": 0}
                if get:
                    result["old_value"] = None
                return result
            if command.get("xx") and key not in self._data:
                result = {"type": "client_response", "status": "ok",
                          "set": 0}
                if get:
                    result["old_value"] = None
                return result
            keepttl = bool(command.get("keepttl"))
            # The old value is whatever the key held at this
            # exact point in the log — None when it was absent —
            # read before the write overwrites it.
            old = self._data.get(key)
            wall = command.get("wall_deadline")
            if wall is not None and command.get("delete_now"):
                # SET ... EXAT / PXAT with a deadline already
                # past at log time: the key dies at once, like
                # an ``expireat`` / ``getex`` whose absolute
                # deadline was already past — the value is never
                # recorded, and an existing key is deleted
                # outright instead of living with a deadline
                # nobody could honour. The set still answers
                # ``set`` 1, with ``deleted`` set when a key
                # actually went, so the apply path fires the
                # ``del`` event for it; a missing key answers
                # ``set`` 1 with nothing deleted and fires
                # nothing, since there was nothing to delete.
                # A losing conditional set never reaches here —
                # NX / XX are decided above — so a past
                # deadline on a losing set deletes nothing.
                result = {"type": "client_response", "status": "ok",
                          "set": 1}
                if key in self._data:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                    self._expiry.pop(key, None)
                    self._wall_expiry.pop(key, None)
                    result["deleted"] = True
                if get:
                    result["old_value"] = old
                return result
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = command["value"]
            ttl = command.get("ttl_entries")
            if wall is not None:
                # SET ... EX / PX / EXAT / PXAT: an inline
                # wall-clock TTL — the leader fixed the absolute
                # deadline at log time, so every replica applies
                # the same one, like a setex. A fresh life on
                # the log side too: any log-entry deadline the
                # key had is dropped, so a key still holds at
                # most one kind of TTL.
                self._wall_expiry[key] = float(wall)
                self._expiry.pop(key, None)
            elif ttl is not None:
                if index is None:
                    raise ValueError(
                        "ttl_entries needs the log index of the "
                        "entry being applied")
                self._expiry[key] = index + ttl
                # An explicit TTL is a fresh life on the wall
                # side too: the wall deadline is dropped, so a
                # key still holds at most one kind of TTL.
                self._wall_expiry.pop(key, None)
            elif keepttl:
                # KEEPTTL keeps both deadlines exactly as they
                # were — a missing key has none to keep, so a
                # KEEPTTL set of a new key simply records none.
                pass
            else:
                self._expiry.pop(key, None)
                # A fresh set drops the wall-clock deadline too:
                # a key holds at most one kind of TTL, and a
                # plain set is a new life for the key either way.
                self._wall_expiry.pop(key, None)
            result = {"type": "client_response", "status": "ok",
                      "set": 1}
            if get:
                result["old_value"] = old
            return result
        elif op in ("setex", "psetex"):
            # Set a key with a wall-clock TTL, Redis SETEX /
            # PSETEX (v0.147.0, the millisecond form): the
            # value is written like a ``set``, and the key dies
            # when the wall clock reaches ``wall_deadline`` — an
            # absolute Unix time, fixed once by the leader when
            # the entry was logged and carried in the command
            # itself, so every replica applies the same deadline
            # and a replay or a snapshot restores it exactly.
            # Like a plain set it is a fresh life for the key: any
            # log-entry deadline the key had is dropped, so the
            # two TTL kinds never mix on one key. The deadline
            # needs no log index — it is already absolute — so
            # ``index`` is unused here; a command without one
            # raises instead of recording a deadline nobody
            # could agree on. Returns None: the outcome is
            # always ok once committed.
            key = command["key"]
            deadline = command.get("wall_deadline")
            if deadline is None:
                raise ValueError(
                    f"{op} needs a wall_deadline computed by the "
                    "leader before the entry was logged")
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = command["value"]
            self._expiry.pop(key, None)
            self._wall_expiry[key] = float(deadline)
            return None
        elif op == "mset":
            # A batch set: every pair applies in order at this one
            # log position, so the whole batch is atomic — a read
            # after the entry commits sees all of it, never a
            # prefix. A duplicate key inside the batch keeps the
            # last value, like successive sets. The sorted index
            # is maintained per pair, exactly as for a single set.
            # With ``ttl_entries`` the batch carries one deadline
            # for every pair it touches — the entry's index + the
            # TTL — so the whole batch expires together at one log
            # position, purged by the same ``expire_up_to`` path
            # (and the same ``del`` watch event) as a single set's
            # TTL, and the deadlines ride snapshots with the rest
            # of ``_expiry``. Without a TTL every pair it touches
            # loses any deadline it had, exactly like a plain set.
            # A TTL with no log position is meaningless, like for
            # a single set, so it raises instead of recording a
            # deadline nobody could agree on.
            ttl = command.get("ttl_entries")
            if ttl is not None and index is None:
                raise ValueError(
                    "ttl_entries needs the log index of the "
                    "entry being applied")
            for key, value in command["pairs"]:
                if key not in self._data:
                    bisect.insort(self._keys, key)
                self._data[key] = value
                if ttl is not None:
                    self._expiry[key] = index + ttl
                else:
                    self._expiry.pop(key, None)
                # A fresh batch set drops any wall-clock deadline
                # too, like a plain set: a key holds at most one
                # kind of TTL.
                self._wall_expiry.pop(key, None)
            return None
        elif op == "msetnx":
            # Atomic multi-key set-if-none-exist, Redis MSETNX
            # (v0.148.0): every pair is set, or none is. The
            # existence check for the whole batch runs here,
            # at this exact point in the log, before any pair
            # is written — so if even one named key already
            # exists the batch answers ``msetnx`` 0 and writes
            # nothing at all (existing values and deadlines
            # untouched, absent keys still absent), and two
            # concurrent msetnx batches naming a common key
            # race in log order with exactly one winner, like
            # a CAS. Checking first and writing second is also
            # what makes a duplicate key inside one call behave
            # like Redis: the duplicate is not yet written when
            # it is checked, so it does not block its own
            # batch — the pairs then apply in order and the
            # last value for a repeated key wins, exactly as
            # in an ``mset``. A winning batch's keys are fresh
            # sets with no deadline, like a ``setnx`` (Redis
            # MSETNX carries no TTL, unlike this repo's
            # ``mset`` extension), and new keys join the
            # sorted index per pair.
            pairs = command["pairs"]
            if any(key in self._data for key, _ in pairs):
                return {"type": "client_response", "status": "ok",
                        "msetnx": 0}
            for key, value in pairs:
                if key not in self._data:
                    bisect.insort(self._keys, key)
                self._data[key] = value
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "msetnx": 1}
        elif op == "del":
            # Remove the named keys as one log entry, Redis
            # DEL key [key ...] (v0.169.0): the reply carries
            # ``del``, how many actually went — a missing key
            # counts 0, a key named twice counts once, as in
            # Redis. The count is decided here, at apply time,
            # so a dedup retry returns the first attempt's
            # count instead of deleting keys recreated since.
            # New entries name their keys in ``keys``; a log
            # entry written before v0.169.0 names one ``key``
            # and still applies, answering 1 or 0 for it, so
            # replaying an old log needs no migration.
            keys = command.get("keys")
            if keys is None:
                keys = [command["key"]]
            return {"type": "client_response", "status": "ok",
                    "del": self.delete(keys)}
        elif op == "flushdb":
            # Clear the whole keyspace as one log entry, Redis
            # FLUSHDB (v0.165.0): every key, deadline, and access
            # record goes at this entry's position, so every
            # replica empties at exactly the same log point and
            # a read before it sees the old keyspace while a
            # read after it sees none of it — never a half-
            # flushed prefix. The reply carries how many keys
            # were removed (Redis answers plain OK; the count
            # is decided here, at apply time, so a dedup retry
            # returns the first attempt's count instead of
            # re-flushing whatever was written since). Flushing
            # an empty store is a successful no-op answering 0,
            # like Redis. There is one database here, so this
            # is the whole store; the log, snapshots, and dedup
            # table are not keyspace and are untouched.
            return {"type": "client_response", "status": "ok",
                    "flushdb": self.flushdb()}
        elif op == "unlink":
            # Remove the named keys as one log entry, Redis
            # UNLINK (v0.168.0): like DEL, except many keys at
            # once and the reply carries how many actually
            # went. Redis reclaims the memory asynchronously;
            # here there is no lazy-free thread, so the values
            # drop synchronously at apply time on every
            # replica — the key is gone at this entry's
            # position either way, which is the observable
            # semantics, and no replica can disagree about it.
            # A missing key removes nothing and a key named
            # twice counts once, as in Redis; deadlines and
            # access metadata go with each removed key. The
            # count is decided here, at apply time, so a dedup
            # retry returns the first attempt's count instead
            # of unlinking keys recreated since.
            return {"type": "client_response", "status": "ok",
                    "unlink": self.unlink(command["keys"])}
        elif op == "expire":
            # Set a deadline on an existing key: the key is purged
            # when the log reaches ``index + ttl_entries``, exactly
            # like a ``set`` that carried the same TTL — same units,
            # same purge path (``expire_up_to`` runs before the entry
            # at the deadline applies, on every node), same ``del``
            # watch event when it goes. Unlike a set it does not
            # touch the value, and unlike a set it is a no-op on a
            # missing key: Redis's EXPIRE answers 0 there, so this
            # returns ``expire: 0`` and records nothing instead of
            # an error — the entry still committed (the outcome is
            # decided at apply time, like a CAS), it just did not
            # set a deadline. A key that already has a deadline gets
            # it replaced; a key with none gets one. The deadline
            # rides snapshots with the rest of ``_expiry``, so a
            # node that installs one keeps expiring the key on
            # schedule. Needs the log index, like a set with a TTL:
            # applying one outside a log raises.
            key = command["key"]
            ttl = command.get("ttl_entries")
            if index is None or ttl is None:
                raise ValueError(
                    "expire needs the log index of the entry being "
                    "applied and a ttl_entries count")
            if key not in self._data:
                return {"type": "client_response", "status": "ok",
                        "expire": 0}
            deadline = index + ttl
            if not self._expire_condition_met(key, command,
                                              deadline, "log"):
                # NX / XX / GT / LT not met (v0.145.0): answer
                # 0 and leave value and deadline exactly as
                # they were, naming the recorded deadline on
                # both sides — the dual reporting the TTL
                # queries do — so a cross-kind GT / LT refusal
                # still tells the caller what is recorded.
                return {"type": "client_response", "status": "ok",
                        "expire": 0,
                        "deadline": self._expiry.get(key),
                        "wall_deadline":
                            self._wall_expiry.get(key)}
            self._expiry[key] = deadline
            # Like a set with a TTL, this drops any wall-clock
            # deadline the key had (v0.142.0): a key holds at
            # most one kind of TTL, and expireat already drops
            # the log side the same way — expire was the one
            # path that left both recorded, so the key died at
            # whichever came first while each query reported
            # only its own side.
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "expire": 1, "deadline": deadline}
        elif op in ("expireat", "pexpireat", "pexpire"):
            # Set a wall-clock deadline on an existing key,
            # Redis EXPIREAT / PEXPIREAT / PEXPIRE: the
            # wall-clock analogue of ``expire`` — the value is
            # untouched, only the deadline changes. The
            # deadline is the absolute Unix time in
            # ``wall_deadline`` (seconds; a PEXPIREAT
            # millisecond timestamp was divided by 1000 by the
            # leader before the entry was logged, and a
            # PEXPIRE relative millisecond count was added to
            # the leader's clock the same way — v0.146.0),
            # fixed once by the leader, so every replica applies
            # the same deadline and a replay or a snapshot
            # restores it exactly. Like a ``setex`` it drops the
            # log-entry deadline, so a key holds at most one kind
            # of TTL. A missing key answers 0 and records
            # nothing, like ``expire`` — the entry still
            # committed, it just did not set a deadline. A
            # deadline already past at log time (``delete_now``,
            # set by the leader when it fixed the deadline)
            # deletes the key outright instead of recording a
            # deadline nobody could honour, like a ``getex``
            # whose absolute deadline was already past — the
            # reply is 1 with ``deleted`` set, so the apply path
            # fires the ``del`` event for it. The deadline needs
            # no log index — it is already absolute — so a
            # command without one raises instead of recording a
            # deadline nobody could agree on.
            key = command["key"]
            deadline = command.get("wall_deadline")
            if deadline is None:
                raise ValueError(
                    f"{op} needs a wall_deadline computed by "
                    "the leader before the entry was logged")
            if key not in self._data:
                return {"type": "client_response", "status": "ok",
                        op: 0}
            if not self._expire_condition_met(
                    key, command, float(deadline), "wall"):
                # NX / XX / GT / LT not met (v0.145.0): answer
                # 0, delete nothing even when the new deadline
                # is already past, and name the recorded
                # deadline on both sides, like ``expire``.
                return {"type": "client_response", "status": "ok",
                        op: 0,
                        "deadline": self._expiry.get(key),
                        "wall_deadline":
                            self._wall_expiry.get(key)}
            if command.get("delete_now"):
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        op: 1, "deleted": True}
            self._expiry.pop(key, None)
            self._wall_expiry[key] = float(deadline)
            return {"type": "client_response", "status": "ok",
                    op: 1, "wall_deadline": float(deadline)}
        elif op == "persist":
            # Remove a key's deadline, Redis PERSIST: whichever
            # kind is recorded — log-entry or wall-clock — is
            # cleared (a key holds at most one), the value is
            # untouched, and the key then lives until deleted.
            # Answers 1 when a deadline was removed and 0 when
            # the key is missing or had none — like Redis, both
            # are no-ops, not errors; the entry still committed
            # (the outcome is decided at apply time, like an
            # expire), it just cleared nothing. The reply names
            # what went — ``deadline``, the cleared log-entry
            # purge index, and ``wall_deadline``, the cleared
            # absolute Unix time, each None when that kind was
            # not the one recorded — the same dual reporting
            # the TTL queries do, so a caller can tell which
            # kind of expiry it just cancelled. Needs no log
            # index and no clock: clearing is the same on every
            # replica whenever it applies.
            key = command["key"]
            if key not in self._data:
                return {"type": "client_response", "status": "ok",
                        "persist": 0, "deadline": None,
                        "wall_deadline": None}
            deadline = self._expiry.pop(key, None)
            wall_deadline = self._wall_expiry.pop(key, None)
            removed = deadline is not None or wall_deadline is not None
            return {"type": "client_response", "status": "ok",
                    "persist": 1 if removed else 0,
                    "deadline": deadline,
                    "wall_deadline": wall_deadline}
        elif op == "cas":
            key = command["key"]
            expected = command["expected"]
            current = self._data.get(key, self._MISSING)
            if current is self._MISSING:
                return {"type": "client_response", "status": "cas_failed",
                        "reason": "missing_key", "current": None,
                        "error": f"cas failed: key {key!r} does not exist"}
            if current != expected:
                return {"type": "client_response", "status": "cas_failed",
                        "reason": "mismatch", "current": current,
                        "error": f"cas failed: expected {expected!r} but "
                                 f"current value is {current!r}"}
            # A successful CAS writes a key that already exists, so
            # the sorted index is untouched; a failed or missing-key
            # CAS writes nothing at all.
            self._data[key] = command["value"]
            return {"type": "client_response", "status": "ok",
                    "cas": "success"}
        elif op == "incr":
            # Atomic counter increment, Redis INCR/INCRBY: add
            # ``by`` (default 1) to the key's current value, which
            # must be a base-10 integer string — a missing key
            # counts as 0, so the first incr creates it at ``by`` —
            # and the result must fit a signed 64-bit integer, or
            # the increment errors instead of wrapping. The outcome
            # is decided here, at this exact point in the log, so
            # every node computes the same result and a retry with
            # the same session id returns the first attempt's
            # outcome from the dedup table instead of incrementing
            # twice. A failed incr writes nothing at all, like a
            # failed CAS, but it still committed its entry — the
            # failure is the entry's result, not a client error.
            # A successful incr keeps the key's deadline, like a
            # CAS: it is an update of the value, not a fresh set,
            # so it must not resurrect a key that is about to
            # expire. A new key joins the sorted index, like a set
            # of a new key; the value is stored as its decimal
            # string, so a later get reads back exactly what incr
            # returned.
            key = command["key"]
            by = command.get("by", 1)
            current = self._data.get(key)
            if current is None:
                current_int = 0
            elif (not _is_integer_string(current)
                    or not _INT64_MIN <= int(current) <= _INT64_MAX):
                return {"type": "client_response",
                        "status": "incr_failed",
                        "reason": "not_an_integer",
                        "current": current,
                        "error": f"incr failed: value of {key!r} is "
                                 "not an integer"}
            else:
                current_int = int(current)
            new = current_int + by
            if not _INT64_MIN <= new <= _INT64_MAX:
                return {"type": "client_response",
                        "status": "incr_failed",
                        "reason": "overflow",
                        "current": current,
                        "error": "incr failed: increment would "
                                 "overflow"}
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = str(new)
            return {"type": "client_response", "status": "ok",
                    "value": str(new)}
        elif op == "incrbyfloat":
            # Atomic float increment, Redis INCRBYFLOAT: add
            # ``by`` to the key's current value, which must be a
            # float string — a missing key counts as 0, so the
            # first incrbyfloat creates it at ``by`` — and the
            # result must be finite, or the increment errors
            # instead of producing NaN or Infinity. The outcome
            # is decided here, at this exact point in the log, so
            # every node computes the same result and a retry with
            # the same session id returns the first attempt's
            # outcome from the dedup table instead of adding
            # twice. A failed incrbyfloat writes nothing at all,
            # like a failed incr, but it still committed its
            # entry — the failure is the entry's result, not a
            # client error. A successful one keeps the key's
            # deadline, like an incr, and the value is stored as
            # its formatted string, so a later get reads back
            # exactly what incrbyfloat returned — and a later
            # incr on it fails, since "2.5" is not an integer
            # string.
            key = command["key"]
            by = command.get("by", 1.0)
            current = self._data.get(key)
            if current is None:
                current_float = 0.0
            else:
                current_float = _parse_float_string(current)
                if (current_float is None
                        or not math.isfinite(current_float)):
                    return {"type": "client_response",
                            "status": "incrbyfloat_failed",
                            "reason": "not_a_float",
                            "current": current,
                            "error": "incrbyfloat failed: value of "
                                     f"{key!r} is not a valid float"}
            new = current_float + by
            if not math.isfinite(new):
                return {"type": "client_response",
                        "status": "incrbyfloat_failed",
                        "reason": "overflow",
                        "current": current,
                        "error": "incrbyfloat failed: increment "
                                 "would produce NaN or Infinity"}
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _format_float(new)
            return {"type": "client_response", "status": "ok",
                    "value": _format_float(new)}
        elif op == "setnx":
            # Set-if-not-exists, Redis SETNX: set the key only
            # when it is absent, and answer 1 when it was set,
            # 0 when the key already existed (and the value is
            # left untouched). The outcome is decided here, at
            # this exact point in the log, so two concurrent
            # setnx on the same key race in log order — exactly
            # one wins — and a retry with the same session id
            # returns the first attempt's outcome from the
            # dedup table instead of setting twice. A key that
            # already exists keeps its value and its deadline
            # (the failed attempt writes nothing); a key that
            # is created has no deadline, like a plain set
            # without a TTL, and any stale deadline entry is
            # cleared. A new key joins the sorted index, like a
            # set of a new key.
            key = command["key"]
            if key in self._data:
                return {"type": "client_response", "status": "ok",
                        "setnx": 0}
            bisect.insort(self._keys, key)
            self._data[key] = command["value"]
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "setnx": 1}
        elif op == "getset":
            # Atomically set a key and return its old value, Redis
            # GETSET: the old value is whatever the key held at
            # this exact point in the log — None when the key was
            # absent — and the new value is what the key holds
            # after. The outcome is decided here, at apply time,
            # like a CAS, so a retry with the same session id
            # returns the first attempt's old value from the dedup
            # table instead of setting twice (and a second getset
            # with a different id sees the first one's value as
            # the old value, which is exactly the atomic swap
            # Redis promises). It always writes — even on a
            # missing key, which it creates — so it always fires
            # a set watch event. A key that already exists keeps
            # its deadline, like a CAS or an incr: a getset is an
            # update of the value, not a fresh set, so it must
            # not resurrect a key that is about to expire. A new
            # key joins the sorted index, like a set of a new key.
            key = command["key"]
            old = self._data.get(key)
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = command["value"]
            return {"type": "client_response", "status": "ok",
                    "old_value": old}
        elif op == "append":
            # Append to a string value, Redis APPEND: the key holds
            # its old value plus ``value`` — a missing key is
            # created holding just ``value`` — and the reply
            # carries the new value and its length, the length
            # Redis answers with. The outcome is decided here, at
            # this exact point in the log, so a retry with the
            # same session id returns the first attempt's length
            # from the dedup table instead of appending twice.
            # A value that is not a string fails with WRONGTYPE,
            # like Redis: every value this store holds is a
            # string, so only a hand-built state can do that, but
            # the check keeps the op honest about what it
            # appended to. A failed append writes nothing at all,
            # like a failed incr. A successful append keeps the
            # key's deadline, like a CAS or an incr: it is an
            # update of the value, not a fresh set, so it must
            # not resurrect a key that is about to expire. A new
            # key joins the sorted index, like a set of a new key.
            key = command["key"]
            current = self._data.get(key)
            if current is not None and not isinstance(current, str):
                return {"type": "client_response",
                        "status": "append_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "append failed: value of "
                                 f"{key!r} is not a string"}
            new = (current or "") + command["value"]
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = new
            return {"type": "client_response", "status": "ok",
                    "value": new, "length": len(new)}
        elif op == "getdel":
            # Atomically get a key's value and delete it, Redis
            # GETDEL: the reply carries the value the key held —
            # None when it did not exist — and ``getdel`` 1 when
            # the key was there and is now gone, 0 when there was
            # nothing to delete. The outcome is decided here, at
            # this exact point in the log, so a retry with the
            # same session id returns the first attempt's value
            # from the dedup table instead of deleting a key a
            # later write recreated. A deleted key leaves the
            # sorted index and takes its deadline with it — the
            # key is gone, so there is nothing left to expire.
            # A getdel on a missing key is a no-op, not an error:
            # Redis answers nil there, and the entry still
            # committed (the outcome is the entry's result, not
            # a client error).
            key = command["key"]
            old = self._data.get(key)
            if old is None:
                return {"type": "client_response", "status": "ok",
                        "value": None, "getdel": 0}
            del self._data[key]
            idx = bisect.bisect_left(self._keys, key)
            if idx < len(self._keys) and self._keys[idx] == key:
                del self._keys[idx]
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "value": old, "getdel": 1}
        elif op in ("rename", "renamenx"):
            # Move a key's value to a new name, Redis RENAME /
            # RENAMENX: the value at ``key`` — whatever kind it
            # is, string, hash, sorted set, stream, geo, or HLL
            # blob — moves verbatim to ``newkey`` and ``key``
            # stops existing, in one apply at this exact point
            # in the log, so a retry with the same session id
            # returns the first attempt's result instead of
            # renaming whatever a later write put at ``key``.
            # RENAME overwrites ``newkey`` when it exists;
            # RENAMENX answers ``renamenx`` 0 and writes nothing
            # when it does, like a losing setnx. A missing
            # source is an error in Redis, not a no-op: it
            # fails with ``rename_failed`` / ``renamenx_failed``
            # and reason ``no_such_key``, and a source equal to
            # the destination fails the same way with reason
            # ``same_key`` — Redis answers "source and
            # destination objects are the same" there, it is
            # not a successful no-op (the dispatch rejects a
            # same-name rename before it ever logs; this is the
            # same check for a hand-built entry). Both failures
            # still committed their entry, like a failed incr,
            # so the dedup table caches them. The deadline
            # moves with the value — log-entry and wall-clock
            # alike, at most one kind as ever — replacing
            # whatever deadline the overwritten destination
            # had, exactly as Redis carries the TTL across;
            # a source with no deadline leaves the destination
            # with none. The sorted index loses the source
            # and gains the destination when it is new.
            key = command["key"]
            newkey = command["newkey"]
            if key not in self._data:
                return {"type": "client_response",
                        "status": f"{op}_failed",
                        "reason": "no_such_key",
                        "error": f"{op} failed: no such key "
                                 f"{key!r}"}
            if key == newkey:
                return {"type": "client_response",
                        "status": f"{op}_failed",
                        "reason": "same_key",
                        "error": f"{op} failed: source and "
                                 "destination objects are "
                                 "the same"}
            if op == "renamenx" and newkey in self._data:
                return {"type": "client_response", "status": "ok",
                        "renamenx": 0}
            value = self._data.pop(key)
            idx = bisect.bisect_left(self._keys, key)
            if idx < len(self._keys) and self._keys[idx] == key:
                del self._keys[idx]
            if newkey not in self._data:
                bisect.insort(self._keys, newkey)
            self._data[newkey] = value
            deadline = self._expiry.pop(key, None)
            if deadline is None:
                self._expiry.pop(newkey, None)
            else:
                self._expiry[newkey] = deadline
            wall = self._wall_expiry.pop(key, None)
            if wall is None:
                self._wall_expiry.pop(newkey, None)
            else:
                self._wall_expiry[newkey] = wall
            return {"type": "client_response", "status": "ok",
                    op: 1}
        elif op == "copy":
            # Duplicate a key's value under a new name, Redis
            # COPY: the source stays exactly as it was — value
            # and deadline — and ``newkey`` gains a verbatim
            # copy of the value, whatever kind it is (every
            # kind rides in ``_data`` as an immutable string
            # blob, so the copy can never alias mutable state
            # the source later mutates; a later hset on either
            # key rewrites only that key's blob). Without
            # ``replace`` an existing destination answers
            # ``copy`` 0 and writes nothing, like a losing
            # renamenx; with it the destination is overwritten,
            # value and deadline alike. A missing source also
            # answers ``copy`` 0 — Redis COPY is a no-op there,
            # unlike RENAME's error — while naming the source
            # itself fails with ``copy_failed`` / ``same_key``
            # (the dispatch rejects that before it ever logs;
            # this is the same check for a hand-built entry,
            # and it wins over a missing source because it
            # depends only on the names). The source's deadline
            # is copied with the value — log-entry and
            # wall-clock alike, at most one kind as ever —
            # replacing whatever deadline an overwritten
            # destination had, exactly as Redis carries the TTL
            # across; a source with no deadline leaves the
            # destination with none, and the source keeps its
            # own deadline either way. Decided at apply time,
            # at this entry's position in the log, so a retry
            # with the same session id returns the first
            # attempt's result instead of copying whatever a
            # later write put at the source.
            key = command["key"]
            newkey = command["newkey"]
            if key == newkey:
                return {"type": "client_response",
                        "status": "copy_failed",
                        "reason": "same_key",
                        "error": "copy failed: source and "
                                 "destination objects are "
                                 "the same"}
            if key not in self._data:
                return {"type": "client_response", "status": "ok",
                        "copy": 0}
            if newkey in self._data and not command.get("replace"):
                return {"type": "client_response", "status": "ok",
                        "copy": 0}
            if newkey not in self._data:
                bisect.insort(self._keys, newkey)
            self._data[newkey] = self._data[key]
            deadline = self._expiry.get(key)
            if deadline is None:
                self._expiry.pop(newkey, None)
            else:
                self._expiry[newkey] = deadline
            wall = self._wall_expiry.get(key)
            if wall is None:
                self._wall_expiry.pop(newkey, None)
            else:
                self._wall_expiry[newkey] = wall
            return {"type": "client_response", "status": "ok",
                    "copy": 1}
        elif op == "sort":
            # Order the list / sorted set at ``key`` and store the
            # result as a list at ``store``, Redis SORT ...
            # STORE: the same ordering the read form answers
            # (see ``sort`` below — BY / LIMIT / GET / DESC /
            # ALPHA mean exactly what they mean there), decided
            # here, at this exact point in the log, so a retry
            # with the same session id returns the first
            # attempt's count from the dedup table instead of
            # storing twice over whatever a later write put at
            # the source. The ordering is computed whole before
            # anything is written, so the destination may be
            # the source itself — Redis allows that — and BY /
            # GET patterns naming the destination read it as it
            # stood, not as already overwritten. The reply
            # carries ``sort``: the number of elements stored,
            # the GET-expanded count when patterns are given,
            # like Redis. A GET lookup that misses stores an
            # empty string, not a null — a list holds strings,
            # and that is what Redis stores there. The
            # destination is a fresh set of the result, like a
            # zrangestore: whatever kind it held is replaced,
            # any deadline it had is cleared, log-entry or
            # wall-clock, and an empty result (a missing
            # source, or a LIMIT window past the end) deletes
            # the destination outright instead of storing an
            # empty list — the reply carries ``deleted`` so
            # the apply path fires a ``del`` watch event for
            # it instead of a ``set`` one — while an empty
            # result with no destination key to delete changes
            # nothing and fires nothing. A source holding any
            # other kind fails with ``sort_failed`` /
            # ``wrongtype``, and a non-numeric member under a
            # numeric sort with ``sort_failed`` /
            # ``not_a_number``, both writing nothing at all;
            # both still committed their entry, like a failed
            # zrangestore, so the dedup table caches them. The
            # options were validated on the leader before the
            # entry was logged, so by apply time they are
            # well-formed — a hand-built log entry with bad
            # options still raises rather than silently
            # storing nonsense, and one with no ``store`` at
            # all raises too: the read form never logs.
            key = command["key"]
            store_key = command.get("store")
            if not isinstance(store_key, str):
                raise ValueError(
                    "sort store must be a string")
            by = command.get("by")
            if by is not None and (not isinstance(by, str)
                                   or not by):
                raise ValueError(
                    "sort by must be a non-empty string")
            get = command.get("get")
            if get is not None and (
                    not isinstance(get, (list, tuple))
                    or len(get) > SORT_MAX_GET_PATTERNS
                    or any(not isinstance(p, str) or not p
                           for p in get)):
                raise ValueError(
                    "sort get must be a list of at most "
                    f"{SORT_MAX_GET_PATTERNS} non-empty strings")
            for flag in ("desc", "alpha"):
                if flag in command and not isinstance(
                        command[flag], bool):
                    raise ValueError(
                        f"sort {flag} must be a boolean")
            limit_offset = command.get("limit_offset")
            limit_count = command.get("limit_count")
            if (limit_offset is None) != (limit_count is None):
                raise ValueError(
                    "sort limit needs an offset and a count")
            if limit_offset is not None and (
                    not isinstance(limit_offset, int)
                    or isinstance(limit_offset, bool)
                    or limit_offset < 0
                    or not isinstance(limit_count, int)
                    or isinstance(limit_count, bool)):
                raise ValueError(
                    "sort limit offset must be a "
                    "non-negative integer and count an integer")
            current = self._data.get(key)
            if (current is not None and not is_list(current)
                    and not is_set(current)
                    and not is_zset(current)
                    and not is_geo(current)):
                return {"type": "client_response",
                        "status": "sort_failed",
                        "reason": "wrongtype",
                        "error": "sort failed: value of "
                                 f"{key!r} is not a list, "
                                 "set, or sorted set"}
            try:
                elements = self.sort(
                    key, by=by, limit_offset=limit_offset,
                    limit_count=limit_count,
                    get=list(get) if get is not None else None,
                    desc=bool(command.get("desc")),
                    alpha=bool(command.get("alpha")),
                    accessed=sort_accessed)
            except ValueError as e:
                return {"type": "client_response",
                        "status": "sort_failed",
                        "reason": "not_a_number",
                        "error": str(e)}
            stored = [element if element is not None else ""
                      for element in elements]
            if not stored:
                # An empty result deletes the destination,
                # like a zrangestore — no empty list stored.
                deleted = store_key in self._data
                if deleted:
                    del self._data[store_key]
                    idx = bisect.bisect_left(self._keys,
                                             store_key)
                    if (idx < len(self._keys)
                            and self._keys[idx] == store_key):
                        del self._keys[idx]
                self._expiry.pop(store_key, None)
                self._wall_expiry.pop(store_key, None)
                return {"type": "client_response",
                        "status": "ok", "sort": 0,
                        "deleted": deleted}
            if store_key not in self._data:
                bisect.insort(self._keys, store_key)
            self._data[store_key] = _list_value(stored)
            self._expiry.pop(store_key, None)
            self._wall_expiry.pop(store_key, None)
            return {"type": "client_response", "status": "ok",
                    "sort": len(stored)}
        elif op == "restore":
            # Create a key from a DUMP payload, Redis RESTORE:
            # the serialized value lands verbatim under ``key``
            # -- whatever kind the blob is, string, hash, sorted
            # set, stream, geo, or HLL, its type rides in the
            # blob exactly as a copy's does. An existing key
            # without ``replace`` fails with ``restore_failed``
            # / ``busykey`` (Redis's BUSYKEY) and writes
            # nothing; with it the key is overwritten, value
            # and deadline alike. ``ttl`` is a count of log
            # entries (this store's TTL units, like ``expire``;
            # Redis's milliseconds read as log entries): 0
            # leaves the key with no deadline, a positive count
            # records deadline ``index + ttl``, and either way
            # any wall-clock deadline the overwritten key had
            # is dropped, so a key holds at most one kind of
            # TTL. A payload that does not deserialize intact
            # fails with ``restore_failed`` / ``bad_payload``
            # (the dispatch rejects it before it ever logs;
            # this is the same check for a hand-built entry).
            # Decided at apply time, at this entry's position
            # in the log, so a retry with the same session id
            # returns the first attempt's result -- a busykey
            # failure included -- instead of restoring over
            # whatever a later write put at the key.
            key = command["key"]
            try:
                value = deserialize_value(command.get("serialized"))
            except ValueError:
                return {"type": "client_response",
                        "status": "restore_failed",
                        "reason": "bad_payload",
                        "error": "restore failed: bad dump payload"}
            if key in self._data and not command.get("replace"):
                return {"type": "client_response",
                        "status": "restore_failed",
                        "reason": "busykey",
                        "error": "restore failed: target key name "
                                 "is busy"}
            ttl = command.get("ttl") or 0
            if ttl and index is None:
                raise ValueError(
                    "restore with a ttl needs the log index of "
                    "the entry being applied")
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = value
            self._wall_expiry.pop(key, None)
            if ttl:
                self._expiry[key] = index + ttl
                deadline = index + ttl
            else:
                self._expiry.pop(key, None)
                deadline = None
            return {"type": "client_response", "status": "ok",
                    "restore": 1, "deadline": deadline}
        elif op == "getex":
            # Get a key's value and optionally set, refresh, or
            # clear its expiry in the same atomic operation, Redis
            # GETEX: the value is whatever the key held at this
            # exact point in the log — None when it did not
            # exist — and the deadline comes from the option the
            # command carries. EX / PX name a relative deadline
            # (this entry's index + N, in log entries, like
            # ttl_entries — this store has no wall clock, so the
            # Redis seconds / milliseconds are read as log
            # entries); EXAT / PXAT name the absolute log index
            # of the deadline; PERSIST clears it; no option
            # leaves the deadline alone. The outcome is decided
            # here, at apply time, like a CAS: a retry with the
            # same session id returns the first attempt's value
            # and deadline from the dedup table instead of
            # re-expiring, and a missing key answers None with
            # ``getex`` 0 — a no-op, not an error. A GETEX never
            # changes the value, so it fires no watch event for
            # the expiry change itself — only the purge fires a
            # ``del`` event, when the deadline entry lands, like
            # an expire. The one exception is an absolute
            # deadline already past at apply time: Redis deletes
            # the key there instead of recording a deadline
            # nobody could ever honour, so this deletes it too
            # — the reply is None with ``getex`` 0 and
            # ``deleted`` set, so the apply path fires the
            # ``del`` event for it. A relative deadline needs
            # the log index, like a set with a TTL: applying one
            # outside a log raises.
            key = command["key"]
            if key not in self._data:
                return {"type": "client_response", "status": "ok",
                        "value": None, "getex": 0}
            value = self._data[key]
            if command.get("persist"):
                # PERSIST clears the deadline, whichever kind
                # it is (v0.142.0): clearing only the log side
                # left a wall deadline still counting down.
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "value": value, "getex": 1, "deadline": None}
            deadline = None
            if "ex" in command or "px" in command:
                if index is None:
                    raise ValueError(
                        "getex needs the log index of the entry "
                        "being applied")
                n = (command["ex"] if "ex" in command
                     else command["px"])
                deadline = index + n
            elif "exat" in command or "pxat" in command:
                if index is None:
                    raise ValueError(
                        "getex needs the log index of the entry "
                        "being applied")
                deadline = (command["exat"] if "exat" in command
                            else command["pxat"])
            if deadline is not None:
                if deadline <= index:
                    # Already past: the key dies now, not at some
                    # later entry — a deadline at or before this
                    # entry's index can never be honoured, and
                    # recording it would leave ttl() answering 0
                    # or negative for a live key.
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                    self._expiry.pop(key, None)
                    self._wall_expiry.pop(key, None)
                    return {"type": "client_response", "status": "ok",
                            "value": None, "getex": 0, "deleted": True}
                self._expiry[key] = deadline
                # A log-entry deadline replaces a wall-clock
                # one (v0.142.0), like expire: at most one
                # kind of TTL per key.
                self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "value": value, "getex": 1,
                    "deadline": self._expiry.get(key)}
        elif op == "setbit":
            # Set one bit in a string value, Redis SETBIT: bit 0
            # is the most significant bit of the first byte, bit
            # 7 the least significant, bit 8 the most significant
            # bit of the second byte, and so on — the bit
            # numbering Redis uses. A missing key counts as an
            # empty string, and when the offset lies past the end
            # the gap is padded with zero bytes, exactly like a
            # setrange pads with zero bytes. The reply carries
            # the old bit value (``old_bit``) — 0 when the bit
            # was clear or the key did not exist — and the new
            # value, which is what the watch event fires with.
            # The outcome is decided here, at this exact point
            # in the log, so a retry with the same session id
            # returns the first attempt's old bit from the dedup
            # table instead of setting twice. A value that is
            # not a byte string fails with WRONGTYPE, like
            # append and setrange: every value this store holds
            # is a string, and a bit op reads it as bytes — one
            # byte per character, latin-1 — so a value holding
            # a character above U+00FF has no byte form to set
            # a bit in. A failed setbit writes nothing at all,
            # like a failed incr. A successful setbit keeps the
            # key's deadline, like a CAS or an append: it is an
            # update of the value, not a fresh set, so it must
            # not resurrect a key that is about to expire. A new
            # key joins the sorted index, like a set of a new key.
            # The offset itself was validated on the leader
            # before the entry was logged (an integer from 0 to
            # SETBIT_MAX_OFFSET) and the bit as 0 or 1, so by
            # apply time both are in range — a hand-built log
            # entry with a bad offset or bit still raises rather
            # than silently setting a nonsense bit.
            key = command["key"]
            offset = command["offset"]
            if (not isinstance(offset, int)
                    or isinstance(offset, bool) or offset < 0):
                raise ValueError(
                    "setbit offset must be a non-negative integer")
            bit = command["bit"]
            if (not isinstance(bit, int) or isinstance(bit, bool)
                    or bit not in (0, 1)):
                raise ValueError("setbit bit must be 0 or 1")
            current = self._data.get(key)
            if current is not None and not isinstance(current, str):
                return {"type": "client_response",
                        "status": "setbit_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "setbit failed: value of "
                                 f"{key!r} is not a byte string"}
            try:
                raw = bytearray((current or "").encode("latin-1"))
            except UnicodeEncodeError:
                return {"type": "client_response",
                        "status": "setbit_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "setbit failed: value of "
                                 f"{key!r} is not a byte string"}
            byte_index = offset // 8
            if byte_index >= len(raw):
                raw.extend(b"\x00" * (byte_index - len(raw) + 1))
            mask = 1 << (7 - offset % 8)
            old = 1 if raw[byte_index] & mask else 0
            if bit:
                raw[byte_index] |= mask
            else:
                raw[byte_index] &= ~mask
            new = raw.decode("latin-1")
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = new
            return {"type": "client_response", "status": "ok",
                    "old_bit": old, "value": new}
        elif op == "bitop":
            # Bitwise AND / OR / XOR / NOT across string keys,
            # Redis BITOP: the result is a string of the same
            # length as the longest input, missing keys count as
            # empty (all-zero) strings, and the result overwrites
            # the destination key — a fresh set, so any deadline
            # the destination had is cleared, log-entry or
            # wall-clock, like a plain set. Bit 0 is the most
            # significant bit of the first byte, like a setbit.
            # The reply carries ``bitop`` — the length of the
            # result — and the result ``value`` itself, which is
            # what the watch event fires with. When every input
            # is missing or empty the result is the empty string:
            # Redis deletes the destination there instead of
            # storing an empty value, so this does too — the
            # reply is ``bitop`` 0 with ``deleted`` set when a
            # key actually went, and the apply path fires a
            # ``del`` event for it. The outcome is decided here,
            # at this exact point in the log, so a retry with
            # the same session id returns the first attempt's
            # length instead of combining twice. A source value
            # that is not a byte string fails with WRONGTYPE,
            # like a setbit on a value that is not a byte
            # string — a bit op reads each value as bytes, one
            # byte per character (latin-1), so a value holding
            # a character above U+00FF has no byte form to
            # combine. A failed bitop writes nothing at all,
            # like a failed setbit — and the destination is
            # untouched even when it is also a source, since the
            # failure is decided before anything is written.
            # The operation and the key list were validated on
            # the leader before the entry was logged (one of
            # AND / OR / XOR / NOT, 1 to BITOP_MAX_KEYS string
            # keys, NOT with exactly one), so by apply time
            # they are well-formed — a hand-built log entry with
            # a bad operation or key list still raises rather
            # than silently combining nonsense.
            key = command["key"]
            operation = command.get("operation")
            if (not isinstance(operation, str)
                    or operation.upper()
                    not in ("AND", "OR", "XOR", "NOT")):
                raise ValueError(
                    "bitop operation must be AND, OR, XOR, or NOT")
            operation = operation.upper()
            keys = command.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > BITOP_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                raise ValueError(
                    "bitop keys must be a list of 1 to "
                    f"{BITOP_MAX_KEYS} strings")
            if operation == "NOT" and len(keys) != 1:
                raise ValueError(
                    "bitop NOT takes exactly one source key")
            raws: list[bytes] = []
            for source in keys:
                current = self._data.get(source)
                if current is not None and not isinstance(current, str):
                    return {"type": "client_response",
                            "status": "bitop_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": "bitop failed: value of "
                                     f"{source!r} is not a byte string"}
                try:
                    raws.append((current or "").encode("latin-1"))
                except UnicodeEncodeError:
                    return {"type": "client_response",
                            "status": "bitop_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": "bitop failed: value of "
                                     f"{source!r} is not a byte string"}
            length = max((len(raw) for raw in raws), default=0)
            if length == 0:
                # Every input missing or empty: the destination
                # goes, like Redis — no empty value is stored.
                deleted = key in self._data
                if deleted:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "bitop": 0, "value": "",
                        "deleted": deleted}
            # Every input is padded with zero bytes to the longest
            # one's length before combining: a missing key is an
            # all-zero string, and a shorter key's missing tail is
            # zeros too — so AND zeroes the tail, OR / XOR keep
            # the long key's tail whole, exactly as Redis does.
            padded = [raw + b"\x00" * (length - len(raw))
                      for raw in raws]
            result = bytearray(padded[0])
            for raw in padded[1:]:
                if operation == "AND":
                    for i in range(length):
                        result[i] &= raw[i]
                elif operation == "OR":
                    for i in range(length):
                        result[i] |= raw[i]
                elif operation == "XOR":
                    for i in range(length):
                        result[i] ^= raw[i]
            if operation == "NOT":
                for i in range(length):
                    result[i] = ~padded[0][i] & 0xFF
            new = bytes(result).decode("latin-1")
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = new
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "bitop": length, "value": new}
        elif op == "pfadd":
            # Add elements to a HyperLogLog, Redis PFADD: each
            # element hashes (SHA-256, deterministic across nodes)
            # into one of 16384 registers, and the register keeps
            # the longest run of leading zeros it has seen — the
            # estimate is the standard HLL one, with the small- and
            # large-range corrections (see hll_estimate). The reply
            # carries ``pfadd`` 1 when at least one register rose
            # — the HLL was modified — and 0 when every element
            # was already counted, plus the estimate after the add.
            # The outcome is decided here, at this exact point in
            # the log, so a retry with the same session id returns
            # the first attempt's pfadd flag and estimate from the
            # dedup table instead of adding twice. A missing key
            # is created as an empty HLL; a key holding a plain
            # string fails with WRONGTYPE, like a setbit on a value
            # that is not a byte string — a pfadd must not count
            # bytes as registers. A failed pfadd writes nothing at
            # all, like a failed incr. A successful pfadd keeps the
            # key's deadline, like a CAS or a setbit: it is an
            # update of the value, not a fresh set, so it must not
            # resurrect a key that is about to expire. A new key
            # joins the sorted index, like a set of a new key. The
            # registers ride in _data as a latin-1 string with the
            # HLL marker prefix, so they survive snapshots and
            # replay exactly like any other value — and the stored
            # blob is a pure function of the elements added, so
            # every node computes the same bytes. The elements
            # were validated on the leader before the entry was
            # logged (a non-empty list of at most
            # PFADD_MAX_ELEMENTS strings), so by apply time they
            # are well-formed — a hand-built log entry with a bad
            # elements list still raises rather than silently
            # counting nonsense.
            key = command["key"]
            elements = command.get("elements")
            if (not isinstance(elements, list) or not elements
                    or any(not isinstance(e, str) for e in elements)):
                raise ValueError(
                    "pfadd elements must be a non-empty list of "
                    "strings")
            current = self._data.get(key)
            if current is not None and not is_hll(current):
                return {"type": "client_response",
                        "status": "pfadd_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "pfadd failed: value of "
                                 f"{key!r} is not a hyperloglog"}
            registers = (_hll_registers(current)
                         if current is not None
                         else bytearray(HLL_REGISTERS))
            changed = False
            for element in elements:
                if _hll_add(registers, element):
                    changed = True
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _hll_value(registers)
            return {"type": "client_response", "status": "ok",
                    "pfadd": 1 if changed else 0,
                    "estimate": hll_estimate(registers)}
        elif op == "hset":
            # Set fields in a hash, Redis HSET: each pair writes
            # one field, and the reply carries ``hset`` — the
            # number of fields that did not exist before, the
            # count Redis answers with (a field overwritten with
            # a new value is not counted, and a repeated field in
            # one call counts once, at its last value). The
            # outcome is decided here, at this exact point in
            # the log, so a retry with the same session id
            # returns the first attempt's count from the dedup
            # table instead of setting twice. A missing key is
            # created as an empty hash; a key holding a plain
            # string fails with WRONGTYPE, like a pfadd on a
            # plain string — an hset must not parse bytes as
            # fields. A failed hset writes nothing at all, like
            # a failed incr. A successful hset keeps the key's
            # deadline, like a CAS or a pfadd: it is an update
            # of the value, not a fresh set, so it must not
            # resurrect a key that is about to expire. A new key
            # joins the sorted index, like a set of a new key.
            # The fields ride in _data as a JSON blob with the
            # hash marker prefix, so they survive snapshots and
            # replay exactly like any other value — and the
            # stored blob is a pure function of the fields, so
            # every node computes the same bytes. The pairs were
            # validated on the leader before the entry was
            # logged (a non-empty list of at most HSET_MAX_PAIRS
            # string pairs), so by apply time they are
            # well-formed — a hand-built log entry with bad
            # pairs still raises rather than silently writing
            # nonsense.
            key = command["key"]
            pairs = command.get("pairs")
            if (not isinstance(pairs, list) or not pairs
                    or any(not isinstance(p, (list, tuple))
                           or len(p) != 2
                           or not isinstance(p[0], str)
                           or not isinstance(p[1], str)
                           for p in pairs)):
                raise ValueError(
                    "hset pairs must be a non-empty list of "
                    "[field, value] string pairs")
            current = self._data.get(key)
            if current is not None and not is_hash(current):
                return {"type": "client_response",
                        "status": "hset_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "hset failed: value of "
                                 f"{key!r} is not a hash"}
            fields = (_hash_fields(current)
                      if current is not None else {})
            added = 0
            for field, value in pairs:
                if field not in fields:
                    added += 1
                fields[field] = value
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _hash_value(fields)
            return {"type": "client_response", "status": "ok",
                    "hset": added}
        elif op == "lpush":
            # Prepend elements to a list, Redis LPUSH: each
            # element goes on the head in argument order, so
            # LPUSH k a b c leaves c at the head, then b, then
            # a, ahead of whatever was already there — and the
            # reply carries ``lpush``, the list's new length,
            # the count Redis answers with. The outcome is
            # decided here, at this exact point in the log, so
            # a retry with the same session id returns the
            # first attempt's length from the dedup table
            # instead of pushing twice. A missing key is
            # created as an empty list; a key holding anything
            # but a list fails with WRONGTYPE, like an hset on
            # a plain string — an lpush must not parse bytes
            # as elements. A failed lpush writes nothing at
            # all, like a failed hset. A successful lpush
            # keeps the key's deadline, like an hset: it is an
            # update of the value, not a fresh set, so it must
            # not resurrect a key that is about to expire. A
            # new key joins the sorted index, like a set of a
            # new key. The elements ride in _data as a JSON
            # blob with the list marker prefix, so they survive
            # snapshots and replay exactly like any other
            # value. The elements were validated on the leader
            # before the entry was logged (a non-empty list of
            # at most LPUSH_MAX_ELEMENTS strings), so by apply
            # time they are well-formed — a hand-built log
            # entry with bad elements still raises rather than
            # silently writing nonsense.
            key = command["key"]
            elements = command.get("elements")
            if (not isinstance(elements, list) or not elements
                    or any(not isinstance(e, str)
                           for e in elements)):
                raise ValueError(
                    "lpush elements must be a non-empty list "
                    "of strings")
            current = self._data.get(key)
            if current is not None and not is_list(current):
                return {"type": "client_response",
                        "status": "lpush_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "lpush failed: value of "
                                 f"{key!r} is not a list"}
            items = (_list_items(current)
                     if current is not None else [])
            items = list(reversed(elements)) + items
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _list_value(items)
            return {"type": "client_response", "status": "ok",
                    "lpush": len(items)}
        elif op == "sadd":
            # Add members to a set, Redis SADD: the reply
            # carries ``sadd``, how many members were not
            # already present (a member repeated in one call
            # counts once). Decided at apply time, so a dedup
            # retry returns the first attempt's count instead
            # of adding again. A missing key is created; a key
            # holding anything but a set fails WRONGTYPE
            # writing nothing. Adding only existing members
            # changes nothing and answers 0. A successful add
            # keeps the key's deadline, like an hset. Members
            # were validated on the leader (a non-empty list
            # of at most SADD_MAX_MEMBERS strings); a
            # hand-built entry with bad members still raises.
            key = command["key"]
            members = command.get("members")
            if (not isinstance(members, list) or not members
                    or any(not isinstance(m, str)
                           for m in members)):
                raise ValueError(
                    "sadd members must be a non-empty list "
                    "of strings")
            current = self._data.get(key)
            if current is not None and not is_set(current):
                return {"type": "client_response",
                        "status": "sadd_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "sadd failed: value of "
                                 f"{key!r} is not a set"}
            existing = (set(_set_members(current))
                        if current is not None else set())
            added = len(set(members) - existing)
            if added or current is None:
                if key not in self._data:
                    bisect.insort(self._keys, key)
                self._data[key] = _set_value(
                    existing | set(members))
            return {"type": "client_response", "status": "ok",
                    "sadd": added}
        elif op == "srem":
            # Remove members from a set, Redis SREM: the reply
            # carries ``srem``, how many members were actually
            # present (a member repeated in one call counts
            # once, a member never there counts not at all).
            # Decided at apply time, so a dedup retry returns
            # the first attempt's count instead of removing
            # again. A missing key is a no-op answering 0, not
            # an error, like an hdel; a key holding anything
            # but a set fails WRONGTYPE writing nothing.
            # Removing the last member deletes the key outright,
            # like Redis and an hdel: it leaves the sorted index
            # and takes its deadline with it, and the reply
            # carries ``deleted`` so the apply path fires a
            # ``del`` watch event. Removing while members remain
            # keeps the deadline. Members were validated on the
            # leader; a hand-built entry with bad members raises.
            key = command["key"]
            members = command.get("members")
            if (not isinstance(members, list) or not members
                    or any(not isinstance(m, str)
                           for m in members)):
                raise ValueError(
                    "srem members must be a non-empty list "
                    "of strings")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "srem": 0}
            if not is_set(current):
                return {"type": "client_response",
                        "status": "srem_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "srem failed: value of "
                                 f"{key!r} is not a set"}
            existing = set(_set_members(current))
            removed = len(existing & set(members))
            if removed:
                remaining = existing - set(members)
                if not remaining:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                    self._expiry.pop(key, None)
                    self._wall_expiry.pop(key, None)
                    return {"type": "client_response",
                            "status": "ok", "srem": removed,
                            "deleted": True}
                self._data[key] = _set_value(remaining)
            return {"type": "client_response", "status": "ok",
                    "srem": removed}
        elif op == "spop":
            # Remove and return random member(s) of a set, Redis
            # SPOP: without ``count`` the reply carries ``spop`` —
            # one member, or None when the key does not exist;
            # with a count (0 or more) it carries the list of up
            # to that many distinct members, an empty list for a
            # missing key or a count of 0, and a count past the
            # set's size pops the whole set. The randomness is
            # fixed before the entry is logged: the leader draws
            # a ``seed`` and stores it in the command, and the
            # draw here is random.Random(seed).sample over the
            # sorted members at this exact point in the log — a
            # pure function of (state before, command), so every
            # replica pops the same members and a dedup retry
            # returns the first attempt's members instead of
            # popping more. Drawing from the members present at
            # apply time (rather than members the leader picked
            # from its applied state before logging) is what
            # keeps two concurrent pops from naming the same
            # member, and a pop racing a sadd/srem still pops
            # from the set as of its own log position. A missing
            # key is a no-op, not an error; a key holding
            # anything but a set fails WRONGTYPE writing
            # nothing. Popping the last member deletes the key
            # outright, deadline and all, like an srem, and the
            # reply carries ``deleted`` so the apply path fires
            # a ``del`` watch event; a pop that leaves members
            # behind keeps the deadline. Count and seed were
            # validated on the leader; a hand-built entry with a
            # bad count or no seed still raises.
            key = command["key"]
            count = command.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                raise ValueError(
                    "spop count must be a non-negative integer")
            seed = command.get("seed")
            if not isinstance(seed, int) or isinstance(seed, bool):
                raise ValueError("spop seed must be an integer")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "spop": None if count is None else []}
            if not is_set(current):
                return {"type": "client_response",
                        "status": "spop_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "spop failed: value of "
                                 f"{key!r} is not a set"}
            members = _set_members(current)
            want = 1 if count is None else count
            popped = random.Random(seed).sample(
                members, min(want, len(members)))
            if popped:
                remaining = set(members) - set(popped)
                if not remaining:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                    self._expiry.pop(key, None)
                    self._wall_expiry.pop(key, None)
                    return {"type": "client_response",
                            "status": "ok",
                            "spop": (popped[0] if count is None
                                     else popped),
                            "deleted": True}
                self._data[key] = _set_value(remaining)
            return {"type": "client_response", "status": "ok",
                    "spop": (popped[0] if count is None and popped
                             else popped if count is not None
                             else None)}
        elif op == "smove":
            # Move one member from the set at ``key`` to the set
            # at ``destination``, Redis SMOVE: the reply carries
            # ``smove`` — 1 when the member was in the source
            # (and now is in the destination), 0 when the source
            # does not exist or does not hold the member, in
            # which case nothing changes and the destination is
            # not even created. Decided at apply time, so a
            # dedup retry returns the first attempt's 1 instead
            # of moving a member a later write put back. The
            # checks run in Redis's order: a non-set source
            # fails WRONGTYPE, an absent member answers 0
            # without looking at the destination at all (so a
            # non-set destination only fails when the member is
            # actually there to move), and a non-set destination
            # then fails WRONGTYPE writing nothing — the member
            # stays in the source. Moving within one key is a
            # successful no-op answering 1, deadline and all
            # untouched, unlike a rename. A real move that takes
            # the source's last member deletes the source
            # outright, deadline and all, like an srem, and the
            # reply carries ``deleted`` so the apply path fires
            # a ``del`` watch event for it; a source that keeps
            # members keeps its deadline, as does a destination
            # that already existed, like an sadd. The reply
            # also carries ``added`` — whether the destination
            # actually gained the member — so the apply path
            # fires no destination event when the member was
            # already there. Destination and member were
            # validated on the leader; a hand-built entry with
            # bad ones still raises.
            key = command["key"]
            destination = command.get("destination")
            member = command.get("member")
            if not isinstance(destination, str):
                raise ValueError(
                    "smove destination must be a string")
            if not isinstance(member, str):
                raise ValueError("smove member must be a string")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "smove": 0}
            if not is_set(current):
                return {"type": "client_response",
                        "status": "smove_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "smove failed: value of "
                                 f"{key!r} is not a set"}
            source_members = set(_set_members(current))
            if member not in source_members:
                return {"type": "client_response", "status": "ok",
                        "smove": 0}
            if destination == key:
                return {"type": "client_response", "status": "ok",
                        "smove": 1, "added": False,
                        "deleted": False}
            dest_current = self._data.get(destination)
            if dest_current is not None and not is_set(dest_current):
                return {"type": "client_response",
                        "status": "smove_failed",
                        "reason": "wrongtype",
                        "current": dest_current,
                        "error": "smove failed: value of "
                                 f"{destination!r} is not a set"}
            dest_members = (set(_set_members(dest_current))
                            if dest_current is not None else set())
            added = member not in dest_members
            if added:
                if destination not in self._data:
                    bisect.insort(self._keys, destination)
                self._data[destination] = _set_value(
                    dest_members | {member})
            remaining = source_members - {member}
            deleted = not remaining
            if deleted:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
            else:
                self._data[key] = _set_value(remaining)
            return {"type": "client_response", "status": "ok",
                    "smove": 1, "added": added,
                    "deleted": deleted}
        elif op in ("sinterstore", "sunionstore", "sdiffstore"):
            # Store the intersection / union / difference of
            # several sets at the destination key, Redis
            # SINTERSTORE / SUNIONSTORE / SDIFFSTORE: the write
            # forms of sinter / sunion / sdiff, decided here at
            # this exact point in the log so a dedup retry
            # returns the first attempt's count instead of
            # recomputing over whatever a later write put at a
            # source. All sources are read before anything is
            # written, so the destination may be one of its own
            # sources — Redis allows that. A missing source
            # counts as an empty set, as in the read forms; a
            # source holding anything but a set fails WRONGTYPE
            # writing nothing, destination untouched even when
            # it is also a source. The destination is a fresh
            # set of the result, like a zdiffstore: whatever
            # kind it held is replaced, any deadline it had is
            # cleared, log-entry or wall-clock, and an empty
            # result deletes the destination outright instead
            # of storing an empty set — the reply carries
            # ``deleted`` so the apply path fires a ``del``
            # watch event — while an empty result with no
            # destination to delete changes nothing and fires
            # nothing. The reply carries the op name: the
            # number of members in the stored set. Keys were
            # validated on the leader (1 to SET_ALGEBRA_MAX_KEYS
            # strings); a hand-built entry with bad keys raises.
            key = command["key"]
            keys = command.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > SET_ALGEBRA_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                raise ValueError(
                    f"{op} keys must be a list of 1 to "
                    f"{SET_ALGEBRA_MAX_KEYS} strings")
            sources: list[set[str]] = []
            for source in keys:
                current = self._data.get(source)
                if current is None:
                    sources.append(set())
                    continue
                if not is_set(current):
                    return {"type": "client_response",
                            "status": f"{op}_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": f"{op} failed: value of "
                                     f"{source!r} is not a set"}
                sources.append(set(_set_members(current)))
            if op == "sinterstore":
                result = set.intersection(*sources)
            elif op == "sunionstore":
                result = set.union(*sources)
            else:
                result = sources[0].difference(*sources[1:])
            if not result:
                deleted = key in self._data
                if deleted:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        op: 0, "deleted": deleted}
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _set_value(result)
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    op: len(result)}
        elif op == "rpush":
            # Append elements to a list, Redis RPUSH: each
            # element goes on the tail in argument order, so
            # RPUSH k a b c leaves a at the head, then b, then
            # c at the tail, after whatever was already there —
            # and the reply carries ``rpush``, the list's new
            # length. Otherwise this is LPUSH mirrored: decided
            # at apply time (dedup returns the first attempt's
            # length), a missing key is created, a non-list key
            # fails WRONGTYPE writing nothing, a successful push
            # keeps the key's deadline, and the elements were
            # validated on the leader (a non-empty list of at
            # most RPUSH_MAX_ELEMENTS strings) — a hand-built
            # log entry with bad elements still raises.
            key = command["key"]
            elements = command.get("elements")
            if (not isinstance(elements, list) or not elements
                    or any(not isinstance(e, str)
                           for e in elements)):
                raise ValueError(
                    "rpush elements must be a non-empty list "
                    "of strings")
            current = self._data.get(key)
            if current is not None and not is_list(current):
                return {"type": "client_response",
                        "status": "rpush_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "rpush failed: value of "
                                 f"{key!r} is not a list"}
            items = (_list_items(current)
                     if current is not None else [])
            items = items + list(elements)
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _list_value(items)
            return {"type": "client_response", "status": "ok",
                    "rpush": len(items)}
        elif op == "lpop":
            # Remove and return head element(s), Redis LPOP:
            # without ``count`` the reply carries ``lpop`` — the
            # head element, or None when the key does not exist;
            # with a count (0 or more) it carries the list of up
            # to that many head elements, head first, an empty
            # list for a missing key or a count of 0 — Redis's
            # reply-type switch. The outcome is decided here, at
            # this exact point in the log, so a retry with the
            # same session id returns the first attempt's element
            # from the dedup table instead of popping the next
            # one. Popping the last element deletes the key
            # outright, like Redis (and like an hdel of the last
            # field): the key leaves the sorted index, takes its
            # deadlines with it, and the reply carries
            # ``deleted`` so the apply path fires a ``del`` watch
            # event; a pop that leaves elements behind keeps the
            # deadline and fires ``set``. A missing key (or a
            # count of 0) changes nothing and fires nothing, but
            # the entry still committed, so its index is a valid
            # watermark. A non-list key fails WRONGTYPE writing
            # nothing. The count was validated on the leader
            # (absent, or a non-negative integer) — a hand-built
            # log entry with a bad count still raises.
            key = command["key"]
            count = command.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                raise ValueError(
                    "lpop count must be a non-negative integer")
            current = self._data.get(key)
            if current is not None and not is_list(current):
                return {"type": "client_response",
                        "status": "lpop_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "lpop failed: value of "
                                 f"{key!r} is not a list"}
            items = (_list_items(current)
                     if current is not None else [])
            n = 1 if count is None else count
            popped = items[:n]
            remaining = items[len(popped):]
            result = {"type": "client_response", "status": "ok",
                      "lpop": (popped[0] if popped else None)
                              if count is None else popped}
            if not popped:
                return result
            if not remaining:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                result["deleted"] = True
                return result
            self._data[key] = _list_value(remaining)
            return result
        elif op == "rpop":
            # Remove and return tail element(s), Redis RPOP:
            # LPOP mirrored. Without ``count`` the reply carries
            # ``rpop`` — the tail element, or None when the key
            # does not exist; with a count (0 or more) it carries
            # the list of up to that many tail elements, tail
            # first (the order they pop), an empty list for a
            # missing key or a count of 0. Decided here at apply
            # time, so a dedup retry returns the first attempt's
            # element instead of popping the next one. Popping
            # the last element deletes the key outright —
            # sorted index, deadlines and all — and the reply
            # carries ``deleted`` so the apply path fires a
            # ``del`` watch event; a pop that leaves elements
            # behind keeps the deadline and fires ``set``. A
            # missing key (or count 0) changes nothing and fires
            # nothing, but the entry still committed. A non-list
            # key fails WRONGTYPE writing nothing. The count was
            # validated on the leader — a hand-built log entry
            # with a bad count still raises.
            key = command["key"]
            count = command.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                raise ValueError(
                    "rpop count must be a non-negative integer")
            current = self._data.get(key)
            if current is not None and not is_list(current):
                return {"type": "client_response",
                        "status": "rpop_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "rpop failed: value of "
                                 f"{key!r} is not a list"}
            items = (_list_items(current)
                     if current is not None else [])
            n = 1 if count is None else count
            popped = (list(reversed(items[max(len(items) - n, 0):]))
                      if n else [])
            remaining = items[:len(items) - len(popped)]
            result = {"type": "client_response", "status": "ok",
                      "rpop": (popped[0] if popped else None)
                              if count is None else popped}
            if not popped:
                return result
            if not remaining:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                result["deleted"] = True
                return result
            self._data[key] = _list_value(remaining)
            return result

        elif op in ("lmpop", "blmpop"):
            # Pop from the first non-empty list among ``keys``,
            # Redis LMPOP (BLMPOP, since v0.150.0, is the same
            # pop after the leader's blocking wait — the wait
            # is not part of the entry): keys are tried in
            # order, missing ones
            # skipped, and the first key holding elements pops up
            # to ``count`` of them (default 1) — head first under
            # LEFT (the default), tail first under RIGHT, the
            # order an lpop / rpop count answers in. The reply
            # carries ``lmpop`` — [key, [element, ...]], naming
            # the key popped from, since the caller offered
            # several — or None, Redis's nil, when every key is
            # missing. Decided here at apply time, so a dedup
            # retry returns the first attempt's key and elements
            # instead of popping twice. The first key that exists
            # decides the type too: a non-list there fails
            # WRONGTYPE and writes nothing, even when a later key
            # holds a list, while a non-list after the key popped
            # from is never looked at. Popping the last element
            # deletes that key outright — deadline and all, with
            # ``deleted`` so the apply path fires ``del`` — and a
            # pop leaving elements keeps the deadline. Keys,
            # where, and count were validated on the leader
            # (1-1000 string keys, LEFT or RIGHT, a positive
            # integer count); a hand-built entry with bad ones
            # still raises. ``where`` matches case-insensitively
            # here too.
            keys = command.get("keys")
            where = command.get("where", "LEFT")
            count = command.get("count", 1)
            if (not isinstance(keys, list) or not keys
                    or len(keys) > 1000
                    or any(not isinstance(k, str) for k in keys)):
                raise ValueError(
                    f"{op} keys must be a list of 1 to 1000 "
                    "strings")
            if (not isinstance(where, str)
                    or where.upper() not in ("LEFT", "RIGHT")):
                raise ValueError(f"{op} where must be LEFT or RIGHT")
            if (not isinstance(count, int)
                    or isinstance(count, bool) or count < 1):
                raise ValueError(
                    f"{op} count must be a positive integer")
            for key in keys:
                current = self._data.get(key)
                if current is None:
                    continue
                if not is_list(current):
                    return {"type": "client_response",
                            "status": f"{op}_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": f"{op} failed: value of "
                                     f"{key!r} is not a list"}
                items = _list_items(current)
                if not items:
                    continue
                if where.upper() == "LEFT":
                    popped = items[:count]
                    remaining = items[len(popped):]
                else:
                    popped = list(reversed(
                        items[max(len(items) - count, 0):]))
                    remaining = items[:len(items) - len(popped)]
                if not remaining:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if (idx < len(self._keys)
                            and self._keys[idx] == key):
                        del self._keys[idx]
                    self._expiry.pop(key, None)
                    self._wall_expiry.pop(key, None)
                    return {"type": "client_response",
                            "status": "ok",
                            op: [key, popped],
                            "deleted": True}
                self._data[key] = _list_value(remaining)
                return {"type": "client_response", "status": "ok",
                        op: [key, popped]}
            return {"type": "client_response", "status": "ok",
                    op: None}
        elif op in ("blpop", "brpop"):
            # Pop one element from the first non-empty list
            # among ``keys``, Redis BLPOP / BRPOP (v0.153.0):
            # the same first-existing-key scan as an lmpop,
            # after the leader's blocking wait (the wait is
            # not part of the entry), but exactly one element
            # — the head for blpop, the tail for brpop, the
            # direction fixed by the op instead of a ``where``
            # — and the reply carries ``blpop`` / ``brpop`` as
            # [key, element], naming the key popped from, or
            # None, Redis's nil, when every key is missing
            # (the wait-expired apply). Decided here at apply
            # time, so a dedup retry returns the first
            # attempt's key and element instead of popping
            # twice. The first key that exists decides the
            # type too: a non-list there fails WRONGTYPE and
            # writes nothing, even when a later key holds a
            # list, while a non-list after the key popped
            # from is never looked at. Popping the last
            # element deletes that key outright — deadline
            # and all, with ``deleted`` so the apply path
            # fires ``del`` — and a pop leaving elements
            # keeps the deadline. Keys were validated on the
            # leader (1-1000 strings); a hand-built entry
            # with bad ones still raises.
            keys = command.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > 1000
                    or any(not isinstance(k, str) for k in keys)):
                raise ValueError(
                    f"{op} keys must be a list of 1 to 1000 "
                    "strings")
            for key in keys:
                current = self._data.get(key)
                if current is None:
                    continue
                if not is_list(current):
                    return {"type": "client_response",
                            "status": f"{op}_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": f"{op} failed: value of "
                                     f"{key!r} is not a list"}
                items = _list_items(current)
                if not items:
                    continue
                if op == "blpop":
                    element, remaining = items[0], items[1:]
                else:
                    element, remaining = items[-1], items[:-1]
                if not remaining:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if (idx < len(self._keys)
                            and self._keys[idx] == key):
                        del self._keys[idx]
                    self._expiry.pop(key, None)
                    self._wall_expiry.pop(key, None)
                    return {"type": "client_response",
                            "status": "ok",
                            op: [key, element],
                            "deleted": True}
                self._data[key] = _list_value(remaining)
                return {"type": "client_response", "status": "ok",
                        op: [key, element]}
            return {"type": "client_response", "status": "ok",
                    op: None}
        elif op in ("lmove", "blmove"):
            # Atomically move one element from the list at
            # ``key`` to the list at ``destination``, Redis
            # LMOVE (BLMOVE, since v0.152.0, is the same move
            # after the leader's blocking wait — the wait is
            # not part of the entry): pop from the head
            # (``wherefrom`` LEFT, the
            # default) or tail (RIGHT) of the source and push
            # onto the head (``whereto`` LEFT, the default) or
            # tail (RIGHT) of the destination, answering the
            # element moved — or None, Redis's nil, when the
            # source does not exist, in which case nothing
            # changes and the destination is not even created.
            # Decided here at apply time, so a dedup retry
            # returns the first attempt's element instead of
            # moving the next one. The checks run in Redis's
            # order: a non-list source fails WRONGTYPE, a
            # missing source answers None without looking at
            # the destination at all (so a non-list destination
            # only fails when there is an element to move), and
            # a non-list destination then fails WRONGTYPE
            # writing nothing — the element stays in the
            # source. Moving within one key rotates it: head to
            # tail or tail to head, while LEFT-to-LEFT and
            # RIGHT-to-RIGHT leave the list exactly as it was
            # (``changed`` says which, so the apply path fires
            # no watch event for an unmoved list), and the
            # deadline survives either way, even for a
            # one-element list that a naive pop-then-push
            # would delete and recreate. A real move that takes
            # the source's last element deletes the source
            # outright, deadline and all, like an lpop, and
            # the reply carries ``deleted`` so the apply path
            # fires a ``del`` watch event for it; a source that
            # keeps elements keeps its deadline, as does a
            # destination that already existed, like an lpush.
            # Destination and directions were validated on the
            # leader; a hand-built entry with bad ones still
            # raises. Directions match case-insensitively.
            key = command["key"]
            destination = command.get("destination")
            wherefrom = command.get("wherefrom", "LEFT")
            whereto = command.get("whereto", "LEFT")
            if not isinstance(destination, str):
                raise ValueError(
                    f"{op} destination must be a string")
            for field, where in (("wherefrom", wherefrom),
                                 ("whereto", whereto)):
                if (not isinstance(where, str)
                        or where.upper() not in ("LEFT", "RIGHT")):
                    raise ValueError(
                        f"{op} {field} must be LEFT or RIGHT")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        op: None}
            if not is_list(current):
                return {"type": "client_response",
                        "status": f"{op}_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": f"{op} failed: value of "
                                 f"{key!r} is not a list"}
            items = _list_items(current)
            if not items:
                return {"type": "client_response", "status": "ok",
                        op: None}
            if wherefrom.upper() == "LEFT":
                element, remaining = items[0], items[1:]
            else:
                element, remaining = items[-1], items[:-1]
            if destination == key:
                rotated = ([element] + remaining
                           if whereto.upper() == "LEFT"
                           else remaining + [element])
                changed = rotated != items
                if changed:
                    self._data[key] = _list_value(rotated)
                return {"type": "client_response", "status": "ok",
                        op: element, "deleted": False,
                        "changed": changed}
            dest_current = self._data.get(destination)
            if (dest_current is not None
                    and not is_list(dest_current)):
                return {"type": "client_response",
                        "status": f"{op}_failed",
                        "reason": "wrongtype",
                        "current": dest_current,
                        "error": f"{op} failed: value of "
                                 f"{destination!r} is not a list"}
            dest_items = (_list_items(dest_current)
                          if dest_current is not None else [])
            dest_items = ([element] + dest_items
                          if whereto.upper() == "LEFT"
                          else dest_items + [element])
            if destination not in self._data:
                bisect.insort(self._keys, destination)
            self._data[destination] = _list_value(dest_items)
            deleted = not remaining
            if deleted:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
            else:
                self._data[key] = _list_value(remaining)
            return {"type": "client_response", "status": "ok",
                    op: element, "deleted": deleted,
                    "changed": True}
        elif op == "lrem":
            # Remove occurrences of an element, Redis LREM:
            # ``count`` > 0 removes up to that many scanning
            # from the head, ``count`` < 0 up to that many
            # scanning from the tail, ``count`` == 0 every
            # occurrence; reply carries ``lrem``, how many
            # were actually removed (0 for a missing key or
            # no match, changing nothing and firing nothing).
            # Removing the last element deletes the key
            # outright — sorted index, deadlines and all —
            # with ``deleted`` so the apply path fires ``del``;
            # a removal leaving elements keeps the deadline
            # and fires ``set``. Decided at apply time, so a
            # dedup retry returns the first count instead of
            # removing more. Non-list fails WRONGTYPE.
            key = command["key"]
            count = command.get("count")
            element = command.get("element")
            if (not isinstance(count, int)
                    or isinstance(count, bool)):
                raise ValueError("lrem count must be an integer")
            if not isinstance(element, str):
                raise ValueError("lrem element must be a string")
            current = self._data.get(key)
            if current is not None and not is_list(current):
                return {"type": "client_response",
                        "status": "lrem_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "lrem failed: value of "
                                 f"{key!r} is not a list"}
            items = (_list_items(current)
                     if current is not None else [])
            if count == 0:
                remaining = [e for e in items if e != element]
            elif count > 0:
                remaining, left = [], count
                for e in items:
                    if e == element and left:
                        left -= 1
                    else:
                        remaining.append(e)
            else:
                remaining_rev, left = [], -count
                for e in reversed(items):
                    if e == element and left:
                        left -= 1
                    else:
                        remaining_rev.append(e)
                remaining = list(reversed(remaining_rev))
            removed = len(items) - len(remaining)
            result = {"type": "client_response", "status": "ok",
                      "lrem": removed}
            if not removed:
                return result
            if not remaining:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                result["deleted"] = True
                return result
            self._data[key] = _list_value(remaining)
            return result
        elif op == "lset":
            # Replace the element at an index, Redis LSET:
            # 0 is the head, -1 the tail, negatives count
            # back from the tail; reply carries ``lset`` 1.
            # Unlike a push, a missing key is a failure
            # (``lset_failed``/``no_such_key``), as is an
            # out-of-range index either way
            # (``index_out_of_range``) and a non-list key
            # (``wrongtype``) — all writing nothing, decided
            # at apply time so a dedup retry returns the
            # first outcome. A successful set keeps the
            # deadline and fires ``set``, even when the new
            # element equals the old.
            key = command["key"]
            index = command.get("index")
            element = command.get("element")
            if not isinstance(index, int) or isinstance(index, bool):
                raise ValueError("lset index must be an integer")
            if not isinstance(element, str):
                raise ValueError("lset element must be a string")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "lset_failed",
                        "reason": "no_such_key",
                        "error": "lset failed: no such key "
                                 f"{key!r}"}
            if not is_list(current):
                return {"type": "client_response",
                        "status": "lset_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "lset failed: value of "
                                 f"{key!r} is not a list"}
            items = _list_items(current)
            pos = index + len(items) if index < 0 else index
            if pos < 0 or pos >= len(items):
                return {"type": "client_response",
                        "status": "lset_failed",
                        "reason": "index_out_of_range",
                        "error": "lset failed: index out of "
                                 "range"}
            items[pos] = element
            self._data[key] = _list_value(items)
            return {"type": "client_response", "status": "ok",
                    "lset": 1}
        elif op == "ltrim":
            # Keep only the inclusive start..stop slice, Redis
            # LTRIM: negative indexes count back from the tail
            # and indexes past either end clamp, exactly as
            # LRANGE normalizes them. Reply carries ``ltrim``,
            # the length left (0 for a missing key, which is a
            # no-op like Redis, and for a range that keeps
            # nothing), plus ``removed`` so the apply path can
            # fire a watch event only when something actually
            # went. Trimming everything deletes the key
            # outright — sorted index, deadlines and all —
            # with ``deleted`` so the apply path fires ``del``;
            # a trim leaving elements keeps the deadline and
            # fires ``set``; keeping the whole list changes
            # and fires nothing. Decided at apply time, so a
            # dedup retry returns the first length instead of
            # trimming the already-trimmed list again.
            # Non-list fails WRONGTYPE.
            key = command["key"]
            start = command.get("start")
            stop = command.get("stop")
            if (not isinstance(start, int)
                    or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                raise ValueError(
                    "ltrim start and stop must be integers")
            current = self._data.get(key)
            if current is not None and not is_list(current):
                return {"type": "client_response",
                        "status": "ltrim_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "ltrim failed: value of "
                                 f"{key!r} is not a list"}
            items = (_list_items(current)
                     if current is not None else [])
            n = len(items)
            lo, hi = start, stop
            if lo < 0:
                lo = max(n + lo, 0)
            if hi < 0:
                hi = n + hi
            remaining = ([] if lo >= n or hi < 0 or lo > hi
                         else items[lo:min(hi, n - 1) + 1])
            removed = n - len(remaining)
            result = {"type": "client_response", "status": "ok",
                      "ltrim": len(remaining),
                      "removed": removed}
            if not removed:
                return result
            if not remaining:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                result["deleted"] = True
                return result
            self._data[key] = _list_value(remaining)
            return result
        elif op == "linsert":
            # Insert an element before/after the first
            # occurrence of a pivot, Redis LINSERT. Reply
            # carries ``linsert``: the length after inserting,
            # 0 for a missing key (a no-op that creates
            # nothing, like Redis), -1 when the pivot is not
            # in the list (also changing nothing). Position is
            # matched case-insensitively and normalized before
            # logging, but validated again here so a hand-built
            # command cannot slip a bad one through. A
            # successful insert keeps the deadline and fires
            # ``set``; decided at apply time, so a dedup retry
            # returns the first length instead of inserting a
            # second copy. Non-list fails WRONGTYPE.
            key = command["key"]
            position = command.get("position")
            pivot = command.get("pivot")
            element = command.get("element")
            if (not isinstance(position, str)
                    or position.upper() not in ("BEFORE", "AFTER")):
                raise ValueError(
                    "linsert position must be BEFORE or AFTER")
            if not isinstance(pivot, str):
                raise ValueError("linsert pivot must be a string")
            if not isinstance(element, str):
                raise ValueError("linsert element must be a string")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "linsert": 0}
            if not is_list(current):
                return {"type": "client_response",
                        "status": "linsert_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "linsert failed: value of "
                                 f"{key!r} is not a list"}
            items = _list_items(current)
            if pivot not in items:
                return {"type": "client_response", "status": "ok",
                        "linsert": -1}
            at = items.index(pivot)
            if position.upper() == "AFTER":
                at += 1
            items.insert(at, element)
            self._data[key] = _list_value(items)
            return {"type": "client_response", "status": "ok",
                    "linsert": len(items)}
        elif op == "hdel":
            # Delete fields from a hash, Redis HDEL: each field
            # named is removed when present, and the reply
            # carries ``hdel`` — the number of fields actually
            # removed (a field repeated in one call counts once,
            # a field that was never there counts not at all).
            # The outcome is decided here, at this exact point
            # in the log, so a retry with the same session id
            # returns the first attempt's count from the dedup
            # table instead of deleting twice. A missing key is
            # a no-op, not an error: Redis answers 0 there, and
            # the entry still committed (the outcome is the
            # entry's result, not a client error). Removing the
            # last field deletes the key outright, like Redis —
            # the key leaves the sorted index and takes its
            # deadline with it, so there is nothing left to
            # expire — and the reply carries ``deleted`` so the
            # apply path fires a ``del`` watch event for it
            # instead of a ``set`` one. Removing fields while
            # some remain keeps the key's deadline, like an
            # hset: it is an update of the value, not a fresh
            # set, so it must not resurrect a key that is about
            # to expire. A key holding a plain string fails
            # with WRONGTYPE, like an hset — an hdel must not
            # parse bytes as fields — and writes nothing at
            # all, like a failed hset. The fields were validated
            # on the leader before the entry was logged (a
            # non-empty list of at most HDEL_MAX_FIELDS
            # strings), so by apply time they are well-formed —
            # a hand-built log entry with bad fields still raises
            # rather than silently writing nonsense.
            key = command["key"]
            fields = command.get("fields")
            if (not isinstance(fields, list) or not fields
                    or any(not isinstance(f, str) for f in fields)):
                raise ValueError(
                    "hdel fields must be a non-empty list of "
                    "strings")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "hdel": 0}
            if not is_hash(current):
                return {"type": "client_response",
                        "status": "hdel_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "hdel failed: value of "
                                 f"{key!r} is not a hash"}
            remaining = _hash_fields(current)
            removed = 0
            for field in fields:
                if field in remaining:
                    del remaining[field]
                    removed += 1
            if not remaining:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "hdel": removed, "deleted": True}
            self._data[key] = _hash_value(remaining)
            return {"type": "client_response", "status": "ok",
                    "hdel": removed}
        elif op == "geoadd":
            # Add members with positions to a geo set, Redis
            # GEOADD: each member is a [lon, lat, member] triple,
            # and the reply carries ``geoadd`` — the number of
            # members that did not exist before (a member whose
            # position is updated is not counted, and a member
            # repeated in one call counts once, at its last
            # position). The outcome is decided here, at this
            # exact point in the log, so a retry with the same
            # session id returns the first attempt's count from
            # the dedup table instead of adding twice. A missing
            # key is created as an empty geo set; a key holding
            # a plain string fails with WRONGTYPE, like an hset
            # — a geoadd must not parse bytes as coordinates —
            # and writes nothing at all, like a failed hset. A
            # successful geoadd keeps the key's deadline, like
            # an hset: it is an update of the value, not a fresh
            # set, so it must not resurrect a key that is about
            # to expire. A new key joins the sorted index, like
            # a set of a new key. The members ride in _data as
            # a JSON blob with the geo marker prefix, so they
            # survive snapshots and replay exactly like any
            # other value — and the stored blob is a pure
            # function of the members, so every node computes
            # the same bytes. The members were validated on the
            # leader before the entry was logged (a non-empty
            # list of at most GEOADD_MAX_MEMBERS triples, each
            # a finite longitude in -180..180, a finite
            # latitude in -85.05112878..85.05112878, and a
            # string member), so by apply time they are
            # well-formed — a hand-built log entry with bad
            # members still raises rather than silently
            # writing nonsense.
            key = command["key"]
            members = command.get("members")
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
                raise ValueError(
                    "geoadd members must be a non-empty list of "
                    f"at most {GEOADD_MAX_MEMBERS} "
                    "[lon, lat, member] triples with lon in "
                    "-180..180 and lat in "
                    "-85.05112878..85.05112878")
            current = self._data.get(key)
            if current is not None and not is_geo(current):
                return {"type": "client_response",
                        "status": "geoadd_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "geoadd failed: value of "
                                 f"{key!r} is not a geo set"}
            positions = (_geo_members(current)
                         if current is not None else {})
            added = 0
            for lon, lat, member in members:
                if member not in positions:
                    added += 1
                positions[member] = [float(lon), float(lat)]
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _geo_value(positions)
            return {"type": "client_response", "status": "ok",
                    "geoadd": added}
        elif op == "zadd":
            # Add members with scores to a sorted set, Redis
            # ZADD: each member is a [member, score] pair, and
            # the reply carries ``zadd`` — the number of members
            # that did not exist before (a member whose score is
            # updated is not counted, and a member repeated in
            # one call counts once, at its last score). The
            # outcome is decided here, at this exact point in
            # the log, so a retry with the same session id
            # returns the first attempt's count from the dedup
            # table instead of adding twice. A missing key is
            # created as an empty sorted set; a key holding a
            # plain string fails with WRONGTYPE, like an hset
            # — a zadd must not parse bytes as scores — and
            # writes nothing at all, like a failed hset. A
            # successful zadd keeps the key's deadline, like an
            # hset: it is an update of the value, not a fresh
            # set, so it must not resurrect a key that is about
            # to expire. A new key joins the sorted index, like
            # a set of a new key. The members ride in _data as
            # a JSON blob with the sorted-set marker prefix, so
            # they survive snapshots and replay exactly like
            # any other value — and the stored blob is a pure
            # function of the members, so every node computes
            # the same bytes. The pairs were validated on the
            # leader before the entry was logged (a non-empty
            # list of at most ZADD_MAX_MEMBERS pairs, each a
            # string member and a finite score), so by apply
            # time they are well-formed — a hand-built log entry
            # with bad pairs still raises rather than silently
            # writing nonsense.
            key = command["key"]
            pairs = command.get("pairs")
            if (not isinstance(pairs, list) or not pairs
                    or len(pairs) > ZADD_MAX_MEMBERS
                    or any(not isinstance(p, (list, tuple))
                           or len(p) != 2
                           or not isinstance(p[0], str)
                           or not isinstance(p[1], (int, float))
                           or isinstance(p[1], bool)
                           or not math.isfinite(p[1])
                           for p in pairs)):
                raise ValueError(
                    "zadd pairs must be a non-empty list of "
                    f"at most {ZADD_MAX_MEMBERS} [member, score] "
                    "pairs with a finite score")
            current = self._data.get(key)
            if current is not None and not is_zset(current):
                return {"type": "client_response",
                        "status": "zadd_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "zadd failed: value of "
                                 f"{key!r} is not a sorted set"}
            members = (_zset_members(current)
                       if current is not None else {})
            added = 0
            for member, score in pairs:
                if member not in members:
                    added += 1
                members[member] = float(score)
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _zset_value(members)
            return {"type": "client_response", "status": "ok",
                    "zadd": added}
        elif op == "zrem":
            # Delete members from a sorted set, Redis ZREM: each
            # member named is removed when present, and the reply
            # carries ``zrem`` — the number of members actually
            # removed (a member repeated in one call counts once,
            # a member that was never there counts not at all).
            # The outcome is decided here, at this exact point
            # in the log, so a retry with the same session id
            # returns the first attempt's count from the dedup
            # table instead of deleting twice. A missing key is
            # a no-op, not an error: Redis answers 0 there, and
            # the entry still committed (the outcome is the
            # entry's result, not a client error). Removing the
            # last member deletes the key outright, like Redis —
            # the key leaves the sorted index and takes its
            # deadline with it, so there is nothing left to
            # expire — and the reply carries ``deleted`` so the
            # apply path fires a ``del`` watch event for it
            # instead of a ``set`` one. Removing members while
            # some remain keeps the key's deadline, like a
            # zadd: it is an update of the value, not a fresh
            # set, so it must not resurrect a key that is about
            # to expire. A key holding a plain string fails
            # with WRONGTYPE, like a zadd — a zrem must not
            # parse bytes as members — and writes nothing at
            # all, like a failed zadd. The members were validated
            # on the leader before the entry was logged (a
            # non-empty list of at most ZREM_MAX_MEMBERS
            # strings), so by apply time they are well-formed —
            # a hand-built log entry with bad members still raises
            # rather than silently writing nonsense.
            key = command["key"]
            members_list = command.get("members")
            if (not isinstance(members_list, list) or not members_list
                    or len(members_list) > ZREM_MAX_MEMBERS
                    or any(not isinstance(m, str)
                           for m in members_list)):
                raise ValueError(
                    "zrem members must be a non-empty list of "
                    f"at most {ZREM_MAX_MEMBERS} strings")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "zrem": 0}
            if not is_zset(current):
                return {"type": "client_response",
                        "status": "zrem_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "zrem failed: value of "
                                 f"{key!r} is not a sorted set"}
            members = _zset_members(current)
            removed = 0
            for member in members_list:
                if member in members:
                    del members[member]
                    removed += 1
            if not members:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "zrem": removed, "deleted": True}
            self._data[key] = _zset_value(members)
            return {"type": "client_response", "status": "ok",
                    "zrem": removed}
        elif op in ("zunionstore", "zinterstore"):
            # Store the union (or the intersection) of several
            # sorted sets at a destination key, Redis ZUNIONSTORE
            # / ZINTERSTORE: every source contributes its members
            # with their scores multiplied by its weight (1 when
            # no WEIGHTS were given), and the scores of a member
            # present in several sources combine by AGGREGATE —
            # SUM by default, or MIN / MAX. A union keeps a member
            # present in any source, an intersection only one
            # present in every source, and a member's aggregate
            # runs over the sources that hold it, not over the
            # ones that do not — a member in one set keeps its
            # (weighted) score there, whatever the other sets
            # hold. The outcome is decided here, at this exact
            # point in the log, so a retry with the same session
            # id returns the first attempt's count from the dedup
            # table instead of combining twice. All sources are
            # read before anything is written, so the destination
            # may be one of its own sources — Redis allows that —
            # and the union is computed from the sources as they
            # stood, not from a destination already overwritten.
            # A missing source counts as an empty set, like
            # Redis; a source holding a plain string fails with
            # WRONGTYPE, like a zadd, and writes nothing at all
            # — the destination is untouched even when it is
            # also a source, since the failure is decided before
            # anything is written. The destination is a fresh set
            # of the result, like a bitop: any deadline it had is
            # cleared, log-entry or wall-clock, and when the
            # result is empty the destination is deleted outright
            # instead of storing an empty set — the reply carries
            # ``deleted`` so the apply path fires a ``del`` watch
            # event for it instead of a ``set`` one — while an
            # empty result with no destination key to delete
            # changes nothing and fires nothing. The reply
            # carries the op name — the number of members in the
            # stored set. The keys, weights, and aggregate were
            # validated on the leader before the entry was logged
            # (1 to ZUNIONSTORE_MAX_KEYS string keys, one finite
            # weight per key when given, SUM / MIN / MAX), so by
            # apply time they are well-formed — a hand-built log
            # entry with bad keys still raises rather than
            # silently combining nonsense. A combined score that
            # would not be finite fails with ``overflow`` instead
            # of storing an infinity the sorted-set blob cannot
            # hold — every score a zset stores is finite, like a
            # zadd's — and writes nothing, like a failed zincrby.
            key = command["key"]
            keys = command.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > ZUNIONSTORE_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                raise ValueError(
                    "zunionstore keys must be a list of 1 to "
                    f"{ZUNIONSTORE_MAX_KEYS} strings")
            weights = command.get("weights")
            if weights is None:
                weights = [1.0] * len(keys)
            elif (not isinstance(weights, list)
                    or len(weights) != len(keys)
                    or any(not isinstance(w, (int, float))
                           or isinstance(w, bool)
                           or not math.isfinite(w)
                           for w in weights)):
                raise ValueError(
                    "zunionstore weights must be a list of one "
                    "finite weight per key")
            weights = [float(w) for w in weights]
            aggregate = command.get("aggregate", "SUM")
            if (not isinstance(aggregate, str)
                    or aggregate.upper() not in ("SUM", "MIN", "MAX")):
                raise ValueError(
                    "zunionstore aggregate must be SUM, MIN, or MAX")
            aggregate = aggregate.upper()
            sources: list[dict[str, float]] = []
            for source in keys:
                current = self._data.get(source)
                if current is None:
                    sources.append({})
                    continue
                if not is_zset(current):
                    return {"type": "client_response",
                            "status": f"{op}_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": f"{op} failed: value of "
                                     f"{source!r} is not a sorted set"}
                sources.append(_zset_members(current))
            combined: dict[str, float] = {}
            if op == "zunionstore":
                for members, weight in zip(sources, weights):
                    for member, score in members.items():
                        weighted = score * weight
                        if member in combined:
                            if aggregate == "SUM":
                                combined[member] += weighted
                            elif aggregate == "MIN":
                                combined[member] = min(
                                    combined[member], weighted)
                            else:
                                combined[member] = max(
                                    combined[member], weighted)
                        else:
                            combined[member] = weighted
            else:
                for member in sources[0]:
                    weighted = [members[member] * weight
                                for members, weight
                                in zip(sources, weights)
                                if member in members]
                    if len(weighted) != len(sources):
                        continue
                    if aggregate == "SUM":
                        combined[member] = sum(weighted)
                    elif aggregate == "MIN":
                        combined[member] = min(weighted)
                    else:
                        combined[member] = max(weighted)
            if any(not math.isfinite(score)
                   for score in combined.values()):
                return {"type": "client_response",
                        "status": f"{op}_failed",
                        "reason": "overflow",
                        "error": f"{op} failed: combined score "
                                 "is not finite"}
            if not combined:
                # An empty result deletes the destination, like
                # Redis — no empty set is stored.
                deleted = key in self._data
                if deleted:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        op: 0, "deleted": deleted}
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _zset_value(combined)
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    op: len(combined)}
        elif op == "zrangestore":
            # Store a range of the sorted set at ``src`` at a
            # destination key, Redis ZRANGESTORE: the members in
            # the range — by rank (integer indexes, negative
            # counting back from the end, clamped like a zrange),
            # by score (Redis bound strings, like a
            # zrangebyscore), or by lex (Redis bound strings,
            # like a zrangebylex) — keep their scores exactly as
            # they stood in the source. REV reverses the order
            # the range is taken in before LIMIT applies, so a
            # LIMIT with REV takes the highest-scored members
            # first; unlike Redis, min and max keep their low /
            # high meaning with REV — this store's reverse reads
            # are separate ops with their own argument order
            # (zrevrangebyscore takes max first), so a flag that
            # silently swapped the bounds would be a trap — and
            # LIMIT counts into the selected members (a negative
            # offset counts as 0, a negative count means no cap,
            # like a zrangebyscore LIMIT). The outcome is decided
            # here, at this exact point in the log, so a retry
            # with the same session id returns the first
            # attempt's count from the dedup table instead of
            # storing twice. The source is read whole before
            # anything is written, so the destination may be
            # the source itself — Redis allows that — and the
            # range is computed from the source as it stood, not
            # from a destination already overwritten. A missing
            # source counts as an empty set, like a zunionstore
            # with a missing source, and a source holding a plain
            # string fails with WRONGTYPE, like a zadd, and writes
            # nothing at all. The destination is a fresh set of
            # the result, like a zunionstore: any deadline it had
            # is cleared, log-entry or wall-clock, and when the
            # result is empty the destination is deleted outright
            # instead of storing an empty set — the reply carries
            # ``deleted`` so the apply path fires a ``del`` watch
            # event for it instead of a ``set`` one — while an
            # empty result with no destination key to delete
            # changes nothing and fires nothing. The reply
            # carries the op name — the number of members in the
            # stored set. The bounds were validated on the leader
            # before the entry was logged (RANK: integer min /
            # max; SCORE: numbers or bound strings; LEX: bound
            # strings; REV a bool; LIMIT an integer offset and
            # an integer-or-absent count), so by apply time they
            # are well-formed — a hand-built log entry with bad
            # bounds still raises rather than silently storing
            # nonsense.
            key = command["key"]
            src = command.get("src")
            if not isinstance(src, str):
                raise ValueError(
                    "zrangestore src must be a string")
            by = command.get("by", "RANK")
            if (not isinstance(by, str)
                    or by.upper() not in ("RANK", "SCORE", "LEX")):
                raise ValueError(
                    "zrangestore by must be RANK, SCORE, or LEX")
            by = by.upper()
            rev = command.get("rev", False)
            if not isinstance(rev, bool):
                raise ValueError(
                    "zrangestore rev must be a bool")
            offset = command.get("offset", 0)
            if (not isinstance(offset, int)
                    or isinstance(offset, bool)):
                raise ValueError(
                    "zrangestore offset must be an integer")
            count = command.get("count")
            if (count is not None
                    and (not isinstance(count, int)
                         or isinstance(count, bool))):
                raise ValueError(
                    "zrangestore count must be an integer")
            if by == "RANK":
                lo = command.get("min", 0)
                hi = command.get("max", -1)
                if (not isinstance(lo, int)
                        or isinstance(lo, bool)
                        or not isinstance(hi, int)
                        or isinstance(hi, bool)):
                    raise ValueError(
                        "zrangestore min and max must be integers")
            elif by == "SCORE":
                low, low_exclusive = _parse_zscore_bound(
                    command.get("min", "-inf"))
                high, high_exclusive = _parse_zscore_bound(
                    command.get("max", "+inf"))
            else:
                low, low_exclusive = _parse_zlex_bound(
                    command.get("min", "-"))
                high, high_exclusive = _parse_zlex_bound(
                    command.get("max", "+"))
            current = self._data.get(src)
            if current is None:
                selected: list[tuple[str, float]] = []
            elif not is_zset(current):
                return {"type": "client_response",
                        "status": "zrangestore_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "zrangestore failed: value of "
                                 f"{src!r} is not a sorted set"}
            else:
                members = _zset_members(current)
                ordered = _zset_ordered(members)
                if by == "RANK":
                    n = len(ordered)
                    start = lo
                    stop = hi
                    if start < 0:
                        start += n
                    if stop < 0:
                        stop += n
                    if start < 0:
                        start = 0
                    if stop < 0:
                        stop = 0
                    if stop >= n:
                        stop = n - 1
                    selected = (ordered[start:stop + 1]
                                if start <= stop and n else [])
                elif by == "SCORE":
                    selected = _zset_in_score_range(
                        ordered, low, low_exclusive,
                        high, high_exclusive)
                else:
                    names = _zset_in_lex_range(
                        sorted(members), low, low_exclusive,
                        high, high_exclusive)
                    selected = [(name, members[name])
                                for name in names]
            if rev:
                selected = list(reversed(selected))
            if offset < 0:
                offset = 0
            if count is not None and count < 0:
                count = None
            page = (selected[offset:] if count is None
                    else selected[offset:offset + count])
            result = dict(page)
            if not result:
                # An empty result deletes the destination, like
                # a zunionstore — no empty set is stored.
                deleted = key in self._data
                if deleted:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "zrangestore": 0, "deleted": deleted}
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _zset_value(result)
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "zrangestore": len(result)}
        elif op == "zdiffstore":
            # Store the difference of several sorted sets at a
            # destination key, Redis ZDIFFSTORE: a member of the
            # first source is kept only when no later source holds
            # it, with its score from the first source exactly as
            # it stood — there are no weights or aggregate to
            # combine, unlike a zunionstore. The outcome is
            # decided here, at this exact point in the log, so a
            # retry with the same session id returns the first
            # attempt's count from the dedup table instead of
            # differencing twice. All sources are read before
            # anything is written, so the destination may be one
            # of its own sources — Redis allows that — and the
            # difference is computed from the sources as they
            # stood, not from a destination already overwritten.
            # A missing source counts as an empty set, like a
            # zunionstore, so a difference against a missing
            # source keeps the first set whole, and a source
            # holding a plain string fails with WRONGTYPE, like
            # a zadd, and writes nothing at all — the destination
            # is untouched even when it is also a source, since
            # the failure is decided before anything is written.
            # The destination is a fresh set of the result, like
            # a zunionstore: any deadline it had is cleared,
            # log-entry or wall-clock, and when the result is
            # empty the destination is deleted outright instead
            # of storing an empty set — the reply carries
            # ``deleted`` so the apply path fires a ``del`` watch
            # event for it instead of a ``set`` one — while an
            # empty result with no destination key to delete
            # changes nothing and fires nothing. The reply
            # carries the op name — the number of members in the
            # stored set. The keys were validated on the leader
            # before the entry was logged (1 to
            # ZUNIONSTORE_MAX_KEYS string keys — the same cap as
            # a zunionstore, for the same reason), so by apply
            # time they are well-formed — a hand-built log entry
            # with bad keys still raises rather than silently
            # differencing nonsense.
            key = command["key"]
            keys = command.get("keys")
            if (not isinstance(keys, list) or not keys
                    or len(keys) > ZUNIONSTORE_MAX_KEYS
                    or any(not isinstance(k, str) for k in keys)):
                raise ValueError(
                    "zdiffstore keys must be a list of 1 to "
                    f"{ZUNIONSTORE_MAX_KEYS} strings")
            sources: list[dict[str, float]] = []
            for source in keys:
                current = self._data.get(source)
                if current is None:
                    sources.append({})
                    continue
                if not is_zset(current):
                    return {"type": "client_response",
                            "status": "zdiffstore_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": "zdiffstore failed: value of "
                                     f"{source!r} is not a sorted set"}
                sources.append(_zset_members(current))
            rest = sources[1:]
            result = {member: score
                      for member, score in sources[0].items()
                      if all(member not in other for other in rest)}
            if not result:
                # An empty result deletes the destination, like
                # a zunionstore — no empty set is stored.
                deleted = key in self._data
                if deleted:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if idx < len(self._keys) and self._keys[idx] == key:
                        del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "zdiffstore": 0, "deleted": deleted}
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _zset_value(result)
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            return {"type": "client_response", "status": "ok",
                    "zdiffstore": len(result)}
        elif op == "zremrangebyscore":
            # Delete the members of a sorted set whose scores fall
            # in [min, max], Redis ZREMRANGEBYSCORE: the bounds
            # parse the same way as zrangebyscore's — numbers or
            # Redis bound strings, "-inf" / "+inf" for the ends,
            # "(N" for an exclusive bound just past N — and the
            # reply carries ``zremrangebyscore`` — the number of
            # members actually removed. The outcome is decided
            # here, at this exact point in the log, so a retry
            # with the same session id returns the first
            # attempt's count from the dedup table instead of
            # deleting twice. A missing key is a no-op, not an
            # error: Redis answers 0 there, and the entry still
            # committed (the outcome is the entry's result, not
            # a client error). Removing the last member deletes
            # the key outright, like a zrem — the key leaves the
            # sorted index and takes its deadline with it, so
            # there is nothing left to expire — and the reply
            # carries ``deleted`` so the apply path fires a
            # ``del`` watch event for it instead of a ``set``
            # one. Removing members while some remain keeps the
            # key's deadline, like a zrem: it is an update of
            # the value, not a fresh set, so it must not
            # resurrect a key that is about to expire. A key
            # holding a plain string fails with WRONGTYPE, like
            # a zrem — a zremrangebyscore must not parse bytes
            # as scores — and writes nothing at all, like a
            # failed zrem. The bounds were validated on the
            # leader before the entry was logged, so by apply
            # time they are well-formed — a hand-built log entry
            # with bad bounds still raises rather than silently
            # writing nonsense.
            key = command["key"]
            low, low_exclusive = _parse_zscore_bound(
                command.get("min", "-inf"))
            high, high_exclusive = _parse_zscore_bound(
                command.get("max", "+inf"))
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "zremrangebyscore": 0}
            if not is_zset(current):
                return {"type": "client_response",
                        "status": "zremrangebyscore_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "zremrangebyscore failed: value "
                                 f"of {key!r} is not a sorted set"}
            members = _zset_members(current)
            in_range = _zset_in_score_range(
                _zset_ordered(members),
                low, low_exclusive, high, high_exclusive)
            removed = 0
            for member, _ in in_range:
                del members[member]
                removed += 1
            if not members:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "zremrangebyscore": removed,
                        "deleted": True}
            self._data[key] = _zset_value(members)
            return {"type": "client_response", "status": "ok",
                    "zremrangebyscore": removed}
        elif op == "zremrangebyrank":
            # Delete the members of a sorted set from ``start``
            # to ``stop`` inclusive, in score order — score
            # first, member name second, so ties break
            # lexicographically — Redis ZREMRANGEBYRANK: the
            # reply carries ``zremrangebyrank`` — the number of
            # members actually removed. A negative index counts
            # back from the end of the set (-1 is the
            # highest-scored member), and an index past either
            # end is clamped to the set — so a range past the
            # end, or with start past stop, removes nothing
            # rather than erroring, like a zrange with start
            # past stop. The outcome is decided here, at this
            # exact point in the log, so a retry with the same
            # session id returns the first attempt's count from
            # the dedup table instead of deleting twice. A
            # missing key is a no-op, not an error: Redis
            # answers 0 there, and the entry still committed.
            # Removing the last member deletes the key outright,
            # like a zrem — the key leaves the sorted index and
            # takes its deadline with it — and the reply carries
            # ``deleted`` so the apply path fires a ``del``
            # watch event for it instead of a ``set`` one.
            # Removing members while some remain keeps the key's
            # deadline, like a zrem. A key holding a plain
            # string fails with WRONGTYPE, like a zrem, and
            # writes nothing at all. The ranks were validated on
            # the leader before the entry was logged (both
            # integers, a bool is not one), so by apply time
            # they are well-formed — a hand-built log entry with
            # bad ranks still raises rather than silently
            # writing nonsense.
            key = command["key"]
            start = command.get("start", 0)
            stop = command.get("stop", -1)
            if (not isinstance(start, int) or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                raise ValueError(
                    "zremrangebyrank start and stop must be "
                    "integers")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "zremrangebyrank": 0}
            if not is_zset(current):
                return {"type": "client_response",
                        "status": "zremrangebyrank_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "zremrangebyrank failed: value "
                                 f"of {key!r} is not a sorted set"}
            ordered = _zset_ordered(_zset_members(current))
            n = len(ordered)
            if start < 0:
                start += n
            if stop < 0:
                stop += n
            if start < 0:
                start = 0
            if stop < 0:
                stop = 0
            if stop >= n:
                stop = n - 1
            members = _zset_members(current)
            removed = 0
            if start <= stop and n:
                for member, _ in ordered[start:stop + 1]:
                    del members[member]
                    removed += 1
            if not members:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "zremrangebyrank": removed,
                        "deleted": True}
            self._data[key] = _zset_value(members)
            return {"type": "client_response", "status": "ok",
                    "zremrangebyrank": removed}
        elif op == "zremrangebylex":
            # Delete the members of a sorted set whose names fall
            # in [min, max], Redis ZREMRANGEBYLEX: the bounds are
            # the same Redis bound strings as zrangebylex's —
            # "-" / "+" for the ends, "[name" for an inclusive
            # bound at that member, "(name" for an exclusive bound
            # just past it — and the reply carries
            # ``zremrangebylex`` — the number of members actually
            # removed. The outcome is decided here, at this exact
            # point in the log, so a retry with the same session
            # id returns the first attempt's count from the dedup
            # table instead of deleting twice. A missing key is a
            # no-op, not an error: Redis answers 0 there, and the
            # entry still committed (the outcome is the entry's
            # result, not a client error). Removing the last
            # member deletes the key outright, like a zrem — the
            # key leaves the sorted index and takes its deadline
            # with it, so there is nothing left to expire — and
            # the reply carries ``deleted`` so the apply path
            # fires a ``del`` watch event for it instead of a
            # ``set`` one. Removing members while some remain
            # keeps the key's deadline, like a zrem: it is an
            # update of the value, not a fresh set, so it must
            # not resurrect a key that is about to expire. A key
            # holding a plain string fails with WRONGTYPE, like
            # a zrem — a zremrangebylex must not parse bytes as
            # member names — and writes nothing at all, like a
            # failed zrem. The bounds were validated on the
            # leader before the entry was logged, so by apply
            # time they are well-formed — a hand-built log entry
            # with bad bounds still raises rather than silently
            # writing nonsense.
            key = command["key"]
            low, low_exclusive = _parse_zlex_bound(
                command.get("min", "-"))
            high, high_exclusive = _parse_zlex_bound(
                command.get("max", "+"))
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "zremrangebylex": 0}
            if not is_zset(current):
                return {"type": "client_response",
                        "status": "zremrangebylex_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "zremrangebylex failed: value "
                                 f"of {key!r} is not a sorted set"}
            members = _zset_members(current)
            in_range = _zset_in_lex_range(
                sorted(members),
                low, low_exclusive, high, high_exclusive)
            removed = 0
            for member in in_range:
                del members[member]
                removed += 1
            if not members:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "zremrangebylex": removed,
                        "deleted": True}
            self._data[key] = _zset_value(members)
            return {"type": "client_response", "status": "ok",
                    "zremrangebylex": removed}
        elif op == "zincrby":
            # Add ``increment`` to one member's score, Redis
            # ZINCRBY: a missing key is created as an empty
            # sorted set and a missing member starts at 0, so
            # the first zincrby creates the member at the
            # increment — and the reply carries ``zincrby`` —
            # the member's new score. The outcome is decided
            # here, at this exact point in the log, so a retry
            # with the same session id returns the first
            # attempt's score from the dedup table instead of
            # adding twice. A result that would not be finite
            # — an increment past the float range — fails with
            # ``zincrby_failed`` and reason ``overflow`` and
            # writes nothing at all, like an incrbyfloat, but
            # it still committed its entry. A key holding a
            # plain string fails with WRONGTYPE, like a zadd.
            # A zincrby keeps the key's TTL deadline, like a
            # zadd: it is an update of the value, not a fresh
            # set, so it must not resurrect a key that is
            # about to expire. The increment was validated on
            # the leader before the entry was logged (a finite
            # number, a bool is not one), so by apply time it
            # is well-formed — a hand-built log entry with a
            # bad increment still raises rather than silently
            # writing nonsense.
            key = command["key"]
            member = command.get("member")
            increment = command.get("increment", 1.0)
            if (not isinstance(member, str)
                    or not isinstance(increment, (int, float))
                    or isinstance(increment, bool)
                    or not math.isfinite(increment)):
                raise ValueError(
                    "zincrby member must be a string and "
                    "increment a finite number")
            current = self._data.get(key)
            if current is not None and not is_zset(current):
                return {"type": "client_response",
                        "status": "zincrby_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "zincrby failed: value of "
                                 f"{key!r} is not a sorted set"}
            members = (_zset_members(current)
                       if current is not None else {})
            new = members.get(member, 0.0) + float(increment)
            if not math.isfinite(new):
                return {"type": "client_response",
                        "status": "zincrby_failed",
                        "reason": "overflow",
                        "current": current,
                        "error": "zincrby failed: increment "
                                 "would produce NaN or Infinity"}
            if key not in self._data:
                bisect.insort(self._keys, key)
            members[member] = new
            self._data[key] = _zset_value(members)
            return {"type": "client_response", "status": "ok",
                    "zincrby": new}
        elif op in ("zpopmin", "zpopmax"):
            # Remove and return the lowest- / highest-scored
            # members, Redis ZPOPMIN / ZPOPMAX: the reply
            # carries ``zpopmin`` / ``zpopmax`` — the [member,
            # score] pairs popped, in the order they were
            # popped (lowest first for a zpopmin, highest first
            # for a zpopmax — ties broken by member name,
            # lexicographic for a zpopmin and reverse
            # lexicographic for a zpopmax, the same order
            # zrange / zrevrange read them in) — at most
            # ``count`` of them (default 1), fewer when the set
            # holds fewer. The outcome is decided here, at this
            # exact point in the log, so a retry with the same
            # session id returns the first attempt's pairs from
            # the dedup table instead of popping twice. A
            # missing key is a no-op, not an error: Redis
            # answers an empty list there, and the entry still
            # committed. Popping the last member deletes the key
            # outright, like a zrem — the key leaves the sorted
            # index and takes its deadline with it — and the
            # reply carries ``deleted`` so the apply path fires
            # a ``del`` watch event for it instead of a ``set``
            # one. Popping while members remain keeps the key's
            # TTL deadline, like a zrem. A key holding a plain
            # string fails with WRONGTYPE, like a zrem, and
            # writes nothing at all. The count was validated on
            # the leader before the entry was logged (a
            # positive integer, a bool is not one), so by apply
            # time it is well-formed — a hand-built log entry
            # with a bad count still raises rather than
            # silently writing nonsense.
            key = command["key"]
            count = command.get("count", 1)
            if (not isinstance(count, int) or isinstance(count, bool)
                    or count < 1):
                raise ValueError(
                    "zpopmin / zpopmax count must be a positive "
                    "integer")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        op: []}
            if not is_zset(current):
                return {"type": "client_response",
                        "status": f"{op}_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": f"{op} failed: value of "
                                 f"{key!r} is not a sorted set"}
            members = _zset_members(current)
            ordered = _zset_ordered(members)
            if op == "zpopmin":
                popped = ordered[:count]
            else:
                popped = list(reversed(ordered[-count:]))
            for member, _ in popped:
                del members[member]
            if not members:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        op: [[m, s] for m, s in popped],
                        "deleted": True}
            self._data[key] = _zset_value(members)
            return {"type": "client_response", "status": "ok",
                    op: [[m, s] for m, s in popped]}
        elif op in ("zmpop", "bzmpop", "bzpopmin", "bzpopmax"):
            # Pop from the first non-empty sorted set among
            # ``keys``, Redis ZMPOP: keys are tried in the order
            # given, missing (or empty) ones are skipped, and
            # the first key holding members pops up to ``count``
            # of them (default 1) — lowest first under MIN,
            # highest first under MAX, ties broken by member
            # name exactly as a zpopmin / zpopmax breaks them.
            # The reply carries ``zmpop`` — [key, [[member,
            # score], ...]], naming the key popped from, since
            # the caller offered several — for a bzpopmin /
            # bzpopmax (Redis BZPOPMIN / BZPOPMAX, since
            # v0.114.0) exactly one member pops, the lowest /
            # highest of that first set, and the reply is
            # [key, member, score] under the op's own name — or
            # None, Redis's nil, when every key is missing. The outcome is decided
            # here, at this exact point in the log, so a retry
            # with the same session id returns the first
            # attempt's key and pairs from the dedup table
            # instead of popping twice. The first key that
            # exists decides the type too: a plain string there
            # fails with WRONGTYPE and writes nothing, even
            # when a later key holds a sorted set, while a
            # plain string after the key popped from is never
            # looked at. Popping the last member deletes that
            # key outright, like a zpopmin — deadline and all,
            # with ``deleted`` in the reply so the apply path
            # fires a ``del`` watch event — and popping while
            # members remain keeps its TTL deadline. Keys,
            # where, and count were validated on the leader
            # before the entry was logged (1 to 1000 string
            # keys, MIN or MAX, a positive integer count), so
            # by apply time they are well-formed — a hand-built
            # log entry with bad ones still raises rather than
            # silently writing nonsense. ``where`` is matched
            # case-insensitively here too, so a hand-built
            # entry spelling "min" pops the same way.
            keys = command.get("keys")
            if op in ("bzpopmin", "bzpopmax"):
                # Direction is the op itself and exactly one
                # member pops, so where/count are not part of
                # the entry at all.
                where = "MIN" if op == "bzpopmin" else "MAX"
                count = 1
            else:
                where = command.get("where", "MIN")
                count = command.get("count", 1)
            if (not isinstance(keys, list) or not keys
                    or len(keys) > 1000
                    or any(not isinstance(k, str) for k in keys)):
                raise ValueError(
                    f"{op} keys must be a list of 1 to 1000 "
                    "strings")
            if (not isinstance(where, str)
                    or where.upper() not in ("MIN", "MAX")):
                raise ValueError(f"{op} where must be MIN or MAX")
            if (not isinstance(count, int)
                    or isinstance(count, bool) or count < 1):
                raise ValueError(
                    f"{op} count must be a positive integer")
            for key in keys:
                current = self._data.get(key)
                if current is None:
                    continue
                if not is_zset(current):
                    return {"type": "client_response",
                            "status": f"{op}_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": f"{op} failed: value of "
                                     f"{key!r} is not a sorted "
                                     "set"}
                members = _zset_members(current)
                if not members:
                    continue
                ordered = _zset_ordered(members)
                if where.upper() == "MIN":
                    popped = ordered[:count]
                else:
                    popped = list(reversed(ordered[-count:]))
                for member, _ in popped:
                    del members[member]
                pairs = [[m, s] for m, s in popped]
                reply = ([key, pairs[0][0], pairs[0][1]]
                         if op in ("bzpopmin", "bzpopmax")
                         else [key, pairs])
                if not members:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if (idx < len(self._keys)
                            and self._keys[idx] == key):
                        del self._keys[idx]
                    self._expiry.pop(key, None)
                    self._wall_expiry.pop(key, None)
                    return {"type": "client_response",
                            "status": "ok",
                            op: reply,
                            "deleted": True}
                self._data[key] = _zset_value(members)
                return {"type": "client_response", "status": "ok",
                        op: reply}
            return {"type": "client_response", "status": "ok",
                    op: None}
        elif op == "xadd":
            # Append one entry to a stream, Redis XADD: the entry
            # is a list of [field, value] pairs, and the reply
            # carries ``xadd`` — the ID the entry got, "ms-seq".
            # The ID is "*", an explicit "ms-seq", or "ms-*" (the
            # sequence auto-generated): the leader fixed the auto
            # millisecond at log time (command "auto_ms"), so
            # every replica resolves the same ID — a follower must
            # never read its own clock here, or two nodes could
            # append the same entry under different IDs. The
            # resolution is a pure function of the request and the
            # stream's last ID: an auto millisecond past the last
            # one takes sequence 0, one equal to it or behind it
            # takes the last millisecond with the next sequence —
            # so an auto ID is always greater than the last ID,
            # however far behind the leader's clock the stream's
            # top has run — and "ms-*" takes sequence 0 past the
            # last millisecond, the next sequence within it, and
            # fails when its millisecond is behind the last one.
            # An explicit ID must be greater than the last ID,
            # like Redis: one equal or smaller fails with
            # ``xadd_failed`` / ``id_not_greater`` and writes
            # nothing — but it still committed its entry, so a
            # retry with the same session id returns the first
            # attempt's failure instead of appending again. The
            # outcome is decided here, at this exact point in the
            # log, like a CAS. A missing key is created as an
            # empty stream; a key holding a plain string fails
            # with WRONGTYPE, like an hset — an xadd must not
            # parse bytes as entries — and writes nothing at all.
            # With NOMKSTREAM (since v0.84.0) a missing key
            # answers ok with ``xadd`` None — Redis's nil reply —
            # and creates nothing at all, so a producer that must
            # never create a stream on its own can append only to
            # one that already exists; on an existing stream
            # NOMKSTREAM appends exactly like a plain xadd. With
            # an inline trim (since v0.85.0) — MAXLEN or MINID,
            # the same trim XTRIM does — the entry is appended
            # first and the stream is trimmed with it in place, so
            # the reply carries the new ID and ``trimmed``, how
            # many entries went; a trim that empties the stream
            # deletes the key outright, like an xtrim that took
            # the last entry, and the reply says so with
            # ``deleted``. A
            # field repeated in one call counts once, at its
            # last value, like an hset. A successful xadd keeps
            # the key's deadline, like an hset: it is an append
            # to the value, not a fresh set, so it must not
            # resurrect a key that is about to expire. A new key
            # joins the sorted index, like a set of a new key.
            # The entries ride in _data as a JSON blob with the
            # stream marker prefix, so they survive snapshots and
            # replay exactly like any other value — and the stored
            # blob is a pure function of the entries, so every
            # node computes the same bytes. The pairs and the ID
            # were validated on the leader before the entry was
            # logged (a non-empty list of at most XADD_MAX_FIELDS
            # [field, value] string pairs, an ID of "*", "ms-seq",
            # or "ms-*" with 64-bit halves and never 0-0,
            # NOMKSTREAM a bool when present, and a trim — when
            # one rides along — a MAXLEN or MINID strategy with a
            # threshold of the matching shape, an approximate flag
            # that is True or absent, and a KEEPREF / DELREF /
            # ACKED mode when one is given), so by apply time
            # they are well-formed — a hand-built log entry with
            # bad pairs, a bad ID, a non-bool NOMKSTREAM, or a
            # malformed trim still raises rather than silently
            # writing nonsense.
            key = command["key"]
            pairs = command.get("pairs")
            if (not isinstance(pairs, list) or not pairs
                    or len(pairs) > XADD_MAX_FIELDS
                    or any(not isinstance(p, (list, tuple))
                           or len(p) != 2
                           or not isinstance(p[0], str)
                           or not isinstance(p[1], str)
                           for p in pairs)):
                raise ValueError(
                    "xadd pairs must be a non-empty list of at "
                    f"most {XADD_MAX_FIELDS} [field, value] string "
                    "pairs")
            ms, seq = parse_stream_id(command.get("id", "*"))
            nomkstream = command.get("nomkstream", False)
            if not isinstance(nomkstream, bool):
                raise ValueError(
                    "xadd nomkstream must be a bool when present")
            trim_strategy = command.get("trim_strategy")
            trim_threshold = command.get("trim_threshold")
            trim_approximate = command.get("trim_approximate",
                                           False)
            trim_mode = command.get("trim_mode")
            if not isinstance(trim_approximate, bool):
                raise ValueError(
                    "xadd trim_approximate must be a bool when "
                    "present")
            if trim_strategy is not None:
                if trim_strategy not in ("MAXLEN", "MINID"):
                    raise ValueError(
                        "xadd trim_strategy must be \"MAXLEN\" or "
                        "\"MINID\"")
                if trim_strategy == "MAXLEN":
                    if (not isinstance(trim_threshold, int)
                            or isinstance(trim_threshold, bool)
                            or trim_threshold < 0):
                        raise ValueError(
                            "xadd MAXLEN trim threshold must be a "
                            "non-negative integer")
                else:
                    if not isinstance(trim_threshold, str):
                        raise ValueError(
                            "xadd MINID trim threshold must be a "
                            "string")
                    parse_stream_range_bound(trim_threshold)
            elif (trim_threshold is not None
                    or trim_approximate is not False
                    or trim_mode is not None):
                raise ValueError(
                    "xadd trim threshold, approximate, or mode "
                    "needs a trim strategy")
            if (trim_mode is not None
                    and trim_mode not in ("KEEPREF", "DELREF",
                                          "ACKED")):
                raise ValueError(
                    "xadd trim_mode must be \"KEEPREF\", \"DELREF\", "
                    "or \"ACKED\"")
            current = self._data.get(key)
            if current is not None and not is_stream(current):
                return {"type": "client_response",
                        "status": "xadd_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xadd failed: value of "
                                 f"{key!r} is not a stream"}
            if current is None and nomkstream:
                # NOMKSTREAM on a missing key: Redis's nil reply,
                # ok with no ID, and nothing created — no key, no
                # sorted-index entry, no watch event (the caller
                # fires one only when an ID came back).
                return {"type": "client_response", "status": "ok",
                        "xadd": None}
            stream = (_stream_data(current)
                      if current is not None
                      else {"last": None, "entries": []})
            last = stream["last"]
            last_ms, last_seq = (parse_stream_id(last)
                                 if last is not None else (None, None))
            if ms == "*":
                auto_ms = command.get("auto_ms")
                if (not isinstance(auto_ms, int)
                        or isinstance(auto_ms, bool)
                        or auto_ms < 0 or auto_ms > STREAM_ID_MAX):
                    raise ValueError(
                        "xadd with id \"*\" needs auto_ms, a "
                        "millisecond from 0 to 2**64 - 1, fixed by "
                        "the leader at log time")
                new_ms, new_seq = _auto_stream_id(auto_ms, last_ms,
                                                  last_seq)
            elif seq is None:
                # "ms-*": the sequence is the next one at that
                # millisecond — 0 past the last millisecond, the
                # last sequence + 1 within it — and a millisecond
                # behind the last one fails, like an explicit ID
                # behind it. On an empty stream 0-* is 0-1, since
                # 0-0 is not a valid ID.
                if last_ms is None:
                    new_ms, new_seq = ((0, 1) if ms == 0
                                       else (ms, 0))
                elif ms < last_ms:
                    return {"type": "client_response",
                            "status": "xadd_failed",
                            "reason": "id_not_greater",
                            "last_id": last,
                            "error": "xadd failed: the ID specified "
                                     "in XADD is equal or smaller "
                                     "than the target stream top "
                                     "item"}
                elif ms == last_ms:
                    new_ms, new_seq = _next_seq_at(ms, last_seq)
                else:
                    new_ms, new_seq = ms, 0
            else:
                if (last_ms is not None
                        and (ms, seq) <= (last_ms, last_seq)):
                    return {"type": "client_response",
                            "status": "xadd_failed",
                            "reason": "id_not_greater",
                            "last_id": last,
                            "error": "xadd failed: the ID specified "
                                     "in XADD is equal or smaller "
                                     "than the target stream top "
                                     "item"}
                new_ms, new_seq = ms, seq
            fields = {}
            for field, value in pairs:
                fields[field] = value
            new_id = f"{new_ms}-{new_seq}"
            stream["entries"].append([new_id, fields])
            stream["last"] = new_id
            # The entries-ever-appended counter (since v0.87.0):
            # one per append, whatever the trim below does with
            # the entry — an entry trimmed straight back out by
            # an inline MAXLEN 0 was still appended — and it
            # starts from the entries still present on a stream
            # created before the counter existed, since those
            # are the only ones knowable (len - 1 is the count
            # before this append, the one just made).
            stream["entries_added"] = stream.get(
                "entries_added", len(stream["entries"]) - 1) + 1
            trimmed = 0
            if trim_strategy is not None:
                # Inline trim (since v0.85.0), Redis's XADD ...
                # MAXLEN / MINID: the entry is appended first and
                # the trim runs on the stream with it in place, so
                # the new entry counts toward the length and can
                # itself be trimmed — MAXLEN 0 trims it straight
                # back out — and the reply still carries its ID.
                # The trim is the same one XTRIM does, so the top
                # ID never moves and the pending references go by
                # the same mode rules.
                trimmed = _trim_stream(stream, trim_strategy,
                                       trim_threshold, trim_mode)
            if not stream["entries"]:
                # The trim emptied the stream: the key goes, like
                # an xtrim that took the last entry — deadline and
                # all — so a later xadd starts a fresh stream and
                # the old top is forgotten with the key. A trim
                # can only empty the stream when one was asked
                # for, since a plain xadd always appends an entry
                # first; a new key was never stored yet, so there
                # is nothing to delete from _data for it.
                if key in self._data:
                    del self._data[key]
                    idx = bisect.bisect_left(self._keys, key)
                    if (idx < len(self._keys)
                            and self._keys[idx] == key):
                        del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "xadd": new_id, "trimmed": trimmed,
                        "deleted": True}
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _stream_value(stream)
            result: dict = {"type": "client_response",
                            "status": "ok", "xadd": new_id}
            if trim_strategy is not None:
                result["trimmed"] = trimmed
            return result
        elif op == "xtrim":
            # Trim a stream from the front, Redis XTRIM: MAXLEN
            # keeps at most ``threshold`` entries (the newest
            # ones), MINID drops every entry with an ID below
            # ``threshold``. The reply carries ``xtrim`` — the
            # number of entries removed. A missing key answers 0
            # and writes nothing, like an expire on a missing key
            # — the entry still committed, it just had nothing to
            # trim. A key holding a plain string fails with
            # WRONGTYPE, like an xadd — an xtrim must not parse
            # bytes as entries — and writes nothing at all. The
            # outcome is decided here, at this exact point in the
            # log, like a CAS, so a retry with the same session
            # id returns the first attempt's count instead of
            # trimming twice. The top ID ("last") never moves:
            # trimming removes entries, it does not rewind the
            # stream, so an xadd after a trim still refuses an ID
            # at or below the old top — and a trim that empties
            # the stream deletes the key outright, deadline and
            # all, like an hdel that removes the last field, so
            # a later xadd starts a fresh stream — the old top is
            # forgotten with the key, exactly as Redis forgets it
            # once the stream is gone. A successful xtrim
            # keeps the key's deadline when entries remain, like
            # an xadd: it is an update of the value, not a fresh
            # set. The ``approximate`` flag ("~" in Redis) is
            # accepted and ignored — this store trims exactly,
            # since there is no radix tree whose nodes need a
            # visit budget. The ``mode`` (KEEPREF / DELREF /
            # ACKED) governs what happens to the pending entries
            # of consumer groups when their entry is trimmed:
            # DELREF — and no mode at all, the default — drops
            # the pending reference, so the entry stops being
            # pending in every group; KEEPREF keeps it, so the
            # entry stays pending (and still counts in XPENDING)
            # even though its data is gone, and a later XREADGROUP
            # with an explicit ID simply skips it, since there is
            # nothing left to return. ACKED (since v0.86.0) drops
            # only entries already acked by every group, stopping
            # at the first one some group has not acked — the
            # per-entry read tracking is the group's
            # last_delivered plus its pending list, so no new
            # state was needed. The strategy and threshold were
            # validated on the leader before the entry was logged
            # (MAXLEN with a non-negative integer threshold, MINID
            # with a bound a range bound can parse), so by apply
            # time they are well-formed — a hand-built log entry
            # with a bad strategy or threshold still raises rather
            # than silently trimming nonsense.
            key = command["key"]
            strategy = command.get("strategy")
            threshold = command.get("threshold")
            if strategy not in ("MAXLEN", "MINID"):
                raise ValueError(
                    "xtrim strategy must be \"MAXLEN\" or \"MINID\"")
            if strategy == "MAXLEN":
                if (not isinstance(threshold, int)
                        or isinstance(threshold, bool)
                        or threshold < 0):
                    raise ValueError(
                        "xtrim MAXLEN threshold must be a "
                        "non-negative integer")
            else:
                if not isinstance(threshold, str):
                    raise ValueError(
                        "xtrim MINID threshold must be a string")
                parse_stream_range_bound(threshold)
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "xtrim": 0}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xtrim_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xtrim failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            # The trim itself lives in _trim_stream, the same one
            # an inline XADD trim uses, so the two can never drift
            # apart: MAXLEN / MINID pick the candidate prefix and
            # the mode decides what goes — DELREF, and no mode at
            # all, drops the pending references of the entries
            # that went; KEEPREF keeps them, so the entry stays
            # pending even though its data is gone; ACKED drops
            # only entries already acked by every group, stopping
            # at the first one some group has not acked. A trim
            # that empties the stream deletes the key outright,
            # groups and all, so there is nothing left to drop
            # there.
            mode = command.get("mode")
            removed = _trim_stream(stream, strategy, threshold, mode)
            kept = stream["entries"]
            if not kept:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
                self._expiry.pop(key, None)
                self._wall_expiry.pop(key, None)
                return {"type": "client_response", "status": "ok",
                        "xtrim": removed, "deleted": True}
            stream["entries"] = kept
            self._data[key] = _stream_value(stream)
            return {"type": "client_response", "status": "ok",
                    "xtrim": removed}
        elif op == "xdel":
            # Delete named entries from a stream, Redis XDEL: every
            # ID in ``ids`` that is in the stream goes, and the reply
            # carries ``xdel`` — how many actually went. An ID that
            # is not in the stream simply does not count, and one
            # named twice counts once — the second naming finds
            # nothing left to delete. A missing key answers 0 and
            # writes nothing, like an expire on a missing key — the
            # entry still committed, it just had nothing to delete.
            # A key holding a plain string fails with WRONGTYPE, like
            # an xadd — an xdel must not parse bytes as entries —
            # and writes nothing at all. The outcome is decided here,
            # at this exact point in the log, like a CAS, so a retry
            # with the same session id returns the first attempt's
            # count instead of deleting twice. Unlike an xtrim that
            # empties the stream, an xdel that takes the last entry
            # leaves the key behind as an empty stream — Redis keeps
            # it too, with its top ID remembered, so an xadd after a
            # full delete still refuses an ID at or below the old top
            # — and the groups stay, their pending lists pruned of
            # the entries that went, like Redis dropping a deleted
            # entry from the PEL: a deleted entry stops being pending
            # in every group, so XPENDING agrees with the stream. A
            # successful xdel keeps the key's deadline, like an xadd:
            # it is an update of the value, not a fresh set. The IDs
            # were validated on the leader before the entry was logged
            # (a non-empty list of at most 1000 explicit "ms-seq" IDs
            # greater than 0-0), so by apply time they are
            # well-formed — a hand-built log entry with a bad ID list
            # still raises rather than silently deleting nonsense.
            key = command["key"]
            ids = command.get("ids")
            if (not isinstance(ids, list) or not ids
                    or len(ids) > XDEL_MAX_IDS
                    or any(not isinstance(i, str) for i in ids)):
                raise ValueError(
                    "xdel ids must be a list of 1 to 1000 stream IDs")
            for entry_id in ids:
                ms, seq = parse_stream_id(entry_id)
                if not isinstance(ms, int) or seq is None:
                    raise ValueError(
                        "xdel ids must be explicit \"ms-seq\" stream "
                        "IDs greater than 0-0")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response", "status": "ok",
                        "xdel": 0}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xdel_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xdel failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            entries = stream["entries"]
            wanted = set(ids)
            gone = {entry_id for entry_id, _f in entries
                    if entry_id in wanted}
            removed = len(gone)
            if removed:
                # A deleted entry stops being pending in every
                # group, like a trimmed entry under DELREF: the
                # pending record names an entry that no longer
                # exists, so it goes with it.
                stream["entries"] = [e for e in entries
                                     if e[0] not in gone]
                for group in stream.get("groups", {}).values():
                    pending = group["pending"]
                    for entry_id in list(pending):
                        if entry_id in gone:
                            del pending[entry_id]
                # The greatest ID among the entries that went is
                # the new max-deleted-entry-id (since v0.88.0),
                # and it never moves backwards — a delete of an
                # older entry after a newer one already went
                # leaves the newer one recorded.
                _note_deleted(stream, gone)
                self._data[key] = _stream_value(stream)
            return {"type": "client_response", "status": "ok",
                    "xdel": removed}
        elif op == "xgroup_create":
            # Create a consumer group on a stream, Redis XGROUP
            # CREATE: the group starts reading from ``start_id``
            # — "$" (only entries appended after the group is
            # created: last_delivered is the stream's top, or
            # None on an empty stream, so every later entry
            # counts as new), "0" (from the very first entry:
            # last_delivered "0-0"), a bare millisecond, or a
            # full "ms-seq". An optional ``entries_read`` sets
            # the group's entries-read count (Redis's ENTRIESREAD
            # option), a non-negative integer stored alongside
            # the group in the blob, so XINFO GROUPS reports it
            # at once instead of only after a later SETID. Since
            # v0.89.0 the group also carries ``entries_upto`` at
            # birth — the entries appended at or before its start
            # ID, so XINFO GROUPS can count its lag from the
            # entries-added counter from the start: "$" the
            # entries added so far, "0" zero, and any other ID
            # the count the stream's counters can prove for it,
            # or nothing at all when they cannot. The
            # reply carries ``xgroup_create`` 1. A missing key is
            # created as an empty stream when
            # ``mkstream`` rides along, like an xadd creating its
            # key; without it the create fails with
            # ``xgroup_create_failed`` / ``no_group`` — a group
            # cannot exist on a stream that does not. A group
            # that already exists fails the same way, reason
            # ``group_exists`` — Redis's BUSYGROUP — and a key
            # holding a plain string fails with WRONGTYPE, like
            # an xadd. The outcome is decided here, at this exact
            # point in the log, like a CAS, so a retry with the
            # same session id returns the first attempt's result
            # instead of creating the group twice. The group rides
            # in the stream blob, so it survives snapshots and
            # replay exactly like the entries, and a successful
            # create keeps the key's deadline, like an xadd: it
            # is an update of the value, not a fresh set. The
            # group name, start ID, and entries-read were
            # validated on the leader before the entry was logged
            # (a non-empty string name; "$" or a bound a range
            # bound can parse; a non-negative integer
            # entries-read), so by apply time they are
            # well-formed — a hand-built log entry with a bad
            # name, ID, or count still raises rather than
            # silently creating nonsense.
            key = command["key"]
            group = command.get("group")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xgroup_create group must be a non-empty string")
            start_id = command.get("start_id", "$")
            if not isinstance(start_id, str):
                raise ValueError("xgroup_create start_id must be a "
                                 "string")
            entries_read = command.get("entries_read")
            if entries_read is not None and (
                    not isinstance(entries_read, int)
                    or isinstance(entries_read, bool)
                    or entries_read < 0):
                raise ValueError(
                    "xgroup_create entries_read must be a "
                    "non-negative integer")
            current = self._data.get(key)
            if current is not None and not is_stream(current):
                return {"type": "client_response",
                        "status": "xgroup_create_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xgroup_create failed: value of "
                                 f"{key!r} is not a stream"}
            if current is None and not command.get("mkstream"):
                return {"type": "client_response",
                        "status": "xgroup_create_failed",
                        "reason": "no_group",
                        "error": "xgroup_create failed: no such key "
                                 f"{key!r} (use MKSTREAM to create "
                                 "the stream)"}
            stream = (_stream_data(current)
                      if current is not None
                      else {"last": None, "entries": [],
                            "entries_added": 0})
            groups = stream.setdefault("groups", {})
            if group in groups:
                return {"type": "client_response",
                        "status": "xgroup_create_failed",
                        "reason": "group_exists",
                        "error": "xgroup_create failed: consumer "
                                 f"group {group!r} already exists"}
            if start_id == "$":
                last_delivered = stream["last"]
            else:
                start_ms, start_seq = parse_stream_range_bound(
                    start_id)
                last_delivered = f"{start_ms}-{start_seq}"
            group_state = {"last_delivered": last_delivered,
                           "pending": {}}
            if entries_read is not None:
                group_state["entries_read"] = entries_read
            if start_id == "$":
                group_state["entries_upto"] = stream.get(
                    "entries_added", len(stream["entries"]))
            elif start_id == "0":
                group_state["entries_upto"] = 0
            else:
                derived = _entries_appended_up_to(
                    stream, last_delivered)
                if derived is not None:
                    group_state["entries_upto"] = derived
            groups[group] = group_state
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = _stream_value(stream)
            return {"type": "client_response", "status": "ok",
                    "xgroup_create": 1}
        elif op == "xreadgroup":
            # Read entries for one consumer of one group, Redis
            # XREADGROUP: with ``id`` ">" the group hands the
            # consumer the entries appended after its
            # last_delivered — in ID order, at most ``count`` of
            # them when a count is given — and marks each one
            # pending for that consumer (delivery count 1, unless
            # ``noack`` rides along, which still advances
            # last_delivered but records nothing pending), moving
            # last_delivered to the last entry handed out; with
            # any other ID it re-reads the consumer's own pending
            # entries — the ones already handed to this consumer
            # and not yet acked, with an ID at or after the given
            # one — in ID order, at most ``count`` of them, and
            # each re-read raises its delivery count by one, so a
            # consumer can tell a first delivery from a retry —
            # unless ``noack`` rides along: a NOACK re-read hands
            # the entries back without touching the pending record
            # at all, no delivery count and no new delivery stamp,
            # so it reads as a peek rather than a redelivery and
            # the entry's idle keeps running from its last real
            # delivery. That is a deliberate departure from Redis,
            # where NOACK is ignored for a history read and the
            # re-read still counts as a delivery: here NOACK means
            # the delivery is not recorded, whichever ID form the
            # read takes.
            # The reply carries ``entries`` — the [id, {field:
            # value}] pairs in ID order, an empty list when the
            # group has nothing for this consumer. A missing key
            # or a missing group fails with
            # ``xreadgroup_failed`` / ``no_group`` — Redis's
            # NOGROUP — and a key holding a plain string fails
            # with WRONGTYPE, like an xadd. The outcome is
            # decided here, at this exact point in the log, like
            # a CAS, so a retry with the same session id returns
            # the first attempt's entries instead of delivering
            # them twice — a redelivery only ever comes from a
            # fresh explicit-ID read, never from a retry. This is
            # a write, not a read: handing entries out mutates the
            # pending list and last_delivered, and the mutation
            # must replicate through the log like any other, so
            # every node agrees on who holds what. A successful
            # read keeps the key's deadline, like an xadd, and a
            # read that hands out nothing writes nothing at all.
            # The group, consumer, and ID were validated on the
            # leader before the entry was logged (non-empty
            # strings; ">" or a bound a range bound can parse;
            # a non-negative integer count), so by apply time
            # they are well-formed — a hand-built log entry with
            # a bad name, ID, or count still raises rather than
            # silently delivering nonsense. A delivery also
            # stamps the consumer's last-seen time — the
            # wall-clock millisecond the leader fixed at log time
            # (command "seen_ms", like an xadd auto ID) — in the
            # group's "consumers" map, so XINFO CONSUMERS can
            # report how long each consumer has been idle, and
            # records the newest entry ID it handed that
            # consumer there too, so XINFO CONSUMERS can report
            # the consumer's lag — and stamps the same millisecond
            # on each pending entry it creates or re-delivers — its
            # "delivered_ms" — so XPENDING in per-entry form can
            # report how long each entry has been idle; an entry
            # logged before v0.71.0 carries no stamp on the entry
            # itself, so replaying one simply records no delivery
            # time instead of failing, and a hand-built entry with
            # a bad one still raises. A NOACK delivery stamps the
            # consumer's last-seen time too — the consumer
            # interacted and received entries — and so does a
            # re-read; only a read that hands out nothing
            # records nothing, since it writes nothing at all.
            key = command["key"]
            group = command.get("group")
            consumer = command.get("consumer")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xreadgroup group must be a non-empty string")
            if not isinstance(consumer, str) or not consumer:
                raise ValueError(
                    "xreadgroup consumer must be a non-empty "
                    "string")
            id_str = command.get("id", ">")
            if not isinstance(id_str, str):
                raise ValueError("xreadgroup id must be a string")
            count = command.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                raise ValueError(
                    "xreadgroup count must be a non-negative "
                    "integer")
            seen_ms = command.get("seen_ms")
            if seen_ms is not None and (
                    not isinstance(seen_ms, int)
                    or isinstance(seen_ms, bool) or seen_ms < 0):
                raise ValueError(
                    "xreadgroup seen_ms must be a non-negative "
                    "integer number of milliseconds")
            claim_min_idle_ms = command.get("claim_min_idle_ms")
            if claim_min_idle_ms is not None and (
                    not isinstance(claim_min_idle_ms, int)
                    or isinstance(claim_min_idle_ms, bool)
                    or claim_min_idle_ms < 0):
                raise ValueError(
                    "xreadgroup claim_min_idle_ms must be a "
                    "non-negative integer number of milliseconds")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xreadgroup_failed",
                        "reason": "no_group",
                        "error": "xreadgroup failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xreadgroup_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xreadgroup failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response",
                        "status": "xreadgroup_failed",
                        "reason": "no_group",
                        "error": "xreadgroup failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            state = groups[group]
            entries = stream["entries"]
            noack = bool(command.get("noack"))
            claimed: list[dict] = []
            claimed_entries: list[tuple[str, dict]] = []
            if id_str == ">":
                # Claim first, Redis 8.4's CLAIM: before handing
                # out new entries, take over the pending entries
                # idle at least ``claim_min_idle_ms`` — from any
                # consumer, longest idle first — moving each one
                # to this consumer, raising its delivery count by
                # one, and re-stamping its delivery time to
                # ``seen_ms``, like an xclaim inline in the read.
                # COUNT is one shared budget across the claim and
                # the new entries, like Redis: a claim that fills
                # it leaves no room for new entries. NOACK does
                # not apply to claimed entries — the transfer of
                # ownership is the point, so they stay pending,
                # now held by this consumer — only the new entries
                # ride NOACK. With an explicit ID the claim is
                # ignored, like Redis: that read re-reads this
                # consumer's own pending entries, and there is
                # nothing new to claim into.
                if claim_min_idle_ms is not None:
                    by_id = {eid: fields
                             for eid, fields in entries}
                    budget = count
                    for idle, eid in _claimable_pending(
                            state["pending"], by_id,
                            claim_min_idle_ms, seen_ms):
                        if (budget is not None
                                and len(claimed_entries) >= budget):
                            break
                        info = state["pending"][eid]
                        claimed.append(
                            {"id": eid, "idle_ms": idle,
                             "deliveries": info["deliveries"]})
                        info["consumer"] = consumer
                        info["deliveries"] += 1
                        info["delivered_ms"] = seen_ms
                        claimed_entries.append((eid, by_id[eid]))
                # New entries after the claim: the claim took its
                # share of the COUNT budget, so what is left of it
                # is what the new entries may take.
                remaining = (None if count is None
                             else max(0, count - len(claimed_entries)))
                chosen = _xreadgroup_deliver(
                    entries, state, consumer, id_str, remaining,
                    noack, seen_ms, stream)
            else:
                # Pending entries: the consumer's own unacked
                # ones, at or after the given ID. Since v0.76.0 a
                # ">" read may carry CLAIM — Redis 8.4's
                # XREADGROUP CLAIM — but with an explicit ID the
                # claim is ignored, like Redis, and an entry with
                # no provable idle — its deliveries all came from
                # replays of pre-v0.71.0 log entries and so
                # carries no stamp — is skipped, like an xclaim
                # without FORCE.
                chosen = _xreadgroup_deliver(
                    entries, state, consumer, id_str, count,
                    noack, seen_ms, stream)
            # Claimed entries ride first, longest idle first,
            # then the new entries in ID order, like Redis —
            # and the reply names which were claimed, with each
            # one's idle at claim time and how many times it had
            # been delivered before, like Redis's reply
            # extension for claimed entries.
            handed = claimed_entries + chosen
            if handed:
                if seen_ms is not None:
                    _stamp_consumer_delivery(
                        state, consumer, seen_ms,
                        max((eid for eid, _fields in handed),
                            key=_parse_stored_stream_id),
                        stream)
                self._data[key] = _stream_value(stream)
            reply: dict = {"type": "client_response", "status": "ok",
                           "entries": [[eid, dict(fields)]
                                       for eid, fields in handed]}
            if claim_min_idle_ms is not None and id_str == ">":
                reply["claimed"] = claimed
            return reply
        elif op == "xreadgroup_multi":
            # Read entries for one consumer of one group across
            # several streams in a single call, Redis XREADGROUP
            # with STREAMS: one group name, one consumer, one
            # [key, id] pair per stream — the same group must
            # exist on every stream, like Redis, where the group
            # is created per stream and the read names it once.
            # Each stream reads like a single-stream xreadgroup —
            # ">" hands out the entries appended after that
            # group's last delivery on that stream, any other ID
            # re-reads the consumer's own pending entries on that
            # stream — and COUNT is one shared budget across all
            # the streams, in the order they were given, so a
            # stream early in the list can take the whole budget
            # and leave nothing for the later ones. The reply
            # carries ``streams`` — the [key, [[id, {field:
            # value}], ...]] pairs for every stream that handed
            # out at least one entry, in the order the streams
            # were given, like XREAD — so a stream with nothing
            # for this consumer is simply absent. The whole call
            # is one log entry, so the deliveries across streams
            # are atomic: either every stream delivers at its
            # position in the log or none does. A missing key or
            # a missing group on any stream fails the whole call
            # with ``xreadgroup_failed`` / ``no_group`` — Redis's
            # NOGROUP — and a key holding a plain string fails
            # with WRONGTYPE, like an xadd — and the failure is
            # decided before anything is delivered, so a failed
            # call writes nothing on any stream. The outcome is
            # decided here, at this exact point in the log, like
            # a CAS, so a retry with the same session id returns
            # the first attempt's streams instead of delivering
            # them twice. A successful read keeps every key's
            # deadline, like an xadd, and a read that hands out
            # nothing writes nothing at all. The group, consumer,
            # streams, and count were validated on the leader
            # before the entry was logged (non-empty strings; a
            # non-empty list of at most
            # XREADGROUP_MULTI_MAX_STREAMS [key, id] pairs with
            # ">" or a bound a range bound can parse; a
            # non-negative integer count), so by apply time they
            # are well-formed — a hand-built log entry with a bad
            # name, stream, ID, or count still raises rather
            # than silently delivering nonsense. A delivery also
            # stamps the consumer's last-seen time — the
            # wall-clock millisecond the leader fixed at log time
            # (command "seen_ms", like an xadd auto ID) — in each
            # stream's group, so XINFO CONSUMERS can report how
            # long each consumer has been idle per stream, and
            # records the newest entry ID it handed that consumer
            # on that stream there too, so XINFO CONSUMERS can
            # report the consumer's lag per stream; only a stream
            # that handed out nothing records nothing on it,
            # since it writes nothing at all. Since v0.78.0 the
            # call may also carry BLOCK — the leader waits, before
            # logging the delivery, for a new entry on any of its
            # ">" streams (see RaftNode._on_client); the wait is
            # not part of this apply, which still decides the
            # delivery at this exact point in the log. Since
            # v0.79.0 the call may also carry CLAIM — Redis 8.4's
            # XREADGROUP CLAIM, per ">" stream: before handing out
            # new entries on that stream, take over the pending
            # entries idle at least ``claim_min_idle_ms``, from any
            # consumer, longest idle first, like the single-stream
            # readgroup — so a reaper that needs one no longer has
            # to use the single-stream readgroup or XAUTOCLAIM.
            # There is still no pipeline op, so a multi-stream
            # read goes as its own request, like a blocking
            # readgroup.
            group = command.get("group")
            consumer = command.get("consumer")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xreadgroup_multi group must be a non-empty "
                    "string")
            if not isinstance(consumer, str) or not consumer:
                raise ValueError(
                    "xreadgroup_multi consumer must be a "
                    "non-empty string")
            streams = command.get("streams")
            if (not isinstance(streams, list) or not streams
                    or len(streams)
                    > XREADGROUP_MULTI_MAX_STREAMS
                    or any(not isinstance(pair, (list, tuple))
                           or len(pair) != 2
                           or not isinstance(pair[0], str)
                           or not pair[0]
                           or not isinstance(pair[1], str)
                           for pair in streams)):
                raise ValueError(
                    "xreadgroup_multi streams must be a non-empty "
                    "list of at most "
                    f"{XREADGROUP_MULTI_MAX_STREAMS} [key, id] "
                    "pairs of non-empty string key and string id")
            count = command.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                raise ValueError(
                    "xreadgroup_multi count must be a non-negative "
                    "integer")
            seen_ms = command.get("seen_ms")
            if seen_ms is not None and (
                    not isinstance(seen_ms, int)
                    or isinstance(seen_ms, bool) or seen_ms < 0):
                raise ValueError(
                    "xreadgroup_multi seen_ms must be a "
                    "non-negative integer number of milliseconds")
            claim_min_idle_ms = command.get("claim_min_idle_ms")
            if claim_min_idle_ms is not None and (
                    not isinstance(claim_min_idle_ms, int)
                    or isinstance(claim_min_idle_ms, bool)
                    or claim_min_idle_ms < 0):
                raise ValueError(
                    "xreadgroup_multi claim_min_idle_ms must be a "
                    "non-negative integer number of milliseconds")
            noack = bool(command.get("noack"))
            # Resolve every stream first, before delivering
            # anything: a failure on any stream fails the whole
            # call, and nothing may be half-delivered.
            for key, _id_str in streams:
                current = self._data.get(key)
                if current is None:
                    return {"type": "client_response",
                            "status": "xreadgroup_failed",
                            "reason": "no_group",
                            "error": "xreadgroup_multi failed: no "
                                     f"such key {key!r} or consumer "
                                     f"group {group!r}"}
                if not is_stream(current):
                    return {"type": "client_response",
                            "status": "xreadgroup_failed",
                            "reason": "wrongtype",
                            "current": current,
                            "error": "xreadgroup_multi failed: value "
                                     f"of {key!r} is not a stream"}
                groups = _stream_data(current).get("groups", {})
                if group not in groups:
                    return {"type": "client_response",
                            "status": "xreadgroup_failed",
                            "reason": "no_group",
                            "error": "xreadgroup_multi failed: no "
                                     f"such key {key!r} or consumer "
                                     f"group {group!r}"}
            remaining = count
            streams_out: list = []
            claimed_out: list = []
            has_gt = any(id_str == ">"
                         for _key, id_str in streams)
            for key, id_str in streams:
                # Re-resolve the stream here, not from the
                # resolve pass above: a key named twice in one
                # call reads the first delivery's effects on the
                # second pass, instead of clobbering them with a
                # stale parse.
                stream = _stream_data(self._data[key])
                state = stream["groups"][group]
                claimed_entries: list[tuple[str, dict]] = []
                claimed_here: list[dict] = []
                if id_str == ">" and claim_min_idle_ms is not None:
                    # Claim first, Redis 8.4's CLAIM: before
                    # handing out new entries on this stream, take
                    # over the pending entries idle at least
                    # ``claim_min_idle_ms`` — from any consumer,
                    # longest idle first — moving each one to this
                    # consumer, raising its delivery count by one,
                    # and re-stamping its delivery time to
                    # ``seen_ms``, like an xclaim inline in the
                    # read. COUNT is one shared budget across the
                    # claim and the new entries on every stream,
                    # like Redis: a claim that fills it leaves no
                    # room for new entries, on this stream or a
                    # later one. NOACK does not apply to claimed
                    # entries — the transfer of ownership is the
                    # point, so they stay pending, now held by
                    # this consumer — only the new entries ride
                    # NOACK. With an explicit ID the claim is
                    # ignored, like Redis: that read re-reads this
                    # consumer's own pending entries, and there is
                    # nothing new to claim into.
                    by_id = {eid: fields
                             for eid, fields in stream["entries"]}
                    for idle, eid in _claimable_pending(
                            state["pending"], by_id,
                            claim_min_idle_ms, seen_ms):
                        if (remaining is not None
                                and len(claimed_entries) >= remaining):
                            break
                        info = state["pending"][eid]
                        claimed_here.append(
                            {"id": eid, "idle_ms": idle,
                             "deliveries": info["deliveries"]})
                        info["consumer"] = consumer
                        info["deliveries"] += 1
                        info["delivered_ms"] = seen_ms
                        claimed_entries.append((eid, by_id[eid]))
                # New entries after the claim: the claim took its
                # share of the COUNT budget, so what is left of it
                # is what the new entries may take.
                stream_remaining = (
                    None if remaining is None
                    else max(0, remaining - len(claimed_entries)))
                chosen = _xreadgroup_deliver(
                    stream["entries"], state, consumer, id_str,
                    stream_remaining, noack, seen_ms, stream)
                # Claimed entries ride first, longest idle first,
                # then the new entries in ID order, like Redis —
                # and the reply names which were claimed, with
                # each one's idle at claim time and how many times
                # it had been delivered before, like Redis's reply
                # extension for claimed entries.
                handed = claimed_entries + chosen
                if remaining is not None:
                    remaining = max(0, remaining - len(handed))
                if handed:
                    if seen_ms is not None:
                        _stamp_consumer_delivery(
                            state, consumer, seen_ms,
                            max((eid for eid, _fields in handed),
                                key=_parse_stored_stream_id),
                            stream)
                    self._data[key] = _stream_value(stream)
                    streams_out.append(
                        [key, [[eid, dict(fields)]
                               for eid, fields in handed]])
                    if claimed_here:
                        claimed_out.append([key, claimed_here])
            reply: dict = {"type": "client_response", "status": "ok",
                           "streams": streams_out}
            if claim_min_idle_ms is not None and has_gt:
                reply["claimed"] = claimed_out
            return reply
        elif op == "xack":
            # Acknowledge entries for a consumer group, Redis
            # XACK: every ID in ``ids`` that is pending in the
            # group — for any consumer, since an ack names the
            # entry, not its holder — leaves the pending list,
            # and the reply carries ``xack`` — how many entries
            # actually went, 0 when none of them was pending. An
            # ID that was never delivered, or was already acked,
            # simply does not count. A missing key or a missing
            # group fails with ``xack_failed`` / ``no_group`` —
            # Redis's NOGROUP — and a key holding a plain string
            # fails with WRONGTYPE, like an xadd. The outcome is
            # decided here, at this exact point in the log, like
            # a CAS, so a retry with the same session id returns
            # the first attempt's count instead of acking twice.
            # A successful ack keeps the key's deadline, like an
            # xadd, and an ack that removes nothing writes nothing
            # at all. The group and IDs were validated on the
            # leader before the entry was logged (a non-empty
            # string group; a non-empty list of at most 1000
            # explicit "ms-seq" IDs), so by apply time they are
            # well-formed — a hand-built log entry with a bad
            # group or ID still raises rather than silently
            # acking nonsense.
            key = command["key"]
            group = command.get("group")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xack group must be a non-empty string")
            ids = command.get("ids")
            if (not isinstance(ids, list) or not ids
                    or len(ids) > XACK_MAX_IDS
                    or any(not isinstance(i, str) for i in ids)):
                raise ValueError(
                    "xack ids must be a non-empty list of at most "
                    f"{XACK_MAX_IDS} stream IDs")
            for entry_id in ids:
                _ms, seq = parse_stream_id(entry_id)
                if seq is None:
                    raise ValueError(
                        "xack ids must be explicit \"ms-seq\" IDs")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xack_failed",
                        "reason": "no_group",
                        "error": "xack failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xack_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xack failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response",
                        "status": "xack_failed",
                        "reason": "no_group",
                        "error": "xack failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            pending = groups[group]["pending"]
            acked = 0
            for entry_id in ids:
                if entry_id in pending:
                    del pending[entry_id]
                    acked += 1
            if acked:
                self._data[key] = _stream_value(stream)
            return {"type": "client_response", "status": "ok",
                    "xack": acked}
        elif op == "xclaim":
            # Claim pending entries for a new consumer, Redis
            # XCLAIM: every ID in ``ids`` that is pending in the
            # group and has been idle at least ``min_idle_ms``
            # — the milliseconds since its last delivery, measured
            # against ``seen_ms``, the wall-clock millisecond the
            # leader fixed at log time, like an xreadgroup stamp —
            # moves to ``consumer``: its holder changes, its
            # delivery count rises by one (or is set to
            # ``retrycount`` when one is given), and its delivery
            # stamp is re-set to ``seen_ms``, so the idle measures
            # since this claim. With ``force`` the idle check is
            # skipped — even an entry delivered a moment ago, or
            # one whose deliveries all came from replays of
            # pre-v0.71.0 log entries and so carries no stamp and
            # no provable idle, can be taken over. With
            # ``justid`` the reply carries only the claimed IDs,
            # not the entries. An ID that is not pending, or whose
            # entry was trimmed away under KEEPREF so there is no
            # data left to return, is simply skipped: there is
            # nothing to claim for it. A missing key or a missing
            # group fails with ``xclaim_failed`` / ``no_group`` —
            # Redis's NOGROUP — and a key holding a plain string
            # fails with WRONGTYPE, like an xadd. The outcome is
            # decided here, at this exact point in the log, like
            # a CAS, so a retry with the same session id returns
            # the first attempt's entries instead of claiming
            # them twice. A successful claim keeps the key's
            # deadline, like an xadd, stamps the claiming
            # consumer's last-seen time and records the newest
            # entry it claimed as that consumer's last delivery,
            # and a claim that takes nothing writes nothing at all. The group, consumer,
            # IDs, minimum idle, and options were validated on
            # the leader before the entry was logged (non-empty
            # string group and consumer; a non-empty list of at
            # most 1000 explicit "ms-seq" IDs; a non-negative
            # integer minimum idle and retry count), so by apply
            # time they are well-formed — a hand-built log entry
            # with a bad group, consumer, ID, or option still
            # raises rather than silently claiming nonsense — and
            # ``seen_ms`` is required, since the idle check has
            # no now to measure against without it.
            key = command["key"]
            group = command.get("group")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xclaim group must be a non-empty string")
            consumer = command.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                raise ValueError(
                    "xclaim consumer must be a non-empty string")
            ids = command.get("ids")
            if (not isinstance(ids, list) or not ids
                    or len(ids) > XACK_MAX_IDS
                    or any(not isinstance(i, str) for i in ids)):
                raise ValueError(
                    "xclaim ids must be a non-empty list of at most "
                    f"{XACK_MAX_IDS} stream IDs")
            for entry_id in ids:
                _ms, seq = parse_stream_id(entry_id)
                if seq is None:
                    raise ValueError(
                        "xclaim ids must be explicit \"ms-seq\" IDs")
            min_idle_ms = command.get("min_idle_ms")
            if (not isinstance(min_idle_ms, int)
                    or isinstance(min_idle_ms, bool)
                    or min_idle_ms < 0):
                raise ValueError(
                    "xclaim min_idle_ms must be a non-negative "
                    "integer number of milliseconds")
            retrycount = command.get("retrycount")
            if retrycount is not None and (
                    not isinstance(retrycount, int)
                    or isinstance(retrycount, bool)
                    or retrycount < 0):
                raise ValueError(
                    "xclaim retrycount must be a non-negative "
                    "integer")
            seen_ms = command.get("seen_ms")
            if (not isinstance(seen_ms, int)
                    or isinstance(seen_ms, bool) or seen_ms < 0):
                raise ValueError(
                    "xclaim seen_ms must be a non-negative integer "
                    "number of milliseconds")
            force = bool(command.get("force"))
            justid = bool(command.get("justid"))
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xclaim_failed",
                        "reason": "no_group",
                        "error": "xclaim failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xclaim_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xclaim failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response",
                        "status": "xclaim_failed",
                        "reason": "no_group",
                        "error": "xclaim failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            state = groups[group]
            by_id = {eid: fields for eid, fields in stream["entries"]}
            claimed: list[tuple[str, dict]] = []
            for entry_id in ids:
                info = state["pending"].get(entry_id)
                if info is None:
                    continue
                if entry_id not in by_id:
                    continue
                if not force:
                    delivered_ms = info.get("delivered_ms")
                    idle = (None if delivered_ms is None
                            else max(0, seen_ms - delivered_ms))
                    if idle is None or idle < min_idle_ms:
                        continue
                info["consumer"] = consumer
                if retrycount is not None:
                    info["deliveries"] = retrycount
                else:
                    info["deliveries"] += 1
                info["delivered_ms"] = seen_ms
                claimed.append((entry_id, by_id[entry_id]))
            if claimed:
                _stamp_consumer_delivery(
                    state, consumer, seen_ms,
                    max((eid for eid, _fields in claimed),
                        key=_parse_stored_stream_id),
                    stream)
                self._data[key] = _stream_value(stream)
            if justid:
                return {"type": "client_response", "status": "ok",
                        "ids": [eid for eid, _fields in claimed]}
            return {"type": "client_response", "status": "ok",
                    "entries": [[eid, dict(fields)]
                                for eid, fields in claimed]}
        elif op == "xautoclaim":
            # Claim pending entries in bulk, Redis XAUTOCLAIM:
            # walk the group's pending list in ID order from just
            # after ``start`` ("0-0" or "0" from the very first
            # pending entry, a bare millisecond, or a full
            # "ms-seq"), and take over every entry idle at least
            # ``min_idle_ms`` — the milliseconds since its last
            # delivery, measured against ``seen_ms``, the
            # wall-clock millisecond the leader fixed at log time,
            # like an xclaim — moving it to ``consumer``, raising
            # its delivery count by one, and re-stamping its
            # delivery time to the claim's time. An entry whose
            # deliveries all came from replays of pre-v0.71.0 log
            # entries carries no stamp and no provable idle, so it
            # is skipped, like an xclaim without FORCE — there is
            # no FORCE here, Redis has none for XAUTOCLAIM either.
            # A pending entry whose data is gone — trimmed away
            # under KEEPREF, so there is nothing left to return —
            # is dropped from the pending list and reported under
            # ``deleted``, like Redis's third reply element. COUNT
            # caps how many pending entries one call examines
            # (default 100): a call can return fewer than COUNT
            # claimed entries when the ones it examined were too
            # fresh to take, and the cursor resumes after the last
            # entry examined — that is what bounds the work per
            # call, the point of the cursor. The reply carries
            # ``next`` — the ID to pass as ``start`` on the next
            # call, "0-0" when the scan reached the end of the
            # pending list — plus ``entries`` ([id, {field: value}]
            # pairs in ID order), or ``ids`` with JUSTID, and
            # ``deleted``. A missing key or a missing group fails
            # with ``xautoclaim_failed`` / ``no_group`` — Redis's
            # NOGROUP — and a key holding a plain string fails
            # with WRONGTYPE, like an xadd. The outcome is decided
            # here, at this exact point in the log, like a CAS, so
            # a retry with the same session id returns the first
            # attempt's cursor and entries instead of claiming
            # them twice. A successful claim keeps the key's
            # deadline, like an xadd, stamps the claiming
            # consumer's last-seen time and records the newest
            # entry it claimed as that consumer's last delivery,
            # and a call that claims nothing and deletes nothing
            # writes nothing at all.
            # The group, consumer, start, minimum idle, count,
            # and options were validated on the leader before the
            # entry was logged, so by apply time they are
            # well-formed — a hand-built log entry with a bad
            # group, consumer, start, or option still raises
            # rather than silently claiming nonsense — and
            # ``seen_ms`` is required, since the idle check has
            # no now to measure against without it.
            key = command["key"]
            group = command.get("group")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xautoclaim group must be a non-empty string")
            consumer = command.get("consumer")
            if not isinstance(consumer, str) or not consumer:
                raise ValueError(
                    "xautoclaim consumer must be a non-empty string")
            start = command.get("start")
            if not isinstance(start, str):
                raise ValueError(
                    "xautoclaim start must be a stream ID string")
            start_id = parse_stream_range_bound(start)
            min_idle_ms = command.get("min_idle_ms")
            if (not isinstance(min_idle_ms, int)
                    or isinstance(min_idle_ms, bool)
                    or min_idle_ms < 0):
                raise ValueError(
                    "xautoclaim min_idle_ms must be a non-negative "
                    "integer number of milliseconds")
            count = command.get("count")
            if count is not None and (
                    not isinstance(count, int)
                    or isinstance(count, bool) or count < 0):
                raise ValueError(
                    "xautoclaim count must be a non-negative "
                    "integer")
            if count is None:
                count = XAUTOCLAIM_DEFAULT_COUNT
            seen_ms = command.get("seen_ms")
            if (not isinstance(seen_ms, int)
                    or isinstance(seen_ms, bool) or seen_ms < 0):
                raise ValueError(
                    "xautoclaim seen_ms must be a non-negative "
                    "integer number of milliseconds")
            justid = bool(command.get("justid"))
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xautoclaim_failed",
                        "reason": "no_group",
                        "error": "xautoclaim failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xautoclaim_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xautoclaim failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response",
                        "status": "xautoclaim_failed",
                        "reason": "no_group",
                        "error": "xautoclaim failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            state = groups[group]
            by_id = {eid: fields for eid, fields in stream["entries"]}
            pending_ids = sorted(state["pending"],
                                 key=_parse_stored_stream_id)
            after = [eid for eid in pending_ids
                     if _parse_stored_stream_id(eid) > start_id]
            claimed: list[tuple[str, dict]] = []
            deleted: list[str] = []
            examined = 0
            for entry_id in after:
                if examined >= count:
                    break
                examined += 1
                info = state["pending"][entry_id]
                if entry_id not in by_id:
                    del state["pending"][entry_id]
                    deleted.append(entry_id)
                    continue
                delivered_ms = info.get("delivered_ms")
                idle = (None if delivered_ms is None
                        else max(0, seen_ms - delivered_ms))
                if idle is None or idle < min_idle_ms:
                    continue
                info["consumer"] = consumer
                info["deliveries"] += 1
                info["delivered_ms"] = seen_ms
                claimed.append((entry_id, by_id[entry_id]))
            if claimed or deleted:
                if claimed:
                    _stamp_consumer_delivery(
                        state, consumer, seen_ms,
                        max((eid for eid, _fields in claimed),
                            key=_parse_stored_stream_id),
                        stream)
                self._data[key] = _stream_value(stream)
            if examined >= len(after):
                next_id = "0-0"
            elif examined == 0:
                # COUNT 0 examined nothing, so the cursor does not
                # move: it comes back as the start that was given,
                # normalized to "ms-seq" form.
                next_id = f"{start_id[0]}-{start_id[1]}"
            else:
                next_id = after[examined - 1]
            if justid:
                return {"type": "client_response", "status": "ok",
                        "next": next_id,
                        "ids": [eid for eid, _fields in claimed],
                        "deleted": deleted}
            return {"type": "client_response", "status": "ok",
                    "next": next_id,
                    "entries": [[eid, dict(fields)]
                                for eid, fields in claimed],
                    "deleted": deleted}
        elif op == "xgroup_setid":
            # Set a consumer group's last-delivered ID, Redis
            # XGROUP SETID: ``id`` is "$" (the stream's top, or
            # None on an empty stream, so every later entry
            # counts as new — the same resolution a create with
            # "$" uses) or an explicit "ms-seq" or bare
            # millisecond, which sets last_delivered to exactly
            # that ID — even one past the stream's top, so a
            # later ">" read hands out nothing until entries pass
            # it, like Redis. An optional ``entries_read`` sets
            # the group's entries-read count (Redis's ENTRIESREAD
            # option), a non-negative integer stored alongside
            # the group in the blob, so it survives snapshots and
            # replay like the rest of the group. Since v0.89.0 a
            # SETID that moves the read position also recomputes
            # the group's ``entries_upto`` — the entries appended
            # at or before the ID it moved to, so the lag keeps
            # counting from the entries-added counter — or drops
            # it when the counters cannot prove the count for the
            # new position, so the lag falls back to the surviving
            # entries rather than trusting a stale count; a SETID
            # to the ID the group already holds leaves it alone.
            # The pending
            # entries are untouched: a SETID moves the read
            # position, it does not ack or drop anything. The
            # reply carries ``xgroup_setid`` 1, and ``changed`` 1
            # only when the blob actually changed — a SETID to
            # the ID the group already holds, with no new
            # entries-read, writes nothing at all, like an xtrim
            # that removed nothing. A missing key or a missing
            # group fails with ``xgroup_setid_failed`` /
            # ``no_group`` — Redis's NOGROUP — and a key holding
            # a plain string fails with WRONGTYPE, like an xadd.
            # The outcome is decided here, at this exact point in
            # the log, like a CAS, so a retry with the same
            # session id returns the first attempt's result
            # instead of setting the ID twice. A successful setid
            # keeps the key's TTL deadline, like an xadd. The
            # group, ID, and entries-read were validated on the
            # leader before the entry was logged (a non-empty
            # string group; "$", "0", a bare millisecond, or a
            # full "ms-seq" — never "-" or "+", which are range
            # bounds, not IDs — and a non-negative integer
            # entries-read), so by apply time they are
            # well-formed — a hand-built log entry with a bad
            # group, ID, or count still raises rather than
            # silently moving the read position.
            key = command["key"]
            group = command.get("group")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xgroup_setid group must be a non-empty string")
            id_str = command.get("id", "$")
            if not isinstance(id_str, str):
                raise ValueError("xgroup_setid id must be a string")
            if id_str in ("-", "+"):
                raise ValueError(
                    "xgroup_setid id must be \"$\", \"0\", \"ms\", or "
                    "\"ms-seq\"")
            entries_read = command.get("entries_read")
            if entries_read is not None and (
                    not isinstance(entries_read, int)
                    or isinstance(entries_read, bool)
                    or entries_read < 0):
                raise ValueError(
                    "xgroup_setid entries_read must be a "
                    "non-negative integer")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xgroup_setid_failed",
                        "reason": "no_group",
                        "error": "xgroup_setid failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xgroup_setid_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xgroup_setid failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response",
                        "status": "xgroup_setid_failed",
                        "reason": "no_group",
                        "error": "xgroup_setid failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            state = groups[group]
            if id_str == "$":
                last_delivered = stream["last"]
            else:
                set_ms, set_seq = parse_stream_range_bound(id_str)
                last_delivered = f"{set_ms}-{set_seq}"
            changed = False
            if state["last_delivered"] != last_delivered:
                state["last_delivered"] = last_delivered
                changed = True
                if last_delivered is None:
                    if state.get("entries_upto") != 0:
                        state["entries_upto"] = 0
                else:
                    derived = _entries_appended_up_to(
                        stream, last_delivered)
                    if derived is None:
                        if "entries_upto" in state:
                            del state["entries_upto"]
                    elif state.get("entries_upto") != derived:
                        state["entries_upto"] = derived
            if (entries_read is not None
                    and state.get("entries_read") != entries_read):
                state["entries_read"] = entries_read
                changed = True
            result = {"type": "client_response", "status": "ok",
                      "xgroup_setid": 1}
            if changed:
                self._data[key] = _stream_value(stream)
                result["changed"] = 1
            return result
        elif op == "xgroup_destroy":
            # Destroy a consumer group, Redis XGROUP DESTROY: the
            # group leaves the stream blob entirely, pending
            # entries and all — a consumer holding entries in a
            # destroyed group holds nothing afterwards, since the
            # group itself is gone. The reply carries
            # ``xgroup_destroy`` 1 when the group existed and was
            # destroyed, 0 when the stream exists but the group
            # does not — Redis's answer for a group that is not
            # there, not an error — while a missing key fails
            # with ``xgroup_destroy_failed`` / ``no_group``,
            # Redis's NOGROUP, and a key holding a plain string
            # fails with WRONGTYPE, like an xadd. The outcome is
            # decided here, at this exact point in the log, like
            # a CAS, so a retry with the same session id returns
            # the first attempt's result instead of destroying
            # the group twice — a retry after a successful
            # destroy answers 0, the group already gone. A
            # successful destroy keeps the key's TTL deadline,
            # like an xadd: the stream itself is still there, a
            # group lighter. The group was validated on the
            # leader before the entry was logged (a non-empty
            # string), so by apply time it is well-formed — a
            # hand-built log entry with a bad group still raises
            # rather than silently destroying nonsense.
            key = command["key"]
            group = command.get("group")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xgroup_destroy group must be a non-empty "
                    "string")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xgroup_destroy_failed",
                        "reason": "no_group",
                        "error": "xgroup_destroy failed: no such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xgroup_destroy_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xgroup_destroy failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response", "status": "ok",
                        "xgroup_destroy": 0}
            del groups[group]
            self._data[key] = _stream_value(stream)
            return {"type": "client_response", "status": "ok",
                    "xgroup_destroy": 1}
        elif op == "xgroup_delconsumer":
            # Delete one consumer from a consumer group, Redis
            # XGROUP DELCONSUMER: the consumer leaves the group,
            # and every entry it held pending leaves with it —
            # the entries themselves stay in the stream, only
            # their pending record goes, so they are simply no
            # longer pending, like acked ones (a later ">" read
            # still will not re-hand them: the group's last
            # delivery already passed them). The consumer's
            # last-seen record goes too, so XINFO CONSUMERS stops
            # listing it — and the reply carries
            # ``consumer_dropped`` 1 when a record went, so a
            # watcher can tell a delete that only dropped a
            # sighting from one that changed nothing at all. The reply carries
            # ``xgroup_delconsumer`` — how many pending entries
            # the consumer held, 0 when the consumer held none
            # or did not exist at all, like Redis. A missing key
            # or a missing group fails with
            # ``xgroup_delconsumer_failed`` / ``no_group`` —
            # Redis's NOGROUP — and a key holding a plain string
            # fails with WRONGTYPE, like an xadd. The outcome is
            # decided here, at this exact point in the log, like
            # a CAS, so a retry with the same session id returns
            # the first attempt's count instead of deleting the
            # consumer twice — a retry after a successful delete
            # answers 0, the consumer already gone. A successful
            # delete keeps the key's TTL deadline, like an xadd.
            # The group and consumer were validated on the leader
            # before the entry was logged (non-empty strings), so
            # by apply time they are well-formed — a hand-built
            # log entry with a bad name still raises rather than
            # silently deleting nonsense.
            key = command["key"]
            group = command.get("group")
            consumer = command.get("consumer")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xgroup_delconsumer group must be a non-empty "
                    "string")
            if not isinstance(consumer, str) or not consumer:
                raise ValueError(
                    "xgroup_delconsumer consumer must be a "
                    "non-empty string")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xgroup_delconsumer_failed",
                        "reason": "no_group",
                        "error": "xgroup_delconsumer failed: no such "
                                 f"key {key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xgroup_delconsumer_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xgroup_delconsumer failed: value of "
                                 f"{key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response",
                        "status": "xgroup_delconsumer_failed",
                        "reason": "no_group",
                        "error": "xgroup_delconsumer failed: no such "
                                 f"key {key!r} or consumer group "
                                 f"{group!r}"}
            pending = groups[group]["pending"]
            doomed = [eid for eid, info in pending.items()
                      if info["consumer"] == consumer]
            for entry_id in doomed:
                del pending[entry_id]
            consumers = groups[group].get("consumers", {})
            consumer_dropped = consumer in consumers
            if consumer_dropped:
                del consumers[consumer]
                if not consumers:
                    del groups[group]["consumers"]
            if doomed or consumer_dropped:
                self._data[key] = _stream_value(stream)
            result = {"type": "client_response", "status": "ok",
                      "xgroup_delconsumer": len(doomed)}
            if consumer_dropped:
                result["consumer_dropped"] = 1
            return result
        elif op == "xgroup_createconsumer":
            # Create a consumer in a consumer group without handing
            # it anything, Redis XGROUP CREATECONSUMER: the
            # consumer joins the group's "consumers" map with the
            # wall-clock millisecond the leader fixed at log time
            # (command "seen_ms", like an xadd auto ID) as its
            # last-seen time — so XINFO CONSUMERS lists it at
            # once, with pending 0, an idle measured from its
            # creation, and a lag of None, since it has never been
            # handed an entry — and the reply carries
            # ``xgroup_createconsumer`` 1. A consumer that already
            # exists — in the map, or holding pending entries from
            # replays of pre-v0.70.0 log entries, which carry no
            # sighting — answers 0 and writes nothing at all,
            # like a SETID to the ID the group already holds. A
            # missing key or a missing group fails with
            # ``xgroup_createconsumer_failed`` / ``no_group`` —
            # Redis's NOGROUP — and a key holding a plain string
            # fails with WRONGTYPE, like an xadd. The outcome is
            # decided here, at this exact point in the log, like
            # a CAS, so a retry with the same session id returns
            # the first attempt's result instead of creating the
            # consumer twice — a retry after a successful create
            # answers 0, the consumer already there. A successful
            # create keeps the key's TTL deadline, like an xadd.
            # The group and consumer were validated on the leader
            # before the entry was logged (non-empty strings),
            # and so was the stamp (a non-negative integer
            # millisecond) — a hand-built log entry with a bad
            # name or stamp still raises rather than silently
            # creating nonsense.
            key = command["key"]
            group = command.get("group")
            consumer = command.get("consumer")
            if not isinstance(group, str) or not group:
                raise ValueError(
                    "xgroup_createconsumer group must be a "
                    "non-empty string")
            if not isinstance(consumer, str) or not consumer:
                raise ValueError(
                    "xgroup_createconsumer consumer must be a "
                    "non-empty string")
            seen_ms = command.get("seen_ms")
            if (not isinstance(seen_ms, int)
                    or isinstance(seen_ms, bool) or seen_ms < 0):
                raise ValueError(
                    "xgroup_createconsumer seen_ms must be a "
                    "non-negative integer number of milliseconds")
            current = self._data.get(key)
            if current is None:
                return {"type": "client_response",
                        "status": "xgroup_createconsumer_failed",
                        "reason": "no_group",
                        "error": "xgroup_createconsumer failed: no "
                                 "such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            if not is_stream(current):
                return {"type": "client_response",
                        "status": "xgroup_createconsumer_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "xgroup_createconsumer failed: "
                                 f"value of {key!r} is not a stream"}
            stream = _stream_data(current)
            groups = stream.get("groups", {})
            if group not in groups:
                return {"type": "client_response",
                        "status": "xgroup_createconsumer_failed",
                        "reason": "no_group",
                        "error": "xgroup_createconsumer failed: no "
                                 "such key "
                                 f"{key!r} or consumer group "
                                 f"{group!r}"}
            state = groups[group]
            consumers = state.get("consumers", {})
            holds_pending = any(
                info["consumer"] == consumer
                for info in state["pending"].values())
            if consumer in consumers or holds_pending:
                return {"type": "client_response", "status": "ok",
                        "xgroup_createconsumer": 0}
            _stamp_consumer_delivery(state, consumer, seen_ms)
            self._data[key] = _stream_value(stream)
            return {"type": "client_response", "status": "ok",
                    "xgroup_createconsumer": 1}
        elif op == "setrange":
            # Overwrite part of a string value, Redis SETRANGE:
            # starting at ``offset``, replace as many characters
            # of the current value as ``value`` holds — a missing
            # key counts as an empty string, and when the offset
            # lies past the end the gap is padded with zero bytes
            # ("\x00"), exactly as Redis pads with zero bytes.
            # The reply carries the new value and its length, the
            # length Redis answers with. The outcome is decided
            # here, at this exact point in the log, so a retry
            # with the same session id returns the first
            # attempt's value and length from the dedup table
            # instead of overwriting twice. A value that is not
            # a string fails with WRONGTYPE, like append: every
            # value this store holds is a string, so only a
            # hand-built state can do that, but the check keeps
            # the op honest about what it overwrote. A failed
            # setrange writes nothing at all, like a failed
            # incr. A successful setrange keeps the key's
            # deadline, like a CAS or an append: it is an update
            # of the value, not a fresh set, so it must not
            # resurrect a key that is about to expire. A new key
            # joins the sorted index, like a set of a new key.
            # The offset itself was validated on the leader
            # before the entry was logged (an integer from 0 to
            # SETRANGE_MAX_OFFSET), so by apply time it is
            # always in range — a hand-built log entry with a
            # bad offset still raises rather than silently
            # building a nonsense value.
            key = command["key"]
            offset = command["offset"]
            if (not isinstance(offset, int)
                    or isinstance(offset, bool) or offset < 0):
                raise ValueError(
                    "setrange offset must be a non-negative integer")
            current = self._data.get(key)
            if current is not None and not isinstance(current, str):
                return {"type": "client_response",
                        "status": "setrange_failed",
                        "reason": "wrongtype",
                        "current": current,
                        "error": "setrange failed: value of "
                                 f"{key!r} is not a string"}
            current = current or ""
            if offset > len(current):
                current += "\x00" * (offset - len(current))
            new = (current[:offset] + command["value"]
                   + current[offset + len(command["value"]):])
            if key not in self._data:
                bisect.insort(self._keys, key)
            self._data[key] = new
            return {"type": "client_response", "status": "ok",
                    "value": new, "length": len(new)}
        else:
            raise ValueError(f"unknown command op: {op!r}")

    def _expire_condition_met(self, key: str, command: dict,
                              new_deadline, kind: str) -> bool:
        """Decide an expire family's NX / XX / GT / LT condition
        (v0.145.0, Redis 7) against the deadline recorded at
        this exact point in the log. NX sets only when the key
        has no deadline of either kind, XX only when it has
        one — existence is kind-blind, since a key holds at
        most one kind. GT / LT compare strictly against the
        current deadline, and a key with none counts as an
        infinite TTL, exactly as Redis has it: GT never sets
        on a persistent key, LT always does (XX combined with
        either still requires an existing deadline first).
        The honest dual-deadline limit: GT / LT can only
        compare like with like — a new log-entry index against
        a recorded wall-clock time (or the reverse) names no
        order anyone could agree on, since how much wall time
        a log distance stands for is unknowable — so a
        cross-kind GT / LT is not met and the recorded
        deadline is left untouched, rather than inventing a
        conversion. Pure function of (state, command), like
        every apply result, so dedup retries and replicas all
        decide identically."""
        log_deadline = self._expiry.get(key)
        wall_deadline = self._wall_expiry.get(key)
        has = log_deadline is not None or wall_deadline is not None
        if command.get("nx") and has:
            return False
        if command.get("xx") and not has:
            return False
        if command.get("gt") or command.get("lt"):
            if not has:
                return bool(command.get("lt"))
            current = (log_deadline if kind == "log"
                       else wall_deadline)
            if current is None:
                return False
            if command.get("gt") and not new_deadline > current:
                return False
            if command.get("lt") and not new_deadline < current:
                return False
        return True

    def expire_up_to(self, index: int) -> list[str]:
        """Drop every key whose deadline is at or before ``index``
        and return the dropped keys, sorted. The Raft layer calls
        this before applying the entry at ``index`` — every entry
        type, including noop and config entries, since the log
        advancing is what moves time here — so a key is gone
        before any entry at or past its deadline applies, and a
        read served from state applied to ``index`` never sees it.
        The order is sorted so watch events fired for the expiry
        are deterministic across nodes. Pure function of (state,
        index): every node holding the same log computes the same
        expiries at the same positions."""
        expired = sorted(k for k, d in self._expiry.items() if d <= index)
        for key in expired:
            del self._expiry[key]
            self._access.pop(key, None)
            if key in self._data:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
        return expired

    def expiries(self) -> dict[str, int]:
        """The live deadlines, as ``{key: deadline index}`` — what
        a snapshot carries alongside the data, so a node that
        installs the snapshot keeps expiring keys on schedule
        instead of holding them forever."""
        return dict(self._expiry)

    def expire_wall_up_to(self, now: float) -> list[str]:
        """Drop every key whose wall-clock deadline is at or
        before ``now`` (Unix seconds, ``time.time()``) and return
        the dropped keys, sorted. The Raft layer calls this from
        three places: before applying each log entry (so a key
        whose wall deadline passed is gone before the next
        entry's effect lands, like the log-entry purge), from a
        background sweep thread (so a key also dies on a quiet
        cluster, with no log advance at all), and before serving
        a read (so a read never returns a key whose deadline
        passed between sweeps). The order is sorted so watch
        events fired for the expiry are deterministic across
        nodes. Pure function of (state, now) — except for the
        clock itself: two nodes may disagree briefly about
        whether a key is alive, which is the honest limit of a
        wall-clock TTL, and why it is opt-in."""
        expired = sorted(k for k, d in self._wall_expiry.items()
                         if d <= now)
        for key in expired:
            del self._wall_expiry[key]
            self._access.pop(key, None)
            if key in self._data:
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
        return expired

    def wall_expiries(self) -> dict[str, float]:
        """The live wall-clock deadlines, as ``{key: deadline}``
        in Unix seconds — what a snapshot carries alongside the
        data and the log-entry deadlines, so a node that installs
        the snapshot keeps expiring wall-clock keys on schedule
        instead of holding them forever."""
        return dict(self._wall_expiry)

    def wall_ttl(self, key: str, now: float) -> tuple[int, float | None]:
        """How many more wall-clock seconds ``key`` has left, as
        of ``now`` — Redis's TTL, in seconds instead of log
        entries: -2 when the key does not exist, -1 when it
        exists with no wall-clock deadline, otherwise the whole
        seconds left until the deadline. The second value is the
        deadline itself — the absolute Unix time at which the key
        is purged — or None without one. A key that exists with
        a wall deadline always has at least zero seconds left:
        the purge runs before the deadline is served, so a live
        key can never sit past its own deadline. Pure read: no
        log entry, no state change."""
        if key not in self._data:
            return -2, None
        deadline = self._wall_expiry.get(key)
        if deadline is None:
            return -1, None
        return max(0, int(deadline - now)), deadline

    def ttl(self, key: str, index: int) -> tuple[int, int | None]:
        """How many more log entries ``key`` has left, as of the
        state applied up to ``index`` — Redis's TTL, in log
        entries instead of seconds: -2 when the key does not
        exist, -1 when it exists with no deadline, otherwise
        ``deadline - index``. The second value is the deadline
        itself — the absolute log index at which the key is
        purged — or None without one. A key that exists with a
        deadline always has at least one entry left: the purge
        runs before the entry at the deadline applies, so a live
        key can never sit at or past its own deadline. Pure
        read: no log entry, no state change."""
        if key not in self._data:
            return -2, None
        deadline = self._expiry.get(key)
        if deadline is None:
            return -1, None
        return deadline - index, deadline

    def expiretime(self, key: str) -> tuple[int, float | None,
                                            int | None]:
        """The absolute wall-clock deadline of ``key`` in Unix
        seconds — Redis EXPIRETIME: -2 when the key does not
        exist, -1 when it exists with no wall-clock deadline,
        otherwise the whole seconds of the deadline (its
        fractional part dropped, as Redis reports the seconds
        of a millisecond deadline). The second value is the
        exact wall deadline itself, or None without one; the
        third is the key's log-entry deadline index, or None
        without one. That third value is what keeps the -1
        honest here: a key expiring by log position has no
        Unix time to report — inventing one from the clock
        would promise a moment the log may reach much sooner
        or later — so it answers -1 for the wall side and
        still names its log deadline, the same dual reporting
        ``ttl`` does. A key holds at most one kind of deadline,
        so at most one of the two is ever set. Pure read: no
        log entry, no state change, no access noted."""
        return self._expiretime(key, milliseconds=False)

    def pexpiretime(self, key: str) -> tuple[int, float | None,
                                             int | None]:
        """The absolute wall-clock deadline of ``key`` in Unix
        milliseconds — Redis PEXPIRETIME: -2 when the key does
        not exist, -1 when it exists with no wall-clock
        deadline, otherwise the deadline in milliseconds
        (rounded to the nearest millisecond, since the stored
        deadline is float seconds). The second and third
        values are the exact wall deadline and the log-entry
        deadline index, exactly as ``expiretime`` reports
        them, so a log-entry key answers -1 here too while
        still naming the index at which it is purged. Pure
        read: no log entry, no state change, no access
        noted."""
        return self._expiretime(key, milliseconds=True)

    def _expiretime(self, key: str,
                    milliseconds: bool) -> tuple[int, float | None,
                                                  int | None]:
        """The shared body of ``expiretime`` / ``pexpiretime``:
        the -2/-1 convention and the dual deadline reporting,
        differing only in the unit of the first value."""
        if key not in self._data:
            return -2, None, None
        wall_deadline = self._wall_expiry.get(key)
        deadline = self._expiry.get(key)
        if wall_deadline is None:
            return -1, None, deadline
        if milliseconds:
            return round(wall_deadline * 1000), wall_deadline, deadline
        return int(wall_deadline), wall_deadline, deadline

    def pttl(self, key: str, now: float) -> tuple[int, float | None,
                                                  int | None]:
        """How many more wall-clock milliseconds ``key`` has
        left, as of ``now`` — Redis PTTL: -2 when the key does
        not exist, -1 when it exists with no wall-clock
        deadline, otherwise the milliseconds left until the
        deadline (rounded to the nearest millisecond, since
        the stored deadline is float seconds, and never below
        zero: the purge runs before a read is served, so a
        live key can never sit past its own deadline). The
        second value is the exact wall deadline itself, or
        None without one; the third is the key's log-entry
        deadline index, or None without one. That third value
        keeps the -1 honest, exactly as ``expiretime`` does:
        a key expiring by log position has no wall-clock
        duration to report — inventing one from the clock
        would promise a moment the log may reach much sooner
        or later — so it answers -1 for the wall side and
        still names its log deadline, the same dual reporting
        ``ttl`` does. A key holds at most one kind of
        deadline, so at most one of the two is ever set. Pure
        read: no log entry, no state change, no access
        noted."""
        if key not in self._data:
            return -2, None, None
        wall_deadline = self._wall_expiry.get(key)
        deadline = self._expiry.get(key)
        if wall_deadline is None:
            return -1, None, deadline
        return (max(0, round((wall_deadline - now) * 1000)),
                wall_deadline, deadline)

    def get(self, key: str) -> str | None:
        return self._data.get(key)

    def getrange(self, key: str, start: int, end: int) -> str:
        """The substring of the string value at ``key`` from
        ``start`` to ``end`` inclusive, Redis GETRANGE. A missing
        key holds the empty string, so any range of it is "". A
        negative index counts back from the end of the string
        (-1 is the last character), and an index past either end
        is clamped to the string — so a range past the end, or
        with start past end, is "" rather than an error. Raises
        TypeError when the value is not a string: every value
        this store holds is a string, so only a hand-built state
        can do that, but the check keeps the read honest about
        what it sliced instead of answering a substring of
        something that has none. Pure read: no log entry, no
        state change."""
        value = self._data.get(key)
        if value is None:
            return ""
        if not isinstance(value, str):
            raise TypeError(
                f"getrange failed: value of {key!r} is not a string")
        n = len(value)
        if start < 0:
            start += n
        if end < 0:
            end += n
        if start < 0:
            start = 0
        if end < 0:
            end = 0
        if end >= n:
            end = n - 1
        if start > end or n == 0:
            return ""
        return value[start:end + 1]

    def pfcount(self, key: str) -> int:
        """The HyperLogLog cardinality estimate at ``key`` — 0 when
        the key does not exist, Redis PFCOUNT. Raises TypeError
        when the value is a plain string: a PFCOUNT counts an HLL,
        not bytes, so a string key is WRONGTYPE, like a getbit on
        a value that is not a byte string. Pure read: no log
        entry, no state change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_hll(value):
            raise TypeError(
                f"pfcount failed: value of {key!r} is not a "
                "hyperloglog")
        return hll_estimate(_hll_registers(value))

    def hget(self, key: str, field: str) -> str | None:
        """The value of ``field`` in the hash at ``key`` — None
        when the key does not exist or the field is not set,
        Redis HGET. Raises TypeError when the value is a plain
        string: an HGET reads a hash, not bytes, so a string key
        is WRONGTYPE, like a pfcount on a plain string. Pure
        read: no log entry, no state change."""
        value = self._data.get(key)
        if value is None:
            return None
        if not is_hash(value):
            raise TypeError(
                f"hget failed: value of {key!r} is not a hash")
        return _hash_fields(value).get(field)

    def lrange(self, key: str, start: int,
               stop: int) -> list[str]:
        """The elements of the list at ``key`` between ``start``
        and ``stop``, both inclusive — Redis LRANGE. Negative
        indexes count back from the tail (-1 is the last
        element), indexes past either end clamp, and a range
        that ends up empty (start past the tail, or start after
        stop once normalized) answers an empty list, as does a
        missing key. Raises TypeError when the value is not a
        list: an LRANGE reads a list, not bytes, so any other
        kind is WRONGTYPE, like an hget on a plain string.
        Raises ValueError when start/stop are not integers (a
        bool is not one). Pure read: no log entry, no state
        change; the returned list is a fresh slice."""
        if (not isinstance(start, int)
                or isinstance(start, bool)
                or not isinstance(stop, int)
                or isinstance(stop, bool)):
            raise ValueError(
                "lrange start and stop must be integers")
        value = self._data.get(key)
        if value is None:
            return []
        if not is_list(value):
            raise TypeError(
                f"lrange failed: value of {key!r} is not a list")
        items = _list_items(value)
        n = len(items)
        if start < 0:
            start = max(n + start, 0)
        if stop < 0:
            stop = n + stop
        if start >= n or stop < 0 or start > stop:
            return []
        return items[start:min(stop, n - 1) + 1]

    def llen(self, key: str) -> int:
        """The number of elements in the list at ``key`` — 0
        when the key does not exist, Redis LLEN. Raises
        TypeError when the value is not a list: an LLEN reads
        a list, not bytes, so any other kind is WRONGTYPE,
        like an lrange on a plain string. Pure read: no log
        entry, no state change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_list(value):
            raise TypeError(
                f"llen failed: value of {key!r} is not a list")
        return len(_list_items(value))

    def lindex(self, key: str, index: int) -> str | None:
        """The element at ``index`` in the list at ``key`` —
        Redis LINDEX. 0 is the head, -1 the tail, negative
        indexes count back from the tail; None when the key
        does not exist or the index is out of range either
        way. Raises TypeError when the value is not a list:
        a LINDEX reads a list, not bytes, so any other kind
        is WRONGTYPE, like an llen on a plain string. Raises
        ValueError when index is not an integer (a bool is
        not one). Pure read: no log entry, no state change."""
        if not isinstance(index, int) or isinstance(index, bool):
            raise ValueError("lindex index must be an integer")
        value = self._data.get(key)
        if value is None:
            return None
        if not is_list(value):
            raise TypeError(
                f"lindex failed: value of {key!r} is not a list")
        items = _list_items(value)
        if index < 0:
            index += len(items)
        if index < 0 or index >= len(items):
            return None
        return items[index]

    def lpos(self, key: str, element: str, rank: int = 1,
             count: int | None = None,
             maxlen: int = 0) -> int | list[int] | None:
        """The index of ``element`` in the list at ``key`` —
        Redis LPOS. Without ``count`` the answer is one
        zero-based index, or None when the key does not exist
        or no match is found; with ``count`` it is a list of
        up to that many indexes (``count`` 0 means all of
        them), an empty list when nothing matches. ``rank``
        names the first match to return: 1 the first from the
        head, 2 the second, and a negative rank searches from
        the tail instead (-1 the last match), with any
        ``count`` indexes then following in search order —
        descending for a negative rank, as Redis answers.
        ``maxlen`` caps how many elements are compared,
        counting from the head, or from the tail for a
        negative rank; 0 (the default) scans the whole list.
        Raises TypeError when the value is not a list: an LPOS
        reads a list, not bytes, so any other kind is
        WRONGTYPE, like an lindex on a plain string. Raises
        ValueError for a non-string element, a rank that is
        not a non-zero integer, a count that is not a
        non-negative integer, or a maxlen that is not a
        non-negative integer (a bool is none of those). Pure
        read: no log entry, no state change."""
        if not isinstance(element, str):
            raise ValueError("lpos element must be a string")
        if (not isinstance(rank, int) or isinstance(rank, bool)
                or rank == 0):
            raise ValueError(
                "lpos rank must be a non-zero integer")
        if count is not None and (
                not isinstance(count, int)
                or isinstance(count, bool) or count < 0):
            raise ValueError(
                "lpos count must be a non-negative integer")
        if (not isinstance(maxlen, int)
                or isinstance(maxlen, bool) or maxlen < 0):
            raise ValueError(
                "lpos maxlen must be a non-negative integer")
        value = self._data.get(key)
        if value is None:
            return [] if count is not None else None
        if not is_list(value):
            raise TypeError(
                f"lpos failed: value of {key!r} is not a list")
        items = _list_items(value)
        if rank > 0:
            indexes = range(len(items))
            skip = rank - 1
        else:
            indexes = range(len(items) - 1, -1, -1)
            skip = -rank - 1
        found: list[int] = []
        compared = 0
        for index in indexes:
            if maxlen and compared >= maxlen:
                break
            compared += 1
            if items[index] != element:
                continue
            if skip:
                skip -= 1
                continue
            found.append(index)
            if count is None:
                return index
            if count and len(found) >= count:
                break
        return found if count is not None else None

    def smembers(self, key: str) -> list[str]:
        """Every member of the set at ``key``, sorted — Redis
        SMEMBERS (Redis promises no order; sorted is the
        deterministic order a replica read needs, and it is the
        stored order). An empty list when the key does not
        exist. Raises TypeError when the value is not a set:
        any other kind is WRONGTYPE, like an lrange on a plain
        string. Pure read: no log entry, no state change."""
        value = self._data.get(key)
        if value is None:
            return []
        if not is_set(value):
            raise TypeError(
                f"smembers failed: value of {key!r} is not a set")
        return _set_members(value)

    def scard(self, key: str) -> int:
        """The size of the set at ``key`` — Redis SCARD: 0 when
        the key does not exist. Raises TypeError when the value
        is not a set, like ``smembers``. Pure read."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_set(value):
            raise TypeError(
                f"scard failed: value of {key!r} is not a set")
        return len(_set_members(value))

    def sismember(self, key: str, member: str) -> int:
        """Whether ``member`` is in the set at ``key`` — Redis
        SISMEMBER: 1 when it is, 0 when the key does not exist
        or the member is not there. Raises TypeError when the
        value is not a set, like ``smembers``. Pure read."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_set(value):
            raise TypeError(
                "sismember failed: value of "
                f"{key!r} is not a set")
        return 1 if member in _set_members(value) else 0

    def _set_algebra(self, op: str, keys: list[str]) -> list[str]:
        """Combine the sets at ``keys`` — Redis SINTER / SUNION /
        SDIFF, by ``op``: the members present in every source,
        in any source, or in the first source and no later one,
        sorted (Redis promises no order; sorted is the
        deterministic order a replica read needs, as SMEMBERS).
        A missing source counts as an empty set — so an
        intersection with one is empty, a union ignores it, and
        a difference against one keeps the first set whole — and
        one source alone is the set itself for all three.
        Raises TypeError when a source value is not a set, like
        ``smembers``, and ValueError for a bad key list — not a
        list, empty, longer than SET_ALGEBRA_MAX_KEYS, or
        holding a non-string — checked before any source is
        looked up, so a bad list is an error even when every
        source is missing, like zdiff. Pure read: no log entry,
        no state change."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > SET_ALGEBRA_MAX_KEYS
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError(
                f"{op} keys must be a list of 1 to "
                f"{SET_ALGEBRA_MAX_KEYS} strings")
        sources: list[set[str]] = []
        for source in keys:
            current = self._data.get(source)
            if current is None:
                sources.append(set())
                continue
            if not is_set(current):
                raise TypeError(
                    f"{op} failed: value of {source!r} "
                    "is not a set")
            sources.append(set(_set_members(current)))
        if op == "sinter":
            result = set.intersection(*sources)
        elif op == "sunion":
            result = set.union(*sources)
        else:
            result = sources[0].difference(*sources[1:])
        return sorted(result)

    def sinter(self, keys: list[str]) -> list[str]:
        """Members present in every set at ``keys``, sorted —
        Redis SINTER. See _set_algebra."""
        return self._set_algebra("sinter", keys)

    def sunion(self, keys: list[str]) -> list[str]:
        """Members present in any set at ``keys``, sorted —
        Redis SUNION. See _set_algebra."""
        return self._set_algebra("sunion", keys)

    def sdiff(self, keys: list[str]) -> list[str]:
        """Members of the first set at ``keys`` held by no later
        source, sorted — Redis SDIFF. See _set_algebra."""
        return self._set_algebra("sdiff", keys)

    def srandmember(self, key: str,
                    count: int | None = None):
        """Random member(s) of the set at ``key``, Redis
        SRANDMEMBER. With no ``count`` one member is drawn at
        random — None when the key does not exist, like Redis
        answering nil. With a ``count`` a list is drawn: a
        positive count draws distinct members, at most the size
        of the set, so a count larger than the set returns
        every member once; a negative count draws ``-count``
        members with replacement, so a member may appear more
        than once; 0 draws []. A non-integer count (a bool is
        not one) is a ValueError, checked before the key is
        looked up, so a bad count is an error even on a missing
        key. Raises TypeError when the value is not a set, like
        ``smembers``. Pure read: no log entry, no state change
        — the draw happens at serve time off the applied state,
        so two identical calls may answer different members,
        exactly as in Redis, and a stale read served from a
        follower lease draws from the same committed state a
        get would have read. Unlike SPOP nothing is removed,
        so the randomness never has to reach the log."""
        if count is not None and (not isinstance(count, int)
                                  or isinstance(count, bool)):
            raise ValueError(
                "srandmember count must be an integer")
        value = self._data.get(key)
        if value is None:
            return None if count is None else []
        if not is_set(value):
            raise TypeError(
                f"srandmember failed: value of {key!r} is not "
                "a set")
        members = _set_members(value)
        if count is None:
            if not members:
                return None
            return random.choice(members)
        if count == 0 or not members:
            return []
        if count > 0:
            return random.sample(members,
                                 min(count, len(members)))
        return random.choices(members, k=-count)

    def hgetall(self, key: str) -> dict[str, str]:
        """Every field and value in the hash at ``key`` — an empty
        dict when the key does not exist, Redis HGETALL. Raises
        TypeError when the value is a plain string: an HGETALL
        reads a hash, not bytes, so a string key is WRONGTYPE,
        like an hget on a plain string. Pure read: no log entry,
        no state change. The dict is a fresh copy of the fields,
        so the caller cannot mutate the stored blob's parse."""
        value = self._data.get(key)
        if value is None:
            return {}
        if not is_hash(value):
            raise TypeError(
                f"hgetall failed: value of {key!r} is not a hash")
        return dict(_hash_fields(value))

    def hlen(self, key: str) -> int:
        """The number of fields in the hash at ``key`` — 0 when
        the key does not exist, Redis HLEN. Raises TypeError
        when the value is a plain string: an HLEN reads a hash,
        not bytes, so a string key is WRONGTYPE, like an hgetall
        on a plain string. Pure read: no log entry, no state
        change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_hash(value):
            raise TypeError(
                f"hlen failed: value of {key!r} is not a hash")
        return len(_hash_fields(value))

    def xlen(self, key: str) -> int:
        """The number of entries in the stream at ``key`` — 0 when
        the key does not exist, Redis XLEN. Raises TypeError
        when the value is a plain string: an XLEN reads a stream,
        not bytes, so a string key is WRONGTYPE, like an hlen on
        a plain string. Pure read: no log entry, no state
        change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_stream(value):
            raise TypeError(
                f"xlen failed: value of {key!r} is not a stream")
        return len(_stream_data(value)["entries"])

    def xrange(self, key: str, start: str, end: str,
               count: int | None = None) -> list[list]:
        """The entries in the stream at ``key`` whose IDs fall in
        [``start``, ``end``], in ID order — Redis XRANGE.
        ``start`` and ``end`` are "-", "+", a bare millisecond
        (that millisecond, sequence 0), or a full "ms-seq"; a
        start past the end answers an empty list rather than an
        error, like a getrange with start past end. ``count``
        caps how many entries one call returns, like Redis's
        COUNT — None means no cap, 0 answers an empty list. A
        missing key answers an empty list. Raises TypeError when
        the value is a plain string: an XRANGE reads a stream,
        not bytes, so a string key is WRONGTYPE, like an xlen on
        a plain string. Raises ValueError for a bad bound or
        count: a bound must be "-", "+", "ms", or "ms-seq" with
        each half at most 2**64 - 1, and a count must be a
        non-negative integer (a bool is not one). The bounds are
        parsed before the key is looked up, so a bad bound is an
        error even on a missing key, like Redis parsing its
        arguments first. Pure read: no log entry, no state
        change. The entries come back as [id, {field: value}]
        pairs, in ID order — the same shape the stream blob
        stores them in — and each field map is a fresh copy, so
        the caller cannot mutate the stored blob's parse."""
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            raise ValueError(
                "xrange count must be a non-negative integer")
        start_id = parse_stream_range_bound(start)
        end_id = parse_stream_range_bound(end)
        value = self._data.get(key)
        if value is None:
            return []
        if not is_stream(value):
            raise TypeError(
                f"xrange failed: value of {key!r} is not a stream")
        entries: list[list] = []
        for entry_id, fields in _stream_data(value)["entries"]:
            entry = parse_stream_id(entry_id)
            if start_id <= entry <= end_id:
                if count is not None and len(entries) >= count:
                    break
                entries.append([entry_id, dict(fields)])
        return entries

    def xrevrange(self, key: str, end: str, start: str,
                  count: int | None = None) -> list[list]:
        """The entries in the stream at ``key`` whose IDs fall in
        [``start``, ``end``], in reverse ID order — Redis
        XREVRANGE. The arguments name the range the way Redis
        spells them: ``end`` first, then ``start`` — so the
        usual whole-stream call is ``xrevrange(key, "+", "-")``,
        the mirror of ``xrange(key, "-", "+")``. ``end`` and
        ``start`` are "-", "+", a bare millisecond (that
        millisecond, sequence 0), or a full "ms-seq"; an end
        below the start answers an empty list rather than an
        error, like an xrange with a start past the end. ``count``
        caps how many entries one call returns, like Redis's
        COUNT — None means no cap, 0 answers an empty list —
        and the cap is taken from the newest end, so COUNT 2 on
        a four-entry stream answers the two newest entries in
        the range. A missing key answers an empty list. Raises
        TypeError when the value is a plain string: an XREVRANGE
        reads a stream, not bytes, so a string key is WRONGTYPE,
        like an xrange on a plain string. Raises ValueError for
        a bad bound or count: a bound must be "-", "+", "ms", or
        "ms-seq" with each half at most 2**64 - 1, and a count
        must be a non-negative integer (a bool is not one). The
        bounds are parsed before the key is looked up, so a bad
        bound is an error even on a missing key, like Redis
        parsing its arguments first. Pure read: no log entry, no
        state change. The entries come back as [id, {field:
        value}] pairs, in reverse ID order — the same shape the
        stream blob stores them in — and each field map is a
        fresh copy, so the caller cannot mutate the stored blob's
        parse."""
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            raise ValueError(
                "xrevrange count must be a non-negative integer")
        end_id = parse_stream_range_bound(end)
        start_id = parse_stream_range_bound(start)
        value = self._data.get(key)
        if value is None:
            return []
        if not is_stream(value):
            raise TypeError(
                f"xrevrange failed: value of {key!r} is not a stream")
        entries: list[list] = []
        for entry_id, fields in _stream_data(value)["entries"]:
            entry = parse_stream_id(entry_id)
            if start_id <= entry <= end_id:
                entries.append([entry_id, dict(fields)])
        entries.reverse()
        if count is not None:
            entries = entries[:count]
        return entries

    def stream_top(self, key: str) -> str | None:
        """The top ID of the stream at ``key`` — None when the key
        does not exist. Raises TypeError when the value is a plain
        string: a top ID is a stream notion, not a string one,
        like an xlen on a plain string. Pure read: no log entry,
        no state change."""
        value = self._data.get(key)
        if value is None:
            return None
        if not is_stream(value):
            raise TypeError(
                f"stream top failed: value of {key!r} is not a stream")
        return _stream_data(value)["last"]

    def xread_resolve(self, keys: list[str],
                      ids: list[str]) -> list[str]:
        """The concrete ID each xread id names: "$" becomes the
        stream's top ID at this moment — "0-0" when the key does
        not exist, so every future entry counts — and any other
        id passes through unchanged. Raises ValueError when the
        keys are not a non-empty list of non-empty strings, when
        the ids are not one string per key, or when an id is "-",
        "+" (a range bound, not a stream ID), or any other shape
        a range bound cannot parse; raises TypeError when a "$"
        key holds a plain string. Resolving once and reusing the
        list is what makes a blocking XREAD with "$" measure from
        the top the call started with, instead of moving the
        goalpost past the entries that arrived while it waited.
        Pure read: no log entry, no state change."""
        if (not isinstance(keys, list) or not keys
                or not all(isinstance(k, str) and k for k in keys)):
            raise ValueError(
                "xread keys must be a non-empty list of "
                "non-empty strings")
        if (not isinstance(ids, list) or len(ids) != len(keys)
                or not all(isinstance(i, str) for i in ids)):
            raise ValueError(
                "xread ids must be a list of one id per key")
        resolved: list[str] = []
        for key, id_str in zip(keys, ids):
            if id_str == "$":
                value = self._data.get(key)
                if value is None:
                    resolved.append("0-0")
                elif not is_stream(value):
                    raise TypeError(
                        f"xread failed: value of {key!r} is not "
                        "a stream")
                else:
                    last = _stream_data(value)["last"]
                    resolved.append(last if last is not None
                                    else "0-0")
            elif id_str in ("-", "+"):
                raise ValueError(
                    "xread id must be \"$\", \"ms\", or \"ms-seq\"")
            else:
                # A bare millisecond or a full "ms-seq", like an
                # xrange bound — validated here so a bad id is an
                # error before any key is looked up.
                parse_stream_range_bound(id_str)
                resolved.append(id_str)
        return resolved

    def xread(self, keys: list[str], ids: list[str],
              count: int | None = None) -> list[list]:
        """The entries appended to the streams at ``keys`` after
        the matching ID in ``ids``, in ID order — Redis XREAD.
        Each id is "$" (only entries after the stream's top ID
        at this moment), a bare millisecond (that millisecond,
        sequence 0), or a full "ms-seq". The reply is [[key,
        [[id, {field: value}], ...]], ...] — only the streams
        that hold at least one entry after their id ride along,
        in the order the keys were given, so a stream with
        nothing new is simply absent — and ``count`` caps how
        many entries one stream returns, like Redis's COUNT —
        None means no cap, 0 answers nothing for that stream.
        A missing key holds no entries, so it rides along never.
        Raises TypeError when a key holds a plain string: an
        XREAD reads a stream, not bytes, so a string key is
        WRONGTYPE, like an xlen on a plain string. Raises
        ValueError for bad keys, ids, or count: a count must be
        a non-negative integer (a bool is not one). Pure read:
        no log entry, no state change. The entries come back as
        [id, {field: value}] pairs, in ID order — the same shape
        the stream blob stores them in — and each field map is a
        fresh copy, so the caller cannot mutate the stored blob's
        parse."""
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            raise ValueError(
                "xread count must be a non-negative integer")
        resolved = self.xread_resolve(keys, ids)
        results: list[list] = []
        for key, id_str in zip(keys, resolved):
            after = parse_stream_range_bound(id_str)
            value = self._data.get(key)
            if value is None:
                continue
            if not is_stream(value):
                raise TypeError(
                    f"xread failed: value of {key!r} is not a stream")
            entries: list[list] = []
            for entry_id, fields in _stream_data(value)["entries"]:
                entry = parse_stream_id(entry_id)
                if entry > after:
                    if count is not None and len(entries) >= count:
                        break
                    entries.append([entry_id, dict(fields)])
            if entries:
                results.append([key, entries])
        return results

    def xpending(self, key: str, group: str) -> dict:
        """The pending-entries summary for ``group`` on the stream
        at ``key`` — Redis XPENDING, summary form: ``pending``
        the number of entries handed out and not yet acked,
        ``min_id`` / ``max_id`` the smallest / largest pending
        ID (None when nothing is pending), and ``consumers`` the
        [[consumer, count], ...] pairs sorted by consumer name.
        Raises TypeError when the value is a plain string: an
        XPENDING reads a stream, not bytes, so a string key is
        WRONGTYPE, like an xlen on a plain string. Raises
        ValueError when the key does not exist or the group does
        not exist on it: Redis's NOGROUP, a missing group is an
        error, not an empty summary — a typo'd group name must
        not read as "nothing pending". Pure read: no log entry,
        no state change."""
        value = self._data.get(key)
        if value is None:
            raise ValueError(
                f"xpending failed: no such key {key!r} or consumer "
                f"group {group!r}")
        if not is_stream(value):
            raise TypeError(
                f"xpending failed: value of {key!r} is not a stream")
        groups = _stream_data(value).get("groups", {})
        if group not in groups:
            raise ValueError(
                f"xpending failed: no such key {key!r} or consumer "
                f"group {group!r}")
        pending = groups[group]["pending"]
        counts: dict[str, int] = {}
        for info in pending.values():
            consumer = info["consumer"]
            counts[consumer] = counts.get(consumer, 0) + 1
        ids = sorted(pending, key=parse_stream_id)
        return {"pending": len(pending),
                "min_id": ids[0] if ids else None,
                "max_id": ids[-1] if ids else None,
                "consumers": [[c, counts[c]] for c in sorted(counts)]}

    def xpending_entries(self, key: str, group: str, now_ms: int,
                         start: str = "-", end: str = "+",
                         count: int | None = None,
                         consumer: str | None = None,
                         min_idle_ms: int | None = None) -> list[dict]:
        """The individual pending entries of ``group`` on the stream
        at ``key`` — Redis XPENDING, per-entry form: one dict per
        pending entry, in ID order, carrying ``id``, ``consumer``
        — who holds it — ``idle`` — the milliseconds since it was
        last delivered, None when it was never delivered through a
        delivery this version stamped (a replay of a pre-v0.71.0
        log entry carries no stamp) — and ``deliveries`` — how
        many times it has been handed out. ``start`` / ``end``
        bound the IDs, "-" the start of the stream and "+" the
        end, a bare millisecond naming that millisecond with
        sequence 0, like XRANGE; ``count`` caps the list, None
        for no cap; ``consumer`` keeps only the entries one
        consumer holds; ``min_idle_ms`` keeps only the entries
        idle at least that long — an entry with an unknown idle
        cannot prove it has been idle that long, so it is skipped
        when a minimum is given. ``now_ms`` is the wall-clock
        millisecond the idle is measured against, so the store
        itself never reads a clock: the caller passes its own
        now, and the idle is clamped at 0, so a stamp from a
        leader whose clock runs ahead never reads as a negative
        idle. Raises TypeError when the value is a plain string:
        an XPENDING reads a stream, not bytes, so a string key is
        WRONGTYPE, like an xlen on a plain string. Raises
        ValueError when the key does not exist or the group does
        not exist on it: Redis's NOGROUP, a missing group is an
        error, not an empty list — a typo'd group name must not
        read as "nothing pending" — and for a bad bound, count,
        consumer, or minimum idle. Pure read: no log entry, no
        state change."""
        if (not isinstance(start, str)
                or not isinstance(end, str)):
            raise ValueError(
                "xpending start and end must be stream ID bounds")
        start_bound = parse_stream_range_bound(start)
        end_bound = parse_stream_range_bound(end)
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            raise ValueError(
                "xpending count must be a non-negative integer")
        if consumer is not None and (
                not isinstance(consumer, str) or not consumer):
            raise ValueError(
                "xpending consumer must be a non-empty string")
        if min_idle_ms is not None and (
                not isinstance(min_idle_ms, int)
                or isinstance(min_idle_ms, bool) or min_idle_ms < 0):
            raise ValueError(
                "xpending min_idle_ms must be a non-negative "
                "integer")
        value = self._data.get(key)
        if value is None:
            raise ValueError(
                f"xpending failed: no such key {key!r} or consumer "
                f"group {group!r}")
        if not is_stream(value):
            raise TypeError(
                f"xpending failed: value of {key!r} is not a stream")
        groups = _stream_data(value).get("groups", {})
        if group not in groups:
            raise ValueError(
                f"xpending failed: no such key {key!r} or consumer "
                f"group {group!r}")
        pending = groups[group]["pending"]
        entries: list[dict] = []
        for entry_id in sorted(pending, key=parse_stream_id):
            parsed = parse_stream_id(entry_id)
            if parsed < start_bound or parsed > end_bound:
                continue
            info = pending[entry_id]
            if consumer is not None and info["consumer"] != consumer:
                continue
            delivered_ms = info.get("delivered_ms")
            idle = (None if delivered_ms is None
                    else max(0, now_ms - delivered_ms))
            if min_idle_ms is not None and (
                    idle is None or idle < min_idle_ms):
                continue
            if count is not None and len(entries) >= count:
                break
            entries.append({"id": entry_id,
                            "consumer": info["consumer"],
                            "idle": idle,
                            "deliveries": info["deliveries"]})
        return entries

    def xinfo_stream(self, key: str) -> dict:
        """The stream at ``key`` itself — Redis XINFO STREAM:
        ``length`` the number of entries, ``last_generated_id``
        the top ID ("0-0" when the stream holds no entries yet,
        as a group created with MKSTREAM on an empty stream
        does), ``groups`` how many consumer groups the stream
        has, ``entries_added`` — since v0.87.0 the count of
        entries ever appended, which survives trims and deletes
        that shrink ``length`` (a stream created before v0.87.0
        reports the entries still present until its next append
        starts the counter from there — the entries it lost to
        trims before the upgrade are not counted) —
        ``max_deleted_entry_id`` — since v0.88.0 the ID of the
        last entry a trim or delete took, "0-0" when nothing was
        ever deleted (a stream created before v0.88.0 reports
        "0-0" until its first delete after the upgrade starts the
        record from there — the entries it lost before the
        upgrade are not knowable) — and
        ``first_entry`` / ``last_entry`` the [id,
        {field: value}] pairs at the ends of the stream, None
        when it holds no entries. Raises TypeError when the value
        is a plain string: an XINFO reads a stream, not bytes, so
        a string key is WRONGTYPE, like an xlen on a plain
        string. Raises ValueError when the key does not exist:
        Redis's "no such key", a missing stream is an error, not
        an empty summary — a typo'd key must not read as an empty
        stream. Pure read: no log entry, no state change. The
        entries come back as fresh copies, so the caller cannot
        mutate the stored blob's parse."""
        value = self._data.get(key)
        if value is None:
            raise ValueError(
                f"xinfo failed: no such key {key!r}")
        if not is_stream(value):
            raise TypeError(
                f"xinfo failed: value of {key!r} is not a stream")
        stream = _stream_data(value)
        entries = stream["entries"]
        return {"length": len(entries),
                "last_generated_id": (stream["last"]
                                      if stream["last"] is not None
                                      else "0-0"),
                "groups": len(stream.get("groups", {})),
                "entries_added": stream.get("entries_added",
                                            len(entries)),
                "max_deleted_entry_id": stream.get(
                    "max_deleted_entry_id", "0-0"),
                "first_entry": ([entries[0][0], dict(entries[0][1])]
                                if entries else None),
                "last_entry": ([entries[-1][0], dict(entries[-1][1])]
                               if entries else None)}

    def xinfo_stream_full(self, key: str, now_ms: int,
                          count: int | None = None) -> dict:
        """The stream at ``key`` itself, whole — Redis XINFO
        STREAM FULL: the summary fields of ``xinfo_stream``
        (``length``, ``last_generated_id``, ``entries_added``,
        ``max_deleted_entry_id``), plus ``entries`` — every entry
        still in the stream as [id, {field: value}] pairs, in ID
        order, at most ``count`` of them when a count is given —
        and ``groups`` — one dict per group, sorted by group name,
        carrying the ``xinfo_groups`` fields (``name``,
        ``last_delivered_id``, ``entries_read``, ``lag``) plus
        ``pel`` — the group's pending entries in ID order, each
        with ``id``, ``consumer`` — who holds it — ``idle`` — the
        milliseconds since it was last delivered, None when it was
        never delivered through a delivery this version stamped —
        and ``deliveries`` — how many times it has been handed out
        — and ``consumers`` — one dict per consumer of the group,
        sorted by consumer name, carrying ``name``, ``seen_time``
        — the milliseconds since that consumer was last handed an
        entry, None when it was never handed one through a
        delivery this version stamped — ``active_time`` — the
        milliseconds since that consumer was last handed an entry
        too: this store records a delivery as the consumer's only
        interaction, stamping ``last_seen_ms`` on delivery and on
        nothing else, so the two times are the same measurement,
        and a consumer that only ever polled an empty group is
        not listed at all — and ``pel`` — that consumer's pending
        entries in ID order, each with ``id``, ``idle`` and
        ``deliveries``. ``count`` caps the entries only: the
        groups ride whole, like Redis's COUNT. ``now_ms`` is the
        wall-clock millisecond the idle and seen/active times are
        measured against, so the store itself never reads a clock:
        the caller passes its own now, and every time is clamped
        at 0, so a stamp from a leader whose clock runs ahead
        never reads as a negative time. Raises TypeError when the
        value is a plain string and ValueError when the key does
        not exist or the count is bad, like ``xinfo_stream``.
        Pure read: no log entry, no state change. The entries and
        pending records come back as fresh copies, so the caller
        cannot mutate the stored blob's parse. There is no radix
        tree in this store, so there are no ``radix-tree-keys`` /
        ``radix-tree-nodes`` to report — the honest limit is the
        same one the summary form carries."""
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            raise ValueError(
                "xinfo count must be a non-negative integer")
        value = self._data.get(key)
        if value is None:
            raise ValueError(
                f"xinfo failed: no such key {key!r}")
        if not is_stream(value):
            raise TypeError(
                f"xinfo failed: value of {key!r} is not a stream")
        stream = _stream_data(value)
        entries = stream["entries"]
        entries_added = stream.get("entries_added", len(entries))
        shown = entries if count is None else entries[:count]
        groups: list[dict] = []
        for name in sorted(stream.get("groups", {})):
            state = stream["groups"][name]
            last = state["last_delivered"]
            pending = state["pending"]
            pel: list[dict] = []
            for entry_id in sorted(pending, key=parse_stream_id):
                info = pending[entry_id]
                delivered_ms = info.get("delivered_ms")
                pel.append({"id": entry_id,
                            "consumer": info["consumer"],
                            "idle": (None if delivered_ms is None
                                     else max(0, now_ms - delivered_ms)),
                            "deliveries": info["deliveries"]})
            counts: dict[str, int] = {}
            for info in pending.values():
                consumer = info["consumer"]
                counts[consumer] = counts.get(consumer, 0) + 1
            seen = state.get("consumers", {})
            consumers: list[dict] = []
            for cname in sorted(set(counts) | set(seen)):
                record = seen.get(cname)
                idle = (None if record is None
                        else max(0, now_ms - record["last_seen_ms"]))
                cpel: list[dict] = []
                for entry in pel:
                    if entry["consumer"] == cname:
                        cpel.append({"id": entry["id"],
                                     "idle": entry["idle"],
                                     "deliveries": entry["deliveries"]})
                consumers.append({"name": cname,
                                  "seen_time": idle,
                                  "active_time": idle,
                                  "pel": cpel})
            groups.append({"name": name,
                           "last_delivered_id": last,
                           "entries_read": state.get("entries_read"),
                           "lag": _lag_after(stream, entries_added,
                                             last,
                                             state.get("entries_upto")),
                           "pel": pel,
                           "consumers": consumers})
        return {"length": len(entries),
                "last_generated_id": (stream["last"]
                                      if stream["last"] is not None
                                      else "0-0"),
                "entries_added": entries_added,
                "max_deleted_entry_id": stream.get(
                    "max_deleted_entry_id", "0-0"),
                "entries": [[eid, dict(fields)]
                            for eid, fields in shown],
                "groups": groups}

    def xinfo_groups(self, key: str) -> list[dict]:
        """The consumer groups on the stream at ``key`` — Redis
        XINFO GROUPS: one dict per group, sorted by group name,
        carrying ``name``, ``last_delivered_id`` — the last entry
        the group was handed, None when it was created on an empty
        stream with "$" and nothing has been handed out yet —
        ``entries_read`` — the count an XGROUP SETID ...
        ENTRIESREAD set, None when no SETID ever set it —
        ``lag`` — the entries appended after the group's last
        delivery that it has not read yet, counted from the
        entries-added counter since v0.89.0 — ``entries_added``
        minus the entries appended at or before its last
        delivery, a count the group carries and every delivery
        advances, so a trim or delete that took entries the group
        never read no longer makes it undercount — and ``pending``
        — the entries handed out and not yet acked. A group from
        before v0.89.0 carries no such count, so its lag is
        derived from the counters when they can prove it and
        counted from the entries still in the stream when they
        cannot, like before. Raises TypeError
        when the value is a plain string: an XINFO reads a stream,
        not bytes, so a string key is WRONGTYPE, like an xlen on
        a plain string. Raises ValueError when the key does not
        exist: a missing stream is an error, not an empty list.
        Pure read: no log entry, no state change."""
        value = self._data.get(key)
        if value is None:
            raise ValueError(
                f"xinfo failed: no such key {key!r}")
        if not is_stream(value):
            raise TypeError(
                f"xinfo failed: value of {key!r} is not a stream")
        stream = _stream_data(value)
        entries = stream["entries"]
        entries_added = stream.get("entries_added", len(entries))
        groups: list[dict] = []
        for name in sorted(stream.get("groups", {})):
            state = stream["groups"][name]
            last = state["last_delivered"]
            groups.append({"name": name,
                           "last_delivered_id": last,
                           "entries_read": state.get("entries_read"),
                           "lag": _lag_after(stream, entries_added,
                                             last,
                                             state.get("entries_upto")),
                           "pending": len(state["pending"])})
        return groups

    def xinfo_consumers(self, key: str, group: str,
                        now_ms: int) -> list[dict]:
        """The consumers of ``group`` on the stream at ``key`` —
        Redis XINFO CONSUMERS: one dict per consumer, sorted by
        consumer name, carrying ``name``, ``pending`` — the
        entries handed out to that consumer and not yet acked —
        ``idle`` — the milliseconds since that consumer was
        last handed an entry, None when the consumer was never
        handed one through a delivery this version stamped (a
        group created before v0.70.0, or a consumer whose entries
        all came from replays of pre-v0.70.0 log entries) — and
        ``lag`` — the entries in the stream past the newest entry
        ever handed to that consumer, the per-consumer analogue
        of the group's lag in XINFO GROUPS, counted from the
        entries-added counter since v0.89.0 — ``entries_added``
        minus the entries appended at or before that newest
        entry, a count the consumer's record carries and every
        delivery that moves it advances, so a trim or delete that
        took entries the consumer never read no longer makes it
        undercount — None when the consumer was never handed an
        entry through a delivery this version stamped with a
        last-delivered ID (a consumer whose entries all came from
        replays of pre-v0.74.0 log entries). A consumer only
        appears once
        it has been handed at least one entry: a readgroup that
        hands out nothing writes nothing at all, so a consumer
        that only ever polled an empty group is not listed — and
        a consumer whose pending entries were all acked is still
        listed, with pending 0, until XGROUP DELCONSUMER drops
        it. ``now_ms`` is the wall-clock millisecond the idle is
        measured against, so the store itself never reads a
        clock: the caller passes its own now, and the idle is
        clamped at 0, so a stamp from a leader whose clock runs
        ahead never reads as a negative idle. Raises TypeError
        when the value is a plain string: an XINFO reads a
        stream, not bytes, so a string key is WRONGTYPE, like an
        xlen on a plain string. Raises ValueError when the key
        does not exist or the group does not exist on it:
        Redis's NOGROUP, a missing group is an error, not an
        empty list. Pure read: no log entry, no state change.
        The lag is counted from the entries-added counter, like
        the group lag, so a trim no longer makes it undercount
        the entries a consumer never read — and entries handed to
        other consumers count as lag for this one, since it has
        not read them: the lag is how far behind the stream head
        the consumer sits, not how many entries it still holds
        pending. A consumer from before v0.89.0 carries no count
        of its own, so its lag is derived from the counters when
        they can prove it and counted from the entries still in
        the stream when they cannot, like before."""
        value = self._data.get(key)
        if value is None:
            raise ValueError(
                f"xinfo failed: no such key {key!r} or consumer "
                f"group {group!r}")
        if not is_stream(value):
            raise TypeError(
                f"xinfo failed: value of {key!r} is not a stream")
        stream = _stream_data(value)
        entries = stream["entries"]
        entries_added = stream.get("entries_added", len(entries))
        groups = stream.get("groups", {})
        if group not in groups:
            raise ValueError(
                f"xinfo failed: no such key {key!r} or consumer "
                f"group {group!r}")
        state = groups[group]
        counts: dict[str, int] = {}
        for info in state["pending"].values():
            consumer = info["consumer"]
            counts[consumer] = counts.get(consumer, 0) + 1
        seen = state.get("consumers", {})
        consumers: list[dict] = []
        for name in sorted(set(counts) | set(seen)):
            record = seen.get(name)
            idle = (None if record is None
                    else max(0, now_ms - record["last_seen_ms"]))
            last = (None if record is None
                    else record.get("last_delivered_id"))
            upto = (None if record is None
                    else record.get("entries_upto"))
            if last is None:
                lag = None
            else:
                lag = _lag_after(stream, entries_added, last, upto)
            consumers.append({"name": name,
                              "pending": counts.get(name, 0),
                              "idle": idle,
                              "lag": lag})
        return consumers

    def bzpop_ready(self, keys, op: str = "bzpopmin") -> bool:
        """Whether a blocking pop (BZMPOP / BZPOPMIN / BZPOPMAX)
        over ``keys`` should submit now rather
        than keep waiting: True when the first existing key either
        holds members to pop or holds a plain string (the pop then
        fails WRONGTYPE at apply time, so waiting could never help
        — a later key becoming ready does not change that the
        first existing key decides), False when every key is
        missing or an empty sorted set. Raises ValueError for bad
        keys. Pure read: no log entry, no state change — the
        leader's blocking wait uses it to decide whether there is
        anything to pop yet, and the pop itself is still decided
        at apply time."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError(
                f"{op} keys must be a list of 1 to 1000 strings")
        for key in keys:
            current = self._data.get(key)
            if current is None:
                continue
            if not is_zset(current):
                return True
            if _zset_members(current):
                return True
        return False

    def bzmpop_ready(self, keys) -> bool:
        """``bzpop_ready`` under BZMPOP's name (v0.113.0)."""
        return self.bzpop_ready(keys, op="bzmpop")

    def _blistpop_ready(self, keys, op) -> bool:
        """Whether a blocking list pop (BLMPOP / BLPOP /
        BRPOP) over ``keys`` should submit now rather than
        keep waiting: True when the first existing key either
        holds elements to pop or holds a non-list (the pop
        then fails WRONGTYPE at apply time, so waiting could
        never help — a later key becoming ready does not
        change that the first existing key decides), False
        when every key is missing or an empty list. Raises
        ValueError for bad keys. Pure read: no log entry, no
        state change — the leader's blocking wait uses it to
        decide whether there is anything to pop yet, and the
        pop itself is still decided at apply time, exactly
        as ``bzpop_ready`` serves BZMPOP."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError(
                f"{op} keys must be a list of 1 to 1000 strings")
        for key in keys:
            current = self._data.get(key)
            if current is None:
                continue
            if not is_list(current):
                return True
            if _list_items(current):
                return True
        return False

    def blmpop_ready(self, keys) -> bool:
        """``_blistpop_ready`` under BLMPOP's name (v0.150.0)."""
        return self._blistpop_ready(keys, "blmpop")

    def blpop_ready(self, keys) -> bool:
        """``_blistpop_ready`` under BLPOP's name (v0.153.0)."""
        return self._blistpop_ready(keys, "blpop")

    def brpop_ready(self, keys) -> bool:
        """``_blistpop_ready`` under BRPOP's name (v0.153.0)."""
        return self._blistpop_ready(keys, "brpop")

    def blmove_ready(self, key) -> bool:
        """Whether a BLMOVE from ``key`` should submit now
        rather than keep waiting (v0.152.0): True when the
        source holds elements to move, or holds a non-list
        (the move then fails WRONGTYPE at apply time, so
        waiting could never help), False when the source is
        missing or an empty list. The destination is never
        looked at here, exactly as an lmove from a missing
        source never looks at it: a non-list destination
        only fails once there is an element to move, at
        apply time. Raises ValueError for a bad key. Pure
        read: no log entry, no state change — the leader's
        blocking wait uses it to decide whether there is
        anything to move yet, and the move itself is still
        decided at apply time, exactly as ``blmpop_ready``
        serves BLMPOP."""
        if not isinstance(key, str):
            raise ValueError("blmove key must be a string")
        current = self._data.get(key)
        if current is None:
            return False
        if not is_list(current):
            return True
        return bool(_list_items(current))

    def xreadgroup_peek(self, key: str, group: str,
                        count: int | None = None,
                        claim_min_idle_ms: int | None = None,
                        seen_ms: int | None = None) -> list | None:
        """The entries a ``">"`` xreadgroup would hand out right
        now — the entries appended after the group's last delivery,
        in ID order, at most ``count`` of them when a count is
        given — as [id, {field: value}] pairs. With
        ``claim_min_idle_ms`` the claimable pending entries ride
        first, longest idle first, sharing the count budget with
        the new entries, exactly as the apply path hands them out
        — so a blocked CLAIM read answers at once when idle entries
        are already there to claim. None when the key does not
        exist, holds a plain string, or has no such group:
        nothing to wait for, since the write itself answers the
        error at apply time. Raises ValueError for a bad count or
        claim. Pure read: no log entry, no state change — the
        leader's blocking wait uses it to decide whether there is
        anything to hand out yet, and the delivery itself is still
        decided at apply time, so the peek never hands anything
        out."""
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            raise ValueError(
                "xreadgroup count must be a non-negative integer")
        if claim_min_idle_ms is not None and (
                not isinstance(claim_min_idle_ms, int)
                or isinstance(claim_min_idle_ms, bool)
                or claim_min_idle_ms < 0):
            raise ValueError(
                "xreadgroup claim_min_idle_ms must be a "
                "non-negative integer number of milliseconds")
        value = self._data.get(key)
        if value is None or not is_stream(value):
            return None
        stream = _stream_data(value)
        groups = stream.get("groups", {})
        if group not in groups:
            return None
        state = groups[group]
        by_id = {eid: fields for eid, fields in stream["entries"]}
        chosen: list = []
        budget = count
        for _idle, eid in _claimable_pending(
                state["pending"], by_id, claim_min_idle_ms, seen_ms):
            if budget is not None and len(chosen) >= budget:
                break
            chosen.append([eid, dict(by_id[eid])])
        last = state["last_delivered"]
        after = ((0, 0) if last is None
                 else _parse_stored_stream_id(last))
        remaining = (None if budget is None
                     else max(0, budget - len(chosen)))
        new = [[eid, dict(fields)]
               for eid, fields in stream["entries"]
               if parse_stream_id(eid) > after]
        if remaining is not None:
            new = new[:remaining]
        return chosen + new

    def xreadgroup_multi_peek(self, streams, group: str,
                              consumer: str,
                              count: int | None = None,
                              noack: bool = False,
                              claim_min_idle_ms: int | None = None,
                              seen_ms: int | None = None,
                              ) -> list | None:
        """The streams a multi-stream xreadgroup would hand out
        right now — the [key, [[id, {field: value}], ...]] pairs
        for every stream that would hand out at least one entry,
        in the order the streams were given, sharing one count
        budget across them, exactly as the apply path hands them
        out. With ``claim_min_idle_ms`` the claimable pending
        entries on each \">\" stream ride first, longest idle
        first, sharing the count budget with the new entries,
        exactly as the apply path claims them — so a blocked CLAIM
        read answers at once when idle entries are already there
        to claim; with an explicit ID the claim is ignored, like
        Redis. None when any stream's key does not exist, holds a
        plain string, or has no such group: nothing to wait for,
        since the write itself answers the error at apply time.
        An empty list when every stream exists and has its group
        but none has anything for this consumer. Raises
        ValueError for a bad group, consumer, stream list, count,
        or claim. Pure read: no log entry, no state change — the
        delivery step runs against freshly parsed stream blobs
        that are never written back, so a peek can never hand
        anything out, and a key named twice reads the first
        pass's would-be delivery on the second, like the apply
        path re-resolving it. The leader's blocking multi-stream
        wait uses it to decide whether there is anything to hand
        out yet, and the delivery itself is still decided at
        apply time, so the peek never hands anything out."""
        if not isinstance(group, str) or not group:
            raise ValueError(
                "xreadgroup_multi group must be a non-empty string")
        if not isinstance(consumer, str) or not consumer:
            raise ValueError(
                "xreadgroup_multi consumer must be a non-empty "
                "string")
        if (not isinstance(streams, list) or not streams
                or len(streams) > XREADGROUP_MULTI_MAX_STREAMS
                or any(not isinstance(pair, (list, tuple))
                       or len(pair) != 2
                       or not isinstance(pair[0], str)
                       or not pair[0]
                       or not isinstance(pair[1], str)
                       for pair in streams)):
            raise ValueError(
                "xreadgroup_multi streams must be a non-empty "
                "list of at most "
                f"{XREADGROUP_MULTI_MAX_STREAMS} [key, id] pairs "
                "of non-empty string key and string id")
        if count is not None and (
                not isinstance(count, int) or isinstance(count, bool)
                or count < 0):
            raise ValueError(
                "xreadgroup_multi count must be a non-negative "
                "integer")
        if claim_min_idle_ms is not None and (
                not isinstance(claim_min_idle_ms, int)
                or isinstance(claim_min_idle_ms, bool)
                or claim_min_idle_ms < 0):
            raise ValueError(
                "xreadgroup_multi claim_min_idle_ms must be a "
                "non-negative integer number of milliseconds")
        # Resolve every stream first, before peeking any of
        # them: a failure on any stream fails the whole call,
        # so there is nothing to wait for.
        for key, _id_str in streams:
            current = self._data.get(key)
            if current is None or not is_stream(current):
                return None
            if group not in _stream_data(current).get("groups", {}):
                return None
        remaining = count
        parsed: dict[str, dict] = {}
        out: list = []
        for key, id_str in streams:
            if key not in parsed:
                parsed[key] = _stream_data(self._data[key])
            stream = parsed[key]
            state = stream["groups"][group]
            claimed_entries: list = []
            if id_str == ">" and claim_min_idle_ms is not None:
                # The claimable pending entries ride first,
                # longest idle first, sharing the count budget
                # with the new entries, exactly as the apply path
                # claims them — and the claim is simulated in the
                # parsed copy, so a key named twice reads the
                # first pass's claim on the second, like the apply
                # path: the parsed blobs are never written back,
                # so this can never hand anything out.
                by_id = {eid: fields
                         for eid, fields in stream["entries"]}
                for _idle, eid in _claimable_pending(
                        state["pending"], by_id,
                        claim_min_idle_ms, seen_ms):
                    if (remaining is not None
                            and len(claimed_entries) >= remaining):
                        break
                    claimed_entries.append([eid, dict(by_id[eid])])
                    info = state["pending"][eid]
                    info["consumer"] = consumer
                    info["deliveries"] += 1
                    info["delivered_ms"] = seen_ms
                if remaining is not None:
                    remaining = max(
                        0, remaining - len(claimed_entries))
            handed = _xreadgroup_deliver(
                stream["entries"], state, consumer, id_str,
                remaining, noack, None)
            if remaining is not None:
                remaining = max(0, remaining - len(handed))
            handed = claimed_entries + handed
            if handed:
                out.append([key, [[eid, dict(fields)]
                                  for eid, fields in handed]])
        return out

    def xreadgroup_next_claim_ms(
            self, key: str, group: str,
            claim_min_idle_ms: int | None = None,
            seen_ms: int | None = None) -> int | None:
        """The wall-clock millisecond at which the next pending
        entry on this stream becomes claimable — the earliest
        ``delivered_ms + claim_min_idle_ms`` over the pending
        entries that can ever prove their idle — or None when no
        pending entry can become claimable later. Only entries
        with a delivery stamp and data still in the stream count,
        the same skip rules ``_claimable_pending`` uses: one whose
        deliveries all came from replays of pre-v0.71.0 log entries
        carries no stamp and never becomes claimable, and one
        trimmed away under KEEPREF has nothing left to claim. An
        entry already past its threshold is not returned: it is
        already claimable, so the peek's job — not the timer's —
        is to notice it, and returning it would make a wait loop
        re-peek forever without ever waiting. None when the key
        does not exist, holds a plain string, or has no such group,
        and when the claim or the now is absent. Raises ValueError
        for a bad claim. Pure read: no log entry, no state change
        — the leader's blocking CLAIM wait uses it to cap its
        sleep at the threshold crossing, so a blocked read wakes
        the moment an entry becomes claimable instead of waiting
        out its block."""
        if claim_min_idle_ms is not None and (
                not isinstance(claim_min_idle_ms, int)
                or isinstance(claim_min_idle_ms, bool)
                or claim_min_idle_ms < 0):
            raise ValueError(
                "xreadgroup claim_min_idle_ms must be a "
                "non-negative integer number of milliseconds")
        if claim_min_idle_ms is None or seen_ms is None:
            return None
        value = self._data.get(key)
        if value is None or not is_stream(value):
            return None
        stream = _stream_data(value)
        groups = stream.get("groups", {})
        if group not in groups:
            return None
        state = groups[group]
        by_id = {eid: fields for eid, fields in stream["entries"]}
        next_ms: int | None = None
        for eid, info in state["pending"].items():
            if eid not in by_id:
                continue
            delivered_ms = info.get("delivered_ms")
            if delivered_ms is None:
                continue
            claim_at = delivered_ms + claim_min_idle_ms
            if claim_at <= seen_ms:
                continue
            if next_ms is None or claim_at < next_ms:
                next_ms = claim_at
        return next_ms

    def xreadgroup_multi_next_claim_ms(
            self, streams, group: str,
            claim_min_idle_ms: int | None = None,
            seen_ms: int | None = None) -> int | None:
        """The wall-clock millisecond at which the next pending
        entry on any ``">"`` stream of a multi-stream read
        becomes claimable — the earliest of the single-stream
        next-claim times — or None when no pending entry on any
        of them can become claimable later. An explicit-ID stream
        ignores the claim, like Redis, so it contributes no
        threshold. Pure read: no log entry, no state change — the
        leader's blocking multi-stream CLAIM wait uses it to cap
        its sleep at the threshold crossing, like the
        single-stream wait."""
        if claim_min_idle_ms is None or seen_ms is None:
            return None
        next_ms: int | None = None
        for key, id_str in streams:
            if id_str != ">":
                continue
            claim_at = self.xreadgroup_next_claim_ms(
                key, group, claim_min_idle_ms, seen_ms)
            if claim_at is not None and (
                    next_ms is None or claim_at < next_ms):
                next_ms = claim_at
        return next_ms

    def hexists(self, key: str, field: str) -> int:
        """1 when ``field`` is set in the hash at ``key``, 0
        otherwise — 0 when the key does not exist or the field
        is not set, Redis HEXISTS. Raises TypeError when the
        value is a plain string: an HEXISTS reads a hash, not
        bytes, so a string key is WRONGTYPE, like an hget on a
        plain string. Pure read: no log entry, no state
        change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_hash(value):
            raise TypeError(
                f"hexists failed: value of {key!r} is not a hash")
        return 1 if field in _hash_fields(value) else 0

    def hkeys(self, key: str) -> list[str]:
        """Every field name in the hash at ``key``, sorted — an
        empty list when the key does not exist, Redis HKEYS.
        Raises TypeError when the value is a plain string: an
        HKEYS reads a hash, not bytes, so a string key is
        WRONGTYPE, like an hgetall on a plain string. Pure
        read: no log entry, no state change. The names come
        back sorted — the blob is dumped with sorted keys, so
        the order is a pure function of the fields, and every
        node applying the same log answers the same order."""
        value = self._data.get(key)
        if value is None:
            return []
        if not is_hash(value):
            raise TypeError(
                f"hkeys failed: value of {key!r} is not a hash")
        return sorted(_hash_fields(value))

    def hvals(self, key: str) -> list[str]:
        """Every field value in the hash at ``key``, in sorted
        field order — an empty list when the key does not exist,
        Redis HVALS. Raises TypeError when the value is a plain
        string: an HVALS reads a hash, not bytes, so a string
        key is WRONGTYPE, like an hkeys on a plain string. Pure
        read: no log entry, no state change. The values are
        aligned with ``hkeys`` — the value at position i is the
        value of the field at position i in the sorted field
        list — so the two calls together rebuild the map."""
        value = self._data.get(key)
        if value is None:
            return []
        if not is_hash(value):
            raise TypeError(
                f"hvals failed: value of {key!r} is not a hash")
        fields = _hash_fields(value)
        return [fields[f] for f in sorted(fields)]

    def hmget(self, key: str, fields: list[str]) -> list[str | None]:
        """The values of ``fields`` in the hash at ``key``,
        aligned with the requested order — None in a position
        whose field is not set, and None in every position when
        the key does not exist, Redis HMGET. Raises TypeError
        when the value is a plain string: an HMGET reads a
        hash, not bytes, so a string key is WRONGTYPE, like an
        hget on a plain string. Pure read: no log entry, no
        state change. A field repeated in one call is answered
        once per occurrence, at its value each time — the reply
        never shifts after a miss or a repeat, like an mget."""
        value = self._data.get(key)
        if value is None:
            return [None] * len(fields)
        if not is_hash(value):
            raise TypeError(
                f"hmget failed: value of {key!r} is not a hash")
        stored = _hash_fields(value)
        return [stored.get(f) for f in fields]

    def hscan(self, key: str, cursor: int = 0,
              match: str | None = None, count: int = 10
              ) -> tuple[int, list[list[str]]]:
        """One page of the fields in the hash at ``key`` — the
        next cursor and the [field, value] pairs on this page,
        Redis HSCAN. The cursor is an offset into the sorted
        field list: start at 0, pass each reply's cursor back,
        and stop when a reply answers cursor 0 — the iteration
        is done. ``count`` is how many fields one call examines
        (a hint, like Redis's COUNT — a page examines at most
        that many fields, matching or not, so a selective MATCH
        can answer a page with no pairs at all and a cursor
        still to go); ``match`` is a glob pattern — ``*``,
        ``?``, ``[abc]`` — applied to field names with
        fnmatch, and None matches everything. A missing key
        answers (0, []), and a cursor past the end finishes
        the scan with (0, []). Raises TypeError when the value
        is a plain string: an HSCAN reads a hash, not bytes, so
        a string key is WRONGTYPE, like an hkeys on a plain
        string. Raises ValueError for a bad cursor or count: a
        cursor must be a non-negative integer (a bool is not
        one) and a count an integer from 1 to 1000 — the same
        cap as an hmget batch, for the same reason, so one
        reply never carries an unbounded page. Pure read: no
        log entry, no state change. The pairs come back in
        sorted field order, so the pages together rebuild the
        map in order — and each page is a read off the applied
        state machine exactly like an hget, but the scan as a
        whole is not a snapshot: a field written or deleted
        between pages can be missed, or appear in a later page
        if it sorts ahead of the cursor, like the keys scan."""
        if (not isinstance(cursor, int) or isinstance(cursor, bool)
                or cursor < 0):
            raise ValueError(
                "hscan cursor must be a non-negative integer")
        if (not isinstance(count, int) or isinstance(count, bool)
                or count < 1 or count > 1000):
            raise ValueError(
                "hscan count must be an integer between 1 and 1000")
        if match is not None and not isinstance(match, str):
            raise ValueError("hscan match must be a string")
        value = self._data.get(key)
        if value is None:
            return 0, []
        if not is_hash(value):
            raise TypeError(
                f"hscan failed: value of {key!r} is not a hash")
        fields = _hash_fields(value)
        names = sorted(fields)
        if cursor >= len(names):
            return 0, []
        pairs: list[list[str]] = []
        i = cursor
        examined = 0
        while i < len(names) and examined < count:
            name = names[i]
            examined += 1
            i += 1
            if match is None or fnmatch.fnmatchcase(name, match):
                pairs.append([name, fields[name]])
        return (0 if i >= len(names) else i), pairs

    def getbit(self, key: str, offset: int) -> int:
        """The bit at ``offset`` in the string value at ``key``,
        Redis GETBIT: bit 0 is the most significant bit of the
        first byte, bit 7 the least significant, bit 8 the most
        significant bit of the second byte, and so on. A missing
        key holds no bits, so any offset of it is 0, and an
        offset past the end of the value is 0 too. Raises
        TypeError when the value is not a byte string: every
        value this store holds is a string, and a bit op reads
        it as bytes — one byte per character, latin-1 — so a
        value holding a character above U+00FF has no byte form
        to read a bit from. Pure read: no log entry, no state
        change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not isinstance(value, str):
            raise TypeError(
                f"getbit failed: value of {key!r} is not a byte string")
        try:
            raw = value.encode("latin-1")
        except UnicodeEncodeError:
            raise TypeError(
                f"getbit failed: value of {key!r} is not a byte string")
        byte_index = offset // 8
        if byte_index >= len(raw):
            return 0
        return (raw[byte_index] >> (7 - offset % 8)) & 1

    def bitcount(self, key: str, start: int | None = None,
                 end: int | None = None,
                 mode: str = "BYTE") -> int:
        """The number of bits set to 1 in the string value at
        ``key``, Redis BITCOUNT: a missing key holds no bits, so
        it counts 0, and an empty value counts 0 too. With no
        range the whole value is counted; with ``start`` and
        ``end`` only that slice is — in BYTE mode the indexes
        name bytes, in BIT mode they name bits, bit 0 the most
        significant bit of the first byte, exactly like getbit's
        numbering. A negative index counts back from the end of
        the value (or of its bits), and an index past either end
        is clamped, like a getrange — so a range with start past
        end counts 0 rather than raising. Raises TypeError when
        the value is not a byte string, like getbit, and
        ValueError for a bad ``mode`` or a non-integer bound:
        a bool is not an integer, and only BYTE and BIT are
        modes. Pure read: no log entry, no state change."""
        if mode not in ("BYTE", "BIT"):
            raise ValueError(
                "bitcount mode must be BYTE or BIT")
        for name, bound in (("start", start), ("end", end)):
            if (bound is not None
                    and (not isinstance(bound, int)
                         or isinstance(bound, bool))):
                raise ValueError(
                    f"bitcount {name} must be an integer")
        value = self._data.get(key)
        if value is None:
            return 0
        if not isinstance(value, str):
            raise TypeError(
                f"bitcount failed: value of {key!r} is not a byte "
                "string")
        try:
            raw = value.encode("latin-1")
        except UnicodeEncodeError:
            raise TypeError(
                f"bitcount failed: value of {key!r} is not a byte "
                "string")
        # Redis's getRange normalization, in bytes or in bits:
        # a negative bound counts back from the end, a bound
        # still past either end after that is clamped to the
        # edge, and a start past the end counts 0.
        total = len(raw) if mode == "BYTE" else len(raw) * 8
        if start is None:
            start = 0
        if end is None:
            end = total - 1
        if start < 0:
            start += total
        if end < 0:
            end += total
        if start < 0:
            start = 0
        if end < 0:
            end = 0
        if end >= total:
            end = total - 1
        if start > end or total == 0:
            return 0
        if mode == "BYTE":
            return sum(b.bit_count() for b in raw[start:end + 1])
        # BIT mode: count the bits from ``start`` to ``end``
        # inclusive — bit 0 the most significant bit of the
        # first byte — so a range inside one byte masks just
        # those bits, and a range across bytes counts the two
        # partial edges plus every whole byte between them.
        count = 0
        first = start // 8
        last = end // 8
        for i in range(first, last + 1):
            low = start % 8 if i == first else 0
            high = end % 8 if i == last else 7
            mask = ((0xFF >> low) & (0xFF << (7 - high))) & 0xFF
            count += (raw[i] & mask).bit_count()
        return count

    def geodist(self, key: str, member1: str, member2: str,
                unit: str = "m") -> float | None:
        """The distance between two members of the geo set at
        ``key``, Redis GEODIST: None when the key does not exist
        or either member is not in the set, like Redis answering
        nil — and the distance itself in ``unit`` (``m`` by
        default, or ``km``, ``mi``, ``ft``), the haversine over
        the stored coordinates divided by the unit's metres, so
        every unit agrees on the same underlying distance. Raises
        TypeError when the value is not a geo set, like pfcount
        on a plain string, and ValueError for a bad ``unit``: a
        string that is not one of the four, matched
        case-insensitively before it is served, so every node
        measures in the same unit. Pure read: no log entry, no
        state change."""
        if not isinstance(unit, str) or unit.lower() not in GEO_UNIT_METRES:
            raise ValueError(
                "geodist unit must be m, km, mi, or ft")
        value = self._data.get(key)
        if value is None:
            return None
        if not is_geo(value):
            raise TypeError(
                f"geodist failed: value of {key!r} is not a geo set")
        members = _geo_members(value)
        if member1 not in members or member2 not in members:
            return None
        lon1, lat1 = members[member1]
        lon2, lat2 = members[member2]
        metres = geo_distance(lon1, lat1, lon2, lat2)
        return metres / GEO_UNIT_METRES[unit.lower()]

    def zscore(self, key: str, member: str) -> float | None:
        """The score of ``member`` in the sorted set at ``key``,
        Redis ZSCORE: None when the key does not exist or the
        member is not in the set, like Redis answering nil.
        Raises TypeError when the value is not a sorted set, like
        pfcount on a plain string. Pure read: no log entry, no
        state change."""
        value = self._data.get(key)
        if value is None:
            return None
        if not is_zset(value):
            raise TypeError(
                f"zscore failed: value of {key!r} is not a "
                "sorted set")
        return _zset_members(value).get(member)

    def zcard(self, key: str) -> int:
        """The number of members in the sorted set at ``key`` — 0
        when the key does not exist, Redis ZCARD. Raises
        TypeError when the value is not a sorted set, like zscore
        on a plain string. Pure read: no log entry, no state
        change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_zset(value):
            raise TypeError(
                f"zcard failed: value of {key!r} is not a "
                "sorted set")
        return len(_zset_members(value))

    def zrange(self, key: str, start=0, stop=-1,
               withscores: bool = False, by: str = "RANK",
               rev: bool = False, offset: int | None = None,
               count: int | None = None) -> list:
        """The members of the sorted set at ``key`` in a range,
        Redis's unified ZRANGE: by rank by default (``start`` /
        ``stop`` are indexes into score order — score first,
        member name second, so ties break lexicographically —
        negative counting back from the end, out-of-range bounds
        clamped, like a getrange), by score with ``by="SCORE"``
        (``start`` / ``stop`` are score bounds, numbers or Redis
        bound strings: "-inf" / "+inf" for the ends, "(N" for an
        exclusive bound, like a zrangebyscore), or by lex with
        ``by="LEX"`` (``start`` / ``stop`` are Redis lex bound
        strings: "-" / "+" for the ends, "[name" inclusive,
        "(name" exclusive, like a zrangebylex; ``by`` also
        accepts the Redis spellings "BYSCORE" / "BYLEX", any
        case). ``rev`` reads the range in reverse order —
        highest score first by rank or score, highest name
        first by lex — and, like Redis, swaps which bound is
        which: with ``rev`` a score range rides (max, min) and
        a lex range ("+", "-") ends first, while a rank range
        indexes into the reversed order, exactly like a
        zrevrange. ``offset`` / ``count`` are Redis's LIMIT,
        counted into the selected members in the order they are
        read (so a REV LIMIT takes the highest first): a
        negative offset counts as 0, a negative count means no
        cap, and LIMIT is only legal by score or lex, like
        Redis. With ``withscores`` each member rides along with
        its score as a [member, score] pair — legal by rank or
        score, never by lex, like Redis. A missing key holds no
        members, so any range of it is [], and a range matching
        nothing is [] rather than an error. Raises TypeError
        when the value is not a sorted set, like zscore on a
        plain string, and ValueError for a bad ``by``, a
        non-bool ``rev`` / ``withscores``, a bad bound, a bad
        limit, LIMIT by rank, or WITHSCORES by lex — all
        checked before the key is looked up, so a bad range is
        an error even on a missing key, like a zrangebyscore.
        Pure read: no log entry, no state change."""
        if not isinstance(by, str) or by.upper() not in (
                "RANK", "SCORE", "LEX", "BYSCORE", "BYLEX"):
            raise ValueError(
                "zrange by must be RANK, SCORE, or LEX")
        by = {"BYSCORE": "SCORE", "BYLEX": "LEX"}.get(
            by.upper(), by.upper())
        if not isinstance(rev, bool):
            raise ValueError("zrange rev must be a bool")
        if not isinstance(withscores, bool):
            raise ValueError("zrange withscores must be a bool")
        if offset is not None and (
                not isinstance(offset, int)
                or isinstance(offset, bool)):
            raise ValueError("zrange offset must be an integer")
        if count is not None and (
                not isinstance(count, int)
                or isinstance(count, bool)):
            raise ValueError("zrange count must be an integer")
        if by == "RANK" and (offset is not None
                             or count is not None):
            raise ValueError(
                "zrange LIMIT is only valid with BYSCORE or "
                "BYLEX")
        if by == "LEX" and withscores:
            raise ValueError(
                "zrange WITHSCORES is not valid with BYLEX")
        if by == "RANK":
            if (not isinstance(start, int)
                    or isinstance(start, bool)
                    or not isinstance(stop, int)
                    or isinstance(stop, bool)):
                raise ValueError(
                    "zrange start and stop must be integers")
        elif by == "SCORE":
            # Redis order: (min, max), or (max, min) with REV.
            low_raw, high_raw = ((stop, start) if rev
                                 else (start, stop))
            low, low_exclusive = _parse_zscore_bound(low_raw)
            high, high_exclusive = _parse_zscore_bound(high_raw)
        else:
            low_raw, high_raw = ((stop, start) if rev
                                 else (start, stop))
            low, low_exclusive = _parse_zlex_bound(low_raw)
            high, high_exclusive = _parse_zlex_bound(high_raw)
        value = self._data.get(key)
        if value is None:
            return []
        if not is_zset(value):
            raise TypeError(
                f"zrange failed: value of {key!r} is not a "
                "sorted set")
        members = _zset_members(value)
        if by == "LEX":
            names = _zset_in_lex_range(
                sorted(members), low, low_exclusive,
                high, high_exclusive)
            if rev:
                names.reverse()
            page_names = self._zrange_limit(names, offset, count)
            return page_names
        ordered = _zset_ordered(members)
        if by == "SCORE":
            selected = _zset_in_score_range(
                ordered, low, low_exclusive,
                high, high_exclusive)
            if rev:
                selected.reverse()
            page = self._zrange_limit(selected, offset, count)
        else:
            if rev:
                ordered.reverse()
            n = len(ordered)
            lo, hi = start, stop
            if lo < 0:
                lo += n
            if hi < 0:
                hi += n
            if lo < 0:
                lo = 0
            if hi < 0:
                hi = 0
            if hi >= n:
                hi = n - 1
            if lo > hi or n == 0:
                return []
            page = ordered[lo:hi + 1]
        if withscores:
            return [[member, score] for member, score in page]
        return [member for member, _ in page]

    @staticmethod
    def _zrange_limit(selected: list, offset: int | None,
                      count: int | None) -> list:
        """One LIMIT page of ``selected``: ``offset`` counts
        into it (None or negative counts as 0) and ``count``
        caps it (None or negative means no cap), like a
        zrangebyscore LIMIT."""
        start = 0 if offset is None or offset < 0 else offset
        if count is None or count < 0:
            return selected[start:]
        return selected[start:start + count]

    def zrank(self, key: str, member: str,
              withscore: bool = False) -> int | list | None:
        """The 0-based rank of ``member`` in the sorted set at
        ``key``, in score order — score first, member name
        second, so ties break lexicographically — Redis ZRANK:
        None when the key does not exist or the member is not in
        the set, like Redis answering nil. With ``withscore``
        (Redis's WITHSCORE) a present member answers the
        [rank, score] pair instead, so one read carries both;
        a missing key or member is still None, never a pair
        with a hole in it, like Redis. Raises TypeError when
        the value is not a sorted set, like zscore on a plain
        string, and ValueError for a non-bool ``withscore`` —
        checked before the key is looked up, so a bad option is
        an error even on a missing key, like a zrange. Pure
        read: no log entry, no state change."""
        return self._zrank(key, member, rev=False,
                           withscore=withscore)

    def zrevrank(self, key: str, member: str,
                 withscore: bool = False) -> int | list | None:
        """The 0-based rank of ``member`` in the sorted set at
        ``key``, in reverse score order — highest score first,
        ties broken by member name in reverse lexicographic
        order, so the highest-scored member ranks 0 — Redis
        ZREVRANK: None when the key does not exist or the
        member is not in the set, like Redis answering nil.
        With ``withscore`` (Redis's WITHSCORE) a present member
        answers the [rank, score] pair instead; a missing key
        or member is still None. Raises TypeError when the
        value is not a sorted set, like zrank on a plain
        string, and ValueError for a non-bool ``withscore``,
        checked before the lookup. Pure read: no log entry, no
        state change."""
        return self._zrank(key, member, rev=True,
                           withscore=withscore)

    def _zrank(self, key: str, member: str, rev: bool,
               withscore: bool) -> int | list | None:
        """One member's rank in score order (``rev`` for reverse
        score order), the shared body of zrank / zrevrank: the
        rank alone, the [rank, score] pair with ``withscore``,
        or None when the key or the member is missing."""
        op = "zrevrank" if rev else "zrank"
        if not isinstance(withscore, bool):
            raise ValueError(f"{op} withscore must be a bool")
        value = self._data.get(key)
        if value is None:
            return None
        if not is_zset(value):
            raise TypeError(
                f"{op} failed: value of {key!r} is not a "
                "sorted set")
        ordered = _zset_ordered(_zset_members(value))
        if rev:
            ordered.reverse()
        for rank, (name, score) in enumerate(ordered):
            if name == member:
                return [rank, score] if withscore else rank
        return None

    def zrevrange(self, key: str, start: int, stop: int,
                  withscores: bool = False) -> list:
        """The members of the sorted set at ``key`` from ``start``
        to ``stop`` inclusive, in reverse score order — highest
        score first, ties broken by member name in reverse
        lexicographic order — Redis ZREVRANGE. A negative index
        counts back from the end of the reversed set (-1 is the
        lowest-scored member), and an index past either end is
        clamped to the set — so a range past the end, or with
        start past stop, is [] rather than an error, like a
        zrange with start past stop. A missing key holds no
        members, so any range of it is []. With ``withscores``
        each member rides along with its score as a [member,
        score] pair, like zrange's WITHSCORES. Raises TypeError
        when the value is not a sorted set, like zrange on a
        plain string, and ValueError for a bad bound: both must
        be integers (a bool is not one) — the bounds are checked
        before the key is looked up, so a bad bound is an error
        even on a missing key, like zrange. Pure read: no log
        entry, no state change."""
        if (not isinstance(start, int) or isinstance(start, bool)
                or not isinstance(stop, int)
                or isinstance(stop, bool)):
            raise ValueError(
                "zrevrange start and stop must be integers")
        value = self._data.get(key)
        if value is None:
            return []
        if not is_zset(value):
            raise TypeError(
                f"zrevrange failed: value of {key!r} is not a "
                "sorted set")
        ordered = list(reversed(_zset_ordered(_zset_members(value))))
        n = len(ordered)
        if start < 0:
            start += n
        if stop < 0:
            stop += n
        if start < 0:
            start = 0
        if stop < 0:
            stop = 0
        if stop >= n:
            stop = n - 1
        if start > stop or n == 0:
            return []
        page = ordered[start:stop + 1]
        if withscores:
            return [[member, score] for member, score in page]
        return [member for member, _ in page]

    def zrangebyscore(self, key: str, min_score, max_score,
                      withscores: bool = False, offset: int = 0,
                      count: int | None = None) -> list:
        """The members of the sorted set at ``key`` whose scores
        fall in [``min_score``, ``max_score``], in score order —
        score first, member name second, so ties break
        lexicographically — Redis ZRANGEBYSCORE. The bounds are
        numbers or Redis bound strings: "-inf" / "+inf" for the
        ends, "(N" for an exclusive bound just past N. With
        ``withscores`` each member rides along with its score as
        a [member, score] pair, like zrange's WITHSCORES. The
        LIMIT rides as ``offset`` / ``count``: ``offset`` counts
        into the matching members, a negative one counts as 0,
        and a negative ``count`` means no cap, like Redis — a
        missing key holds no members, so any range of it is [].
        Raises TypeError when the value is not a sorted set,
        like zrange on a plain string, and ValueError for a bad
        bound, a bad limit, or a non-bool withscores — all
        checked before the key is looked up, so a bad bound is
        an error even on a missing key, like zrange. Pure read:
        no log entry, no state change."""
        low, low_exclusive = _parse_zscore_bound(min_score)
        high, high_exclusive = _parse_zscore_bound(max_score)
        if (not isinstance(offset, int) or isinstance(offset, bool)):
            raise ValueError(
                "zrangebyscore offset must be an integer")
        if (count is not None
                and (not isinstance(count, int)
                     or isinstance(count, bool))):
            raise ValueError(
                "zrangebyscore count must be an integer")
        if not isinstance(withscores, bool):
            raise ValueError(
                "zrangebyscore withscores must be a bool")
        value = self._data.get(key)
        if value is None:
            return []
        if not is_zset(value):
            raise TypeError(
                f"zrangebyscore failed: value of {key!r} is not a "
                "sorted set")
        in_range = _zset_in_score_range(
            _zset_ordered(_zset_members(value)),
            low, low_exclusive, high, high_exclusive)
        if offset < 0:
            offset = 0
        if count is not None and count < 0:
            count = None
        page = (in_range[offset:] if count is None
                else in_range[offset:offset + count])
        if withscores:
            return [[member, score] for member, score in page]
        return [member for member, _ in page]

    def zrevrangebyscore(self, key: str, max_score, min_score,
                         withscores: bool = False, offset: int = 0,
                         count: int | None = None) -> list:
        """The members of the sorted set at ``key`` whose scores
        fall in [``min_score``, ``max_score``], in reverse score
        order — highest score first, ties broken by member name
        in reverse lexicographic order — Redis
        ZREVRANGEBYSCORE. The bounds ride max first, like
        Redis's argument order, and parse the same way as
        zrangebyscore's: "-inf" / "+inf" for the ends, "(N" for
        an exclusive bound. With ``withscores`` each member
        rides along with its score as a [member, score] pair,
        and the LIMIT rides as ``offset`` / ``count`` with the
        same rules as zrangebyscore — a negative offset counts
        as 0, a negative count means no cap — counted into the
        reversed order, so the first page is the highest-scored
        members. A missing key holds no members, so any range
        of it is []. Raises TypeError when the value is not a
        sorted set, like zrevrange on a plain string, and
        ValueError for a bad bound, a bad limit, or a non-bool
        withscores — all checked before the key is looked up,
        like zrangebyscore. Pure read: no log entry, no state
        change."""
        high, high_exclusive = _parse_zscore_bound(max_score)
        low, low_exclusive = _parse_zscore_bound(min_score)
        if (not isinstance(offset, int) or isinstance(offset, bool)):
            raise ValueError(
                "zrevrangebyscore offset must be an integer")
        if (count is not None
                and (not isinstance(count, int)
                     or isinstance(count, bool))):
            raise ValueError(
                "zrevrangebyscore count must be an integer")
        if not isinstance(withscores, bool):
            raise ValueError(
                "zrevrangebyscore withscores must be a bool")
        value = self._data.get(key)
        if value is None:
            return []
        if not is_zset(value):
            raise TypeError(
                f"zrevrangebyscore failed: value of {key!r} is "
                "not a sorted set")
        in_range = _zset_in_score_range(
            _zset_ordered(_zset_members(value)),
            low, low_exclusive, high, high_exclusive)
        in_range.reverse()
        if offset < 0:
            offset = 0
        if count is not None and count < 0:
            count = None
        page = (in_range[offset:] if count is None
                else in_range[offset:offset + count])
        if withscores:
            return [[member, score] for member, score in page]
        return [member for member, _ in page]

    def zcount(self, key: str, min_score, max_score) -> int:
        """The number of members of the sorted set at ``key``
        whose scores fall in [``min_score``, ``max_score``],
        Redis ZCOUNT: 0 when the key does not exist, and 0 when
        the range matches nothing. The bounds parse the same way
        as zrangebyscore's — "-inf" / "+inf" for the ends, "(N"
        for an exclusive bound just past N. Raises TypeError
        when the value is not a sorted set, like zcard on a
        plain string, and ValueError for a bad bound — checked
        before the key is looked up, so a bad bound is an error
        even on a missing key, like zrangebyscore. Pure read: no
        log entry, no state change."""
        low, low_exclusive = _parse_zscore_bound(min_score)
        high, high_exclusive = _parse_zscore_bound(max_score)
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_zset(value):
            raise TypeError(
                f"zcount failed: value of {key!r} is not a "
                "sorted set")
        return len(_zset_in_score_range(
            _zset_ordered(_zset_members(value)),
            low, low_exclusive, high, high_exclusive))

    def zmscore(self, key: str, members: list[str]
                ) -> list[float | None]:
        """The scores of ``members`` in the sorted set at ``key``,
        aligned with the requested order — None in a position
        whose member is not in the set, and None in every
        position when the key does not exist, Redis ZMSCORE. A
        member repeated in one call is answered once per
        occurrence, at its score each time — the reply never
        shifts after a miss or a repeat, like an hmget. Raises
        TypeError when the value is not a sorted set, like
        zscore on a plain string, and ValueError for a bad
        member list — not a list, empty, longer than
        ZMSCORE_MAX_MEMBERS, or holding a non-string — checked
        before the key is looked up, so a bad list is an error
        even on a missing key, like zrangebyscore. Pure read:
        no log entry, no state change."""
        if (not isinstance(members, list) or not members
                or len(members) > ZMSCORE_MAX_MEMBERS
                or any(not isinstance(m, str) for m in members)):
            raise ValueError(
                "zmscore members must be a list of 1 to "
                f"{ZMSCORE_MAX_MEMBERS} strings")
        value = self._data.get(key)
        if value is None:
            return [None] * len(members)
        if not is_zset(value):
            raise TypeError(
                f"zmscore failed: value of {key!r} is not a "
                "sorted set")
        stored = _zset_members(value)
        return [stored.get(m) for m in members]

    def zdiff(self, keys: list[str],
              withscores: bool = False) -> list:
        """The members of the first sorted set held by no later
        source, with their scores from the first source exactly
        as they stood — there are no weights or aggregate to
        combine, unlike a zunion — Redis ZDIFF, in the same
        score order zrange reads members in: score first,
        member name second, so ties break lexicographically. A
        missing source counts as an empty set, so a difference
        against one keeps the first set whole, and one source
        alone is the set itself. With ``withscores`` each member
        rides along with its score as a [member, score] pair,
        like zrange's WITHSCORES, instead of a bare member.
        Raises TypeError when a source value is not a sorted
        set, like zrange on a plain string, and ValueError for
        a bad key list — not a list, empty, longer than
        ZUNIONSTORE_MAX_KEYS, or holding a non-string — checked
        before any source is looked up, so a bad list is an
        error even when every source is missing, like zmscore.
        Pure read: no log entry, no state change."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > ZUNIONSTORE_MAX_KEYS
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError(
                "zdiff keys must be a list of 1 to "
                f"{ZUNIONSTORE_MAX_KEYS} strings")
        sources: list[dict[str, float]] = []
        for source in keys:
            current = self._data.get(source)
            if current is None:
                sources.append({})
                continue
            if not is_zset(current):
                raise TypeError(
                    f"zdiff failed: value of {source!r} is not "
                    "a sorted set")
            sources.append(_zset_members(current))
        rest = sources[1:]
        result = {member: score
                  for member, score in sources[0].items()
                  if all(member not in other for other in rest)}
        ordered = _zset_ordered(result)
        if withscores:
            return [[member, score] for member, score in ordered]
        return [member for member, _ in ordered]

    def zunion(self, keys: list[str],
               weights: list[float] | None = None,
               aggregate: str = "SUM",
               withscores: bool = False) -> list:
        """The union of several sorted sets — Redis ZUNION, the
        read-only counterpart of zunionstore. See _zcombine."""
        return self._zcombine("zunion", keys, weights, aggregate,
                              withscores)

    def zinter(self, keys: list[str],
               weights: list[float] | None = None,
               aggregate: str = "SUM",
               withscores: bool = False) -> list:
        """The intersection of several sorted sets — Redis
        ZINTER, the read-only counterpart of zinterstore. See
        _zcombine."""
        return self._zcombine("zinter", keys, weights, aggregate,
                              withscores)

    def zintercard(self, keys: list[str],
                   limit: int = 0) -> int:
        """The cardinality of the intersection of several sorted
        sets — Redis ZINTERCARD, the counting counterpart of
        zinter: how many members are present in every source,
        without returning them or combining any scores, so there
        are no weights or aggregate. ``limit`` caps the count:
        counting stops as soon as it reaches a positive limit
        and answers the limit, so an answer equal to the limit
        means "at least limit", while one below it is exact;
        0 (the default) means no limit, exactly as Redis. A
        missing source counts as an empty set, so an
        intersection with one is 0, and one source alone answers
        its own cardinality (capped by the limit). Counting
        walks the smallest source and probes the rest, so a
        small set against large ones stays cheap. Raises
        TypeError when a source value is not a sorted set, like
        zinter on a plain string — every source is checked, even
        one after an empty source — and ValueError for a bad key
        list (not a list, empty, longer than
        ZUNIONSTORE_MAX_KEYS, or holding a non-string) or a bad
        limit (not an integer, a bool, or negative), checked
        before any source is looked up, so they error even when
        every source is missing, like zinter. Pure read: no log
        entry, no state change."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > ZUNIONSTORE_MAX_KEYS
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError(
                "zintercard keys must be a list of 1 to "
                f"{ZUNIONSTORE_MAX_KEYS} strings")
        if (not isinstance(limit, int) or isinstance(limit, bool)
                or limit < 0):
            raise ValueError(
                "zintercard limit must be a non-negative integer "
                "(0 means no limit)")
        sources: list[dict[str, float]] = []
        for source in keys:
            current = self._data.get(source)
            if current is None:
                sources.append({})
                continue
            if not is_zset(current):
                raise TypeError(
                    f"zintercard failed: value of {source!r} is "
                    "not a sorted set")
            sources.append(_zset_members(current))
        smallest = min(sources, key=len)
        rest = [members for members in sources
                if members is not smallest]
        count = 0
        for member in smallest:
            if all(member in other for other in rest):
                count += 1
                if limit and count >= limit:
                    return count
        return count

    def _zcombine(self, op: str, keys: list[str],
                  weights: list[float] | None,
                  aggregate: str, withscores: bool) -> list:
        """Combine several sorted sets without storing the
        result, Redis ZUNION / ZINTER: every source contributes
        its members with scores multiplied by its weight (1 when
        no weights are given), and a member present in several
        sources combines by ``aggregate`` — SUM by default, or
        MIN / MAX, matched case-insensitively, exactly as
        zunionstore / zinterstore combine. A union keeps a member
        present in any source (its aggregate runs over the
        sources that hold it); an intersection only one present
        in every source. A missing source counts as an empty
        set, so a union with one keeps the other sets whole and
        an intersection with one is empty; one source alone is
        that set with its scores weighted. Members come back in
        the score order zrange reads, ties lexicographic, or as
        [member, score] pairs with ``withscores``. Raises
        TypeError when a source is not a sorted set, and
        ValueError for a bad key list (not a list, empty, longer
        than ZUNIONSTORE_MAX_KEYS, or holding a non-string), bad
        weights (not one finite number per key; a bool is not
        one), a bad aggregate, a non-bool withscores — all
        checked before any source is looked up, so they error
        even when every source is missing — or a combined score
        that would not be finite, like a zunionstore overflow.
        Pure read: no log entry, no state change."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > ZUNIONSTORE_MAX_KEYS
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError(
                f"{op} keys must be a list of 1 to "
                f"{ZUNIONSTORE_MAX_KEYS} strings")
        if weights is None:
            weights = [1.0] * len(keys)
        elif (not isinstance(weights, list)
              or len(weights) != len(keys)
              or any(not isinstance(w, (int, float))
                     or isinstance(w, bool)
                     or not math.isfinite(w) for w in weights)):
            raise ValueError(
                f"{op} weights must be a list of one finite "
                "weight per key")
        weights = [float(w) for w in weights]
        if (not isinstance(aggregate, str)
                or aggregate.upper() not in ("SUM", "MIN", "MAX")):
            raise ValueError(
                f"{op} aggregate must be SUM, MIN, or MAX")
        aggregate = aggregate.upper()
        if not isinstance(withscores, bool):
            raise ValueError(f"{op} withscores must be a bool")
        sources: list[dict[str, float]] = []
        for source in keys:
            current = self._data.get(source)
            if current is None:
                sources.append({})
                continue
            if not is_zset(current):
                raise TypeError(
                    f"{op} failed: value of {source!r} is not "
                    "a sorted set")
            sources.append(_zset_members(current))
        combined: dict[str, float] = {}
        if op == "zunion":
            for members, weight in zip(sources, weights):
                for member, score in members.items():
                    weighted = score * weight
                    if member in combined:
                        if aggregate == "SUM":
                            combined[member] += weighted
                        elif aggregate == "MIN":
                            combined[member] = min(
                                combined[member], weighted)
                        else:
                            combined[member] = max(
                                combined[member], weighted)
                    else:
                        combined[member] = weighted
        else:
            for member in sources[0]:
                weighted = [members[member] * weight
                            for members, weight
                            in zip(sources, weights)
                            if member in members]
                if len(weighted) != len(sources):
                    continue
                if aggregate == "SUM":
                    combined[member] = sum(weighted)
                elif aggregate == "MIN":
                    combined[member] = min(weighted)
                else:
                    combined[member] = max(weighted)
        if any(not math.isfinite(score)
               for score in combined.values()):
            raise ValueError(
                f"{op} failed: combined score is not finite")
        ordered = _zset_ordered(combined)
        if withscores:
            return [[member, score] for member, score in ordered]
        return [member for member, _ in ordered]

    def zrangebylex(self, key: str, min_name, max_name,
                    offset: int = 0,
                    count: int | None = None) -> list:
        """The members of the sorted set at ``key`` whose names
        fall in [``min_name``, ``max_name``], in lexicographic
        order, Redis ZRANGEBYLEX. The bounds are Redis bound
        strings: \"-\" / \"+\" for the ends, \"[name\" for an
        inclusive bound at that member, \"(name\" for an
        exclusive bound just past it. The LIMIT rides as
        ``offset`` / ``count``: ``offset`` counts into the
        matching members, a negative one counts as 0, and a
        negative ``count`` means no cap, like Redis — a missing
        key holds no members, so any range of it is []. Raises
        TypeError when the value is not a sorted set, like
        zrange on a plain string, and ValueError for a bad
        bound or a bad limit — all checked before the key is
        looked up, so a bad bound is an error even on a missing
        key, like zrangebyscore. Pure read: no log entry, no
        state change."""
        low, low_exclusive = _parse_zlex_bound(min_name)
        high, high_exclusive = _parse_zlex_bound(max_name)
        if (not isinstance(offset, int) or isinstance(offset, bool)):
            raise ValueError(
                "zrangebylex offset must be an integer")
        if (count is not None
                and (not isinstance(count, int)
                     or isinstance(count, bool))):
            raise ValueError(
                "zrangebylex count must be an integer")
        value = self._data.get(key)
        if value is None:
            return []
        if not is_zset(value):
            raise TypeError(
                f"zrangebylex failed: value of {key!r} is not a "
                "sorted set")
        in_range = _zset_in_lex_range(
            sorted(_zset_members(value)),
            low, low_exclusive, high, high_exclusive)
        if offset < 0:
            offset = 0
        if count is not None and count < 0:
            count = None
        return (in_range[offset:] if count is None
                else in_range[offset:offset + count])

    def zrevrangebylex(self, key: str, max_name, min_name,
                       offset: int = 0,
                       count: int | None = None) -> list:
        """The members of the sorted set at ``key`` whose names
        fall in [``min_name``, ``max_name``], in reverse
        lexicographic order, Redis ZREVRANGEBYLEX — the bounds
        ride max first, like Redis, so the call reads
        (``max_name``, ``min_name``). The bounds are the same
        Redis bound strings as zrangebylex's: \"-\" / \"+\" for
        the ends, \"[name\" for an inclusive bound at that
        member, \"(name\" for an exclusive bound just past it.
        The LIMIT rides as ``offset`` / ``count`` and counts
        into the matching members from the highest end — a
        negative offset counts as 0, and a negative ``count``
        means no cap, like zrangebylex. A missing key holds no
        members, so any range of it is []. Raises TypeError
        when the value is not a sorted set, like zrangebylex
        on a plain string, and ValueError for a bad bound or
        a bad limit — all checked before the key is looked up,
        so a bad bound is an error even on a missing key.
        Pure read: no log entry, no state change."""
        low, low_exclusive = _parse_zlex_bound(min_name)
        high, high_exclusive = _parse_zlex_bound(max_name)
        if (not isinstance(offset, int) or isinstance(offset, bool)):
            raise ValueError(
                "zrevrangebylex offset must be an integer")
        if (count is not None
                and (not isinstance(count, int)
                     or isinstance(count, bool))):
            raise ValueError(
                "zrevrangebylex count must be an integer")
        value = self._data.get(key)
        if value is None:
            return []
        if not is_zset(value):
            raise TypeError(
                f"zrevrangebylex failed: value of {key!r} is not a "
                "sorted set")
        in_range = _zset_in_lex_range(
            sorted(_zset_members(value)),
            low, low_exclusive, high, high_exclusive)
        in_range.reverse()
        if offset < 0:
            offset = 0
        if count is not None and count < 0:
            count = None
        return (in_range[offset:] if count is None
                else in_range[offset:offset + count])

    def zlexcount(self, key: str, min_name, max_name) -> int:
        """The number of members of the sorted set at ``key``
        whose names fall in [``min_name``, ``max_name``], Redis
        ZLEXCOUNT: 0 when the key does not exist, and 0 when
        the range matches nothing. The bounds are the same
        Redis bound strings as zrangebylex's: \"-\" / \"+\" for
        the ends, \"[name\" for an inclusive bound, \"(name\"
        for an exclusive bound just past it. Raises TypeError
        when the value is not a sorted set, like zcard on a
        plain string, and ValueError for a bad bound — checked
        before the key is looked up, so a bad bound is an error
        even on a missing key, like zrangebylex. Pure read: no
        log entry, no state change."""
        low, low_exclusive = _parse_zlex_bound(min_name)
        high, high_exclusive = _parse_zlex_bound(max_name)
        value = self._data.get(key)
        if value is None:
            return 0
        if not is_zset(value):
            raise TypeError(
                f"zlexcount failed: value of {key!r} is not a "
                "sorted set")
        return len(_zset_in_lex_range(
            sorted(_zset_members(value)),
            low, low_exclusive, high, high_exclusive))

    def zrandmember(self, key: str, count: int | None = None,
                    withscores: bool = False):
        """Random member(s) of the sorted set at ``key``, Redis
        ZRANDMEMBER. With no ``count`` one member is drawn at
        random — None when the key does not exist or the set is
        empty, like Redis answering nil. With a ``count`` a list
        is drawn: a positive count draws distinct members, at
        most the size of the set, so a count larger than the set
        returns every member once; a negative count draws
        ``-count`` members with replacement, so a member may
        appear more than once; 0 draws []. With ``withscores``
        each drawn member rides along with its score as a
        [member, score] pair, like zrange's WITHSCORES — and
        withscores needs a count, like Redis, so the pair form
        without one is a ValueError. A non-integer count (a
        bool is not one) is a ValueError too, checked before the
        key is looked up, so a bad count is an error even on a
        missing key. Raises TypeError when the value is not a
        sorted set, like zcard on a plain string. Pure read: no
        log entry, no state change — the draw happens at serve
        time off the applied state, so two identical calls may
        answer different members, exactly as in Redis, and a
        stale read served from a follower lease draws from the
        same committed state a get would have read."""
        if count is not None and (not isinstance(count, int)
                                  or isinstance(count, bool)):
            raise ValueError(
                "zrandmember count must be an integer")
        if withscores and count is None:
            raise ValueError(
                "zrandmember withscores needs a count")
        value = self._data.get(key)
        if value is None:
            return None if count is None else []
        if not is_zset(value):
            raise TypeError(
                f"zrandmember failed: value of {key!r} is not a "
                "sorted set")
        members = _zset_members(value)
        if count is None:
            if not members:
                return None
            return random.choice(list(members))
        if count == 0 or not members:
            return []
        names = list(members)
        if count > 0:
            drawn = random.sample(names, min(count, len(names)))
        else:
            drawn = random.choices(names, k=-count)
        if withscores:
            return [[name, members[name]] for name in drawn]
        return drawn

    def zscan(self, key: str, cursor: int = 0,
              match: str | None = None, count: int = 10
              ) -> tuple[int, list[list]]:
        """One page of the members in the sorted set at ``key`` —
        the next cursor and the [member, score] pairs on this
        page, Redis ZSCAN. The cursor is an offset into the
        members in score order — score first, member name
        second, the same order zrange reads them in, so the
        pages together rebuild the set in order: start at 0,
        pass each reply's cursor back, and stop when a reply
        answers cursor 0 — the iteration is done. ``count`` is
        how many members one call examines (a hint, like
        Redis's COUNT — a page examines at most that many
        members, matching or not, so a selective MATCH can
        answer a page with no pairs at all and a cursor still
        to go); ``match`` is a glob pattern — ``*``, ``?``,
        ``[abc]`` — applied to member names with fnmatch, and
        None matches everything. A missing key answers (0, []),
        and a cursor past the end finishes the scan with (0, []).
        Raises TypeError when the value is not a sorted set: a
        ZSCAN reads a sorted set, not bytes, so a string key is
        WRONGTYPE, like a zrange on a plain string. Raises
        ValueError for a bad cursor or count: a cursor must be a
        non-negative integer (a bool is not one) and a count an
        integer from 1 to 1000 — the same cap as an hscan, for
        the same reason, so one reply never carries an unbounded
        page. Pure read: no log entry, no state change. Each
        page is a read off the applied state machine exactly
        like a zrange, but the scan as a whole is not a
        snapshot: a member written or deleted between pages can
        be missed, or appear in a later page if it sorts ahead
        of the cursor, like the keys scan."""
        if (not isinstance(cursor, int) or isinstance(cursor, bool)
                or cursor < 0):
            raise ValueError(
                "zscan cursor must be a non-negative integer")
        if (not isinstance(count, int) or isinstance(count, bool)
                or count < 1 or count > 1000):
            raise ValueError(
                "zscan count must be an integer between 1 and 1000")
        if match is not None and not isinstance(match, str):
            raise ValueError("zscan match must be a string")
        value = self._data.get(key)
        if value is None:
            return 0, []
        if not is_zset(value):
            raise TypeError(
                f"zscan failed: value of {key!r} is not a sorted set")
        ordered = _zset_ordered(_zset_members(value))
        if cursor >= len(ordered):
            return 0, []
        pairs: list[list] = []
        i = cursor
        examined = 0
        while i < len(ordered) and examined < count:
            name, score = ordered[i]
            examined += 1
            i += 1
            if match is None or fnmatch.fnmatchcase(name, match):
                pairs.append([name, score])
        return (0 if i >= len(ordered) else i), pairs

    def strlen(self, key: str) -> int:
        """Length of the string value at ``key`` — 0 when the key
        does not exist, Redis STRLEN. Raises TypeError when the
        value is not a string: every value this store holds is a
        string, so only a hand-built state can do that, but the
        check keeps the read honest about what it measured
        instead of answering a length for something that has
        none. Pure read: no log entry, no state change."""
        value = self._data.get(key)
        if value is None:
            return 0
        if not isinstance(value, str):
            raise TypeError(
                f"strlen failed: value of {key!r} is not a string")
        return len(value)

    def exists(self, keys: list[str]) -> int:
        """How many of ``keys`` exist — Redis EXISTS. A key named
        twice counts twice when it exists, exactly as Redis
        counts it, so ``exists k k`` answers 2 for a present
        ``k``. Every value kind counts the same: a string, hash,
        sorted set, stream, geo set, or HyperLogLog key is
        present or it is not, and an empty string value is
        present — presence is membership in the keyspace, not
        truthiness of the value. Raises ValueError when ``keys``
        is not a list of 1-1000 strings — the same cap an mget
        batch carries, for the same reason: the keys ride in
        one frame, so an unbounded list would let one request
        grow without limit. Pure read: no log entry, no state
        change."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError("exists takes a list of 1-1000 keys")
        return sum(1 for k in keys if k in self._data)

    def dbsize(self) -> int:
        """How many keys the store holds — Redis DBSIZE. Every
        value kind counts the same (string, hash, list, sorted
        set, stream, geo set, HyperLogLog) and an empty string
        value counts, like ``exists``: this is the size of the
        keyspace, not a sum over value sizes, so a hash with a
        hundred fields is still one key. O(1) — the dict's own
        length, no scan of the keyspace the way a ``keys``
        enumeration walks it, and the same number INFO's
        keyspace section reports as ``keys=``. Pure read: no
        log entry, no state change, and no access noted on any
        key (counting the keyspace touches none of it). Keys
        whose deadline has passed are not special-cased here:
        log-entry expiry removes them at apply time and the
        read path purges wall-expired keys before counting
        (see ``_serve_read``), so the count a client sees
        never includes a key a ``get`` would call missing."""
        return len(self._data)

    def randomkey(self, rand: float | None = None) -> str | None:
        """One key picked uniformly from the keyspace, or None
        when the store is empty — Redis RANDOMKEY. The pick is
        a uniform index into the sorted key index (the same
        index ``scan`` / ``keys`` walk), so every key — every
        value kind alike, an empty string value included — is
        equally likely and the cost is O(1): no enumeration of
        the keyspace, no rejection sampling over a hash table
        the way Redis itself picks. ``rand`` (a [0, 1) draw)
        is injectable so tests are deterministic, like
        ``note_access``; production callers pass nothing and
        get ``random.random()``. A draw outside [0, 1) raises
        ValueError rather than silently clamping to an end
        key. Pure read: no log entry, no state change, and no
        access noted on the picked key (naming a key is not
        reading it, like ``scan``). Keys whose deadline has
        passed are not special-cased here: log-entry expiry
        removes them at apply time and the read path purges
        wall-expired keys before picking (see
        ``_serve_read``), so the key a client sees is never
        one a ``get`` would call missing."""
        if not self._keys:
            return None
        draw = random.random() if rand is None else rand
        if (not isinstance(draw, (int, float))
                or isinstance(draw, bool)
                or not 0.0 <= draw < 1.0):
            raise ValueError("randomkey rand must be in [0, 1)")
        return self._keys[int(draw * len(self._keys))]

    def scan(self, cursor: int = 0, match: str | None = None,
             count: int = 10, key_type: str | None = None
             ) -> tuple[int, list[str]]:
        """One page of the keyspace — the next cursor and the
        keys on this page, Redis SCAN. The cursor is an offset
        into the sorted key index (the same index the ``keys``
        enumeration walks): start at 0, pass each reply's
        cursor back, and stop when a reply answers cursor 0 —
        the iteration is done, and a cursor past the end
        finishes the scan with (0, []). ``count`` is how many
        keys one call examines (a hint, like Redis's COUNT — a
        page examines at most that many keys, matching or not,
        so a selective MATCH or TYPE can answer a page with no
        keys at all and a cursor still to go); ``match`` is a
        glob pattern — ``*``, ``?``, ``[abc]`` — applied to key
        names with fnmatch, and None matches everything;
        ``key_type`` keeps only keys whose ``key_type`` is that
        name (``string``, ``hash``, ``list``, ``set``,
        ``zset``, or ``stream`` — a geo set counts as ``zset``
        and a HyperLogLog as ``string``, exactly as TYPE
        answers), Redis's TYPE filter. Raises ValueError for a
        bad cursor, count, match, or type: a cursor must be a
        non-negative integer (a bool is not one), a count an
        integer from 1 to 1000 — the same cap as an hscan, for
        the same reason, so one reply never carries an
        unbounded page. Pure read: no log entry, no state
        change, and no access noted on any key (enumerating
        the keyspace is not reading each key in it). The keys
        come back in sorted order, so the pages together
        rebuild the keyspace in order — and each page is a
        read off the applied state machine exactly like a
        ``keys`` page, but the scan as a whole is not a
        snapshot: a key written or deleted between pages can
        be missed, or appear in a later page if it sorts ahead
        of the cursor, like the hscan walk. Unlike ``keys``
        (a prefix restriction with a resume key), SCAN is the
        glob-and-type cursor walk Redis clients already know;
        both ride the same sorted index, so a page costs
        O(count) examined keys, never a sort of the keyspace.
        """
        if (not isinstance(cursor, int) or isinstance(cursor, bool)
                or cursor < 0):
            raise ValueError(
                "scan cursor must be a non-negative integer")
        if (not isinstance(count, int) or isinstance(count, bool)
                or count < 1 or count > 1000):
            raise ValueError(
                "scan count must be an integer between 1 and 1000")
        if match is not None and not isinstance(match, str):
            raise ValueError("scan match must be a string")
        if key_type is not None and key_type not in (
                "string", "hash", "list", "set", "zset", "stream"):
            raise ValueError(
                "scan key_type must be one of string, hash, list, "
                "set, zset, stream")
        if cursor >= len(self._keys):
            return 0, []
        page: list[str] = []
        i = cursor
        examined = 0
        while i < len(self._keys) and examined < count:
            key = self._keys[i]
            examined += 1
            i += 1
            if match is not None and not fnmatch.fnmatchcase(
                    key, match):
                continue
            if key_type is not None and self.key_type(key) != key_type:
                continue
            page.append(key)
        return (0 if i >= len(self._keys) else i), page

    def all_keys(self) -> list[str]:
        """Every key in the store, sorted — the whole sorted
        index, uncapped, unlike the paged ``keys`` scan. The
        Raft layer reads it just before applying a ``flushdb``
        entry so it can fire one ``del`` watch event per key
        the flush removes, in sorted order, at that entry's
        index. Pure read: no log entry, no state change."""
        return list(self._keys)

    def flushdb(self) -> int:
        """Remove every key and answer how many went — Redis
        FLUSHDB. Values of every kind, both kinds of deadline
        (log-entry and wall-clock), the sorted index, and the
        local access metadata all clear together, so nothing
        outlives the key it belonged to: a key recreated after
        the flush starts with no deadline and a fresh access
        clock, never the flushed key's. O(n) in the keyspace
        it drops — there is no lazy/async form here, since
        the state machine must be empty at this entry's
        position on every replica. Called only from
        ``apply`` for a committed ``flushdb`` entry."""
        removed = len(self._data)
        self._data.clear()
        self._keys.clear()
        self._expiry.clear()
        self._wall_expiry.clear()
        self._access.clear()
        return removed

    def delete(self, keys: list[str]) -> int:
        """Remove the named keys and answer how many went —
        Redis DEL key [key ...] (v0.169.0). Values of every
        kind go, with both kinds of deadline, the
        sorted-index entry, and the local access metadata,
        so a key recreated after the delete inherits nothing
        from the removed one. A missing key is a no-op and a
        key named twice counts once (the second naming finds
        it already gone), as in Redis. Raises ValueError
        when ``keys`` is not a list of 1-1000 strings — the
        same cap an exists batch carries, so one log entry
        stays bounded. Called only from ``apply`` for a
        committed ``del`` entry."""
        return self._remove_named_keys(keys, "del")

    def unlink(self, keys: list[str]) -> int:
        """Remove the named keys and answer how many went —
        Redis UNLINK. Exactly ``delete``'s removal: unlike
        Redis there is no asynchronous reclamation, so the
        values drop synchronously at apply time on every
        replica — the observable semantics (the key is gone
        at this log position, the count is exact) are
        Redis's, the lazy-free performance trick is not
        claimed. Raises ValueError when ``keys`` is not a
        list of 1-1000 strings. Called only from ``apply``
        for a committed ``unlink`` entry."""
        return self._remove_named_keys(keys, "unlink")

    def _remove_named_keys(self, keys: list[str],
                           op: str) -> int:
        """The shared DEL / UNLINK removal (see ``delete``):
        every named key that exists goes, with both kinds
        of deadline, its sorted-index entry, and its local
        access metadata; a missing or repeated name removes
        nothing. ``op`` only names the command in the
        validation error."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError(
                f"{op} takes a list of 1-1000 keys")
        removed = 0
        for key in keys:
            if key in self._data:
                removed += 1
                del self._data[key]
                idx = bisect.bisect_left(self._keys, key)
                if idx < len(self._keys) and self._keys[idx] == key:
                    del self._keys[idx]
            self._expiry.pop(key, None)
            self._wall_expiry.pop(key, None)
            self._access.pop(key, None)
        return removed

    def touch(self, keys: list[str],
              now: float | None = None) -> int:
        """How many of ``keys`` exist and were touched — Redis
        TOUCH. A key named twice counts twice when it exists,
        exactly as Redis counts it (it walks the arguments and
        counts each hit), every value kind counts the same,
        and an empty string value is present, like ``exists``.
        Raises ValueError when ``keys`` is not a list of
        1-1000 strings — the same cap an exists batch carries,
        for the same reason.

        Beyond counting, a touch notes the access on each
        present key — Redis TOUCH updating the LRU clock, so
        OBJECT IDLETIME restarts from the touch and the LFU
        counter may rise (see ``note_access``). A key named
        twice is noted twice, like Redis walking the
        arguments. That is also why TOUCH is still a read,
        not a log write: Redis itself marks it readonly (the
        LRU update is local metadata, never replicated), and
        appending a Raft entry to record a touch would put a
        local clock into consensus at write cost. No log
        entry, no value or deadline change, no watch event —
        only the serving node's access metadata moves, so a
        touch served from a follower lease refreshes that
        follower's clock, not the leader's, exactly the
        locality Redis has. ``now`` (monotonic seconds) is
        injectable for tests."""
        if (not isinstance(keys, list) or not keys
                or len(keys) > 1000
                or any(not isinstance(k, str) for k in keys)):
            raise ValueError("touch takes a list of 1-1000 keys")
        stamp = time.monotonic() if now is None else now
        count = 0
        for key in keys:
            if key in self._data:
                count += 1
                self.note_access(key, now=stamp)
        return count

    # Redis's LFU constants: a new key's counter starts at
    # LFU_INIT_VAL so it is not evicted the instant it
    # arrives, grows with probability
    # 1 / ((counter - LFU_INIT_VAL) * lfu-log-factor + 1) per
    # access (default factor 10), and decays by one per
    # lfu-decay-time (default 1 minute) of idleness.
    _LFU_INIT_VAL = 5
    _LFU_LOG_FACTOR = 10
    _LFU_DECAY_SECONDS = 60.0

    def note_access(self, key: str,
                    now: float | None = None,
                    rand: float | None = None) -> bool:
        """Record one access to ``key`` in the local access
        metadata — the LRU/LFU clock update Redis performs
        on a lookup. Answers False, recording nothing, when
        the key does not exist: a miss has no object to
        stamp. A first noted access creates the entry with
        the LFU counter at its initial 5 (creation is not
        itself a counted hit, so a just-written key answers
        OBJECT FREQ 5, like Redis); a later access restamps
        the last-access time, decays the counter for whole
        idle minutes first, then raises it with Redis's
        logarithmic probability, capped at 255. ``now`` is
        monotonic seconds and ``rand`` the [0, 1) draw, both
        injectable so tests are deterministic; production
        callers pass neither. Local metadata only: no log
        entry, no value or deadline change, no watch event,
        and nothing another node can see."""
        if not isinstance(key, str) or key not in self._data:
            return False
        stamp = time.monotonic() if now is None else now
        entry = self._access.get(key)
        if entry is None:
            self._access[key] = [stamp, self._LFU_INIT_VAL,
                                 stamp]
            return True
        self._decay_access(entry, stamp)
        counter = entry[1]
        if counter < 255:
            base = max(0, counter - self._LFU_INIT_VAL)
            probability = 1.0 / (base * self._LFU_LOG_FACTOR
                                 + 1)
            draw = (self._access_rng.random() if rand is None
                    else rand)
            if draw < probability:
                entry[1] = counter + 1
        entry[0] = stamp
        return True

    def _decay_access(self, entry: list, now: float) -> None:
        """Decay one entry's LFU counter by one per whole
        idle minute since it was last decayed, floored at
        0 — Redis's lfu-decay-time, applied lazily when the
        key is next accessed or its frequency read, instead
        of by a background sampler. The decay stamp advances
        by whole periods only, so the fractional remainder
        is not lost."""
        periods = int((now - entry[2])
                      // self._LFU_DECAY_SECONDS)
        if periods > 0:
            entry[1] = max(0, entry[1] - periods)
            entry[2] += periods * self._LFU_DECAY_SECONDS

    def _access_entry(self, key: str,
                      now: float) -> list | None:
        """The access entry for a present key, creating it
        stamped ``now`` when none exists — a key that arrived
        without a noted access (a snapshot install restamps
        in ``load``, so this is the hand-built-state path)
        starts tracking at its first OBJECT query instead of
        answering for an access nobody recorded. None when
        the key does not exist, dropping any stale entry."""
        if not isinstance(key, str) or key not in self._data:
            if isinstance(key, str):
                self._access.pop(key, None)
            return None
        entry = self._access.get(key)
        if entry is None:
            entry = [now, self._LFU_INIT_VAL, now]
            self._access[key] = entry
        return entry

    def object_idletime(self, key: str,
                        now: float | None = None) -> int | None:
        """Whole seconds since ``key`` was last accessed on
        this node — Redis OBJECT IDLETIME. None when the
        key does not exist, Redis's nil. The query itself
        does not count as an access (Redis marks OBJECT
        notouch), so asking twice a second apart answers
        one more, not 0. The clock is this node's monotonic
        clock and the accesses are the ones this node noted
        — writes it applied and reads it served (GET/MGET,
        TOUCH, since v0.138.0 every typed read: HGET,
        LRANGE, ZRANGE, XREAD, ..., and since v0.140.0 the
        BY/GET pattern targets a SORT looked up) — so two
        nodes can
        honestly disagree, the way Redis replicas do. The
        notouch queries (OBJECT itself, TYPE, EXISTS, TTL,
        SCAN) note nothing, and neither does a read that
        answers an error or misses.
        Redis refuses IDLETIME under an LFU eviction policy
        (its metadata bits hold the counter instead); this
        store tracks both halves and has no policy, so it
        always answers. ``now`` is injectable for tests."""
        stamp = time.monotonic() if now is None else now
        entry = self._access_entry(key, stamp)
        if entry is None:
            return None
        return max(0, int(stamp - entry[0]))

    def object_freq(self, key: str,
                    now: float | None = None) -> int | None:
        """The LFU logarithmic access-frequency counter for
        ``key`` on this node — Redis OBJECT FREQ: 5 for a
        just-created key, rising ever more slowly with
        access (see ``note_access``), decaying one per idle
        minute, capped at 255. None when the key does not
        exist, Redis's nil. Like IDLETIME the query is not
        itself an access, though reading the counter applies
        any decay due, as Redis's sampler would have. Redis
        refuses FREQ unless an LFU eviction policy is
        selected; this store tracks the counter always and
        has no policy to select, so it always answers — the
        counter is a reporting heuristic here, since nothing
        evicts. ``now`` is injectable for tests."""
        stamp = time.monotonic() if now is None else now
        entry = self._access_entry(key, stamp)
        if entry is None:
            return None
        self._decay_access(entry, stamp)
        return entry[1]

    def object_encoding(self, key: str) -> str | None:
        """The internal encoding of the value at ``key`` —
        Redis OBJECT ENCODING. None when the key does not
        exist, Redis's nil. The names describe this store's
        actual representation, not Redis's: a plain string
        is ``"raw"`` (stored as itself, with no int/embstr
        split — a numeric-looking or short string is the
        same Python string as a long one), each typed kind
        is its marker-prefixed JSON blob (``"hash-json"``,
        ``"list-json"``, ``"set-json"``, ``"zset-json"``,
        ``"geo-json"``, ``"stream-json"``), and a
        HyperLogLog is ``"hll-registers"`` (the marker plus
        one latin-1 character per register). So ENCODING
        tells apart two kinds TYPE deliberately merges —
        a geo set from a plain sorted set, an HLL from a
        plain string — while never claiming a listpack or
        skiplist this store does not have; the encoding
        also never changes with size, where Redis converts
        small collections to hashtables and the like,
        because the blob is re-encoded whole at every size.
        The blob markers decide, with the same collision
        class every ``is_*`` check has: a plain string
        hand-built to a blob's exact shape reports that
        blob's encoding. Raises TypeError when the value
        is not a string, like ``key_type``. Pure read: no
        log entry, no state change, and — like the other
        OBJECT queries — not itself an access."""
        value = self._data.get(key)
        if value is None:
            return None
        if not isinstance(value, str):
            raise TypeError(
                f"object encoding failed: value of {key!r} "
                "is not a string")
        if is_hash(value):
            return "hash-json"
        if is_list(value):
            return "list-json"
        if is_set(value):
            return "set-json"
        if is_geo(value):
            return "geo-json"
        if is_zset(value):
            return "zset-json"
        if is_stream(value):
            return "stream-json"
        if is_hll(value):
            return "hll-registers"
        return "raw"

    def object_refcount(self, key: str) -> int | None:
        """The reference count of the value at ``key`` —
        Redis OBJECT REFCOUNT. None when the key does not
        exist, Redis's nil; otherwise 1. That is this
        store's actual ownership, not a placeholder: each
        key owns its value string outright in ``_data`` —
        there is no shared-object pool, no shared-integer
        cache, and no other keyspace entry references the
        same logical object. COPY duplicates the entry
        under a second name (the two then evolve
        independently: a write to either rewrites only its
        own blob), so each copy answers 1 for itself, and
        two keys holding equal strings are two objects
        that happen to compare equal, not one object with
        two references. Redis answers more than 1 only for
        its shared objects (small integers and the like);
        this store shares nothing, so it never does.
        Raises TypeError when the value is not a string,
        like ``object_encoding`` — a hand-built non-string
        is not an object this store owns. Pure read: no log
        entry, no state change, and — like the other
        OBJECT queries — not itself an access."""
        value = self._data.get(key)
        if value is None:
            return None
        if not isinstance(value, str):
            raise TypeError(
                f"object refcount failed: value of {key!r} "
                "is not a string")
        return 1

    # Amortized per-key container overhead MEMORY USAGE
    # charges beyond the key and value objects themselves:
    # one _data dict entry plus one sorted-index slot.
    # Measured on CPython 3.12, a dict entry amortizes to
    # roughly 32 bytes and a list slot to 8; the exact
    # figure moves with capacity and Python version, which
    # is why the command is an approximation, as Redis's is.
    _MEMORY_USAGE_OVERHEAD = 40
    _MEMORY_USAGE_ENTRY_OVERHEAD = 32

    def memory_usage(self, key: str,
                     samples: int = 5) -> int | None:
        """Approximate bytes ``key`` occupies on this node —
        Redis MEMORY USAGE. None when the key does not
        exist, Redis's nil. The estimate is this store's
        actual representation, not Redis's: ``sys.getsizeof``
        of the key and value strings (every value kind is
        one string blob here — a hash, list, set, zset, geo
        set, or stream is its marker-JSON blob, a
        HyperLogLog its register blob — so the blob's size
        is the value's size, with no nested structure left
        to walk), plus a fixed amortized charge for the
        ``_data`` dict entry and the sorted-index slot, plus
        the same entry charge and the deadline object when
        the key carries a log-entry or wall-clock deadline,
        plus the local access-metadata entry when this node
        has one for the key. That last part is node-local,
        like OBJECT IDLETIME's clock: a node that noted an
        access holds an entry a node that has not does not,
        so two nodes can honestly differ by that entry, the
        way Redis replicas' allocator figures differ; the
        key, value, and deadline parts are pure functions
        of the applied state, so every node at the same
        index agrees on them. It is not RSS and not an
        allocator figure: shared interpreter overhead, dict
        spare capacity, and the log/snapshot copies of the
        value are not charged to the key. ``samples`` is
        Redis's SAMPLES count (default 5, 0 samples
        everything): accepted and validated, but it cannot
        change the answer here, because there is no nested
        value for sampling to estimate — the whole blob is
        always measured. A samples count that is not a
        non-negative integer (a bool is not one) raises
        ValueError; a non-string value raises TypeError,
        like ``object_encoding``. Pure read: no log entry,
        no state change, and not itself an access."""
        if (not isinstance(samples, int)
                or isinstance(samples, bool) or samples < 0):
            raise ValueError(
                "memory usage samples must be a "
                "non-negative integer")
        value = self._data.get(key)
        if value is None:
            return None
        if not isinstance(value, str):
            raise TypeError(
                f"memory usage failed: value of {key!r} "
                "is not a string")
        dataset, overhead = self._memory_parts(key, value)
        return dataset + overhead

    def _memory_parts(self, key: str,
                      value: str) -> tuple[int, int]:
        """Split one key's MEMORY USAGE estimate into its
        dataset bytes (the key and value strings) and its
        overhead bytes (the amortized dict/index charge,
        any deadline entry, and this node's local
        access-metadata entry), so ``memory_stats`` can
        roll the same figures up keyspace-wide and the
        roll-up's total is exactly the sum of the per-key
        figures. ``value`` must already be known a string;
        the callers check."""
        dataset = sys.getsizeof(key) + sys.getsizeof(value)
        overhead = self._MEMORY_USAGE_OVERHEAD
        for deadlines in (self._expiry, self._wall_expiry):
            if key in deadlines:
                overhead += (self._MEMORY_USAGE_ENTRY_OVERHEAD
                             + sys.getsizeof(deadlines[key]))
        entry = self._access.get(key)
        if entry is not None:
            overhead += (self._MEMORY_USAGE_ENTRY_OVERHEAD
                         + sys.getsizeof(entry)
                         + sum(sys.getsizeof(part)
                               for part in entry))
        return dataset, overhead

    def memory_stats(self) -> dict:
        """Keyspace-wide roll-up of the per-key estimates —
        Redis MEMORY STATS, the subset this store can
        answer honestly. ``keys.count`` is the key count
        (``dbsize``), ``dataset.bytes`` the summed key and
        value strings, ``overhead.total`` the summed
        per-key overhead charges (dict/index, deadline
        entries, this node's local access-metadata
        entries), ``total.allocated`` their sum — exactly
        the sum of ``memory_usage`` over every key, by
        construction — and ``keys.bytes-per-key`` the
        dataset bytes per key (0 on an empty keyspace,
        where Redis's division has no divisor either).
        The rest of Redis's reply is allocator accounting
        this store does not have — ``peak.allocated``,
        ``startup.allocated``, the ``allocator.*`` and
        fragmentation figures, client/AOF/Lua buffers —
        and percentages of an allocator total that does
        not exist here, so those fields are absent rather
        than invented; ``total.allocated`` is an estimate
        of the dataset's representation, not RSS, exactly
        as ``memory_usage`` is. The dataset and deadline
        parts agree on every node at the same index; the
        access-metadata part is node-local, so two nodes
        can honestly differ in overhead, the way Redis
        replicas' figures differ. A non-string value
        raises TypeError, like ``memory_usage``. Pure
        read: no log entry, no state change, and no
        access noted on any key."""
        dataset = 0
        overhead = 0
        for key, value in self._data.items():
            if not isinstance(value, str):
                raise TypeError(
                    f"memory stats failed: value of {key!r} "
                    "is not a string")
            key_dataset, key_overhead = self._memory_parts(
                key, value)
            dataset += key_dataset
            overhead += key_overhead
        count = len(self._data)
        return {
            "keys.count": count,
            "keys.bytes-per-key": dataset // count if count else 0,
            "dataset.bytes": dataset,
            "overhead.total": overhead,
            "total.allocated": dataset + overhead,
        }

    # MEMORY DOCTOR heuristics: overhead at or above this
    # share of the total, or one key / the HyperLogLogs at
    # or above this share, is worth a line of advice. They
    # are rules of thumb over the MEMORY STATS estimates,
    # not allocator facts, and the reply says so.
    _MEMORY_DOCTOR_OVERHEAD_SHARE = 0.40
    _MEMORY_DOCTOR_DOMINANT_SHARE = 0.25

    def memory_doctor(self) -> str:
        """Advice derived from the memory estimates — Redis
        MEMORY DOCTOR, the subset this store can answer
        honestly. Redis's doctor reports allocator trouble
        (fragmentation, peak RSS, allocator overhead); this
        store has no allocator accounting, so none of that
        advice is invented here. What the per-key estimates
        do support, in one pass over the same accounting
        ``memory_stats`` rolls up (so every figure quoted
        agrees with a STATS reply at the same index):
        overhead's share of ``total.allocated`` with
        ``keys.bytes-per-key`` (at or above 40% overhead,
        many small keys are paying the per-key dict/index,
        deadline, and access-metadata charges — merging
        related small keys into fewer hash/list/set values
        or dropping keys is the lever, since a collection
        here is one blob under one key), the largest key's
        share (at or above 25% of the total across more
        than one key, that key — named, so it can be
        inspected with MEMORY USAGE — is where the bytes
        are), and the HyperLogLogs' share (each holds its
        16 KiB register blob whether it counted three
        elements or three million, so at or above 25% of
        the total they are worth a second look against a
        plain counter or a set). With none of those, the
        reply says no issue was found and quotes the same
        shares, so a healthy answer is checkable against
        STATS rather than a bare OK; an empty keyspace
        says there is nothing to examine. Every reply
        closes by naming the limit: the figures estimate
        this node's representation, not RSS, and there is
        no fragmentation or peak story without an
        allocator. The dataset and deadline parts agree on
        every node at the same index; the access-metadata
        part is node-local, so two nodes can honestly
        differ, as with STATS. A non-string value raises
        TypeError, like ``memory_stats``. Pure read: no
        log entry, no state change, and no access noted
        on any key."""
        dataset = 0
        overhead = 0
        largest_key = None
        largest = 0
        hll_count = 0
        hll_dataset = 0
        for key, value in self._data.items():
            if not isinstance(value, str):
                raise TypeError(
                    f"memory doctor failed: value of {key!r} "
                    "is not a string")
            key_dataset, key_overhead = self._memory_parts(
                key, value)
            dataset += key_dataset
            overhead += key_overhead
            if key_dataset + key_overhead > largest:
                largest = key_dataset + key_overhead
                largest_key = key
            if is_hll(value):
                hll_count += 1
                hll_dataset += key_dataset
        count = len(self._data)
        limit = ("These figures estimate this node's own "
                 "representation, not RSS, and there is no "
                 "fragmentation or peak advice to give "
                 "without an allocator.")
        if not count:
            return ("Sam, I can't find any memory issue in "
                    "your instance. The keyspace is empty "
                    "(keys.count 0), so there is no dataset "
                    "or overhead to examine. " + limit)
        total = dataset + overhead
        overhead_share = overhead / total
        largest_share = largest / total
        bytes_per_key = dataset // count
        issues = []
        if overhead_share >= self._MEMORY_DOCTOR_OVERHEAD_SHARE:
            issues.append(
                f"High overhead: overhead is "
                f"{overhead_share:.1%} of total.allocated "
                f"({overhead} of {total} bytes) at "
                f"{bytes_per_key} dataset bytes per key "
                f"across {count} key(s). Many small keys "
                "each pay the per-key dict/index, "
                "deadline, and access-metadata charges; "
                "merging related small keys into fewer "
                "hash, list, or set values (one blob "
                "under one key here), or dropping keys "
                "that are no longer needed, is where the "
                "saving is.")
        if (count > 1 and largest_share
                >= self._MEMORY_DOCTOR_DOMINANT_SHARE):
            issues.append(
                f"One key dominates: {largest_key!r} is "
                f"{largest_share:.1%} of total.allocated "
                f"({largest} of {total} bytes). Inspect "
                "it with MEMORY USAGE; splitting, "
                "trimming, or expiring it moves the "
                "total more than any change to the "
                "remaining keys.")
        if hll_count and (hll_dataset / total
                          >= self._MEMORY_DOCTOR_DOMINANT_SHARE):
            issues.append(
                f"HyperLogLogs: {hll_count} HLL key(s) "
                f"hold {hll_dataset} dataset bytes "
                f"({hll_dataset / total:.1%} of "
                "total.allocated), each carrying its "
                "16 KiB register blob however few "
                "elements it counted. Where an exact "
                "count or a small set would do, a plain "
                "counter or a set is far cheaper.")
        if not issues:
            return ("Sam, I can't find any memory issue in "
                    f"your instance. Overhead is "
                    f"{overhead_share:.1%} of "
                    f"total.allocated ({overhead} of "
                    f"{total} bytes) at {bytes_per_key} "
                    f"dataset bytes per key across {count} "
                    f"key(s), and the largest key is "
                    f"{largest_share:.1%} of the total. "
                    + limit)
        return ("Sam, I have a few issues to report:\n\n"
                + "\n\n".join(f"* {issue}" for issue in issues)
                + "\n\n" + limit)

    def bigkeys(self) -> dict:
        """The largest key of each type — redis-cli
        ``--bigkeys``, as one read instead of a client-side
        SCAN walk. The reply carries ``keys`` (the keyspace
        size, ``dbsize``) and ``types``, one entry per Redis
        type name this store answers for TYPE (``string``,
        ``hash``, ``list``, ``set``, ``zset``, ``stream``):
        ``count`` keys of that type, ``biggest`` the name of
        the largest one (None when the type has no keys),
        ``size`` that key's size, and ``avg_size`` the mean
        size across the type (0.0 when empty). Size is
        redis-cli's measure, the type's own length: a
        string's character length (STRLEN — so a
        HyperLogLog, a string blob underneath exactly as
        TYPE answers, measures its register blob), a hash's
        field count, a list's element count, a set's and a
        sorted set's member counts (a geo set is a zset,
        as TYPE answers, and measures its members), and a
        stream's entry count. It is a length, not bytes:
        a hash of three huge fields is "smaller" here than
        a hash of four tiny ones, which is --bigkeys' own
        limit — MEMORY USAGE is the byte figure for the
        key this names. Ties break to the lexicographically
        smallest key name, so every node at the same index
        names the same biggest key regardless of insertion
        order. One pass over the keyspace, decoding each
        collection blob to count it: O(keyspace), where
        redis-cli pays a SCAN plus a length call per key —
        the honest cost, paid server-side in one read
        instead of over the wire. A non-string value raises
        TypeError, like ``memory_stats``. Pure read: no log
        entry, no state change, and no access noted on any
        key."""
        types = {name: {"count": 0, "biggest": None,
                        "size": 0, "total": 0}
                 for name in ("string", "hash", "list", "set",
                              "zset", "stream")}
        for key, value in self._data.items():
            if not isinstance(value, str):
                raise TypeError(
                    f"bigkeys failed: value of {key!r} "
                    "is not a string")
            if is_hash(value):
                name, size = "hash", len(_hash_fields(value))
            elif is_list(value):
                name, size = "list", len(_list_items(value))
            elif is_set(value):
                name, size = "set", len(_set_members(value))
            elif is_geo(value):
                name, size = "zset", len(_geo_members(value))
            elif is_zset(value):
                name, size = "zset", len(_zset_members(value))
            elif is_stream(value):
                name = "stream"
                size = len(_stream_data(value)["entries"])
            else:
                name, size = "string", len(value)
            entry = types[name]
            entry["count"] += 1
            entry["total"] += size
            if (entry["biggest"] is None
                    or size > entry["size"]
                    or (size == entry["size"]
                        and key < entry["biggest"])):
                entry["biggest"] = key
                entry["size"] = size
        return {
            "keys": len(self._data),
            "types": {
                name: {
                    "count": entry["count"],
                    "biggest": entry["biggest"],
                    "size": entry["size"],
                    "avg_size": (entry["total"]
                                 / entry["count"]
                                 if entry["count"] else 0.0),
                }
                for name, entry in types.items()
            },
        }

    def memkeys(self) -> dict:
        """The largest key of each type by memory estimate
        — redis-cli ``--memkeys``, as one read instead of a
        client-side SCAN walk calling MEMORY USAGE per key,
        the byte-ranked sibling of ``bigkeys``. The reply
        has ``bigkeys``' shape: ``keys`` (the keyspace
        size, ``dbsize``) and ``types``, one entry per
        Redis type name this store answers for TYPE
        (``string``, ``hash``, ``list``, ``set``, ``zset``,
        ``stream``): ``count`` keys of that type,
        ``biggest`` the name of the largest one (None when
        the type has no keys), ``size`` that key's size,
        and ``avg_size`` the mean size across the type
        (0.0 when empty). Size is bytes here, not length:
        exactly the key's ``memory_usage`` estimate (the
        same ``_memory_parts`` accounting, so the named
        key's size agrees with a MEMORY USAGE reply at the
        same index) — a hash of three huge fields beats a
        hash of four tiny ones, the ranking ``bigkeys``
        cannot see. It inherits that estimate's limits: it
        is this node's representation, not RSS, and the
        access-metadata part is node-local, so two nodes
        can honestly differ by that entry and, on a near
        tie, name different biggest keys, the way Redis
        replicas' allocator figures differ; the dataset
        and deadline parts agree on every node at the same
        index. Ties break to the lexicographically
        smallest key name. A geo set counts as a zset and
        a HyperLogLog as a string, as TYPE answers.
        One pass over the keyspace: O(keyspace), where
        redis-cli pays a SCAN plus a MEMORY USAGE call per
        key — the honest cost, paid server-side in one
        read instead of over the wire. A non-string value
        raises TypeError, like ``bigkeys``. Pure read: no
        log entry, no state change, and no access noted on
        any key."""
        types = {name: {"count": 0, "biggest": None,
                        "size": 0, "total": 0}
                 for name in ("string", "hash", "list", "set",
                              "zset", "stream")}
        for key, value in self._data.items():
            if not isinstance(value, str):
                raise TypeError(
                    f"memkeys failed: value of {key!r} "
                    "is not a string")
            if is_hash(value):
                name = "hash"
            elif is_list(value):
                name = "list"
            elif is_set(value):
                name = "set"
            elif is_geo(value) or is_zset(value):
                name = "zset"
            elif is_stream(value):
                name = "stream"
            else:
                name = "string"
            dataset, overhead = self._memory_parts(key, value)
            size = dataset + overhead
            entry = types[name]
            entry["count"] += 1
            entry["total"] += size
            if (entry["biggest"] is None
                    or size > entry["size"]
                    or (size == entry["size"]
                        and key < entry["biggest"])):
                entry["biggest"] = key
                entry["size"] = size
        return {
            "keys": len(self._data),
            "types": {
                name: {
                    "count": entry["count"],
                    "biggest": entry["biggest"],
                    "size": entry["size"],
                    "avg_size": (entry["total"]
                                 / entry["count"]
                                 if entry["count"] else 0.0),
                }
                for name, entry in types.items()
            },
        }

    # How many keys HOTKEYS names: redis-cli --hotkeys
    # reports the hot keys it finds as it scans; one
    # bounded top list is the single-read analogue, so
    # the reply stays small however large the keyspace.
    _HOTKEYS_LIMIT = 10

    def hotkeys(self, now: float | None = None) -> dict:
        """The most-accessed keys by LFU frequency —
        redis-cli ``--hotkeys``, as one read instead of a
        client-side SCAN walk calling OBJECT FREQ per key,
        the access-ranked sibling of ``bigkeys`` /
        ``memkeys``. The reply carries ``keys`` (the
        keyspace size, ``dbsize``) and ``hot``: at most
        ``_HOTKEYS_LIMIT`` entries, hottest first, each
        ``{"key", "freq", "type"}`` — the key's name, its
        LFU logarithmic counter exactly as ``object_freq``
        answers it (decay due applied the same lazy way),
        and the type name TYPE answers (a geo set a
        ``zset``, a HyperLogLog a ``string``). Only keys
        above the counter's initial value are named: a
        just-created key sits at ``_LFU_INIT_VAL`` (5)
        without ever being read, so naming baseline keys
        would report creation, not heat — an untouched
        keyspace answers an empty ``hot`` list, and a key
        with no access entry at all (hand-built state)
        counts as baseline and is not named, nor given an
        entry by the scan. Ties break to the
        lexicographically smallest key name. The counters
        are this node's local access metadata, never
        replicated and never in a snapshot, exactly as
        OBJECT FREQ's are: writes every node applied note
        access on every node, but a read notes access
        only on the node that served it, so two nodes can
        honestly rank differently — the leader's list is
        the one that saw the reads, a follower's mostly
        the writes, the way Redis replicas' LFU counters
        differ. And the counter is logarithmic and
        probabilistic (see ``note_access``): the first
        access past creation always raises 5 to 6, but
        6 to 7 lands with probability 1/11 per access, so
        freq 7 is roughly a dozen accesses past creation,
        not seven, and each step past that costs ever
        more — the ranking is a heuristic ordering, not
        an access count. One pass over the keyspace: O(keyspace),
        where redis-cli pays a SCAN plus an OBJECT FREQ
        call per key — the honest cost, paid server-side
        in one read instead of over the wire. A non-string
        value raises TypeError, like ``bigkeys``. Pure
        read apart from the lazy decay ``object_freq``
        also applies: no log entry, no value or deadline
        change, and no access noted on any key — scanning
        for hot keys must not make keys hot. ``now`` is
        injectable for tests."""
        stamp = time.monotonic() if now is None else now
        hot = []
        for key, value in self._data.items():
            if not isinstance(value, str):
                raise TypeError(
                    f"hotkeys failed: value of {key!r} "
                    "is not a string")
            entry = self._access.get(key)
            if entry is None:
                continue
            self._decay_access(entry, stamp)
            if entry[1] > self._LFU_INIT_VAL:
                hot.append({"key": key, "freq": entry[1],
                            "type": self.key_type(key)})
        hot.sort(key=lambda e: (-e["freq"], e["key"]))
        return {"keys": len(self._data),
                "hot": hot[:self._HOTKEYS_LIMIT]}

    def key_type(self, key: str) -> str:
        """The type of the value at ``key`` — Redis TYPE:
        ``"none"`` when the key does not exist, else
        ``"string"``, ``"hash"``, ``"list"``, ``"set"``,
        ``"zset"``, or ``"stream"``.
        A geo set answers ``"zset"`` and a HyperLogLog answers
        ``"string"``, exactly as Redis answers for its own geo
        sets (sorted sets underneath) and HyperLogLogs (string
        blobs underneath) — so TYPE cannot tell a geo key from
        a plain sorted set, or an HLL key from a plain string;
        that is Redis's own limit, kept here rather than
        inventing type names Redis clients would not expect.
        The blob markers decide, with the same collision class
        every ``is_*`` check has: a plain string hand-built to
        a blob's exact shape reads as that blob's type. Raises
        TypeError when the value is not a string: every value
        this store holds is a string, so only a hand-built
        state can do that, but the check keeps the read honest
        instead of naming a type for something that has none,
        like strlen. Pure read: no log entry, no state
        change."""
        value = self._data.get(key)
        if value is None:
            return "none"
        if not isinstance(value, str):
            raise TypeError(
                f"type failed: value of {key!r} is not a string")
        if is_hash(value):
            return "hash"
        if is_list(value):
            return "list"
        if is_set(value):
            return "set"
        if is_zset(value) or is_geo(value):
            return "zset"
        if is_stream(value):
            return "stream"
        return "string"

    def dump(self, key: str) -> str | None:
        """The serialized value at ``key`` — Redis DUMP: a
        portable payload (see ``serialize_value``) that RESTORE
        turns back into the same value, whatever kind it is,
        under any key. None when the key does not exist, like
        Redis's nil; an empty string value dumps like any other.
        The deadline does not ride in the payload — Redis's
        does not either; RESTORE takes its own TTL. Raises
        TypeError when the value is not a string: every value
        this store holds is one, so only a hand-built state can
        do that, like strlen. Pure read: no log entry, no state
        change."""
        value = self._data.get(key)
        if value is None:
            return None
        if not isinstance(value, str):
            raise TypeError(
                f"dump failed: value of {key!r} is not a string")
        return serialize_value(value)

    def sort(self, key: str, by: str | None = None,
             limit_offset: int | None = None,
             limit_count: int | None = None,
             get: list[str] | None = None,
             desc: bool = False, alpha: bool = False,
             accessed: set[str] | None = None,
             ) -> list[str | None]:
        """The elements of the list / members of the set or
        sorted set at ``key``, ordered — Redis SORT, read form (the
        STORE form is the ``sort`` log command in ``apply``,
        which orders through this method and lands the result
        as a list, so a stored result can itself be sorted
        again; the geo set sorts by its members too, as TYPE
        already answers it "zset"). A list keeps its
        duplicates, like Redis. A missing key sorts
        to an empty list; any other value kind is WRONGTYPE,
        as a hash is in Redis. By default members order
        numerically ascending by their own value — a member
        that is not a number is an error, Redis's "one or
        more scores can't be converted into double" — and
        ``alpha`` orders lexicographically instead. ``by`` is
        a pattern: ``*`` is replaced by the member and the
        resulting key's string value is the weight (a missing
        key, a non-string value, or a value that is not a
        number weighs 0, or "" under ``alpha``); a pattern of
        the form ``key->field`` reads that field of the hash
        at the substituted key instead. ``by="nosort"`` skips
        sorting (``desc`` / ``alpha`` then have no effect) and
        answers in the source's own order — list order for a
        list, score order for a sorted set, member-name order
        for a set or geo set, which store no scores. ``desc``
        reverses the order. Ties break by
        member name, so the answer is a pure function of the
        state (Redis's qsort promises no tie order; a replica
        read must). ``limit_offset`` / ``limit_count`` window
        the ordered members (a negative count means all from
        the offset), and ``get`` then expands each surviving
        member into one value per pattern — the same pattern
        lookup as ``by``, ``#`` meaning the member itself,
        None where the lookup misses — as one flat list, like
        Redis. Pure read: no log entry, no state change.
        ``accessed``, when given, collects every key a BY or
        GET pattern lookup actually consulted — BY for every
        member (ordering needs them all, LIMIT or not), GET
        only for members surviving the LIMIT window, ``#``
        and ``by="nosort"`` consulting nothing — so the
        caller can note those keys for OBJECT IDLETIME/FREQ
        once the sort has succeeded (v0.140.0); collecting
        is not noting, and the set never changes the answer.
        A consulted key is collected whether it supplied a
        value, missed a hash field, or held the wrong kind
        (a miss weight either way); ``note_access`` itself
        records nothing for a key that does not exist."""
        if by is not None and (not isinstance(by, str) or not by):
            raise ValueError(
                "sort by must be a non-empty string")
        if get is not None and (
                not isinstance(get, (list, tuple))
                or len(get) > SORT_MAX_GET_PATTERNS
                or any(not isinstance(p, str) or not p
                       for p in get)):
            raise ValueError(
                "sort get must be a list of at most "
                f"{SORT_MAX_GET_PATTERNS} non-empty strings")
        for flag, name in ((desc, "desc"), (alpha, "alpha")):
            if not isinstance(flag, bool):
                raise ValueError(f"sort {name} must be a boolean")
        if (limit_offset is None) != (limit_count is None):
            raise ValueError(
                "sort limit needs an offset and a count")
        if limit_offset is not None and (
                not isinstance(limit_offset, int)
                or isinstance(limit_offset, bool)
                or limit_offset < 0
                or not isinstance(limit_count, int)
                or isinstance(limit_count, bool)):
            raise ValueError(
                "sort limit offset must be a non-negative "
                "integer and count an integer")
        value = self._data.get(key)
        if value is None:
            return []
        if is_list(value):
            elements = _list_items(value)
        elif is_set(value):
            elements = _set_members(value)
        elif is_zset(value):
            elements = [member for member, _score
                        in _zset_ordered(_zset_members(value))]
        elif is_geo(value):
            elements = sorted(_geo_members(value))
        else:
            raise TypeError(
                f"sort failed: value of {key!r} is not a "
                "list, set, or sorted set")

        def lookup(pattern: str, element: str) -> str | None:
            # ``*`` stands for the member; ``key->field`` then
            # reads a hash field, a plain pattern a string
            # value. A miss of any kind — no key, wrong kind,
            # no field — is None, like Redis.
            substituted = pattern.replace("*", element)
            lookup_key, sep, field = substituted.partition("->")
            if accessed is not None:
                accessed.add(lookup_key)
            found = self._data.get(lookup_key)
            if sep:
                if is_hash(found):
                    return _hash_fields(found).get(field)
                return None
            if (found is None or is_hash(found)
                    or is_zset(found) or is_geo(found)
                    or is_stream(found) or is_hll(found)
                    or is_list(found) or is_set(found)):
                return None
            return found

        if by is None or by.lower() != "nosort":
            if alpha:
                def alpha_key(element: str):
                    weight = (lookup(by, element)
                              if by is not None else element)
                    return (weight or "", element)
                elements.sort(key=alpha_key)
            else:
                def numeric_key(element: str):
                    raw = (lookup(by, element)
                           if by is not None else element)
                    try:
                        weight = float(raw)
                    except (TypeError, ValueError):
                        weight = None
                    if weight is None or math.isnan(weight):
                        if by is not None:
                            weight = 0.0
                        else:
                            raise ValueError(
                                "sort failed: one or more "
                                "scores can't be converted "
                                "into double") from None
                    return (weight, element)
                elements.sort(key=numeric_key)
            if desc:
                elements.reverse()
        if limit_offset is not None:
            elements = elements[limit_offset:]
            if limit_count >= 0:
                elements = elements[:limit_count]
        if not get:
            return elements
        expanded: list[str | None] = []
        for element in elements:
            for pattern in get:
                expanded.append(
                    element if pattern == "#"
                    else lookup(pattern, element))
        return expanded

    def sort_ro(self, key: str, by: str | None = None,
                limit_offset: int | None = None,
                limit_count: int | None = None,
                get: list[str] | None = None,
                desc: bool = False, alpha: bool = False,
                accessed: set[str] | None = None,
                ) -> list[str | None]:
        """``sort`` in its read-only form — Redis SORT_RO
        (v0.141.0). The ordering, options, errors, and
        ``accessed`` collection are exactly ``sort``'s; what
        differs is what is absent: there is no ``store``
        parameter to pass, so this form can never land the
        result at a destination, delete one, or be mistaken
        for the STORE write — the guarantee Redis added
        SORT_RO for (a read-only replica / ACL user may run
        it where SORT is refused). Pure read: no log entry,
        no state change, and a hand-built log command naming
        ``sort_ro`` is an unknown op in ``apply``, since the
        read form never logs."""
        return self.sort(key, by=by,
                         limit_offset=limit_offset,
                         limit_count=limit_count, get=get,
                         desc=desc, alpha=alpha,
                         accessed=accessed)

    def keys(self, prefix: str = "", start_after: str | None = None,
             limit: int = 1000) -> tuple[list[str], bool]:
        """One page of the store's keys, sorted, optionally
        restricted to keys starting with ``prefix`` and to keys
        strictly after ``start_after``. Returns ``(page,
        truncated)``: at most ``limit`` keys, and True when more
        matched. Sorted so a scan's answer is deterministic — the
        same state always enumerates in the same order, which is
        what makes a paged scan (limit + resume from the last key
        returned) well-defined: ``start_after`` is an exclusive
        lower bound on the sorted key order, so resuming with the
        last key of one page starts the next page exactly after
        it, with no repeats and no gaps, as long as the state
        does not change between pages. Pure read: no log entry,
        no state change.

        The page is read off the sorted index, not sorted fresh:
        bisect seeks to the later of the prefix start and the
        cursor (both O(log n)), then the walk takes at most
        ``limit`` + 1 keys — one extra to learn whether more
        matched — stopping at the first key outside the prefix,
        since keys under one prefix are contiguous in sorted
        order. A page therefore costs O(page + log n), not a
        sort of the whole matching keyspace. Honest cost: the
        index is a plain Python list, so the bisect is O(log n)
        but inserting or removing a key shifts the tail of the
        list — O(n) memmove on a write of a new key or a delete
        of an existing one — and the index holds one pointer per
        key on top of the dict."""
        start = 0
        if prefix:
            start = bisect.bisect_left(self._keys, prefix)
        if start_after is not None:
            start = max(start, bisect.bisect_right(self._keys,
                                                    start_after))
        page: list[str] = []
        i = start
        while i < len(self._keys) and len(page) <= limit:
            key = self._keys[i]
            if prefix and not key.startswith(prefix):
                break
            page.append(key)
            i += 1
        truncated = len(page) > limit
        return page[:limit], truncated

    def load(self, state: dict[str, str],
             expiry: dict[str, int] | None = None,
             wall_expiry: dict[str, float] | None = None) -> None:
        """Replace the whole state with ``state`` (used when installing
        a snapshot: the snapshot *is* the state as of its last included
        index, so anything the store held before is discarded). The
        sorted index is rebuilt from the snapshot state, so a node
        that installs a snapshot scans exactly like one that
        replayed the log to the same state. ``expiry`` restores the
        deadlines the snapshot carries (``None`` for snapshots
        written before TTL existed: those hold no deadlines, so
        nothing expires — exactly as the old nodes behaved).
        ``wall_expiry`` restores the wall-clock deadlines the same
        way (``None`` for snapshots written before wall-clock TTL
        existed). Both maps are filtered to keys the snapshot
        holds: a deadline for a key that is not in the state is
        stale, not a key to resurrect. Access metadata is not
        in the snapshot — it is local, never replicated — so
        every installed key restamps at install time with a
        fresh LFU counter, the way a Redis restart resets its
        LRU clock: OBJECT IDLETIME on a just-installed snapshot
        answers from the install, not from the key's real last
        access on the node that wrote the snapshot."""
        self._data = dict(state)
        self._keys = sorted(state)
        self._expiry = {k: int(v) for k, v in (expiry or {}).items()
                        if k in self._data}
        self._wall_expiry = {k: float(v)
                             for k, v in (wall_expiry or {}).items()
                             if k in self._data}
        stamp = time.monotonic()
        self._access = {k: [stamp, self._LFU_INIT_VAL, stamp]
                        for k in self._data}

    def items(self) -> dict[str, str]:
        return dict(self._data)

    def __len__(self) -> int:
        return len(self._data)
