# raftkv

A distributed key-value store in **pure Python 3 (standard library only)**,
built on the **Raft consensus protocol**. Three nodes form a cluster; one
is elected leader, writes are committed to a majority before they are
acknowledged, and if the leader dies the survivors elect a new one and
keep serving — with no lost or divergent data.

Built as a portfolio project: the interesting parts are the consensus
logic and the failure handling, not the key-value API on top.

## Features

- **Raft consensus** — leader election with randomized timeouts,
  RequestVote / AppendEntries RPCs, the log matching property, and
  commit-index advancement restricted to current-term entries
  (Raft §5.4.2).
- **Durable log** — `currentTerm`, `votedFor`, and the log are persisted
  per node (`meta.json` + `log.jsonl`, fsynced). A restarted node replays
  its committed log and rejoins without losing data.
- **Group commit** — concurrent client writes in the same 2ms window
  share a single fsync on the leader: the first writer opens a batch,
  joiners pile in, and the batch is appended and replicated as one
  unit. Follower-side batching does the same per AppendEntries batch.
  Concurrent write throughput more than doubled (see Benchmark); a
  lone sequential write just pays the 2ms window. Since v0.26.0 the
  window and the per-batch cap are configurable
  (`RaftNode(group_commit_window_ms=..., group_commit_max_batch=...)`,
  `--group-commit-window-ms` / `--group-commit-max-batch` on the
  server CLI): a full batch flushes as soon as it fills instead of
  waiting out the window, and window 0 disables batching entirely —
  every write is its own batch and pays its own fsync, exactly as
  before group commit. The status RPC reports the config and the
  batching stats (`group_commit`: batches, entries, fsyncs,
  largest batch) so the batching ratio is visible live.
- **Thread-pool server** — since v0.28.0 one reactor thread owns
  every socket (accept, read, write) via a selector and dispatch
  runs on a bounded pool of 32 daemon workers, instead of one
  thread per connection. Idle connections hold no thread at all,
  so 50 pooled client connections cost a reactor plus a few workers
  instead of 50 handler threads contending on the GIL — that
  contention was the read ceiling (see Benchmark). Frames from one
  connection still dispatch in order, a bad frame still closes its
  connection, and idle connections are still closed after 30s; a
  long dispatch (a watch long-poll, a write waiting on
  replication) occupies one worker exactly as it occupied one
  handler thread before, so a handful of watches can never starve
  reads.
- **Persistent client connections** — since v0.27.0 the client
  reuses TCP connections instead of opening one per request: a
  `ConnectionPool` in `transport.py`, one connection checked out
  per in-flight request, configurable per session
  (`Session(pool_size=...)`, default 8; 0 means one-shot as
  before) and per benchmark run (`scripts/bench.py --pool-size`).
  Concurrent reads went from ~172 to ~3000-5200 ops/s and
  sequential reads from ~1030 to ~9400-16600 ops/s (see Benchmark);
  writes are unchanged — they are fsync-bound. A failed call is
  retried once on a fresh connection, so a stale pooled socket is
  invisible, and watches stay one-shot so a long-poll never pins
  a pooled connection.
- **Pipelined client reads** — since v0.29.0 a client can send many
  reads over one persistent connection without waiting for each
  reply (`PipelinedConnection` in `transport.py`,
  `client.get_many(keys, depth=50)`): the whole batch goes out in
  one send and the replies come back in order, so a single client
  stops paying a round-trip wait per read. The server still
  dispatches frames from one connection in order, so pipelining
  removes the client's wait, not the server's serial dispatch —
  the ceiling becomes the server's per-request processing time.
  Reads are idempotent, so a batch that hits a follower is re-sent
  once to the leader it names; a batch that fails mid-way reports
  an error in that position instead of raising. Measured on this
  box (see Benchmark): a single pipelined client reads at
  ~13800-18300 ops/s against ~3900-6000 sequential in the same
  runs — roughly 2-5x — while the sustained concurrent ceiling
  (~7000 ops/s) is unchanged, since that one is CPU-bound on the
  server, not on the client's wait. `scripts/bench.py --pipelined`
  runs the phase (`--pipeline-depth` sets the batch size).
- **Multi-get reads** — since v0.30.0 one `mget` RPC serves many
  keys in a single request (`client.mget(keys)`,
  `Session.mget(keys)`, `mget k1 k2 ...` on the CLI): one
  leadership confirmation and one apply wait for the whole batch,
  through the same ReadIndex/lease path as a single `get`, so it is
  exactly as linearizable — and a stale `mget` is served from a
  follower lease exactly like a stale `get`. The reply carries
  `values` aligned with `keys` (None for a missing key) plus the
  same `read_index` / `read_term`, so a session advances its read
  watermark from it like any other read. At most 1000 keys per
  request, so one frame can never hold an unbounded batch; a
  client that needs more splits it, like `get_many` already does.
  Measured on this box (see Benchmark): a batch of 50 keys costs
  ~0.2ms total — ~0.004-0.005ms per key, ~12x cheaper per key
  than 50 pipelined gets — because the per-request cost (dispatch,
  frame, lease check) is paid once, and each key past the first is
  one dictionary lookup. That is a per-key rate inside one batch,
  not a rate at which independent clients can read: the sustained
  concurrent ceiling is unchanged, and a batch of 10 is barely
  faster per key than pipelining, since the dispatch still
  dominates. `scripts/bench.py --mget` runs the phase
  (`--mget-batch` sets the batch size).
- **Multi-set writes** — since v0.34.0 one `mset` RPC writes many
  keys in a single request (`client.mset(pairs)`,
  `Session.mset(pairs)`, `mset k1 v1 k2 v2 ...` on the CLI): the
  whole batch appends as one log entry and applies atomically at
  that entry's position, so a read after it commits sees every
  pair, never a prefix — one dispatch, one entry, one fsync for
  the batch instead of one per key. It rides the same write path
  as a single `set`: group-commit batching, dedup by session id
  (a retry with the same id returns the first attempt's result
  instead of appending a second entry), the response's log index
  and term advancing a session's watermark, and one watch event
  per pair, in batch order, all at the batch entry's index. At
  most 1000 pairs per request, the same cap rationale as mget,
  so one frame — and one log entry — stays bounded; a duplicate
  key inside a batch keeps its last value, like successive sets.
  The honest limit is the same one group commit already has: a
  batch that shares an fsync with other concurrent writes is no
  faster to commit than a lone write, and a 1000-pair entry is a
  bigger single fsync and a bigger replication frame than a
  single set — the win is one round trip and one commit wait for
  the batch, not a cheaper write per key.
- **Pipelined batch writes** — since v0.35.0 a client can send
  many write ops over one persistent connection without waiting
  for each reply (`Session.pipeline(ops, depth=50)`,
  `client.pipeline(addr, ops)`, `pipeline` on the CLI reading
  JSON ops one per line from stdin): the ops go out in batches
  of `depth` and the replies come back aligned by position, a
  failed op an `error` response in its place instead of an
  exception. Every op carries its own session request id, so a
  batch re-sent after a redirect, or a reply lost to a dead
  connection and retried once with the same ids, returns the
  first attempt's result instead of applying twice — the dedup
  table is what makes pipelining writes safe where pipelining
  bare writes would not be. A malformed op never goes on the
  wire: its position comes back an error and the ops around it
  still run. The write watermark advances to the highest index
  any reply carries, so a later read through the same session
  is still read-your-writes. This is not `mset`: each op
  appends its own log entry and pays its own fsync, so the
  batch is not atomic — a failure part-way leaves the earlier
  ops applied — and a batch of pure sets is cheaper as one
  `mset` (one entry, one fsync, atomic). Measured on this box
  (see Benchmark): pipelined writes run at ~85-96 ops/s
  against ~84-99 sequential in the same runs — no measurable
  gain on localhost, as expected: the ~0.2ms round-trip wait
  pipelining removes is noise next to an ~8-9ms commit, and
  the server dispatches frames from one connection in order,
  so pipelined writes never overlap server-side and cannot
  share an fsync the way concurrent clients do under group
  commit. The win is one connection and no per-op round trip,
  which matters over a real network RTT, not on loopback.
  `scripts/bench.py --pipelined-writes` runs the phase
  (`--pipeline-depth` sets the batch size).
- **TTL / key expiry** — since v0.36.0 a `set` may carry
  `ttl_entries` (`Session.set(k, v, ttl_entries=N)`, `set k v
  --ttl-entries N` on the CLI, or `"ttl_entries": N` in a
  pipelined set op): the key's deadline is the log index of
  its own entry + N, and every node purges the key before
  applying the entry at that index — so the key vanishes on
  every replica at exactly the same log position, with no wall
  clock anywhere. The unit is deliberately log entries, not
  seconds: replicas can never disagree about whether a key is
  alive, which a wall-clock TTL (clocks skew, apply times
  differ) could never promise. The honest limit is the unit
  itself — on a quiet cluster a key can live arbitrarily long
  in wall-clock time, and on a busy cluster it can expire
  quickly; the TTL is a distance in the log, not a duration.
  A plain `set` without a TTL clears the key's deadline (like
  Redis, a fresh SET drops the old TTL), as do an `mset`
  without a TTL and `del`; a successful CAS keeps it, since it
  is a conditional update of the value, not a fresh set. Expiry fires a `del`
  watch event at the index of the entry whose apply purged
  the key, so a watcher sees the key vanish exactly when it
  vanishes, and the deadlines ride in snapshots, so a node
  that installs one keeps expiring keys on schedule instead
  of holding them forever. A TTL must be an integer from 1 to
  1,000,000 (`TTL_MAX_ENTRIES`); a bad value is a client
  error and appends no log entry. Since v0.37.0 a key's
  remaining TTL is readable back: `ttl key`
  (`Session.ttl(k)`, `client.ttl(addr, k)`, `ttl k` on the
  CLI) returns the entries left until the key expires, in
  Redis's convention — -2 the key does not exist, -1 it
  exists with no deadline, otherwise the entries left —
  plus `deadline`, the absolute log index at which the key
  is purged (None without one). It rides the same
  ReadIndex/lease path as a `get`, so the number reflects
  the committed state as of the read index it names — a
  session query sees its own write's deadline, a stale
  query is served from a follower lease like any stale
  read. Since v0.39.0 an `mset` may carry a TTL too
  (`Session.mset(pairs, ttl_entries=N)`,
  `client.mset(addr, pairs, ttl_entries=N)`,
  `mset k1 v1 k2 v2 ... --ttl-entries N` on the CLI): one
  deadline — this entry's index + N — for every pair in the
  batch, so the whole batch expires together at one log
  position, purged by the same path with the same `del` watch
  event per key, and the deadlines ride snapshots like any
  other. A plain `mset` without a TTL still clears every
  pair's deadline, like a plain set. Since v0.38.0 a deadline can
  also be set on a key that already exists: `expire key N`
  (`Session.expire(k, N)`, `client.expire(addr, k, N)`,
  `expire key N` on the CLI) sets the key's deadline to this
  entry's log index + N — the same log-index units, the same
  purge path, the same `del` watch event when it goes, and
  the deadline rides snapshots like any other. Unlike a
  `set` it does not touch the value; re-expiring replaces
  the deadline. A missing key is a no-op, like Redis: the
  reply answers `expire` 0 (1 when the key exists, plus the
  `deadline` itself), and the entry still commits — the
  outcome is decided at apply time, like a CAS, so a retry
  with the same session id returns the first attempt's
  result instead of appending a second entry. An `expire`
  with no count, or a count outside 1 to 1,000,000, is a
  client error and appends nothing.
- **Atomic counters** — since v0.40.0 `incr key [by]` (`Session.incr(k,
  by=1)`, `client.incr(addr, k, by)`, `incr key [by]` on the CLI)
  adds `by` (default 1, may be negative) to the key's integer value
  and returns the new value as a string, Redis INCR/INCRBY: a
  missing key counts as 0, so the first incr creates it. The outcome
  is decided at apply time, at the entry's exact position in the log,
  like a CAS — a non-integer value fails distinctly (`incr_failed`,
  reason `not_an_integer`, with the current value in the reply) from
  a result outside the signed 64-bit range (`overflow`), and a failed
  incr writes nothing but still committed its entry, so a retry with
  the same session id returns the first attempt's exact result
  instead of incrementing twice. A successful incr keeps the key's
  TTL deadline, like a CAS, and fires a `set` watch event with the
  new value; a failed one fires nothing. It rides the same write path
  as a single `set` — group-commit batching, dedup, the response's
  log index advancing a session's watermark — and `{"op": "incr",
  "key": k, "by": n}` is a pipeline op too. The honest limit is the
  range itself: values are decimal strings, so a counter past
  9,223,372,036,854,775,807 is an error, not a wrap, and there is no
  `decr` spelling — a negative `by` is the decrement.
- **Float counters** — since v0.54.0 `incrbyfloat key [by]`
  (`Session.incrbyfloat(k, by=1.0)`, `client.incrbyfloat(addr, k,
  by)`, `incrbyfloat key [by]` on the CLI) adds `by` (default
  1.0, may be negative) to the key's float value and returns the
  new value as a string, Redis INCRBYFLOAT: a missing key counts
  as 0, so the first incrbyfloat creates it. The outcome is
  decided at apply time, at the entry's exact position in the log,
  like an incr — a non-float value fails distinctly
  (`incrbyfloat_failed`, reason `not_a_float`, with the current
  value in the reply) from a result that would be NaN or Infinity
  (`overflow`), and a failed incrbyfloat writes nothing but still
  committed its entry, so a retry with the same session id returns
  the first attempt's exact result instead of adding twice. A
  successful incrbyfloat keeps the key's TTL deadline, like an
  incr, and fires a `set` watch event with the new value; a failed
  one fires nothing. It rides the same write path as a single
  `set` — group-commit batching, dedup, the response's log index
  advancing a session's watermark — and `{"op": "incrbyfloat",
  "key": k, "by": x}` is a pipeline op too. An integer string is
  a valid float, so incrbyfloat on "41" works — and the result
  ("41.5") is no longer an integer string, so a later incr on it
  fails. The honest limit is the float itself: values are decimal
  strings formatted like Redis ("2", not "2.0", for an integral
  result, full repr precision otherwise), so 0.1 + 0.2 reads
  "0.30000000000000004", exactly as it does in Redis — binary
  floating point, not decimal arithmetic.
- **Set-if-not-exists** — since v0.41.0 `setnx key value`
  (`Session.setnx(k, v)`, `client.setnx(addr, k, v)`, `setnx key
  value` on the CLI) sets the key only when it is absent and
  answers 1 when it set it, 0 when the key already existed — and
  the existing value is left untouched, Redis SETNX. The outcome
  is decided at apply time, at the entry's exact position in the
  log, like a CAS: two concurrent setnx on the same key race in
  log order and exactly one wins, so it is a usable lock-acquire
  primitive, and a retry with the same session id returns the
  first attempt's result instead of setting twice. A successful
  setnx fires a `set` watch event with the value it wrote; a
  losing one fires nothing, like a failed CAS. It rides the same
  write path as a single `set` — group-commit batching, dedup,
  the response's log index advancing a session's watermark — and
  `{"op": "setnx", "key": k, "value": v}` is a pipeline op too.
  A setnx with no value is a client error and appends nothing.
  The honest limit is the same one every single-key write has:
  it is not a lock with an expiry — a key set by setnx lives
  until it is deleted or overwritten, so a holder that crashes
  without releasing leaves the key held; pair it with `expire`
  for a lease, or use it only where a permanent claim is what
  you want.
- **Atomic multi-key set-if-none-exist** — since v0.148.0
  `msetnx k1 v1 k2 v2 ...` (`Session.msetnx(pairs)`,
  `client.msetnx(addr, pairs)`, `msetnx k1 v1 k2 v2 ...` on
  the CLI) is Redis MSETNX: the whole batch appends as one
  log entry, and at that entry's position either every pair
  is set (answer 1) or — if even one named key already
  exists — nothing is written at all (answer 0, existing
  values and deadlines untouched, absent keys still
  absent). The outcome is decided at apply time, like a
  CAS, so two concurrent batches naming a common key race
  in log order and exactly one wins, and a retry with the
  same session id returns the first attempt's 1 or 0
  instead of re-deciding against keys the first attempt
  itself created. A duplicate key inside one call does not
  block its own batch — the check runs before any write, as
  in Redis — and keeps its last value, like an `mset`. A
  winning batch fires one `set` watch event per pair at the
  entry's index; a losing one fires nothing. It rides the
  same write path as an `mset` — group-commit batching,
  dedup, the response's log index advancing a session's
  watermark — and `{"op": "msetnx", "pairs": [[k1, v1],
  [k2, v2]]}` is a pipeline op too. The batch is capped at
  1000 pairs like an `mset`, a malformed batch is a client
  error appending nothing, and there is no TTL, as in
  Redis — a `ttl_entries` field is refused rather than
  silently ignored, unlike this repo's `mset` extension.
- **Multi-key list pop** — since v0.149.0
  `lmpop k1 k2 ... [--where LEFT|RIGHT] [--count n]`
  (`Session.lmpop(keys, where, count)`,
  `client.lmpop(addr, keys, where, count)`, `lmpop` on the
  CLI) is Redis LMPOP: keys are tried in order, missing ones
  skipped, and the first key holding elements pops up to
  `count` of them (default 1) — head first under LEFT (the
  default), tail first under RIGHT, the order an `lpop` /
  `rpop` count answers in. The reply carries `lmpop` —
  `[key, [element, ...]]`, naming the key popped from — or
  None when every key is missing. The outcome is decided at
  apply time, like a CAS, so a retry with the same session
  id returns the first attempt's key and elements instead of
  popping twice. A non-list at the first existing key fails
  `lmpop_failed` / `wrongtype` and writes nothing, even when
  a later key holds a list; a non-list after the key popped
  from is never looked at. Popping the last element deletes
  that key, deadline and all, firing a `del` watch event; a
  pop leaving elements keeps the deadline and fires `set`.
  It rides the same write path as an `lpop` — group-commit
  batching, dedup, the response's log index advancing a
  session's watermark — and `{"op": "lmpop", "keys": [...],
  "where": "LEFT", "count": n}` is a pipeline op too. At
  most 1000 candidate keys, the `zmpop` cap; bad keys, where,
  or count are client errors appending nothing.
- **Blocking multi-key list pop** — since v0.150.0
  `blmpop timeout k1 k2 ... [--where LEFT|RIGHT] [--count n]`
  (`Session.blmpop(keys, timeout, where, count)`,
  `client.blmpop(addr, keys, timeout, where, count)`,
  `blmpop` on the CLI) is Redis BLMPOP, the blocking form
  of `lmpop`, mirroring `bzmpop`'s wait on the leader: when
  every key is missing/empty the leader waits up to
  `timeout` seconds (0 waits up to the server's 25s cap)
  for an element to land on any candidate key, then pops
  from the first non-empty key in order. The reply carries
  `blmpop` — `[key, [element, ...]]`, or None when the
  wait expired — plus `timed_out` saying which. A non-list
  at the first existing key fails at once with
  `blmpop_failed` / `wrongtype` instead of waiting, since
  waiting could never change that the first existing key
  decides. The timeout rides in the message, not the log
  entry: the pop that finally logs is decided at apply
  time like an `lmpop`, so a dedup retry returns the first
  attempt's key and elements without waiting again, and
  popping the last element deletes that key with a `del`
  watch event while a pop leaving elements keeps its
  deadline. It goes one-shot, not over a pooled
  connection, so the wait never pins one, and it is not a
  pipeline op, like `bzmpop`. Bad keys, timeout, where, or
  count are client errors appending nothing. The honest
  limit is the cap: timeout 0 waits at most 25s here, not
  forever as in Redis.
- **Atomic list-to-list move** — since v0.151.0
  `lmove source destination [LEFT|RIGHT] [LEFT|RIGHT]`
  (`Session.lmove(source, destination, wherefrom, whereto)`,
  `client.lmove(addr, source, destination, wherefrom,
  whereto)`, `lmove` on the CLI printing the element or
  `(nil)`) is Redis LMOVE: pop one element from the head
  (WHEREFROM LEFT, the default) or tail (RIGHT) of the
  source and push it onto the head (WHERETO LEFT, the
  default) or tail (RIGHT) of the destination, answering
  the element moved — or None when the source does not
  exist, in which case nothing changes and the destination
  is not even created. The move is decided at apply time,
  like a CAS, so a retry with the same session id returns
  the first attempt's element instead of moving the next
  one. The checks run in Redis's order: a non-list source
  fails `lmove_failed` / `wrongtype`, a missing source
  answers None without looking at the destination at all,
  and a non-list destination then fails WRONGTYPE writing
  nothing. Moving within one key rotates it — head to tail
  or tail to head, LEFT-to-LEFT leaving it exactly as it
  was and firing no watch event — and keeps its deadline,
  even for a one-element list. Taking the source's last
  element deletes the source, deadline and all, firing
  `del` after the destination's `set` (destination first,
  like a `smove`, so a prefix watcher never sees the
  element nowhere); a source keeping elements and a
  destination that already existed keep their deadlines.
  It rides the same write path as an `lpop` — group-commit
  batching, dedup, the response's log index advancing a
  session's watermark — and `{"op": "lmove", "key": src,
  "destination": dst, "wherefrom": "LEFT", "whereto":
  "RIGHT"}` is a pipeline op too. Bad destination or
  directions are client errors appending nothing. The
  blocking form is `blmove`, below.
- **Blocking list-to-list move** — since v0.152.0
  `blmove timeout source destination [LEFT|RIGHT] [LEFT|RIGHT]`
  (`Session.blmove(source, destination, timeout, wherefrom,
  whereto)`, `client.blmove(addr, source, destination,
  timeout, wherefrom, whereto)`, `blmove` on the CLI
  printing the element or `(nil)`) is Redis BLMOVE, the
  blocking form of `lmove`, mirroring `blmpop`'s wait on
  the leader: when the source is missing/empty the leader
  waits up to `timeout` seconds (0 waits up to the
  server's 25s cap) for an element to land on it, then
  moves it — head (WHEREFROM LEFT, the default) or tail
  (RIGHT) of the source onto the head (WHERETO LEFT, the
  default) or tail (RIGHT) of the destination. The reply
  carries `blmove` — the element moved, or None when the
  wait expired, in which case the destination is not even
  created — plus `timed_out` saying which. A non-list
  source fails at once with `blmove_failed` / `wrongtype`
  instead of waiting, since waiting could never fix it;
  the destination is only examined once there is an
  element to move, so a non-list destination fails the
  same way then, writing nothing. The timeout rides in
  the message, not the log entry: the move that finally
  logs is decided at apply time like an `lmove`, so a
  dedup retry returns the first attempt's element without
  waiting again, moving within one key rotates it and
  keeps its deadline, and taking the source's last
  element deletes it with a `del` watch event after the
  destination's `set`. It goes one-shot, not over a
  pooled connection, so the wait never pins one, and it
  is not a pipeline op, like `blmpop`. Bad source,
  destination, timeout, or directions are client errors
  appending nothing. The honest limit is the cap:
  timeout 0 waits at most 25s here, not forever as in
  Redis.
- **Blocking list pops** — since v0.153.0
  `blpop timeout key [key ...]` and
  `brpop timeout key [key ...]`
  (`Session.blpop(keys, timeout)` /
  `Session.brpop(keys, timeout)`,
  `client.blpop(addr, keys, timeout)` /
  `client.brpop(addr, keys, timeout)`, `blpop` / `brpop`
  on the CLI printing `[key, element]` as JSON or `(nil)`)
  are Redis BLPOP / BRPOP: pop one element — the head for
  BLPOP, the tail for BRPOP, the direction fixed by the
  command — from the first non-empty list among the keys,
  missing keys skipped, and when every key is missing/empty
  the leader waits up to `timeout` seconds (0 waits up to
  the server's 25s cap) for an element to land on any
  candidate key, mirroring `blmpop`'s wait. The reply
  carries `blpop` / `brpop` — `[key, element]`, naming the
  key popped from — or None when the wait expired, plus
  `timed_out` saying which. A non-list at the first
  existing key fails at once with `blpop_failed` /
  `brpop_failed` / `wrongtype` instead of waiting, since
  waiting could never fix it, even when a later key holds
  a list; a non-list after the key popped from is never
  looked at. The timeout rides in the message, not the log
  entry: the pop that finally logs is decided at apply
  time like an `lmpop`, so a dedup retry returns the first
  attempt's key and element without waiting again, popping
  the last element deletes that key with a `del` watch
  event, and a pop leaving elements keeps its deadline.
  They go one-shot, not over a pooled connection, so the
  wait never pins one, and neither is a pipeline op, like
  `blmpop`. Bad keys or timeout are client errors
  appending nothing. The honest limit is the cap: timeout
  0 waits at most 25s here, not forever as in Redis.
- **Get-and-set** — since v0.42.0 `getset key value`
  (`Session.getset(k, v)`, `client.getset(addr, k, v)`, `getset key
  value` on the CLI) atomically sets the key and answers with the
  value it held before — `old_value`, None when the key did not
  exist, which the getset creates — Redis GETSET. The old value is
  decided at apply time, at the entry's exact position in the log,
  like a CAS: a retry with the same session id returns the first
  attempt's old value instead of setting twice, and a second getset
  sees the first one's value as the old value — the atomic swap
  Redis promises. A getset always writes, so it always fires a
  `set` watch event with the new value, and it keeps the key's TTL
  deadline, like a CAS. It rides the same write path as a single
  `set` — group-commit batching, dedup, the response's log index
  advancing a session's watermark — and `{"op": "getset", "key": k,
  "value": v}` is a pipeline op too. A getset with no value is a
  client error and appends nothing. The honest limit is the same
  one every single-key read-modify-write has: the old value it
  returns is the value at its log position, so a concurrent write
  that commits first is the old value it sees — there is no way to
  ask for the value "as of now" without going through the log.
- **Append** — since v0.43.0 `append key value` (`Session.append(k, v)`,
  `client.append(addr, k, v)`, `append key value` on the CLI) appends to
  the string at the key and answers with the new length — Redis APPEND.
  A missing key is created holding just the value, and the new length is
  decided at apply time, at the entry's exact position in the log, like
  a CAS: a retry with the same session id returns the first attempt's
  length instead of appending twice. A successful append fires a `set`
  watch event with the new value and keeps the key's TTL deadline, like
  a CAS. A non-string value fails with `append_failed` and reason
  `wrongtype` instead of appending — every value this store holds is a
  string, so that branch is defensive, reached only by a hand-built
  state. It rides the same write path as a single `set` — group-commit
  batching, dedup, the response's log index advancing a session's
  watermark — and `{"op": "append", "key": k, "value": v}` is a pipeline
  op too. An append with no value is a client error and appends nothing.
- **String length** — since v0.43.0 `strlen key` (`Session.strlen(k)`,
  `client.strlen(addr, k)`, `strlen key` on the CLI) prints the length of
  the string at the key, 0 when the key does not exist — Redis STRLEN.
  It rides the same ReadIndex path as a `get`, so it carries the same
  session watermark and is exactly as linearizable. A non-string value
  is a client error, not a length — defensive, like append's wrongtype,
  since every value this store holds is a string.
- **Get-and-delete** — since v0.43.0 `getdel key` (`Session.getdel(k)`,
  `client.getdel(addr, k)`, `getdel key` on the CLI) atomically answers
  with the value the key held and deletes it — Redis GETDEL — answering
  `value` None and `getdel` 0 when the key did not exist, which is a
  no-op, not an error. The value is decided at apply time, at the
  entry's exact position in the log, like a CAS: a retry with the same
  session id returns the first attempt's value instead of deleting a key
  a later write recreated. A getdel that found its key fires a `del`
  watch event, and the key takes its TTL deadline with it when it goes.
  It rides the same write path as a single `set` — group-commit
  batching, dedup, the response's log index advancing a session's
  watermark — and `{"op": "getdel", "key": k}` is a pipeline op too.
- **Substring read** — since v0.44.0 `getrange key start end`
  (`Session.getrange(k, start, end)`, `client.getrange(addr, k,
  start, end)`, `getrange key start end` on the CLI) answers the
  substring of the string at the key from `start` to `end`
  inclusive — Redis GETRANGE. A negative index counts back from
  the end of the string (-1 is the last character), an index past
  either end is clamped to the string, and a range with start past
  end is empty rather than an error; a missing key holds the empty
  string, so any range of it is "". It rides the same ReadIndex
  path as a `get`, so it carries the same session watermark and is
  exactly as linearizable. A non-string value is a client error,
  not a substring — defensive, like strlen's wrongtype, since
  every value this store holds is a string.
- **Substring overwrite** — since v0.44.0 `setrange key offset
  value` (`Session.setrange(k, offset, v)`, `client.setrange(addr,
  k, offset, v)`, `setrange key offset value` on the CLI) overwrites
  the string at the key starting at `offset` and answers with the
  new value and its length — Redis SETRANGE. A missing key counts
  as an empty string, and when the offset lies past the end the gap
  is padded with zero bytes (`\x00`), exactly as Redis pads with
  zero bytes. The outcome is decided at apply time, at the entry's
  exact position in the log, like a CAS: a retry with the same
  session id returns the first attempt's value and length instead
  of overwriting twice. A successful setrange fires a `set` watch
  event with the new value and keeps the key's TTL deadline, like
  a CAS. A non-string value fails with `setrange_failed` and reason
  `wrongtype` instead of overwriting. It rides the same write path
  as a single `set` — group-commit batching, dedup, the response's
  log index advancing a session's watermark — and `{"op":
  "setrange", "key": k, "offset": n, "value": v}` is a pipeline op
  too. An offset must be an integer from 0 to 1,000,000
  (`SETRANGE_MAX_OFFSET`): a negative offset is a client error and
  appends nothing, and the cap keeps one entry from growing a value
  without limit — the same scale as the TTL cap, for the same
  reason. The honest limit is the padding itself: a setrange past
  the end grows the value by the whole gap in one entry, so a
  large offset is a large value on every replica, not just on the
  leader — the cap is what keeps that bounded.
- **Get-and-expire** — since v0.45.0 `getex key [EX n | PX n |
  EXAT t | PXAT t | PERSIST]` (`Session.getex(k, ex=n, ...)`,
  `client.getex(addr, k, ...)`, `getex key --ex n` on the CLI)
  answers with the value the key held and optionally sets,
  refreshes, or clears its expiry in the same atomic operation —
  Redis GETEX. A missing key answers None with `getex` 0, a
  no-op, not an error. EX / PX name a relative deadline (this
  entry's index + N, in the store's log-entry units, like
  `ttl_entries` — this store has no wall clock, so the Redis
  seconds / milliseconds are read as log entries); EXAT / PXAT
  name the absolute log index of the deadline; PERSIST clears
  it; no option leaves the value and the deadline both alone.
  The outcome is decided at apply time, at the entry's exact
  position in the log, like a CAS: a retry with the same session
  id returns the first attempt's value and deadline instead of
  re-expiring, and the deadline rides snapshots like any other.
  A GETEX never changes the value, so a pure expiry change fires
  no watch event — only the purge fires a `del` event, when the
  deadline entry lands, like an expire. The one exception is an
  absolute deadline already past at apply time: Redis deletes the
  key there, so this does too — the reply is None with `getex` 0
  and the apply path fires the `del` event for it. At most one
  option: two options, an unknown option, or a bad value is a
  client error and appends nothing. It rides the same write path
  as a single `set` — group-commit batching, dedup, the
  response's log index advancing a session's watermark — and
  `{"op": "getex", "key": k, "ex": n}` is a pipeline op too.
  The honest limit is the unit itself: the options spell Redis
  times, but the deadlines they set are distances and positions
  in the log, not seconds — a key expired with EX 10 lives for
  10 further log entries, however long those take in wall-clock
  time.
- **Wall-clock TTL** — since v0.48.0 `setex key value seconds`
  (`Session.setex(k, v, seconds)`, `client.setex(addr, k, v,
  seconds)`, `setex key value seconds` on the CLI) writes the key
  with a wall-clock TTL — Redis SETEX. The leader fixes the
  absolute deadline (its wall clock at log time + seconds) in the
  log entry itself, so every replica applies the same deadline,
  and the key dies when the wall clock reaches it — enforced by
  a background sweep every 100ms (so a key dies on a quiet
  cluster too, with no log advance at all), by a purge before
  each log entry applies, and by a purge before serving a read,
  so a read never returns a key whose deadline passed between
  sweeps. A plain `set` clears a wall deadline and a `setex`
  clears a log deadline, so a key holds at most one kind of TTL;
  a successful CAS or incr keeps the wall deadline, like it keeps
  the log one. The deadline rides snapshots like any other, so a
  node that installs one keeps expiring the key on schedule, and
  expiry fires a `del` watch event like a log-entry expiry. The
  `ttl` query reports the wall side too — `wall_ttl` the whole
  seconds left (-2 the key does not exist, -1 it exists with no
  wall deadline) and `wall_deadline` the absolute Unix time, or
  None without one. It rides the same write path as a single
  `set` — group-commit batching, dedup, the response's log index
  advancing a session's watermark — and `{"op": "setex", "key":
  k, "value": v, "seconds": n}` is a pipeline op too. Seconds
  must be an integer from 1 to 1,000,000
  (`WALL_TTL_MAX_SECONDS`); a bad value is a client error and
  appends no log entry. The honest limit is the clock itself:
  the deadline is identical on every node, but each node
  enforces it against its own clock, so two nodes may disagree
  briefly about whether a key is alive — which is why this is
  opt-in, and the log-entry TTL stays the default.
- **Absolute wall-clock expiry** — since v0.49.0 `expireat key
  timestamp` (`Session.expireat(k, ts)`,
  `client.expireat(addr, k, ts)`, `expireat key timestamp` on the
  CLI) and `pexpireat key timestamp_ms` (`Session.pexpireat(k,
  ts_ms)`, `client.pexpireat(addr, k, ts_ms)`, `pexpireat key
  timestamp_ms` on the CLI) set an absolute wall-clock deadline
  on a key that already exists — Redis EXPIREAT / PEXPIREAT, the
  wall-clock analogue of `expire`: the value is untouched, only
  the deadline changes, and a log-entry deadline the key had is
  dropped, so a key holds at most one kind of TTL. They answer 1
  when the key exists (the reply also carries `wall_deadline`,
  the absolute Unix time in seconds) and 0 when it does not — a
  missing key is a no-op, not an error — and a deadline already
  past deletes the key outright, still answering 1 with
  `deleted` set, and firing a `del` watch event like a `getex`
  whose absolute deadline was already past. The deadline is
  fixed by the leader at log time, so every replica applies the
  same deadline and it rides snapshots like a `setex` deadline;
  the key then dies by the same three enforcements — the
  background sweep every 100ms, the purge before each log entry
  applies, and the purge before serving a read. The timestamp
  must be a positive integer — Unix seconds for `expireat`,
  Unix milliseconds for `pexpireat` (the leader divides by 1000
  before the entry is logged) — and a bad value is a client
  error and appends no log entry. It rides the same write path
  as an `expire` — group-commit batching, dedup, the response's
  log index advancing a session's watermark — and `{"op":
  "expireat", "key": k, "timestamp": t}` /
  `{"op": "pexpireat", "key": k, "timestamp_ms": t}` are
  pipeline ops too. The `ttl` query reports the deadline they
  set, in `wall_ttl` / `wall_deadline`, exactly like a `setex`
  deadline. The honest limit is the same clock as `setex`: the
  deadline is identical on every node, but each node enforces
  it against its own clock.
- **Remove a deadline** — since v0.144.0 `persist key`
  (`Session.persist(k)`, `client.persist(addr, k)`, `persist
  key` on the CLI) removes a key's deadline — Redis PERSIST:
  whichever kind is recorded, log-entry or wall-clock, is
  cleared, the value is untouched, and the key then lives
  until deleted. It answers 1 when a deadline was removed
  and 0 when the key is missing or had none — both no-ops,
  not errors — and the reply names what went: `deadline`,
  the cleared log-entry purge index, and `wall_deadline`,
  the cleared absolute Unix time, each None when that kind
  was not the one recorded, the same dual reporting the TTL
  queries do. It rides the same write path as an `expire` —
  group-commit batching, dedup (a retry returns the first
  attempt's 1 instead of the second clear's 0), the
  response's log index advancing a session's watermark —
  and `{"op": "persist", "key": k}` is a pipeline op too. A
  pure expiry change fires no watch event, like an `expire`.
  The honest limit: PERSIST cannot say how long the key
  would have lived beyond naming the deadline it removed —
  for a log-entry key that index is exact, but how much
  wall-clock time it stood for was never knowable.
- **Conditional expiry** — since v0.145.0 `expire`,
  `expireat`, and `pexpireat` carry Redis 7's condition flags
  (`Session.expire(k, N, nx=True)`, `client.expireat(addr, k,
  ts, gt=True)`, `expire key N --xx --gt` on the CLI, and the
  flags on pipelined `expireat` / `pexpireat` ops): NX sets
  the deadline only when the key has none, XX only when it
  has one, GT / LT only when the new deadline is strictly
  greater / less than the recorded one. A key with no
  deadline counts as an infinite TTL for GT / LT, exactly as
  Redis has it, so GT never sets on a persistent key and LT
  always does; XX may combine with GT or LT, NX with
  nothing, and GT and LT never together — the invalid
  combinations are client errors that append no log entry.
  The condition is decided at apply time, at the entry's
  exact position in the log, against whichever deadline kind
  is recorded, so every replica and a dedup retry decide
  identically: a condition not met answers 0, leaves value
  and deadline untouched, and names the recorded deadline in
  `deadline` / `wall_deadline`, the dual reporting the TTL
  queries do. NX / XX are kind-blind — a key holds at most
  one kind, so either kind counts as having a deadline, and
  a winning conditional expire switches kind like an
  unconditional one. The honest limit is GT / LT across
  kinds: a new log-entry index against a recorded Unix time
  (or the reverse) names no order, since how much wall-clock
  time a log distance stands for is unknowable, so a
  cross-kind GT / LT is never met and the recorded deadline
  stands, rather than inventing a conversion. A deadline
  already past still deletes outright, but only when its
  condition is met.
- **Relative wall-clock expiry** — since v0.146.0 `pexpire key
  milliseconds` (`Session.pexpire(k, ms)`,
  `client.pexpire(addr, k, ms)`, `pexpire key milliseconds` on
  the CLI) sets a wall-clock deadline a relative count of
  milliseconds out on a key that already exists — Redis
  PEXPIRE, the relative analogue of `pexpireat` for a caller
  who wants a duration, not a timestamp (and the wall-clock
  analogue of `expire`'s log-entry count). The leader fixes
  the absolute deadline at log time — its clock plus the
  count, like a `setex` — so every replica applies the same
  deadline, it rides snapshots like any other, and a dedup
  retry returns the first attempt's deadline instead of
  re-fixing a later one. The value is untouched, a log-entry
  deadline the key had is dropped, it answers 1 when the key
  exists (the reply also carries `wall_deadline`) and 0 when
  it does not, and it carries the same NX / XX / GT / LT
  condition flags as the rest of the expire family, decided
  at apply time. Milliseconds must be an integer from 1 to
  1,000,000,000, the cap SET ... PX carries; a bad value is
  a client error and appends no log entry, and a positive
  count is never already past, so there is no
  delete-outright path. It rides the same write path as an
  `expireat` — group-commit batching, dedup, the response's
  log index advancing a session's watermark — and `{"op":
  "pexpire", "key": k, "milliseconds": n}` is a pipeline op
  too, flags included. The honest limit is the same clock
  as `setex`: the deadline is identical on every node, but
  each node enforces it against its own clock.
- **Millisecond wall-clock set** — since v0.147.0 `psetex key
  value milliseconds` (`Session.psetex(k, v, ms)`,
  `client.psetex(addr, k, v, ms)`, `psetex key value
  milliseconds` on the CLI) writes the key with a wall-clock
  TTL counted in milliseconds — Redis PSETEX, the
  millisecond analogue of `setex` for a sub-second or
  precisely counted duration (argument order follows this
  repo's `setex key value seconds`). The leader fixes the
  absolute deadline at log time — its clock plus the count,
  like a `pexpire` — so every replica applies the same
  deadline, it rides snapshots like any other, and a dedup
  retry returns the first attempt's result instead of
  re-fixing a later deadline. Like a plain `set` it is a
  fresh life for the key: any deadline it had, log-entry or
  wall-clock, is replaced, so a key holds at most one kind
  of TTL, and the write fires a `set` watch event. It
  answers like a `setex` — the plain write response, with
  the deadline read back through `ttl` / `pttl`.
  Milliseconds must be an integer from 1 to 1,000,000,000,
  the cap SET ... PX carries, and a value is required; a
  bad request is a client error and appends no log entry,
  and a positive count is never already past, so there is
  no delete-outright path. It rides the same write path as
  a `setex` — group-commit batching, dedup, the response's
  log index advancing a session's watermark — and `{"op":
  "psetex", "key": k, "value": v, "milliseconds": n}` is a
  pipeline op too. The honest limit is the same clock as
  `setex`: the deadline is identical on every node, but
  each node enforces it against its own clock.
- **SET NX / XX / KEEPTTL** — since v0.50.0 `set key value
  [--nx | --xx] [--keepttl]` (`Session.set(k, v, nx=True, ...)`,
  `set key value --nx` on the CLI) carries Redis's SET options:
  NX sets only when the key does not exist, XX only when it
  does, and KEEPTTL preserves the deadline a plain set would
  clear — log-entry or wall-clock — instead of dropping it. The
  reply carries `set` 1 when the key was written, 0 when the
  condition failed and nothing changed, so a plain set answers
  `set` 1 too. The outcome is decided at apply time, at the
  entry's exact position in the log, like a CAS: two concurrent
  conditional sets race in log order and exactly one wins, and
  a retry with the same session id returns the first attempt's
  result instead of setting twice. A losing set writes nothing
  at all — the value and any deadline stay exactly as they
  were — and fires no watch event; a winning one fires a `set`
  event with the new value, like a plain set. NX and XX
  together, or KEEPTTL with a fresh TTL, is a client error and
  appends no log entry. It rides the same write path as a
  single `set` — group-commit batching, dedup, the response's
  log index advancing a session's watermark — and `{"op":
  "set", "key": k, "value": v, "nx": true}` is a pipeline op
  too. The honest limit is the same one every single-key
  conditional write has: NX is a claim, not a lease — a key
  claimed by NX lives until it is deleted or overwritten, so
  pair it with a TTL for a lock with an expiry.
- **SET with GET** — since v0.51.0 `set key value [--get]`
  (`Session.set(k, v, get=True)`, `set key value --get` on the
  CLI) carries Redis's SET GET option: one round trip both
  swaps the value and reports what it replaced — the reply
  carries `old_value`, the value the key held at the entry's
  exact position in the log, or None when the key was absent.
  A losing conditional set answers `old_value` None, like
  Redis answering nil when the condition fails, and writes
  nothing at all — value and deadline untouched, no watch
  event — while a winning one fires a `set` event with the new
  value, like a plain set. GET changes nothing about the
  write itself: a winning GET set clears the deadline like a
  plain set, or keeps it with KEEPTTL, and it composes with
  NX / XX and with a fresh TTL exactly like the other flags.
  The old value rides the same write path as a single `set` —
  group-commit batching, dedup (a retry with the same session
  id returns the first attempt's old value instead of setting
  twice), the response's log index advancing a session's
  watermark — and `{"op": "set", "key": k, "value": v, "get":
  true}` is a pipeline op too. The honest limit is the same
  one getset already has: the old value is whatever the key
  held when the entry applied, so a concurrent write that
  lands first in the log is the old value you get back.
- **SET with EX / PX** — since v0.52.0 `set key value [--ex
  seconds | --px milliseconds]` (`Session.set(k, v, ex=n,
  px=n)`, `set key value --ex n` / `--px n` on the CLI)
  carries Redis's SET EX / PX options: an inline wall-clock
  TTL on SET, instead of the separate `setex` op — the leader
  fixes the absolute deadline at log time (now + seconds, now
  + milliseconds / 1000), so every replica applies the same
  deadline and the key dies when the wall clock reaches it,
  enforced by the same three paths as a `setex` deadline: the
  background sweep every 100ms, the purge before each log
  entry applies, and the purge before serving a read. A
  winning EX/PX set is a fresh life for the key: any
  log-entry deadline it had is dropped, so a key still holds
  at most one kind of TTL, and a plain `set` clears an EX/PX
  deadline like any other wall deadline. EX and PX are
  mutually exclusive, and neither rides with a log-entry TTL
  or with KEEPTTL — Redis rejects all three combinations, and
  the server rejects them as client errors that append no log
  entry. It composes with NX / XX and with GET exactly like
  the other flags: a losing conditional set writes nothing,
  deadline included, and answers `old_value` None with GET.
  The `ttl` query reports the deadline it sets, in `wall_ttl`
  / `wall_deadline`, exactly like a `setex` deadline. It rides
  the same write path as a single `set` — group-commit
  batching, dedup (a retry with the same session id returns
  the first attempt's result instead of setting twice, and the
  deadline stays the first attempt's), the response's log index
  advancing a session's watermark — and `{"op": "set", "key":
  k, "value": v, "ex": n}` is a pipeline op too. The honest
  limit is the same clock as `setex`: the deadline is
  identical on every node, but each node enforces it against
  its own clock.
- **SET with EXAT / PXAT** — since v0.53.0 `set key value
  [--exat timestamp | --pxat timestamp_ms]` (`Session.set(k,
  v, exat=t, pxat=t)`, `set key value --exat t` / `--pxat t`
  on the CLI) carries Redis's SET EXAT / PXAT options: an
  absolute wall-clock deadline inline on SET, the absolute
  analogue of EX / PX — EXAT names the deadline as Unix
  seconds, PXAT as Unix milliseconds, and the timestamp
  itself is the deadline, recorded as-is by the leader, so
  every replica applies the same one and the key dies when
  the wall clock reaches it, enforced by the same three paths
  as a `setex` deadline: the background sweep every 100ms,
  the purge before each log entry applies, and the purge
  before serving a read. A winning EXAT/PXAT set is a fresh
  life for the key: any log-entry deadline it had is dropped,
  so a key still holds at most one kind of TTL, and a plain
  `set` clears an EXAT/PXAT deadline like any other wall
  deadline. EXAT and PXAT are mutually exclusive, and neither
  rides with EX or PX, with a log-entry TTL, or with KEEPTTL
  — Redis rejects all of those combinations, and the server
  rejects them as client errors that append no log entry. A
  timestamp must be a positive integer — the same validation
  `expireat` / `pexpireat` use for the same absolute
  deadline. A deadline already past at log time deletes the
  key outright at apply time instead of recording a deadline
  nobody could honour, like an `expireat` whose deadline was
  already past: the set still answers `set` 1, with
  `deleted` set when a key actually went, and the apply path
  fires a `del` watch event for it — a past deadline on a
  missing key writes nothing and fires nothing, and a losing
  conditional set deletes nothing either. It composes with
  NX / XX and with GET exactly like the other flags: a losing
  conditional set writes nothing, deadline included, and
  answers `old_value` None with GET, while a winning GET set
  with a past deadline reports the old value it replaced.
  The `ttl` query reports the deadline it sets, in `wall_ttl`
  / `wall_deadline`, exactly like a `setex` deadline. It rides
  the same write path as a single `set` — group-commit
  batching, dedup (a retry with the same session id returns
  the first attempt's result instead of setting twice, and the
  deadline stays the first attempt's), the response's log index
  advancing a session's watermark — and `{"op": "set", "key":
  k, "value": v, "exat": t}` is a pipeline op too. The honest
  limit is the same clock as `setex`: the deadline is
  identical on every node, but each node enforces it against
  its own clock.
- **Bit operations** — since v0.46.0 `setbit key offset bit`
  (`Session.setbit(k, offset, bit)`, `client.setbit(addr, k,
  offset, bit)`, `setbit key offset bit` on the CLI) sets one
  bit in the string at the key to 0 or 1 and answers with the
  old bit value (`old_bit`) and the new value, and `getbit key
  offset` (`Session.getbit(k, offset)`, `client.getbit(addr, k,
  offset)`, `getbit key offset` on the CLI) answers the bit at
  the offset — Redis SETBIT / GETBIT. Bit 0 is the most
  significant bit of the first byte, bit 7 the least
  significant, bit 8 the most significant bit of the second
  byte, and so on. A missing key counts as an empty string, so
  a setbit creates it and a getbit on it answers 0; when the
  offset lies past the end the gap is padded with zero bytes,
  and a getbit past the end answers 0. The outcome is decided
  at apply time, at the entry's exact position in the log, like
  a CAS: a retry with the same session id returns the first
  attempt's old bit instead of setting twice. A successful
  setbit fires a `set` watch event with the new value and keeps
  the key's TTL deadline, like a CAS. A value that is not a byte
  string fails with `setbit_failed` and reason `wrongtype`
  instead of writing — a bit op reads the value as bytes, one
  byte per character (latin-1), so a value holding a character
  above U+00FF has no byte form to set a bit in. A getbit on
  such a value is a client error, not a bit. The offset must be
  an integer from 0 to 1,000,000 (`SETBIT_MAX_OFFSET`): a
  negative offset or a bit other than 0 or 1 is a client error
  and appends nothing, and the cap keeps one entry from growing
  a value without limit — the same scale as the setrange cap,
  for the same reason. A getbit rides the same ReadIndex path as
  a `get`, so it carries the same session watermark and is
  exactly as linearizable. `{"op": "setbit", "key": k,
  "offset": n, "bit": b}` is a pipeline op too.
  The honest limit is the encoding itself: the store's values
  are strings, so a bit op treats each character as one byte —
  a value written as multi-byte UTF-8 text is read as its
  latin-1 characters, not its UTF-8 bytes, and a character
  above U+00FF is not a byte string at all.
- **Bitwise combination** — since v0.60.0 `bitop operation
  destkey key [key ...]` (`Session.bitop(dest, operation, keys)`,
  `client.bitop(addr, dest, operation, keys)`, `bitop AND dest
  k1 k2 ...` on the CLI) combines the string values at the source
  keys bitwise — AND, OR, XOR, or NOT (NOT takes exactly one
  source key) — stores the result at the destination, and answers
  with the result length (`bitop`) and the result value itself —
  Redis BITOP. The result is as long as the longest input, missing
  keys count as empty (all-zero) strings, and a shorter input is
  padded with zero bytes, so AND zeroes a missing tail while OR /
  XOR keep the long key's tail whole. When every input is missing
  or empty the result is the empty string: the destination is
  deleted instead of storing an empty value, answering `bitop` 0
  with `deleted` set when a key actually went. A bitop is a fresh
  set of its destination, so it clears the destination's TTL
  deadline, like a plain set — unlike a setbit, which keeps it —
  and it fires a `set` watch event with the result, or a `del`
  event when the empty result deletes the destination. The outcome
  is decided at apply time, at the entry's exact position in the
  log, like a CAS: a retry with the same session id returns the
  first attempt's length instead of combining twice. A source value
  that is not a byte string fails with `bitop_failed` and reason
  `wrongtype` instead of writing, and a bad operation, an empty
  key list, or more than 1000 keys (`BITOP_MAX_KEYS`) is a client
  error and appends nothing — NOT with two keys is one too. The
  operation is matched case-insensitively and normalized to upper
  case before it is logged, so every node applies the same
  spelling. `{"op": "bitop", "key": d, "operation": "AND", "keys":
  [k1, k2, ...]}` is a pipeline op too. The result rides in the
  store as a plain string, so it survives snapshots and replay
  exactly like any other value. The honest limit is the same
  encoding as setbit: a value holding a character above U+00FF
  has no byte form to combine.
- **Bit counting** — since v0.61.0 `bitcount key [start end
  [BYTE|BIT]]` (`Session.bitcount(k, start, end, mode)`,
  `client.bitcount(addr, k, start, end, mode)`, `bitcount key
  [start end] [--mode BYTE|BIT]` on the CLI) answers how many
  bits are set to 1 in the string at the key, 0 when the key
  does not exist — Redis BITCOUNT. With no range the whole value
  is counted; with `start` and `end` only that slice is — bytes
  in BYTE mode (the default), bits in BIT mode, bit 0 the most
  significant bit of the first byte, exactly like getbit's
  numbering. A negative bound counts back from the end, an
  out-of-range bound is clamped, like a getrange, so a range
  with start past end counts 0 rather than raising. It is a pure
  read — no log entry, no state change, no watch event — and it
  rides the same ReadIndex path as a `get`, so it carries the
  same session watermark and is exactly as linearizable, and a
  stale bitcount is served from a follower lease exactly like a
  stale `get`. A value that is not a byte string is a client
  error, not a count, like a getbit on it; `start` and `end`
  come as a pair, and a mode with no range is a client error,
  and the mode is matched case-insensitively and normalized to
  upper case before it is served, so every node counts the same
  range. Like getbit and strlen it is a read, so it is not a
  pipeline op. The honest limit is the same encoding as setbit:
  a value holding a character above U+00FF has no byte form to
  count.
- **Geo** — since v0.62.0 `geoadd key lon lat member [lon lat
  member ...]` (`Session.geoadd(k, members)`,
  `client.geoadd(addr, k, members)`, `geoadd key lon lat member
  ...` on the CLI) adds members with positions to the geo set at
  the key and answers with the number of members that did not
  exist before — Redis GEOADD — and `geodist key member1 member2
  [unit]` (`Session.geodist(k, m1, m2, unit)`,
  `client.geodist(addr, k, m1, m2, unit)`, `geodist key m1 m2
  [--unit m|km|mi|ft]` on the CLI) answers the distance between
  two members — Redis GEODIST — in metres by default, or km, mi,
  or ft. Longitude must be in -180..180 and latitude in
  -85.05112878..85.05112878, Redis's ranges; a member whose
  position is updated is not counted, and a member repeated in
  one call counts once, at its last position. A missing key is
  created as an empty geo set, and a geodist on a missing key or
  between a member and one that is not in the set answers None,
  like a get on a missing key. The members ride in the store as
  a JSON blob with a marker prefix, like a hash — the JSON maps
  member names to [lon, lat] pairs, dumped with sorted keys and
  no spaces, so the encoding is a pure function of the members
  and every node applying the same log computes the same bytes —
  and the distance is the haversine over the stored coordinates
  divided by the unit's metres, so every unit agrees on the same
  underlying distance. The outcome is decided at apply time, at
  the entry's exact position in the log, like a CAS: a retry with
  the same session id returns the first attempt's count instead
  of adding twice. A key holding a plain string fails a geoadd
  with `geoadd_failed` and reason `wrongtype` instead of writing,
  and a geodist on one is a client error, not a distance. At most
  1000 members per geoadd, like a pfadd batch, so one entry never
  carries an unbounded list. A successful geoadd keeps the key's
  TTL deadline, like an hset, and fires a `set` watch event with
  the new value; a failed one fires nothing. A geodist rides the
  same ReadIndex path as a `get`, so it carries the same session
  watermark and is exactly as linearizable, and a stale geodist
  is served from a follower lease exactly like a stale `get`.
  `{"op": "geoadd", "key": k, "members": [[lon, lat, m], ...]}`
  is a pipeline op too; like hget and hgetall a geodist is a
  read, so it is not one. The honest limit is the encoding
  itself: positions are stored as plain longitude/latitude pairs,
  not as Redis's 52-bit geohash scores in a sorted set, so there
  is no radius search yet — GEORADIUS / GEOSEARCH would need the
  geohash ordering — and a distance computed here is the exact
  haversine, which can differ from Redis's geohash-quantized
  answer by a fraction of a metre (Palermo to Catania: 166274.26
  m here, 166274.15 m in Redis's documentation).
- **Streams (XADD)** — since v0.63.0 `xadd key [id] field value
  [field value ...]` (`Session.xadd(k, fields, id="*")`,
  `client.xadd(addr, k, fields, id)`, `xadd key id f1 v1 ...` on
  the CLI) appends one entry to the stream at the key and answers
  with the ID the entry got — Redis XADD. The ID is `*`
  (auto-generate), an explicit `ms-seq`, or `ms-*` (auto
  sequence); a missing key is created as an empty stream — unless
  the call carries NOMKSTREAM (since v0.84.0), in which case a
  missing key answers ok with no ID, Redis's nil reply, and
  creates nothing at all, while an existing stream still appends
  exactly like a plain xadd. An auto ID's millisecond is fixed by
  every replica resolves the same ID — a millisecond past the
  stream's top takes sequence 0, one equal to it or behind it
  takes the top millisecond with the next sequence — so an auto
  ID is always greater than the top, however far into the future
  an explicit ID ran. An explicit ID must be greater than the
  stream's top item, like Redis: one equal or smaller fails with
  `xadd_failed` and reason `id_not_greater` and writes nothing,
  and a field repeated in one call counts once, at its last
  value, like an hset. The entries ride in the store as a JSON
  blob with a marker prefix, like a hash — the JSON is the
  entries in ID order plus the top ID, dumped with sorted keys
  and no spaces, so the encoding is a pure function of the
  entries and every node applying the same log computes the same
  bytes. The outcome is decided at apply time, at the entry's
  exact position in the log, like a CAS: a retry with the same
  session id returns the first attempt's ID instead of appending
  twice. A key holding a plain string fails an xadd with
  `xadd_failed` and reason `wrongtype` instead of writing. At
  most 1000 fields per xadd, like an hset batch, so one entry
  never carries an unbounded list. A successful xadd keeps the
  key's TTL deadline, like an hset, and fires a `set` watch event
  with the new value; a failed one fires nothing, and neither
  does a NOMKSTREAM no-op on a missing key, since nothing
  changed.
  `{"op": "xadd", "key": k, "pairs": [[f, v], ...], "id": id}`
  is a pipeline op too. The honest limit is the growth itself:
  every entry stays in the one blob, and the blob rides every
  snapshot and replay whole — XTRIM (v0.66.0) is the way to keep
  it bounded.
- **Streams (XADD with inline MAXLEN / MINID trim)** — since
  v0.85.0 `xadd key [id] field value ... [MAXLEN [~|=] n |
  MINID [~|=] id] [KEEPREF|DELREF|ACKED]`
  (`Session.xadd(k, fields, id, nomkstream, trim_strategy,
  trim_threshold, trim_approximate, trim_mode)`,
  `client.xadd(addr, k, fields, id, nomkstream, trim_strategy,
  trim_threshold, trim_approximate, trim_mode)`, `xadd key id f1
  v1 ... [--maxlen [~|=]n | --minid [~|=]id] [--trim-mode
  KEEPREF|DELREF|ACKED]` on the CLI) caps the stream as entries
  are appended — Redis's `XADD ... MAXLEN ~ n` — the same trim
  XTRIM does, applied after the entry is appended, so the new
  entry counts toward the length and can itself be trimmed:
  MAXLEN 0 trims it straight back out. The reply carries the new
  ID and `trimmed`, how many entries went, and a trim that
  empties the stream deletes the key outright, like an xtrim
  that took the last entry, with `deleted` set — while the ID of
  the entry trimmed straight back out is still answered. The top
  ID never moves, so an xadd after the trim still refuses an ID
  at or below the old top — unless the trim emptied the stream
  and deleted the key, in which case the old top is forgotten
  with it, exactly as Redis forgets it once the stream is gone.
  The outcome is decided at apply time, at the entry's exact
  position in the log, like a CAS, so a retry with the same
  session id returns the first attempt's ID and trimmed count
  instead of appending twice, and a successful xadd with a trim
  keeps the key's TTL deadline when entries remain, like an
  xadd. A trim that leaves entries fires a `set` watch event
  with the new value, a trim that empties the stream fires a
  `del`, and the mode governs consumer-group references exactly
  like xtrim's: DELREF — and no mode at all, the default —
  drops the pending reference of a trimmed entry, KEEPREF keeps
  it, and ACKED (since v0.86.0) drops only entries already acked
  by every group, stopping at the first one some group has not
  acked. It is a
  pipeline op too. A bad trim — a bad strategy, a threshold of
  the wrong shape, a threshold / approximate flag / mode without
  a strategy — is a client error and appends nothing. The honest
  limit is the same growth as xadd: the whole stream is one
  blob, so a trim still rewrites the blob whole — there is no
  index over entries.
- **Streams (XLEN / XRANGE)** — since v0.64.0 `xlen key`
  (`Session.xlen(k)`, `client.xlen(addr, k)`, `xlen key` on the
  CLI) answers the number of entries in the stream at the key, 0
  when the key does not exist — Redis XLEN — and `xrange key
  start end [COUNT n]` (`Session.xrange(k, start, end, count)`,
  `client.xrange(addr, k, start, end, count)`, `xrange key start
  end [--count n]` on the CLI) answers the entries whose IDs fall
  in [start, end], in ID order — Redis XRANGE — as [id, {field:
  value}] pairs. The bounds are "-", "+" (the whole stream), a
  bare millisecond (that millisecond, sequence 0), or a full
  "ms-seq"; a start past the end answers an empty list rather
  than an error, like a getrange with start past end, and a
  missing key answers 0 / an empty list. COUNT caps how many
  entries one call returns, like Redis's COUNT — None means no
  cap, 0 answers an empty list. Both are pure reads through the
  same ReadIndex path as a `get`, so they are exactly as
  linearizable and a stale xlen / xrange is served from a
  follower lease like a stale `get`; a session read after its
  own xadd counts and shows the entry that xadd appended. A
  plain string value is a client error, not a count or a list,
  and a bad bound or count is one too. Like hget and geodist
  they are reads, so neither is a pipeline op. The honest limit
  is the same growth as xadd: the whole stream is one blob, so
  a range still reads the blob to filter it — there is no index
  over entries.
- **Streams (XREVRANGE)** — since v0.81.0 `xrevrange key end
  start [COUNT n]` (`Session.xrevrange(k, end, start, count)`,
  `client.xrevrange(addr, k, end, start, count)`, `xrevrange key
  end start [--count n]` on the CLI) answers the entries whose
  IDs fall in [start, end], in reverse ID order — Redis
  XREVRANGE — as [id, {field: value}] pairs. The arguments name
  the range the way Redis spells them, end first, then start —
  so the usual whole-stream call is `xrevrange key + -`, the
  mirror of `xrange key - +`. The bounds are the same "-", "+",
  bare millisecond, and full "ms-seq" as XRANGE; an end below
  the start answers an empty list rather than an error, like an
  xrange with a start past the end, and a missing key answers an
  empty list. COUNT caps how many entries one call returns, like
  Redis's COUNT — None means no cap, 0 answers an empty list —
  taken from the newest end, so COUNT 2 answers the two newest
  entries in the range. It is a pure read through the same
  ReadIndex path as a `get`, so it is exactly as linearizable
  and a stale xrevrange is served from a follower lease like a
  stale `get`; a session read after its own xadd shows the entry
  that xadd appended, newest first. A plain string value is a
  client error, not a list, and a bad bound or count is one too.
  Like xrange it is a read, so it is not a pipeline op. The
  honest limit is the same growth as xadd: the whole stream is
  one blob, so a reverse range still reads the blob to filter
  it — there is no index over entries.
- **Streams (XREAD)** — since v0.65.0 `xread key id [key id ...]
  [COUNT n] [BLOCK ms]` (`Session.xread(keys, ids, count, block)`,
  `client.xread(addr, keys, ids, count, block)`, `xread k1 0-0 k2
  $ [--count n] [--block ms]` on the CLI) answers the entries
  appended to one or more streams after one ID per stream — Redis
  XREAD — as [[key, [[id, {field: value}], ...]], ...], only the
  streams that hold at least one entry after their id riding
  along, in the order the keys were given, so a stream with
  nothing new is simply absent. Each id is "$" (only entries after
  the stream's top at the read index), a bare millisecond (that
  millisecond, sequence 0), or a full "ms-seq"; COUNT caps how
  many entries one stream returns, like Redis's COUNT — None means
  no cap, 0 answers nothing for that stream. BLOCK waits up to
  that many milliseconds for a new entry when the first read finds
  none — the leader long-polls the watched stream keys, the same
  watch/condition pattern a watch RPC uses, so the wait holds no
  lock — and the reply carries `timed_out` when the wait expired
  with no new entry; BLOCK 0 (wait forever) is capped at 25s,
  like a watch, since the transport socket times out at 30s. A
  "$" is resolved once, at the read index, so a blocking read that
  wakes on a new entry still measures from the top the call
  started with. It is a pure read through the same ReadIndex path
  as a `get`, so it is exactly as linearizable and a session read
  after its own xadd shows the entry that xadd appended — but a
  stale read from a follower lease answers immediately with
  current data and never blocks. A plain string value is a client
  error, not a list, and a bad key, id, count, or block is one
  too. Like hget and geodist it is a read, so it is not a pipeline
  op. The honest limit is the same growth as xadd: the whole
  stream is one blob, so a read still scans the blob to filter
  it — there is no index over entries — and consumer groups are a
  separate read: XREADGROUP (v0.67.0) hands entries to one
  consumer of a group instead of reading the stream raw. XGROUP
  SETID / DESTROY / DELCONSUMER (v0.69.0) manage the groups
  themselves: SETID rewinds or fast-forwards a group's last
  delivery (and optionally sets its entries-read count), DESTROY
  drops a whole group, and DELCONSUMER drops one consumer and its
  pending entries.
- **Streams (XTRIM)** — since v0.66.0 `xtrim key MAXLEN [~|=]
  threshold [KEEPREF|DELREF|ACKED]` or `xtrim key MINID [~|=]
  threshold [KEEPREF|DELREF|ACKED]` (`Session.xtrim(k, strategy,
  threshold, approximate, mode)`, `client.xtrim(addr, k, strategy,
  threshold, approximate, mode)`, `xtrim key MAXLEN [~]n` /
  `xtrim key MINID id` on the CLI) trims a stream from the front
  — Redis XTRIM — and answers with the number of entries removed.
  MAXLEN keeps at most the threshold newest entries; MINID drops
  every entry with an ID below the threshold ("-", "+", a bare
  millisecond, or a full "ms-seq"). A missing key answers 0, and
  a plain string value is a client error, not a count. The top ID
  never moves when entries are trimmed, so an xadd after a trim
  still refuses an ID at or below the old top — but a trim that
  empties the stream deletes the key outright, like an hdel that
  removes the last field, so a later xadd starts a fresh stream
  and the old top is forgotten with the key, exactly as Redis
  forgets it once the stream is gone. The outcome is decided at
  apply time, at the entry's exact position in the log, like a
  CAS, so a retry with the same session id returns the first
  attempt's count instead of trimming twice, and a successful
  xtrim keeps the key's TTL deadline when entries remain, like an
  xadd. A trim that removes entries fires a `set` watch event
  with the new value, a trim that empties the stream fires a
  `del`, and a trim that removes nothing fires nothing.
  `{"op": "xtrim", "key": k, "strategy": "MAXLEN"|"MINID",
  "threshold": n|"ms-seq", "approximate": true,
  "mode": "KEEPREF"|"DELREF"|"ACKED"}` is a pipeline op too. The
  "~" flag is accepted and ignored — this store trims exactly,
  since there is no radix tree whose nodes need a visit budget —
  and the mode governs consumer-group references: DELREF — and no
  mode at all, the default — drops the pending reference of a
  trimmed entry, so the entry stops being pending in every group;
  KEEPREF keeps it, so the entry stays pending even though its
  data is gone; ACKED (since v0.86.0) drops only entries already
  acked by every group — an entry counts as acked by a group
  when the group has read it and it is no longer pending there —
  stopping at the first entry some group has not acked, so a
  later acked entry behind an unacked one stays. The honest limit is the same
  growth as xadd: the whole stream is one blob, so a trim still
  rewrites the blob whole — there is no index over entries.
- **Streams (XREADGROUP)** — since v0.67.0 `xgroup_create key group
  [start] [--mkstream] [--entries-read n]`, `xreadgroup key group consumer [id]
  [--count n] [--noack] [--block ms]`, `xack key group id ...`, and `xpending key
  group` (`Session.xgroup_create(k, group, start_id, mkstream,
  entries_read)`,
  `Session.xreadgroup(k, group, consumer, id, count, noack, block)`,
  `Session.xack(k, group, *ids)`, `Session.xpending(k, group)`,
  `client.xgroup_create(addr, k, group, start_id, mkstream,
  entries_read)`,
  `client.xreadgroup(addr, k, group, consumer, id, count, noack,
  block)`,
  `client.xack(addr, k, group, ids)`,
  `client.xpending(addr, k, group)`, and the same four on the CLI)
  are consumer groups — Redis XGROUP CREATE / XREADGROUP / XACK /
  XPENDING. A group starts reading from "$" (only entries appended
  after the group is created), "0" (from the very first entry), a
  bare millisecond, or a full "ms-seq", and MKSTREAM creates the
  stream when the key does not exist yet. An optional ENTRIESREAD,
  since v0.83.0, sets the group's entries-read count at birth, so
  XINFO GROUPS reports it at once instead of only after a later
  SETID. XREADGROUP with ">" hands
  a consumer the entries appended after the group's last delivery —
  in ID order, at most COUNT of them — and marks each one pending
  for that consumer, moving the last delivery to the last entry
  handed out, so two consumers reading ">" split the entries
  between them and each entry goes to exactly one consumer; with
  any other ID ("0", a bare millisecond, or a full "ms-seq") it
  re-reads the consumer's own pending entries at or after the ID,
  and each re-read raises that entry's delivery count by one, so a
  consumer can tell a first delivery from a retry. A NOACK re-read
  is the exception: it hands the entries back without raising the
  delivery count or re-stamping the delivery time, so it reads as
  a peek — the entry's idle keeps running from its last real
  delivery — while the consumer's own last-seen stamp still
  moves. NOACK delivers without recording the entries pending,
  though the last delivery still advances. Since v0.68.0 a ">"
  readgroup may carry BLOCK:
  when the group has nothing to hand out yet it waits up to that
  many milliseconds for a new entry — the leader long-polls the
  watched stream key, the same watch/condition pattern a watch RPC
  and a blocking XREAD use, so the wait holds no lock — and the
  reply carries `timed_out` when the wait expired with no new entry;
  BLOCK 0 (wait forever) is capped at 25s, like a watch, since the
  transport socket times out at 30s. The wait happens on the leader
  before the delivery is logged, so the delivery itself is still
  decided at apply time, at the entry's exact position in the log,
  like any other readgroup — a blocked delivery still replicates
  through the log and still marks its entries pending on every
  node. BLOCK is only honoured for a ">" read: an explicit-ID read
  re-reads pending entries that already exist, so there is nothing
  new to wait for and it answers at once, like Redis — and a
  missing key or group fails at once too, instead of waiting out
  the block for a group that no entry could make deliverable. A
  retry with the same session id skips the wait and returns the
  first attempt's entries instead of delivering twice, and BLOCK
  is not a pipeline op — a blocking readgroup goes as its own
  request, since a block would stall the whole pipeline batch.
  XACK acknowledges pending entries — for any
  consumer, since an ack names the entry, not its holder — and
  answers how many actually left the pending list. XPENDING
  answers the summary: the pending count, the smallest and largest
  pending ID, and the per-consumer counts sorted by consumer name.
  Since v0.71.0 it also answers the per-entry form — see the
  changelog below — one dict per pending entry, in ID order, with
  who holds it, how many times it has been delivered, and how
  long it has been idle, bounded by an ID range, capped by a
  count, and filterable by consumer and by a minimum idle time.
  Since v0.72.0 XCLAIM takes a pending entry over from another
  consumer once it has been idle long enough — FORCE regardless
  of idle, RETRYCOUNT to set its delivery count, JUSTID to
  answer only the claimed IDs — and a missing key or group fails
  a claim with `no_group`, like an ack.
  The groups ride in the stream blob with the entries, so they
  survive snapshots and replay exactly like the entries, and the
  blob stays a pure function of (entries, groups), so every node
  computes the same bytes. A group that already exists fails with
  `xgroup_create_failed` / `group_exists`, a missing key or group
  fails a readgroup or an ack with `no_group`, and a missing key
  or group fails XPENDING as a client error, not a summary of
  zeros — a typo'd group name must not read as "nothing pending".
  A plain string value fails all of them with `wrongtype`. The
  outcomes are decided at apply time, at each entry's exact
  position in the log, like a CAS, so a retry with the same session
  id returns the first attempt's entries or count instead of
  delivering or acking twice — a redelivery only ever comes from a
  fresh explicit-ID read, never from a retry. XREADGROUP, XACK,
  and XCLAIM are writes, not reads: handing entries out, acking
  them, and claiming them mutate the pending list and the last
  delivery, and the mutation must replicate through the log like
  any other, so every node agrees on who holds what; XPENDING is
  a pure read through the same ReadIndex path as a `get`. Trimming drops the pending
  reference of a trimmed entry by default (DELREF, and no mode at
  all); KEEPREF keeps it, so the entry stays pending even though
  its data is gone, and a later explicit-ID re-read simply skips
  it. `{"op": "xgroup_create", ...}`, `{"op": "xreadgroup", ...}`,
  `{"op": "xack", ...}`, and `{"op": "xclaim", ...}` are pipeline
  ops too; like other reads,
  XPENDING is not one. The honest limits are the same growth as
  xadd — the whole stream is one blob, so a readgroup still scans
  the blob — and the scope: XTRIM's ACKED mode behaves like
  KEEPREF in this version. Since v0.76.0 a ">" readgroup may carry
  CLAIM — Redis 8.4's XREADGROUP CLAIM,
  `xreadgroup key group consumer [--claim min-idle-ms]` — which
  first claims the pending entries idle at least that long, from
  any consumer, longest idle first, and then reads new entries:
  COUNT is one shared budget across the claim and the new entries,
  and the reply carries `claimed` — one dict per claimed entry,
  with its idle at claim time and how many times it had been
  delivered before — alongside `entries`, claimed first, then new.
  With an explicit ID the claim is ignored, like Redis, and NOACK
  does not apply to claimed entries. A blocked CLAIM read answers
  at once when idle entries are already there to claim, and since
  v0.91.0 it wakes the moment a pending entry crosses the idle
  threshold mid-BLOCK — the wait is capped at the next threshold
  crossing, Redis 8.4's wakeup — so a blocked CLAIM read in a
  quiet stream claims the entry as soon as it becomes claimable
  instead of waiting out its block.
- **Streams (multi-stream XREADGROUP)** — since v0.77.0
  `xreadgroup_multi [[key, id], ...] group consumer [--count n]
  [--noack]` (`Session.xreadgroup_multi(streams, group, consumer,
  count, noack)`, `client.xreadgroup_multi(addr, streams, group,
  consumer, count, noack)`, `xreadgroup-multi group consumer k1 id1
  k2 id2 ...` on the CLI) reads entries for one consumer of one
  group across several streams in a single call — Redis XREADGROUP
  with STREAMS. One group name, one consumer, one [key, id] pair
  per stream, and the same group must exist on every stream. Each
  stream reads like a single-stream xreadgroup — ">" hands out the
  entries appended after that group's last delivery on that stream,
  any other ID ("0", a bare millisecond, or a full "ms-seq")
  re-reads the consumer's own pending entries on that stream — and
  COUNT is one shared budget across all the streams, in the order
  they were given, so a stream early in the list can take the whole
  budget and leave nothing for the later ones. The reply carries
  `streams` — the [key, [[id, {field: value}], ...]] pairs for
  every stream that handed out at least one entry, in the order the
  streams were given, like XREAD — so a stream with nothing for
  this consumer is simply absent. The whole call is one log entry,
  so the deliveries across streams are atomic: a missing key or a
  missing group on any stream fails the whole call with
  `xreadgroup_failed` / `no_group` — and a plain string value
  fails with `wrongtype` — and the failure is decided before
  anything is delivered, so a failed call writes nothing on any
  stream. A delivery stamps the consumer's last-seen time and
  records the newest entry it handed that consumer on that stream,
  per stream, so XINFO CONSUMERS reports the idle and the lag per
  stream, like a single-stream delivery. It rides the same write
  path as any other readgroup — group-commit batching, dedup (a
  retry with the same session id returns the first attempt's
  streams instead of delivering them twice), the response's log
  index advancing a session's watermark. At most 1000 streams per
  call, like an xack batch, so one entry never carries an unbounded
  list. The honest limits are the scope: there is no pipeline op,
  so a multi-stream read goes as its own request, like a blocking
  readgroup. BLOCK landed in v0.78.0, CLAIM in v0.79.0.
- **Streams (BLOCK for multi-stream XREADGROUP)** — since v0.78.0
  `xreadgroup_multi [[key, id], ...] group consumer [--count n]
  [--noack] [--block ms]` (`Session.xreadgroup_multi(streams,
  group, consumer, count, noack, block)`,
  `client.xreadgroup_multi(addr, streams, group, consumer, count,
  noack, block)`, `xreadgroup-multi group consumer k1 id1 k2 id2
  ... [--block ms]` on the CLI) waits on a multi-stream read: when
  no stream has anything to hand out yet, the call blocks until a
  new entry lands on any of its ">" streams, or the block expires
  — Redis XREADGROUP BLOCK with STREAMS. The leader watches every
  ">" stream key at once, so an entry on the second stream wakes a
  wait that started on the first, and the reply carries
  `timed_out` when the wait expired with nothing delivered; BLOCK
  0 waits up to the server's 25s cap, like a watch. A call with
  entries already waiting on any stream — new entries on a ">"
  stream, or the consumer's own pending entries on an explicit-ID
  stream — answers at once, and so does a call whose key or group
  is missing on some stream: the failure comes back immediately
  instead of after the block expires. With explicit IDs only the
  block is ignored, like a single-stream explicit-ID read. The
  wait happens on the leader before the delivery is logged, so the
  delivery itself is still decided at apply time, at the entry's
  exact position in the log, like any other multi-stream read —
  and a retry whose first attempt already applied skips the wait
  and returns the first attempt's streams. The honest limit is
  the watch itself: only the ">" streams are watched, so a pending
  entry claimed over to this consumer mid-BLOCK on an explicit-ID
  stream does not wake the wait — the next call sees it — and a
  change on a ">" stream that hands out nothing (an ack, a trim)
  wakes the wait all the same, which then answers empty with
  `timed_out` false, like a single-stream wake on a
  non-delivery change.
- **Streams (CLAIM for multi-stream XREADGROUP)** — since v0.79.0
  `xreadgroup_multi [[key, id], ...] group consumer [--claim
  min-idle-ms]` (`Session.xreadgroup_multi(streams, group,
  consumer, count, noack, block, claim_min_idle_ms)`,
  `client.xreadgroup_multi(addr, streams, group, consumer, count,
  noack, block, claim_min_idle_ms)`, `xreadgroup-multi group
  consumer k1 id1 k2 id2 ... [--claim ms]` on the CLI) claims idle
  pending entries inline during a multi-stream read — Redis 8.4's
  XREADGROUP CLAIM, per ">" stream: before handing out new entries
  on that stream, the read takes over the pending entries idle at
  least that long, from any consumer, longest idle first, moving
  each one to the reading consumer, raising its delivery count by
  one, and re-stamping its delivery time, like an xclaim inline in
  the read, and then reads new entries on that stream. COUNT is one
  shared budget across the claim and the new entries on every
  stream, in the order the streams were given, so a stream early in
  the list can take the whole budget — its claims and then its new
  entries — and leave nothing for the later ones, and the reply
  carries `claimed` — one [key, [{id, idle_ms, deliveries}, ...]]
  pair per stream that claimed at least one entry, in the order the
  streams were given — alongside `streams`, claimed first, then
  new, like Redis. With an explicit ID on a stream the claim is
  ignored on that stream, like Redis, and NOACK does not apply to
  claimed entries: the transfer of ownership is the point, so they
  stay pending, now held by this consumer. A blocked CLAIM read
  answers at once when idle entries are already there to claim on
  any ">" stream — the BLOCK wait peeks them too — and a claim that
  takes nothing writes nothing at all. An entry with no provable
  idle — its deliveries all came from replays of pre-v0.71.0 log
  entries and so carries no stamp — is skipped, like an xclaim
  without FORCE, and one whose data was trimmed away under KEEPREF
  is skipped too, like an xclaim on it. Since v0.91.0 the wait
  also wakes the moment a pending entry on any ">" stream crosses
  the idle threshold mid-BLOCK — the wait is capped at the next
  threshold crossing, Redis 8.4's wakeup — so a blocked CLAIM read
  in a quiet stream claims the entry as soon as it becomes
  claimable instead of waiting out its block.
- **Streams (XAUTOCLAIM)** — since v0.73.0
  `xautoclaim key group consumer min-idle-ms [start] [--count n]
  [--justid]` is XAUTOCLAIM — claiming pending entries in bulk
  from a dead consumer, the reaper loop to XCLAIM's one-off
  takeover: it walks the group's pending list in ID order from
  just after `start` ("0-0" or "0" from the very first pending
  entry, a bare millisecond, or a full "ms-seq") and takes over
  every entry idle at least the minimum — the milliseconds since
  its last delivery, measured against the wall-clock millisecond
  the leader fixed at log time, like an xclaim — moving it to
  the claiming consumer, raising its delivery count by one, and
  re-stamping its delivery time to the claim's time, so the idle
  measures since this claim. COUNT caps how many pending
  entries one call examines (default 100), not how many it
  claims — a call can return fewer than COUNT claimed entries
  when the ones it examined were too fresh to take — and the
  reply carries `next`, the ID to pass as `start` on the next
  call, "0-0" when the scan reached the end of the pending
  list, so a reaper pages through the whole pending list one
  call at a time. A pending entry whose data is gone — trimmed
  away under KEEPREF, so there is nothing left to return — is
  dropped from the pending list and reported under `deleted`,
  like Redis's third reply element, and JUSTID answers only
  the claimed IDs. An entry with no provable idle — its
  deliveries all came from replays of pre-v0.71.0 log entries
  and so carries no stamp — is skipped, like an xclaim without
  FORCE, and there is no FORCE here: Redis has none for
  XAUTOCLAIM either. It is a write through the log like an
  xclaim, decided at apply time, so a retry with the same
  session id returns the first attempt's cursor and entries
  instead of claiming them twice, and a call that claims
  nothing and deletes nothing writes nothing at all; a missing
  key or group — or a plain string value, or a bad group,
  consumer, start, minimum idle, or count — fails as a client
  error, not an empty claim. `Session` methods, `client`
  module functions, a pipelined xautoclaim, and the
  `xautoclaim` command on the CLI.
  `tests/test_xautoclaim.py` proves it: store-level the claim
  moving entries in ID order with exact idle times from fixed
  stamps and the cursor at the end, the cursor paging through
  the pending list one entry at a time, COUNT bounding the
  entries examined rather than the entries claimed, too-fresh
  and unstamped entries skipped, JUSTID answering only IDs,
  a trimmed KEEPREF entry reported deleted and dropped from
  the pending list, COUNT 0 claiming nothing and leaving the
  cursor where it was, a start past the last pending entry
  answering empty, missing keys and groups, wrongtype, and bad
  arguments; and cluster-level the full flow replicated to every
  node, idle times that grow as time passes, the cursor paging
  through a fresh batch, the options end to end, bad arguments
  as client errors with no log entry, session methods, the
  module functions from a follower, a pipelined autoclaim,
  snapshot + restart survival, and the CLI end to end.
  The honest limit is the scan itself: COUNT bounds the work
  per call, but the entries examined are the pending list's,
  and the whole stream is still one blob, so a reaper over a
  huge pending list still walks it — just a bounded slice at a
  time.
- **Streams (XGROUP SETID / DESTROY / DELCONSUMER /
  CREATECONSUMER)** — since
  v0.69.0 `xgroup_setid key group [id] [--entries-read n]`,
  `xgroup_destroy key group`, `xgroup_delconsumer key group
  consumer`, and — since v0.82.0 — `xgroup_createconsumer key
  group consumer` (`Session.xgroup_setid(k, group, id,
  entries_read)`, `Session.xgroup_destroy(k, group)`,
  `Session.xgroup_delconsumer(k, group, consumer)`,
  `Session.xgroup_createconsumer(k, group, consumer)`,
  `client.xgroup_setid(addr, k, group, id, entries_read)`,
  `client.xgroup_destroy(addr, k, group)`,
  `client.xgroup_delconsumer(addr, k, group, consumer)`,
  `client.xgroup_createconsumer(addr, k, group, consumer)`, and
  the same four on the CLI) manage consumer groups — Redis XGROUP
  SETID / DESTROY / DELCONSUMER / CREATECONSUMER. SETID moves a group's
  last-delivered ID — "$" (the stream's top at apply time), "0"
  (from the very first entry), a bare millisecond, or a full
  "ms-seq", even one past the stream's top, so a later ">" read
  hands out nothing until entries pass it — so a group can be
  rewound to re-read entries or fast-forwarded past them, and the
  pending entries are untouched: a SETID moves the read position,
  it does not ack or drop anything. An optional ENTRIESREAD sets
  the group's entries-read count, stored alongside the group in
  the blob, so it survives snapshots and replay like the rest of
  the group. A SETID to the ID the group already holds, with no
  new entries-read, writes nothing at all, like an xtrim that
  removed nothing, and fires no watch event. DESTROY drops the
  whole group — pending entries and all — and answers 1 when the
  group existed and was destroyed, 0 when the stream exists but
  the group does not, while a missing key fails with
  `xgroup_destroy_failed` / `no_group`; the stream itself and its
  entries are untouched, so a group can be created again from
  scratch. DELCONSUMER drops one consumer and every entry it held
  pending — the entries themselves stay in the stream, only their
  pending record goes — and answers how many pending entries the
  consumer held, 0 when it held none or did not exist at all.
  CREATECONSUMER creates a consumer in a group without handing it
  anything — so it shows up in XINFO CONSUMERS at once, with
  pending 0 and an idle measured from its creation — and answers 1
  when it was created, 0 when it already existed, including a
  consumer holding pending entries from replays of pre-v0.70.0 log
  entries, which carry no sighting. All four are writes, not reads: the mutation replicates through the
  log like any other, so every node agrees on the groups, and the
  outcome is decided at apply time, at the entry's exact position
  in the log, like a CAS, so a retry with the same session id
  returns the first attempt's result instead of managing twice —
  a retry after a successful destroy answers 0, the group already
  gone. A missing key or group fails a setid, a delconsumer, or a
  createconsumer with `no_group`, and a plain string value fails
  all four with `wrongtype`. A setid that moves the read position,
  a destroy that removes a group, a delete that drops pending
  entries, and a create that adds a consumer each fire a `set`
  watch event with the new blob value; a no-op one fires nothing.
  `{"op": "xgroup_setid", ...}`,
  `{"op": "xgroup_destroy", ...}`,
  `{"op": "xgroup_delconsumer", ...}`, and
  `{"op": "xgroup_createconsumer", ...}` are pipeline ops too. The
  honest limits are the same growth as xadd — the whole stream is
  one blob, so a SETID still rewrites the blob whole — and the
  scope: the entries-read count is stored but never reported back
  without XINFO, and there is no way to list the groups on a stream
  without it — that is what XINFO (v0.70.0) is for.
- **Streams (XINFO)** — since v0.70.0 `xinfo STREAM key`,
  `xinfo GROUPS key`, and `xinfo CONSUMERS key group`
  (`Session.xinfo_stream(k)`, `Session.xinfo_groups(k)`,
  `Session.xinfo_consumers(k, group)`,
  `client.xinfo_stream(addr, k)`,
  `client.xinfo_groups(addr, k)`,
  `client.xinfo_consumers(addr, k, group)`, and `xinfo STREAM|GROUPS|
  CONSUMERS key [group]` on the CLI) are stream introspection —
  Redis XINFO. STREAM reports the stream itself: `length` the
  number of entries, `last_generated_id` the top ID ("0-0" when
  the stream holds no entries yet, as a group created with
  MKSTREAM on an empty stream does), `groups` how many consumer
  groups the stream has, and — since v0.87.0 — `entries-added`
  the count of entries ever appended, which survives trims and
  deletes that shrink `length`: the count rides in the stream
  blob and advances by one at xadd apply time, so an entry
  trimmed straight back out by an inline MAXLEN 0 still counts
  — it was appended — while a stream deleted outright loses the
  counter with the key, like Redis, and a fresh stream starts
  at 0 again. A stream created before v0.87.0 carries no counter
  until its next append, and reports the entries still present
  as the count until then — the entries it lost to trims before
  the upgrade are not counted — and — since v0.88.0 —
  `max-deleted-entry-id` the ID of the last entry a trim or
  delete took, "0-0" when nothing was ever deleted: the ID rides
  in the stream blob alongside the counter and advances at apply
  time to the greatest ID among the entries that went, so it
  never moves backwards when an older entry goes after a newer
  one already did, and a stream deleted outright loses the record
  with the key, like Redis. A stream created before v0.88.0
  carries no record until its first delete after the upgrade, and
  reports "0-0" until then — the entries it lost before the
  upgrade are not knowable. `first_entry` / `last_entry`
  the [id, {field: value}] pairs at the ends of the stream, None
  when it holds no entries. GROUPS reports one dict per group, sorted by
  group name: `name`, `last_delivered_id` — the last entry the
  group was handed, None when it was created on an empty stream
  with "$" and nothing has been handed out yet — `entries_read` —
  the count an XGROUP SETID ... ENTRIESREAD set, None when no
  SETID ever set it — `lag` — the entries appended after the
  group's last delivery that it has not read yet, counted from
  `entries-added` since v0.89.0 — `entries-added` minus the
  entries appended at or before its last delivery, a count the
  group carries in the blob and every ">" delivery advances, so
  a trim or delete that took entries the group never read no
  longer makes it undercount; the lag follows the position, not
  `entries_read` — a SETID that sets ENTRIESREAD reports the
  count it set, and the lag follows the ID it moved to — and
  `pending` — the entries handed out and not yet acked.
  CONSUMERS reports one dict per consumer of the group, sorted
  by consumer name: `name`, `pending` — the entries handed out
  to that consumer and not yet acked — `idle` — the milliseconds
  since that consumer was last handed an entry, None when it was
  never handed one through a delivery this version stamped — and,
  since v0.74.0, `lag` — the entries in the stream past the
  newest entry ever handed to that consumer, the per-consumer
  analogue of the group's lag, counted from `entries-added`
  since v0.89.0 the same way — `entries-added` minus the entries
  appended at or before that newest entry, a count the
  consumer's record carries and every delivery that moves it
  advances — None when its deliveries all came from replays of
  pre-v0.74.0 log entries, which carry no last-delivered ID.
  The idle time is
  tracked, not guessed: every xreadgroup stamps the consumer's
  last-seen millisecond — fixed by the leader at log time, like an
  xadd auto ID, so every replica records the same stamp and a
  replay or a snapshot restores it exactly — in the group's
  `consumers` map in the stream blob, so it survives snapshots
  and replay like the rest of the group, and a delivery records
  the newest entry ID it handed that consumer there too, and the
  entries appended at or before it, so the lag is tracked the
  same way. A NOACK delivery stamps it too,
  and so does a re-read — and a claim records the newest entry it
  claimed as the claiming consumer's last delivery, though never
  moving a last delivery backwards past an entry the consumer was
  already handed; only a read that hands out nothing records
  nothing, since it writes nothing at all — so a consumer only
  appears once it has been handed at least one entry, and a
  consumer whose pending entries were all acked is still listed,
  with pending 0, until XGROUP DELCONSUMER drops it, record and
  all (the reply carries `consumer_dropped` 1 when a last-seen
  record went, so a delete that only dropped a sighting still
  fires its watch event). All three are pure reads through the
  same ReadIndex path as a `get`, so they are exactly as
  linearizable and a stale read from a follower lease is served
  like a stale `get`; like other reads, none is a pipeline op. A
  missing key fails all three as a client error, not an empty
  report, a missing group fails CONSUMERS the same way, and a
  plain string value fails all three with `wrongtype`. The
  subcommand is matched case-insensitively and normalized to upper
  case before it is served, so every node reports the same
  spelling. The honest limits are the same growth as xadd — the
  whole stream is one blob, so a report still reads the blob whole
  — and the scope: the lag is counted from `entries-added` since
  v0.89.0, so a trim no longer makes it undercount — but a group
  or consumer from before v0.89.0 carries no count of its own, so
  its lag is derived from the counters when they can prove it and
  counted from the entries still in the stream when they cannot,
  which still undercounts when a trim took entries past its last
  delivery; and a claim of an entry the counters cannot place
  leaves a consumer's count where it was, so its lag can
  undercount until its next ">" delivery; and a delivery that
  carries a group past entries deleted from the middle of its
  unread range leaves its count short by those entries, so its
  lag can overcount by them until the counters can prove the
  position again; and entries handed to other consumers
  count as lag for this one, since it has not read them — the lag
  is how far behind the stream head the consumer sits, not how
  many entries it still holds pending; there is no radix tree, so
  no `radix-tree-keys` / `radix-tree-nodes`; and an idle of None is
  the honest answer for a consumer whose deliveries all came from
  replays of pre-v0.70.0 log entries, which carry no stamp, and a
  lag of None the honest answer for one whose deliveries all came
  from replays of pre-v0.74.0 log entries, which carry no
  last-delivered ID; and a stream created before v0.87.0
  undercounts `entries-added` by the entries it lost to trims
  before the upgrade, since the counter starts from the entries
  still present; and a stream created before v0.88.0 reports
  `max-deleted-entry-id` "0-0" until its first delete after the
  upgrade, since the record starts from the deletions after it.
- **Streams (XINFO STREAM FULL)** — since v0.92.0 `xinfo STREAM key
  --full [--count n]` (`Session.xinfo_stream(k, full=True, count=n)`,
  `client.xinfo_stream(addr, k, full=True, count=n)`, and `xinfo
  STREAM key --full [--count n]` on the CLI) is Redis XINFO STREAM
  FULL: the summary fields of XINFO STREAM — `length`,
  `last_generated_id`, `entries_added`, `max_deleted_entry_id` —
  plus `entries`, every entry still in the stream as [id, {field:
  value}] pairs in ID order, at most `count` of them when a count
  is given, and `groups`, one dict per group, sorted by group name,
  carrying the XINFO GROUPS fields (`name`, `last_delivered_id`,
  `entries_read`, `lag`) plus `pel`, the group's pending entries in
  ID order, each with `id`, `consumer`, `idle` — the milliseconds
  since it was last delivered, None when it was never delivered
  through a delivery this version stamped — and `deliveries`, and
  `consumers`, one dict per consumer, sorted by consumer name,
  carrying `name`, `seen_time` and `active_time` — the milliseconds
  since that consumer was last handed an entry — and `pel`, that
  consumer's pending entries in ID order, each with `id`, `idle`
  and `deliveries`. The count caps the entries only: the groups
  ride whole, like Redis's COUNT. The two consumer times are the
  same measurement, honestly: this store records a delivery as the
  consumer's only interaction, stamping `last_seen_ms` on delivery
  and on nothing else, so there is no second clock to report — a
  consumer that only ever polled an empty group is not listed at
  all, like in XINFO CONSUMERS. All three reports ride the same
  ReadIndex path as a `get`, so a FULL report is exactly as
  linearizable, and a missing key, a plain string value, or a bad
  count fails the same way the summary form does. The honest
  limits are the same growth as xadd — the whole stream is one
  blob, so a FULL report still reads the blob whole — and the
  scope: there is no radix tree, so no `radix-tree-keys` /
  `radix-tree-nodes`, and the lag and idle rules are the same ones
  the summary and per-group forms carry.
- **HyperLogLog** — since v0.47.0 `pfadd key element [element ...]`
  (`Session.pfadd(k, *elements)`, `client.pfadd(addr, k, *elements)`,
  `pfadd key element ...` on the CLI) adds elements to the
  HyperLogLog at the key and answers `pfadd` 1 when at least one
  register rose — the HLL was modified — and 0 when every element
  was already counted, plus `estimate`, the cardinality estimate
  after the add; and `pfcount key` (`Session.pfcount(k)`,
  `client.pfcount(addr, k)`, `pfcount key` on the CLI) answers the
  estimate, 0 when the key does not exist — Redis PFADD / PFCOUNT.
  A missing key is created as an empty HLL. The registers are
  16384 one-byte registers (precision 14, Redis's default), hashed
  with SHA-256 of the element's UTF-8 bytes — deterministic across
  processes and nodes, so every node applying the same log computes
  the same bytes — and the estimate is the standard HyperLogLog one
  with the small-range (linear counting) and large-range
  corrections, good to under 1% once the cardinality is past a few
  thousand. The outcome is decided at apply time, at the entry's
  exact position in the log, like a CAS: a retry with the same
  session id returns the first attempt's pfadd flag and estimate
  instead of adding twice. A successful pfadd fires a `set` watch
  event with the new value — but only when a register rose: a
  pfadd that changed nothing fires nothing, like a failed setnx —
  and keeps the key's TTL deadline, like a CAS. A plain string
  value fails a pfadd with `pfadd_failed` and reason `wrongtype`
  instead of writing, and a pfcount on one is a client error, not
  an estimate. At most 1000 elements per pfadd, like an mget batch,
  so one entry never carries an unbounded list. A pfcount rides
  the same ReadIndex path as a `get`, so it carries the same
  session watermark and is exactly as linearizable.
  `{"op": "pfadd", "key": k, "elements": [...]}` is a pipeline op
  too. The honest limit is the precision itself: the estimate is
  probabilistic — it can be off by a few percent at small counts
  and by ~0.8% (one standard error) at large ones — and each HLL
  key costs ~16 KiB of registers however few elements it holds, so
  an HLL is the wrong shape for counting ten things exactly.
- **Hashes** — since v0.55.0 `hset key field value [field value ...]`
  (`Session.hset(k, fields)`, `client.hset(addr, k, fields)`,
  `hset key f1 v1 f2 v2 ...` on the CLI) sets fields in the hash
  at the key and answers with the number of fields that did not
  exist before — Redis HSET — and `hget key field`
  (`Session.hget(k, field)`, `client.hget(addr, k, field)`,
  `hget key field` on the CLI) answers the value of one field,
  None when the key does not exist or the field is not set —
  Redis HGET. A missing key is created as an empty hash, and a
  field overwritten with a new value is not counted, so the count
  is the number of fields the call added; a field repeated in one
  call counts once, at its last value. The fields ride in the
  store as a JSON object with a marker prefix, like the HLL
  blob — the JSON is dumped with sorted keys and no spaces, so
  the encoding is a pure function of the fields and every node
  applying the same log computes the same bytes — and the hash
  survives snapshots and replay exactly like any other value. The
  outcome is decided at apply time, at the entry's exact position
  in the log, like a CAS: a retry with the same session id returns
  the first attempt's count instead of setting twice. A key
  holding a plain string fails an hset with `hset_failed` and
  reason `wrongtype` instead of writing, and an hget on one is a
  client error, not a field. A successful hset keeps the key's
  TTL deadline, like a CAS, and fires a `set` watch event with the
  new value; a failed one fires nothing. An hget rides the same
  ReadIndex path as a `get`, so it carries the same session
  watermark and is exactly as linearizable. At most 1000 pairs
  per hset, like a pfadd batch, so one entry never carries an
  unbounded list. `{"op": "hset", "key": k, "pairs": [[f, v],
  ...]}` is a pipeline op too. The honest limit is the encoding
  itself: a plain `get` on a hash key returns the encoded blob,
  not a field, and the string ops see the blob as a plain string,
  exactly as they see an HLL blob.
- **Hash field removal and listing** — since v0.56.0 `hdel key
  field [field ...]` (`Session.hdel(k, *fields)`,
  `client.hdel(addr, k, fields)`, `hdel key f1 f2 ...` on the
  CLI) deletes fields from the hash at the key and answers with
  the number of fields actually removed — Redis HDEL — and
  `hgetall key` (`Session.hgetall(k)`, `client.hgetall(addr, k)`,
  `hgetall key` on the CLI) answers the whole field map as one
  JSON object, an empty dict when the key does not exist — Redis
  HGETALL. A missing key or a missing field counts 0 on an hdel,
  not an error, and a field repeated in one call counts once;
  removing the last field deletes the key outright, like Redis —
  the key leaves the sorted index and takes its deadline with
  it. The outcome is decided at apply time, at the entry's exact
  position in the log, like a CAS: a retry with the same session
  id returns the first attempt's count instead of deleting
  twice. A key holding a plain string fails an hdel with
  `hdel_failed` and reason `wrongtype` instead of writing, and
  an hgetall on one is a client error, not a field map. An hdel
  that leaves fields behind keeps the key's TTL deadline, like
  an hset, and fires a `set` watch event with the new value;
  an hdel that takes the last field fires a `del` event instead,
  like a getdel; an hdel that removes nothing fires nothing.
  An hgetall rides the same ReadIndex path as a `get`, so it
  carries the same session watermark and is exactly as
  linearizable. At most 1000 fields per hdel, like an hset
  batch, so one entry never carries an unbounded list.
  `{"op": "hdel", "key": k, "fields": [f, ...]}` is a pipeline
  op too. The honest limit is the same encoding as hset: a plain
  `get` on a hash key still returns the encoded blob.
- **Hash length and field presence** — since v0.57.0 `hlen key`
  (`Session.hlen(k)`, `client.hlen(addr, k)`, `hlen key` on the
  CLI) answers the number of fields in the hash at the key, 0
  when the key does not exist — Redis HLEN — and `hexists key
  field` (`Session.hexists(k, field)`, `client.hexists(addr, k,
  field)`, `hexists key field` on the CLI) answers 1 when the
  field is set, 0 when the key does not exist or the field is
  not set — Redis HEXISTS. Both are pure reads: no log entry,
  no state change, no watch event, and the TTL deadline is
  untouched — a hash's size and one field's presence are read
  off the applied state machine exactly like an hget. A key
  holding a plain string makes both a client error, not a count
  or a 0, like an hgetall on a plain string. Both ride the same
  ReadIndex path as a `get`, so they carry the same session
  watermark and are exactly as linearizable, and they survive
  snapshots and replay exactly like any other hash read — the
  blob is a plain string in the store, so nothing about the
  encoding changes. The honest limit is the same encoding as
  hset: a plain `get` on a hash key still returns the encoded
  blob, and there is still no way to list field names without
  their values — that is what hgetall is for.
- **Hash field and value listings** — since v0.58.0 `hkeys key`
  (`Session.hkeys(k)`, `client.hkeys(addr, k)`, `hkeys key` on
  the CLI) answers every field name in the hash at the key,
  sorted, an empty list when the key does not exist — Redis
  HKEYS — `hvals key` (`Session.hvals(k)`,
  `client.hvals(addr, k)`, `hvals key` on the CLI) answers
  every field value, in sorted field order, an empty list when
  the key does not exist — Redis HVALS — and `hmget key field
  [field ...]` (`Session.hmget(k, fields)`,
  `client.hmget(addr, k, fields)`, `hmget key f1 f2 ...` on the
  CLI) answers the values of the requested fields, aligned
  with the request, None per missing field and all None when
  the key does not exist — Redis HMGET. All three are pure
  reads: no log entry, no state change, no watch event, and
  the TTL deadline is untouched — the listings are read off
  the applied state machine exactly like an hget. A key
  holding a plain string makes all three a client error, not
  a list, like an hgetall on a plain string. All three ride
  the same ReadIndex path as a `get`, so they carry the same
  session watermark and are exactly as linearizable, and they
  survive snapshots and replay exactly like any other hash
  read — the blob is a plain string in the store, so nothing
  about the encoding changes. The values `hvals` returns are
  aligned with `hkeys` — the value at position i is the value
  of the field at position i in the sorted field list — so the
  two calls together rebuild the map; `hmget` answers in the
  order the caller asked, not sorted order, and a field
  repeated in one call is answered once per occurrence, so the
  reply never shifts after a miss or a repeat, like an mget.
  At most 1000 fields per hmget, like an hdel batch. Like
  hget and hgetall they are reads, so they are not pipeline
  ops. The honest limit is the same encoding as hset: a plain
  `get` on a hash key still returns the encoded blob.
- **Hash field scan** — since v0.59.0 `hscan key cursor [MATCH
  pattern] [COUNT n]` (`Session.hscan(k, cursor, match, count)`,
  `client.hscan(addr, k, cursor, match, count)`, `hscan key
  cursor [--match pattern] [--count n]` on the CLI) answers one
  page of the hash at the key — the [field, value] pairs from
  the cursor on, in sorted field order, and the next cursor to
  pass back, 0 when the scan is done — Redis HSCAN. The cursor
  is an offset into the sorted field list: start at 0 and keep
  going until a reply answers 0. COUNT is how many fields one
  call examines (a hint, like Redis's COUNT — default 10, at
  most 1000), MATCH a glob pattern — `*`, `?`, `[abc]` —
  applied to field names, so a selective MATCH can answer a
  page with no pairs at all and a cursor still to go. A missing
  key answers cursor 0 with an empty page. It is a pure read:
  no log entry, no state change, no watch event, and the TTL
  deadline is untouched — the page is read off the applied
  state machine exactly like an hget. A key holding a plain
  string makes it a client error, not a page. It rides the same
  ReadIndex path as a `get`, so it carries the same session
  watermark and is exactly as linearizable, and it survives
  snapshots and replay exactly like any other hash read — the
  blob is a plain string in the store, so nothing about the
  encoding changes. `Session.hscan_all` / `client.hscan_all`
  walk the pages in one call and answer every pair in sorted
  field order, plus `pages`, how many RPCs the walk took. Like
  hget and hgetall it is a read, so it is not a pipeline op.
  The honest limit is the same encoding as hset: a plain `get`
  on a hash key still returns the encoded blob — and the scan
  as a whole is not a snapshot: each page is linearizable on
  its own, but a field written or deleted between pages can be
  missed, or appear in a later page if it sorts ahead of the
  cursor, like the keys scan.
- **Key enumeration** — since v0.31.0 one `keys` RPC lists the
  store's keys (`client.keys(prefix, limit, start_after)`,
  `Session.keys(prefix, limit, start_after)`, `keys --prefix p
  --limit 100 --start-after k` on the CLI): every matching key in
  sorted order, at most 1000 per reply, with `truncated` saying
  whether more matched and `next_start_after` naming the last key
  returned. Since v0.32.0 a scan takes a `start_after` cursor — an
  exclusive lower bound on the sorted key order — so a client
  pages through a large keyspace by passing back the previous
  page's last key (or `next_start_after`), with no repeats and no
  gaps while the state is unchanged; `keys_all` does the walk in
  one call and returns every key plus the page count. The scan
  rides the same ReadIndex/lease path as a single `get` — one
  leadership confirmation, one apply wait — so each page reflects
  the committed state as of one read index, exactly as
  linearizable, and a stale scan is served from a follower lease
  exactly like a stale `get`. The reply carries the same
  `read_index` / `read_term`, so a session advances its read
  watermark from a scan like any other read. Honest limit: the
  pages are individually linearizable, but the enumeration as a
  whole is not a snapshot — a key written or deleted between pages
  can be missed, or appear in a later page if it sorts ahead of
  the cursor. Since v0.33.0 the state machine keeps a sorted
  index of its keys (`KVStore._keys`, maintained with `bisect` on
  write: a `set` of a new key inserts it in sorted order, a `del`
  removes it), so a page seeks to its cursor with bisect and
  walks at most one page past it — O(page + log n) instead of
  sorting the whole matching keyspace per page. The index is
  derived state, exactly like the dict: replaying the log
  rebuilds it entry by entry and loading a snapshot rebuilds it
  from the snapshot state, so every node holding the same log
  computes the same index. Honest limit: the index is a plain
  Python list, so the bisect is O(log n) but inserting or
  removing a key shifts the tail of the list — a write of a new
  key or a delete of an existing one pays an O(n) memmove — and
  the index holds one pointer per key on top of the dict. A
  balanced tree would remove the memmove, but it would need a
  dependency or a hand-rolled tree for a store whose writes are
  fsync-bound anyway, so the list is the right trade for now.
- **Leader lease reads** — a leader that heard acks from a majority
  within the last 100ms (shorter than any follower's 150ms minimum
  election timeout, so no new leader can have been elected since)
  serves reads straight from its applied state, with no heartbeat
  round at all. Heartbeats go out every 50ms, so a healthy leader's
  lease is almost always fresh; sequential read throughput went from
  ~250-730 to ~1300-3500 ops/s (see Benchmark). If the lease is stale
  the read falls back to the ReadIndex heartbeat round, and a deposed
  leader holds no lease — stepping down clears it.
- **Follower lease reads** — since v0.20.0 a follower that heard
  from the current term's leader within the last 100ms (shorter
  than any follower's 150ms minimum election timeout, so no new
  leader can have been elected since) serves an explicit stale
  read (`get --stale`, `"stale_ok": true`) straight from its
  applied state instead of redirecting to the leader — no
  heartbeat round, no redirect hop, and the reply carries the
  applied index and term like any other read. The read is
  bounded-stale, not linearizable: it reflects the leader's
  committed state as of the follower's last heartbeat, so a write
  committed after that heartbeat may be missing — at most ~one
  heartbeat interval (50ms) plus apply lag behind the leader in a
  healthy cluster, and a partitioned follower stops serving within
  100ms of losing contact and redirects instead. Its applied state
  is always a committed prefix of that leader's log, never
  divergent state. The flag is opt-in on purpose: a plain read
  without it still redirects to the leader and is served
  linearizably, so the chaos harness's linearizability checks
  keep passing. Session reads never take this path either: they
  carry a watermark the follower may not have applied, so they
  still redirect to the leader, which waits for it.
- **ReadIndex reads** — a read records the leader's commit index,
  confirms leadership with a heartbeat round to a majority, and only
  returns once the state machine has applied up to that index, so the
  read is linearizable without writing a log entry. Pending reads
  register in a list resolved by the apply path; losing leadership
  mid-read fails them to a redirect, and a stalled apply falls back
  to a heartbeat-confirmed read after a timeout.
- **Log compaction via snapshotting** — once the log grows past a
  threshold (default 1000 entries), a node snapshots its state
  machine (`snapshot.json`: state + last included index/term) and
  discards the covered log prefix. A follower too far behind to catch
  up by AppendEntries receives the snapshot via InstallSnapshot
  (Raft §7) instead. A restarted node loads its snapshot and replays
  only the remaining log suffix.
- **Pre-vote** — before starting an election a candidate runs a
  pre-vote round (RequestPreVote, Raft dissertation §4.2.3) and only
  stands if a majority would vote for it. A voter refuses a pre-vote
  when it is the leader, when it heard from a live leader recently,
  or when the candidate's log is stale — and granting one changes no
  state. A partitioned node can therefore never inflate its term, so
  rejoining it cannot disrupt the leader or force a re-election.
- **Pipelined replication** — the leader keeps up to 10 AppendEntries
  batches in flight per follower (at most 32 entries each) instead of
  waiting for one reply before sending the next, so a lagging follower
  catches up in a few concurrent batches. Replies are applied as they
  arrive; a rejected batch backs `next_index` down from the follower's
  hint, bumps an epoch that invalidates stale in-flight replies, and
  re-dispatches from there. Commit advancement is unchanged — only
  current-term entries advance the commit index. A five-timeout
  failure budget keeps a dead peer from stalling writes, and at most
  one replication driver runs per peer.
- **Membership changes** — a client can add or remove a server while
  the cluster is live (`python3 -m raftkv.client add-server node4
  127.0.0.1:5004`, `remove-server node4`). Single-server changes, one
  at a time (Raft dissertation §6), now in two phases — a
  `joint_config` entry (C-old,new) then a `final_config` entry
  (C-new) — instead of one entry: while the transition is open, a
  commit, an election, or a lease needs a majority of BOTH configs,
  so an old-majority-only quorum can never commit anything and two
  leaders in one term stay impossible. The config is persisted with
  it, a new server replicates the whole log via
  AppendEntries/InstallSnapshot before it starts voting, and a
  removed server stops participating. A leader that removes itself
  steps down. The leader keeps replicating to a removed server until
  that server's commit index reaches the removal entry, so the removed
  server actually learns it was removed instead of timing out forever.
  If the driving leader dies mid-transition, the next leader finishes
  it on election; a snapshot taken mid-transition carries the joint
  config, and a node restarted mid-transition resumes in it.
- **Membership-change status** — since v0.23.0 the status RPC
  carries a `membership` object, and the client exposes it as
  `membership-status` (`--json` for the raw object): the current
  voting config, the joint config while a transition is open, which
  phase it is in (`stable`, `catching_up`, `joint_pending`,
  `joint_committed`, `final_pending`), and the change itself — the
  op (`add_server` / `remove_server`), the server, and the log
  indexes of its joint and final entries — plus the servers still
  catching up as non-voters and any removal the leader is still
  replicating. A client driving an add/remove only hears back once
  the change has fully committed, so this is the only way to see
  where an in-flight change stands; each node reports its own view,
  so a follower a heartbeat behind the leader may still show the
  previous phase. The op and server come from the joint entry
  itself, or — when a snapshot taken mid-transition has compacted
  it away — from diffing C-old against C-new.
- **Leader redirects** — a write or read sent to a follower returns the
  current leader's address; the client follows it automatically.
- **Client session deduplication** — a write may carry a
  `(client_id, request_id)` session id (`--client-id` / `--request-id`
  on the CLI). The leader records the pair when the entry applies, and
  a retry with the same pair — after a lost response, after a leader
  change, or while the first attempt is still in flight — returns the
  first attempt's result instead of appending a second log entry, so
  clients get at-most-once writes. The table is derived from the
  applied log, so a new leader rebuilds it by replay and a snapshot
  carries it; it is bounded (10,000 entries, oldest evicted first)
  and deterministic, so every node's table stays identical. Writes
  without a session id behave exactly as before.
- **Linearizable compare-and-swap** — `cas key expected value`
  (`python3 -m raftkv.client cas counter 41 42`) sets the key only if
  its current value equals `expected`, and fails distinctly when the
  key is missing (`missing_key`) versus when the value differs
  (`mismatch`, with the current value in the reply). The CAS rides
  the Raft log like any other write and its outcome is decided when
  the entry applies, at its exact position in the log, so it is
  linearizable: a read after a committed CAS sees the new value (or
  the old one, if it failed). With a session id a retry returns the
  first attempt's exact result — success or failure — instead of
  re-executing, and the result survives snapshots and leader changes
  with the dedup table.
- **Read-your-writes sessions** — `raftkv.client.Session` is one
  client under one `client_id`. Every write it acks advances its
  watermark to the log index and term of that write's entry (write
  responses now carry both, and a dedup retry reports the first
  attempt's index), and every read it issues carries the watermark:
  the serving node waits until it has applied up to that index
  before answering, so a client that wrote through the leader and
  then reads from any node — or from a new leader after a failover,
  which holds the committed write in its log and applies it once it
  commits its no-op entry — never sees its own write missing. A
  session read never falls back to serving whatever happens to be
  applied (that fallback exists only for plain reads); if the
  watermark is not applied in time it times out and the client
  retries. A watermark past the end of the node's log, or a term
  that does not match the entry at that index, is an error, not a
  wait. The CLI exposes the same read as `get --min-index N
  --session-term T`.
- **Monotonic-reads sessions** — since v0.18.0 the session also
  remembers the highest log index it has *read*: every read reply
  carries the applied index (and term) the returned value
  reflects, and every later read carries the higher of the write
  watermark and the read watermark, so the serving node waits
  until it has applied at least that far. A client that read a
  newer state never goes backwards to an older one — not when it
  moves between nodes, not after a failover to a leader that has
  not applied that far yet. The CLI exposes it as `get
  --min-read-index N --read-term T`, which wins over
  `--min-index` when it names the newer position.
- **Chunked snapshot streaming** — since v0.19.0 InstallSnapshot
  streams the snapshot in bounded chunks (64 KiB of serialized
  JSON each by default, `RaftNode(snapshot_chunk_size=...)` to
  tune) instead of one RPC carrying the whole state machine. Each
  chunk is acked before the next is sent, so a failed chunk aborts
  the transfer instead of leaving a half-installed snapshot, and
  a transfer resumes from chunk 0 on the next replication pass.
  The follower buffers chunks keyed by (term, leader, last
  included index, chunk total) and installs only once every chunk
  has arrived, in whatever order; a chunk for a newer snapshot
  drops the buffered prefix of the older one, so a superseded
  transfer can never complete from mixed pieces, and a duplicate
  chunk (a leader retry) is acked without storing it twice. A
  message with no chunk fields is still the old whole-snapshot
  form and installs immediately. Every chunk ack extends the
  leader lease like any other follower ack.
- **Watch/subscribe** — `node.watch.watch(key, callback)` (or
  `prefix=True` for a key prefix) fires the callback with
  `{"key", "value", "op"}` whenever a *committed* log entry changes
  that key: a set fires with the new value, a delete with
  `value=None`, a successful CAS like a set, and a failed CAS fires
  nothing. Notification happens in the apply path, so it fires
  exactly once per committed change, in log order, on every node
  that applies the entry — leader and followers alike. Watches are
  local to one node and in-memory only: not replicated, not
  persisted, not rebuilt on restart; a watcher re-registers after
  reconnecting. Callbacks run synchronously on the applying thread,
  so keep them short and non-blocking. Since v0.17.0 the same
  primitive is reachable over the wire: a client sends a `watch`
  RPC (`python3 -m raftkv.client --node 127.0.0.1:5001 watch k`,
  or `Session.watch("k")`) and the node long-polls — it waits up to
  the timeout for the first committed change and replies with every
  event that arrived, each carrying the log index of the entry that
  caused it. Any node can serve a watch, leader or follower, and a
  timed-out watch leaves nothing registered behind.
- **Chaos/fault-injection harness** — `scripts/chaos.py` starts a real
  3-node cluster and, on a seeded random schedule, SIGKILLs a node
  (a real crash, no clean shutdown) and restarts it while writer
  threads keep issuing committed writes with session ids. At the end
  it verifies every acked write reads back and every node reports the
  same commit/applied index, so no acked write is lost and no node
  diverges. The same scenario runs in-process as `tests/test_chaos.py`
  (seeded, 4 kill/restart cycles, 2 writers). Same seed, same faults,
  so a failure is reproducible: `python3 scripts/chaos.py --seed 7`.
  Since v0.22.0 `--membership` also drives a membership change
  mid-run: a fourth node is started and added while the kill/restart
  faults (and the partition, if enabled) are active, then the leader
  is killed and restarted, and the run verifies the 4-node membership
  is durable and every acked write still reads back on the enlarged
  cluster. While the add is in flight a poller thread asks every
  node for its membership-status every 20ms and records the phases
  it sees, so the run output shows the transition the cluster
  actually went through (e.g. ``catching_up -> joint_pending ->
  joint_committed -> final_pending -> stable``), not just the final
  config. `tests/test_membership_chaos.py` covers the same
  combination in-process: add under a partition, remove while a
  follower is killed and restarted, and membership surviving a leader
  restart mid-chaos.
- **Linearizability checker** — `raftkv/linearizability.py` records
  the full history of concurrent operations (invocation/response
  times, client/session ids) during a chaos run — writer threads
  record their acked writes, reader threads record every read they
  observe — and verifies the history is linearizable: every read must
  return the latest write that completed before it was invoked, or
  the value of a write concurrent with it. A stale read after an
  overwrite, a read of a value from the future, or a read after a
  delete returning the old value all fail the check with the exact
  write the read should have seen. Failed CAS counts as a read of
  its reported current value; a key written by several clients falls
  back to a weaker rule (the value must have been written before the
  read finished) and is reported as such. The checker runs at the
  end of `scripts/chaos.py` and of `tests/test_chaos.py`, and
  `tests/test_linearizability.py` covers it with synthetic histories
  plus a live-cluster test.
- **CAS-heavy chaos workload** — `scripts/chaos.py` (`--cas-threads`,
  `--cas-writes`) and `tests/test_chaos.py` run CAS threads alongside
  the set writers: each owns a counter key it increments with CAS, and
  all of them contend on one shared counter they increment the same
  way (read, then CAS expected = the value just read). A lost race
  fails the CAS and the thread re-reads and retries, so the shared
  counter only ever moves forward by exactly one — the end-of-run
  check verifies it equals the number of successful shared CAS ops.
  The linearizability checker verifies the precondition of every
  successful CAS, not just what reads returned. Building this caught
  a real bug: two group-commit batches flushing concurrently could
  prune each other's CAS apply results, so a failed CAS came back
  "ok" to the client (the counter did not move, but the client was
  told it did). Fixed by pruning only each batch's own results, and
  by recording an apply result only when a local waiter is waiting
  on it. Verified with seeds 7 and 42: 276 and 610 successful CAS
  respectively, 49 and 107 failed races, zero lost, all nodes
  converged, linearizability ok.
- **Real failure handling** — tested end to end: kill the leader, the
  cluster re-elects, writes continue, the old leader rejoins and
  catches up instead of forking.

## Quick start

```bash
# Start a 3-node cluster on localhost (one command)
make demo

# In another terminal:
python3 -m raftkv.client --node 127.0.0.1:5001 set hello world
python3 -m raftkv.client --node 127.0.0.1:5002 get hello   # -> world
python3 -m raftkv.client --node 127.0.0.1:5001 cas hello world there  # -> OK

# Watch failover: kill the leader's process, then keep writing.
# The remaining two nodes elect a new leader within ~a second.
```

Or start nodes manually (each in its own terminal):

```bash
python3 -m raftkv.server --id node1 --port 5001 \
  --peers node2=127.0.0.1:5002,node3=127.0.0.1:5003 \
  --data-dir /tmp/raftkv-demo/node1
# ... node2 on 5002, node3 on 5003, with the other two as peers
```

## Tests

```bash
make test
# or: python3 -m unittest discover -s tests -v
```

923 tests, plus a smoke test for the benchmark script, all passing:

| Test | What it proves |
|---|---|
| `test_exactly_one_leader_is_elected` | Election converges to a single leader |
| `test_leader_stays_stable_with_no_failures` | No spurious re-elections when healthy |
| `test_write_replicates_to_all_nodes` | Committed writes reach every node |
| `test_write_to_follower_redirects_to_leader` | Followers redirect, client follows |
| `test_delete_replicates` | Deletes replicate like writes |
| `test_leader_serves_reads` | Leader reads return committed values |
| `test_follower_restart_replays_committed_log` | Restarted node replays disk log + catches up |
| `test_kill_leader_reelect_write_and_rejoin` | Full failover: kill leader, re-elect, write, rejoin, verify identical state on all nodes |
| `test_snapshot_compacts_log_and_survives_restart` | Log compacts past the threshold; restarted node resumes from snapshot + suffix |
| `test_lagging_follower_catches_up_via_install_snapshot` | Follower behind the leader's snapshot catches up via InstallSnapshot |
| `test_restart_loads_snapshot_without_a_cluster` | Node restarted alone reloads snapshotted state from disk |
| `test_stale_candidate_prevote_rejected` | A candidate with a stale log gets no pre-vote, and the voter is unchanged |
| `test_prevote_granted_when_log_current_and_no_leader` | An up-to-date candidate with no live leader wins a pre-vote |
| `test_prevote_has_no_side_effects` | Granting a pre-vote changes no state and does not consume the real vote |
| `test_prevote_rejected_when_leader_recently_heard` | A follower with a live leader refuses a pre-vote |
| `test_partitioned_node_rejoin_does_not_disrupt_leader` | A rejoined node cannot force a re-election or a term jump |
| `test_election_still_works_after_leader_failure` | Pre-vote does not stop a genuine failover election |
| `test_readindex_returns_latest_committed_value` | ReadIndex read returns the latest committed value and writes no log entry |
| `test_read_after_write_sees_the_write` | A read after a committed write sees it, including after overwrite and delete |
| `test_read_across_leader_change_never_returns_stale_data` | Reads across a leader change never return the pre-change value |
| `test_deposed_leader_does_not_serve_stale_reads` | A deposed ex-leader redirects instead of serving its stale state |
| `test_concurrent_reads_are_all_correct` | Concurrent reads during a write only ever see committed values |
| `test_read_served_with_one_follower_down` | Reads keep working with a majority of two |
| `test_pending_read_resolves_when_apply_catches_up` | Pending reads resolve once the apply index passes them, fail on leadership loss |
| `test_step_down_fails_pending_reads` | Stepping down wakes pending reads so they redirect instead of hanging |
| `test_many_entries_replicate_with_pipelining` | A follower down for 60 writes catches up: every entry lands, in order, no duplicates |
| `test_rejected_batch_backs_off_and_retries_without_duplicates` | A new leader's first batch to a lagging follower is rejected, backs off, retries; log ends up identical, commit index at the end |
| `test_pipeline_window_bounds_in_flight_batches` | Catching up 200 entries has >1 batch in flight at once and never more than the window (10) |
| `test_pipeline_window_one_is_sequential` | With window=1 at most one batch is ever in flight and replication is still correct |
| `test_lagging_follower_catches_up_quickly` | 200 entries to a down follower replicate and apply well inside 5s |
| `test_concurrent_writes_share_one_leader_fsync` | 5 concurrent client writes cost the leader's log exactly 1 fsync, and all 5 replicate to every node |
| `test_sequential_writes_each_fsync_once` | Sequential writes each pay their own fsync — batching only merges real concurrency |
| `test_concurrent_writes_share_one_fsync_in_stats` | 5 concurrent writes cost 1 fsync and the group-commit stats (and status RPC) say so |
| `test_acked_writes_survive_crash_restart` | 10 acked batched writes all survive a leader stop/restart from the same data dir |
| `test_window_zero_disables_batching` | Window 0: 5 concurrent writes cost 5 fsyncs, sequential writes 1 each — exactly as before group commit |
| `test_max_batch_caps_batch_and_flushes_early` | Max batch 3 turns 6 concurrent writes into exactly 2 batches of 3, flushed on fill, not on the window |
| `test_add_fourth_node_catches_up_and_serves_reads` | A 4th node added to a live cluster catches up and serves reads |
| `test_add_server_already_a_member_is_rejected` | Adding a server that is already a member is rejected |
| `test_remove_node_cluster_keeps_working` | Removing a node leaves a working 2-node cluster; the removed node stops participating |
| `test_remove_leader_triggers_new_election` | Removing the leader triggers a new election and writes continue |
| `test_add_then_remove_keeps_three_nodes_and_survives_leader_loss` | Add then remove keeps 3 nodes and survives losing the leader afterwards |
| `test_remove_unknown_server_is_rejected` | Removing a server that is not a member is rejected |
| `test_concurrent_membership_changes_rejected` | Two concurrent membership changes are rejected/serialized, and the cluster is not wedged afterwards |
| `test_membership_survives_restart` | Membership persists across restarts of every node; the 4-node cluster keeps serving |
| `test_old_majority_alone_cannot_commit_during_joint` | During a joint transition, holders that are a majority of C-old only do not commit a current-term entry; adding the new member's ack does |
| `test_add_server_completes_joint_then_final` | A client add runs both phases: the cluster ends in the 4-node config with no joint phase left, and the new node serves reads |
| `test_leader_change_mid_transition_completes` | Frozen mid-transition by partitioning two members, a snapshot carries the joint config, a restarted follower resumes in it, and the new leader after the old one dies finishes the change |
| `test_add_node_under_partition` | Adding a node while one follower is partitioned: the majority side plus the catching-up node4 commit the joint and final entries, and after the heal every node reports the 4-node config |
| `test_remove_node_while_follower_killed_and_restarted` | Removing a node while another follower is down: the joint entry waits out the restart, then commits, and writes continue on the 2-node cluster |
| `test_membership_survives_leader_restart_mid_chaos` | Writers and kill/restart faults running throughout, a node added mid-run, then the leader killed and restarted: every acked write present on all four nodes, 4-node config everywhere, no joint phase left |
| `test_chaos_harness_polls_phases_during_add` | The chaos harness's membership poller observes a real add in-process: the timeline holds only valid phases, includes an intermediate phase, and ends stable |
| `test_summarize_phases_dedupes_and_keeps_order` | The phase-timeline summarizer counts each phase once in first-seen order and still ends with the settled phase, and empty input summarizes to nothing |
| `test_add_node_catches_up_via_snapshot_during_membership_change` | Adding a node whose catch-up needs a chunked InstallSnapshot (leader compacted past it): the transfer streams in chunks while the add is in flight, writers keep acking through it, and the cluster ends in the 4-node config with every acked write on every node and a linearizable history |
| `test_lagging_follower_needs_snapshot_during_add` | A lagging follower that needs a snapshot and a new node that needs one transfer concurrently while the add runs: both install chunked snapshots in flight, the add completes, and every acked write is on every node |
| `test_status_reports_stable_membership` | A healthy cluster reports phase stable, the 3-node config, no joint config, nothing in flight |
| `test_status_reports_uncommitted_joint_entry` | An isolated leader with a joint entry in its log reports joint_pending with the op, server, and joint index; a follower that never saw the entry still reports stable |
| `test_status_reports_joint_phase_mid_transition` | A cluster frozen in the joint phase reports joint_committed with the change and the non-voting server from both leader and follower, then stable once the change completes |
| `test_membership_status_cli` | The `membership-status` CLI prints the summary and `--json`, and the `add-server` / `remove-server` CLI paths drive the change end to end |
| `test_lease_read_skips_heartbeat_round` | Five reads on a leased leader run zero confirmation rounds and return the right values |
| `test_lease_expires_without_majority_acks` | With both followers down the lease goes stale, the read falls back to a round and errors instead of serving unconfirmed |
| `test_step_down_clears_lease` | Stepping down clears the ack record, so a deposed leader holds no lease |
| `test_lease_counts_only_voting_members` | Only voting members' acks extend the lease; a non-voter's fresh ack does not help |
| `test_follower_serves_plain_read_from_lease` | A follower with a fresh leader lease serves an explicit stale read itself, no confirmation round, no log entry |
| `test_plain_read_still_redirects_from_follower` | A plain read without the stale flag still redirects to the leader, even with a fresh lease |
| `test_follower_lease_read_sees_latest_committed_value` | A follower lease read returns the latest value it has applied |
| `test_follower_lease_read_carries_applied_index` | A follower lease read names the applied index and term its value reflects |
| `test_follower_lease_expires_after_isolation` | An isolated follower stops serving within 100ms of losing contact and redirects |
| `test_session_read_still_redirects_from_follower` | A session read never takes the follower lease path; it redirects to the leader |
| `test_follower_without_leader_contact_redirects` | A node that never heard from a leader holds no lease and redirects |
| `test_retry_with_same_request_id_appends_once` | A retried write returns ok and appends no second log entry |
| `test_concurrent_duplicate_writes_append_once` | Five identical concurrent writes produce exactly one log entry |
| `test_different_request_ids_are_distinct_writes` | Different request ids are distinct writes |
| `test_retry_after_leader_change_is_deduped` | A retry after killing the leader is still deduped by the new leader |
| `test_dedup_survives_snapshot_and_restart` | Dedup survives log compaction and a leader restart via the snapshot |
| `test_delete_with_request_id_is_deduped` | Deletes dedup like sets |
| `test_cas_succeeds_on_match` | CAS with a matching expected value writes and replicates |
| `test_cas_fails_on_mismatch_value_unchanged` | CAS with a wrong expected value fails and writes nothing |
| `test_cas_fails_on_missing_key` | CAS on an absent key fails distinctly as missing_key |
| `test_cas_requires_expected_and_value` | CAS without expected or value is rejected |
| `test_cas_survives_leader_change` | CAS succeeds against the new leader after the old one dies |
| `test_cas_retry_with_same_session_id_returns_same_result` | Retried CAS returns the first attempt's result, one log entry |
| `test_cas_failed_result_survives_snapshot_and_restart` | A failed CAS result survives compaction and a leader restart |
| `test_cas_cli` | The `cas` CLI subcommand works end to end |
| `test_incr_missing_key_creates_at_by` | Incr on a missing key creates it at `by` (default 1) |
| `test_incr_adds_and_subtracts` | Incr adds, a negative `by` subtracts, `by` 0 is a no-op |
| `test_incr_rejects_non_integer_value` | Incr on a non-integer value fails as not_an_integer and writes nothing |
| `test_incr_rejects_loose_integer_spellings` | Whitespace, underscores, and decimals are not integers to incr |
| `test_incr_rejects_out_of_range_value` | A value outside the signed 64-bit range is not an integer to incr |
| `test_incr_rejects_overflow` | A result past the signed 64-bit bounds fails as overflow |
| `test_incr_keeps_ttl_deadline` | A successful incr keeps the key's TTL deadline and the key still expires on schedule |
| `test_incr_new_key_joins_sorted_index` | A key created by incr joins the sorted scan index |
| `test_incr_succeeds_and_replicates` | Incr writes and replicates to every node, and reads back the new value |
| `test_incr_on_non_integer_fails_and_writes_nothing` | A failed incr leaves the value unchanged on every node |
| `test_incr_rejects_non_integer_by` | A non-integer `by` is a client error and appends nothing |
| `test_incr_from_follower_redirects` | An incr sent to a follower is redirected to the leader and still applies |
| `test_incr_retry_appends_once_and_returns_same_value` | A retried incr returns the first attempt's value and appends no second entry |
| `test_failed_incr_retry_returns_same_failure` | A retried failed incr returns the same failure, one log entry |
| `test_incr_continues_after_leader_change` | The counter keeps counting through a leader change |
| `test_incr_fires_watch_event_with_new_value` | A successful incr fires a set watch event with the new value on leader and follower; a failed one fires nothing |
| `test_incr_survives_snapshot_and_restart` | The counter survives log compaction and a leader restart |
| `test_session_incr_is_read_your_writes` | A session incr advances the write watermark and the next read sees the new value |
| `test_pipeline_incr_ops` | Pipelined incr ops reply in order, a malformed `by` is an error in position |
| `test_incr_cli` | The `incr` CLI subcommand prints the new value and exits 1 on a failed incr |
| `test_setnx_sets_absent_key` | Setnx on a missing key sets it and answers 1 |
| `test_setnx_leaves_existing_key_untouched` | Setnx on an existing key answers 0 and writes nothing |
| `test_setnx_after_delete_sets_again` | A deleted key is absent again, so a later setnx wins |
| `test_setnx_new_key_joins_sorted_index` | A key created by setnx joins the sorted scan index |
| `test_setnx_succeeds_and_replicates` | Setnx writes and replicates to every node, and reads back the value |
| `test_setnx_on_existing_key_is_noop_everywhere` | A losing setnx leaves the value unchanged on every node |
| `test_setnx_requires_value` | A setnx with no value is a client error and appends nothing |
| `test_setnx_from_follower_redirects` | A setnx sent to a follower is redirected to the leader and still applies |
| `test_setnx_retry_appends_once_and_returns_same_result` | A retried setnx returns the first attempt's 1 and appends no second entry |
| `test_setnx_noop_retry_returns_same_zero` | A retried losing setnx returns the same 0, one log entry |
| `test_setnx_continues_after_leader_change` | Setnx keeps working through a leader change and the new leader sees the existing key |
| `test_setnx_fires_watch_event_only_on_success` | A successful setnx fires a set watch event on leader and follower; a losing one fires nothing |
| `test_setnx_survives_snapshot_and_restart` | The setnx claim survives log compaction and a leader restart |
| `test_session_setnx_is_read_your_writes` | A session setnx advances the write watermark and the next read sees the value |
| `test_pipeline_setnx_ops` | Pipelined setnx ops reply in order, a missing value is an error in position |
| `test_setnx_cli` | The `setnx` CLI subcommand prints 1 on a set, 0 when the key exists |
| `test_getset_on_missing_key_returns_none_and_sets` | Getset on a missing key answers None and creates it |
| `test_getset_returns_old_value_and_replaces` | Getset returns the old value and replaces it |
| `test_getset_after_delete_returns_none` | After a delete a getset answers None — the old value is live state, not history |
| `test_getset_keeps_ttl_deadline` | A getset keeps the key's TTL deadline and the key still expires on schedule |
| `test_getset_new_key_joins_sorted_index` | A key created by getset joins the sorted scan index |
| `test_getset_succeeds_and_replicates` | Getset writes and replicates to every node, and reads back the new value |
| `test_getset_returns_old_value_everywhere` | A getset on an existing key answers the old value on every node |
| `test_getset_requires_value` | A getset with no value is a client error and appends nothing |
| `test_getset_from_follower_redirects` | A getset sent to a follower is redirected to the leader and still applies |
| `test_getset_retry_appends_once_and_returns_first_old_value` | A retried getset returns the first attempt's old value and appends no second entry, even after another getset moved the value |
| `test_getset_continues_after_leader_change` | Getset keeps working through a leader change and the new leader sees the first getset's value as the old one |
| `test_getset_fires_watch_event_with_new_value` | A getset fires a set watch event with the new value on leader and follower, on a missing key and an existing one |
| `test_getset_survives_snapshot_and_restart` | The getset swap survives log compaction and a leader restart |
| `test_session_getset_is_read_your_writes` | A session getset advances the write watermark and the next read sees the new value |
| `test_pipeline_getset_ops` | Pipelined getset ops reply in order, a missing value is an error in position |
| `test_getset_cli` | The `getset` CLI subcommand prints (nil) for a missing key, the old value otherwise |
| `test_random_kill_restart_mid_write_loses_nothing` | Seeded chaos: 4 kill/restart cycles mid-write, every acked write survives on every node, all nodes converge to identical state, and the recorded read history is linearizable — now with CAS threads incrementing owned and shared counters through the same faults |
| `test_stale_read_after_overwrite_is_flagged` | A read invoked after an overwrite completed but returning the old value fails the linearizability check |
| `test_concurrent_read_may_see_old_or_new_value` | A read overlapping an overwrite may return either value |
| `test_read_returning_a_future_value_is_flagged` | A read returning a value written only after the read finished fails the check |
| `test_delete_then_read_returns_none` | A read after a delete returns None; returning the old value fails |
| `test_failed_cas_counts_as_a_read_of_current_value` | A failed CAS is checked like a read of its reported current value |
| `test_successful_cas_with_stale_expected_is_flagged` | A CAS that "succeeded" against a value superseded before it was invoked fails the check |
| `test_successful_cas_with_concurrent_expected_is_ok` | A CAS expecting the value of a concurrent write may have linearized either side of it |
| `test_successful_cas_with_future_expected_is_flagged` | A CAS that finished before its expected value was written fails the check |
| `test_successful_cas_on_missing_key` | A CAS on a missing key may only expect the key absent |
| `test_successful_cas_after_delete_may_expect_none` | After a delete, a CAS may expect None but not the deleted value |
| `test_failed_cas_carries_no_precondition` | A failed CAS is checked only as a read; its expected is never checked |
| `test_multi_writer_cas_expected_uses_weak_check` | A contended CAS expecting a value another writer wrote is legal; expecting a value nobody wrote is impossible |
| `test_multi_writer_key_uses_weak_check` | A key written by several clients uses the weaker rule and is reported as such |
| `test_concurrent_reads_and_writes_on_a_live_cluster` | Two writers and two readers on a real 3-node cluster: every observed read is linearizable |
| `test_write_response_carries_log_index_and_term` | A write response names its log index and term; the session watermark tracks them |
| `test_session_read_after_write_sees_write_from_any_node` | A session read from any node sees the session's own write, overwrite, and delete |
| `test_read_your_writes_across_leader_failover` | A session read right after killing the leader still sees its write, via the new leader |
| `test_session_read_with_unknown_index_errors_not_stale` | A read naming an index past the log errors instead of serving stale state |
| `test_session_read_with_wrong_term_errors` | A read naming the right index with the wrong term errors; the right term serves |
| `test_dedup_retry_returns_same_index` | A retried write reports the first attempt's index and appends no second entry |
| `test_session_get_without_writes_reads_normally` | A fresh session (watermark 0) reads like a plain ReadIndex read; CAS advances the watermark |
| `test_read_after_write_returns_the_write` | A monotonic-reads session read after its own write returns the write |
| `test_read_response_carries_applied_index_and_term` | A read reply names the applied index and term its value reflects |
| `test_session_read_advances_read_watermark` | A served read raises the session's read watermark at least as far as the write it returned |
| `test_read_never_goes_backwards_after_higher_index_read` | A read after a higher-index read returns the newer value, never the older one |
| `test_advanced_read_watermark_is_enforced_not_ignored` | An out-of-range or wrong-term read watermark errors instead of serving stale state |
| `test_session_read_on_follower_waits_for_watermark` | A session read via a follower waits for the read watermark across a leader failover |
| `test_cli_min_read_index_flags` | The `get --min-read-index/--read-term` CLI flags serve the newer value and reject an out-of-range index |
| `test_lagging_follower_catches_up_via_chunked_snapshot` | A lagging follower catches up via InstallSnapshot streamed in 64-byte chunks |
| `test_partial_transfer_installs_nothing` | A partial chunked transfer installs nothing; out-of-order and duplicate chunks are safe; a stale-term chunk is rejected; re-sending an installed snapshot is a no-op |
| `test_superseded_transfer_never_mixes_pieces` | Chunks for a newer snapshot drop the older transfer's buffered prefix; completing the old transfer afterwards cannot overwrite the new snapshot |
| `test_watch_rpc_returns_event_on_set` | A watch RPC long-polls and returns the set event with its log index |
| `test_watch_rpc_times_out_with_no_change` | A watch with no change times out with no events and leaves nothing registered |
| `test_watch_rpc_on_follower_sees_committed_write` | A watch on a follower fires when the leader's write commits and applies there |
| `test_watch_rpc_prefix_matches_only_matching_keys` | A prefix watch fires only for keys under the prefix |
| `test_watch_rpc_delete_event_has_none_value` | A delete over RPC fires with value None and op del |
| `test_watch_rpc_rejects_empty_key` | A watch with an empty or missing key is an error, not a wait |
| `test_watch_rpc_event_index_matches_log` | A watch event's index is the index of the write's own log entry |
| `test_session_watch_returns_events` | `Session.watch` returns the committed change over the wire |
| `test_watch_cli_prints_event_as_json` | The `watch` CLI subcommand prints the event as one JSON line |
| `test_pool_reuses_one_connection` | Five RPCs through a pool ride one server connection |
| `test_pool_recovers_after_server_restart` | A pooled socket to a restarted server is retried on a fresh connection |
| `test_idle_connection_expires` | An idle socket past its max age is dropped, not reused |
| `test_pool_serves_concurrent_calls_past_the_cap` | Five concurrent slow calls past a cap of 1 all succeed without queueing |
| `test_one_shot_send_rpc_unchanged` | `send_rpc` with no pool still opens a fresh connection per call |
| `test_pool_rejects_bad_size` | A pool with `max_size` below 1 is rejected |
| `test_session_uses_pool_and_close_releases_it` | A session reads and writes over pooled connections; close releases them and the session stays usable |
| `test_session_pool_size_zero_means_one_shot` | A session with `pool_size=0` works with no pool at all |
| `test_pooled_concurrent_reads_are_correct` | Ten threads reading through one shared pool all get the right values |
| `test_idle_connections_use_bounded_threads` | Thirty idle connections cost no extra threads: one reactor owns them all |
| `test_concurrent_requests_all_correct` | Twenty threads x ten requests through the pool server all get the right replies |
| `test_split_frame_is_reassembled` | A frame split across two TCP reads is reassembled and answered |
| `test_pipelined_frames_reply_in_order` | Two frames sent back-to-back reply in order, even when the first is slow |
| `test_slow_dispatch_does_not_starve_pool` | Eight 1s dispatches run in parallel on the pool instead of serially |
| `test_idle_connection_is_closed` | A connection idle past the timeout is closed by the server |
| `test_watch_does_not_starve_reads` | Reads stay fast while a 5s watch long-polls on the leader |
| `test_mget_returns_values_in_order` | 50 keys in one mget come back in key order with the right values |
| `test_mget_includes_missing_keys` | A missing key mid-batch answers None in that position and does not shift the values after it |
| `test_mget_from_follower_redirects` | An mget sent to a follower is redirected to the leader and still answers correctly |
| `test_mget_stale_served_from_follower_lease` | An mget with stale_ok is served by a follower holding a fresh leader lease, carrying the follower marker |
| `test_mget_rejects_bad_key_lists` | An empty list, a non-list, a non-string key, or more than 1000 keys is an error, not a read |
| `test_mget_rejects_bad_read_params` | A non-integer or negative min_commit_index is an error, exactly as for a single get |
| `test_session_mget_is_read_your_writes` | A session mget carries the write watermark, sees its own write, and advances the read watermark |
| `test_mget_matches_pipelined_get_many` | The same 50 keys read by one mget and by pipelined get_many agree exactly |
| `test_mset_writes_many_keys_in_one_log_entry` | 50 pairs in one mset, values right, leader log grew by exactly one entry |
| `test_mset_overwrites_and_last_duplicate_wins` | An mset overwrites old values; a duplicate key in one batch keeps its last value |
| `test_mset_replicates_to_followers` | An mset lands on every follower as one entry — no follower holds half the batch |
| `test_mset_from_follower_redirects` | An mset sent to a follower is redirected to the leader and still writes |
| `test_mset_rejects_bad_pair_lists` | Empty, non-list, malformed, non-string, or >1000 pairs is an error, not a write |
| `test_session_mset_is_read_your_writes` | A session mset advances the watermark; a later read (even from a follower) sees it |
| `test_mset_retry_with_same_request_id_appends_once` | A retried mset with the same session id appends no second log entry |
| `test_mset_fires_one_watch_event_per_pair` | A prefix watch fires once per pair, in order, all at the batch entry's index |
| `test_mset_keys_appear_in_sorted_scan` | Keys written by mset show up in a paged scan in sorted order |
| `test_mset_cli` | The `mset` CLI writes the batch and prints OK; an odd argument count is a usage error |
| `test_keys_returns_all_keys_sorted` | A scan with no prefix returns every key in sorted order, with the read index/term |
| `test_keys_start_after_pages` | Paging limit=2 through five keys returns each page in order, no repeats or gaps, last page untruncated |
| `test_keys_start_after_with_prefix` | A cursor composes with a prefix: paging under one prefix never leaks another's keys |
| `test_keys_start_after_beyond_last_key` | A cursor past every key returns [], and a cursor equal to a key excludes that key (exclusive bound) |
| `test_keys_start_after_pages_whole_keyspace` | Paging one key at a time walks the whole keyspace in sorted order |
| `test_keys_prefix_filters` | A prefix scan returns only keys under that prefix; a non-matching prefix returns [] |
| `test_keys_limit_truncates` | A limit below the match count returns the first keys in order with truncated True |
| `test_keys_empty_store` | A scan of an empty store returns an empty list, not an error |
| `test_keys_reflects_deletes` | A deleted key is gone from the next scan |
| `test_keys_from_follower_redirects` | A scan sent to a follower is redirected to the leader and still answers |
| `test_keys_stale_served_from_follower_lease` | A scan with stale_ok is served by a follower holding a fresh leader lease |
| `test_keys_rejects_bad_params` | A non-string prefix or start_after, or a limit outside 1-1000, is an error, not a scan |
| `test_keys_rejects_bad_read_params` | A non-integer or negative min_commit_index is an error, exactly as for a single get |
| `test_session_keys_is_read_your_writes` | A session scan sees its own write and advances the session's read watermark |
| `test_session_keys_start_after_and_keys_all` | A session scan takes a cursor, and `keys_all` walks the whole keyspace in pages and returns every key plus the page count |
| `test_keys_cli` | The `keys` CLI subcommand prints the keys as one JSON list, honoring --prefix and --limit |
| `test_keys_cli_start_after` | The `keys` CLI subcommand honors --start-after, resuming past the given key, exclusive |
| `test_keys_pages_large_keyspace` | Paging 120 keys ten at a time returns every key in sorted order, no repeats or gaps, and `keys_all` walks it in 12 pages |
| `test_keys_index_survives_snapshot_and_restart` | A follower restarted after a snapshot serves a paged stale scan from its rebuilt sorted index |
| `test_index_tracks_sets_deletes_and_rewrites` | The sorted index tracks sets, overwrites, deletes, and re-sets — always exactly the store's keys, sorted |
| `test_index_page_returns_only_the_page` | A page returns at most `limit` keys plus the truncated flag, never the whole matching keyspace |
| `test_index_prefix_cursor_and_limit_compose` | Prefix, cursor, and limit compose on the index: no leaks across prefixes, cursor is an exclusive bound |
| `test_index_cas_does_not_disturb_it` | A CAS — successful, failed, or on a missing key — never adds or removes an index entry |
| `test_index_survives_load` | Loading snapshot state rebuilds the index, and writes after a load keep maintaining it |
| `test_store_records_deadline_at_apply_index` | A set with ttl_entries at index 10 is alive at 14 and gone at 15 — deadline is index + ttl, purged before the deadline entry applies |
| `test_store_plain_set_clears_deadline` | A set without a TTL drops the key's deadline, so the key outlives the position it would have expired at |
| `test_store_cas_keeps_deadline` | A successful CAS updates the value but keeps the deadline |
| `test_store_mset_and_del_clear_deadline` | An mset pair and a delete both drop the key's deadline, like a plain set |
| `test_store_ttl_remaining` | `KVStore.ttl` answers -2 for a missing key, -1 with no deadline, otherwise the entries left plus the deadline itself |
| `test_store_ttl_without_index_raises` | A TTL with no log position to anchor it raises instead of recording a deadline nobody could agree on |
| `test_store_load_restores_expiry` | A snapshot load restores the deadlines with the data, and a load with no expiry (an old snapshot) expires nothing |
| `test_ttl_query_counts_down` | A TTL query counts down 3, 2, 1 as the log advances, then answers -2 once the deadline entry lands |
| `test_ttl_query_missing_and_no_deadline` | A missing key answers -2 and a key with no deadline answers -1 with no deadline |
| `test_ttl_query_from_follower_redirects` | A TTL query sent to a follower is redirected to the leader and still answers correctly |
| `test_session_ttl_is_read_your_writes` | A session TTL query sees its own write's deadline and counts down as the session writes fillers |
| `test_ttl_query_cli` | The `ttl` CLI prints the remaining entries, and -2 for a missing key |
| `test_set_with_ttl_expires_at_deadline` | A key with ttl 3 reads for two more entries and is gone once the third lands, on the leader and every follower |
| `test_plain_set_clears_deadline_on_cluster` | Re-setting a key without a TTL clears its deadline while a sibling key with the same TTL still expires |
| `test_cas_on_expired_key_is_missing` | A CAS after the deadline fails as missing_key — the purge runs before the CAS entry applies |
| `test_expired_key_leaves_sorted_scan` | An expired key disappears from the keys scan — the purge removes it from the sorted index too |
| `test_expiry_fires_del_watch_event` | A watch on a TTL key fires a del event with value None at the index of the entry whose apply purged it |
| `test_ttl_survives_leader_change` | A key's deadline survives killing the leader: the new leader expires it at the same log position |
| `test_ttl_survives_snapshot_and_restart` | A deadline survives log compaction and a restart — the snapshot carries the expiry map |
| `test_ttl_rejects_bad_values` | A TTL of 0, negative, non-integer, boolean, or past the cap is a client error and appends no log entry |
| `test_session_set_with_ttl` | Session.set takes ttl_entries, and read-your-writes still works before and after expiry |
| `test_pipeline_set_with_ttl` | A pipelined set may carry ttl_entries; a malformed TTL is an error in its position and the ops around it still run |
| `test_ttl_cli` | The `set --ttl-entries N` CLI writes the key with a deadline, and a bad TTL is rejected instead of writing |
| `test_store_setex_records_wall_deadline` | A setex records its absolute wall deadline, alive before it and gone at it |
| `test_store_setex_without_deadline_raises` | A setex with no wall deadline raises instead of recording one nobody could agree on |
| `test_store_plain_set_mset_del_clear_wall_deadline` | A plain set, an mset pair, and a delete all drop the key's wall deadline |
| `test_store_cas_and_incr_keep_wall_deadline` | A successful CAS and incr update the value but keep the wall deadline |
| `test_store_setex_clears_log_deadline` | A setex drops the key's log-entry deadline — a key holds at most one kind of TTL |
| `test_store_wall_ttl_remaining` | `KVStore.wall_ttl` answers in Redis's convention, in seconds, plus the absolute deadline |
| `test_store_load_restores_wall_deadline` | A snapshot load restores the wall deadlines alongside the data |
| `test_setex_readable_then_expires` | A key with a 1-second wall TTL is readable at once and gone past the deadline, on every node |
| `test_ttl_query_reports_wall_deadline` | A TTL query reports `wall_ttl` and `wall_deadline` while the log-entry TTL stays -1 |
| `test_setex_rejects_bad_seconds` | Seconds of 0, negative, non-integer, or past the cap is a client error and appends no log entry |
| `test_plain_set_clears_wall_deadline_on_cluster` | Re-setting a key without a TTL clears its wall deadline on the cluster |
| `test_wall_expiry_fires_del_watch_event` | A watch fires a del event once the wall deadline passes, with no log entry landing |
| `test_wall_deadline_survives_snapshot_and_restart` | A wall deadline survives log compaction and a restart, and the key still expires at its original deadline |
| `test_expired_key_leaves_sorted_scan` | A key that expires by the wall clock disappears from the keys scan too |
| `test_session_setex` | Session.setex writes with a wall TTL, and read-your-writes still works before and after expiry |
| `test_pipeline_setex` | A pipelined setex may carry seconds; a malformed value is an error in its position |
| `test_setex_cli` | The `setex` CLI writes the key with a wall deadline, and a bad seconds value is rejected instead of writing |
| `test_store_expireat_sets_wall_deadline_and_clears_log` | An expireat records its absolute wall deadline and drops the key's log-entry deadline |
| `test_store_expireat_missing_key_returns_zero` | Expiring a missing key answers 0, records no deadline, and touches no other key |
| `test_store_pexpireat_sets_wall_deadline` | A pexpireat records the same absolute wall deadline in seconds and answers 1 |
| `test_store_expireat_replaces_wall_deadline` | Re-expiring a key replaces its wall deadline, whether it came from a setex or an earlier expireat |
| `test_store_expireat_past_deadline_deletes_key` | An expireat whose deadline was already past deletes the key outright and answers 1 with `deleted` set |
| `test_store_expireat_past_deadline_missing_key_returns_zero` | A past-deadline expireat on a missing key still answers 0 |
| `test_store_expireat_without_deadline_raises` | An expireat / pexpireat with no wall deadline raises instead of recording one nobody could agree on |
| `test_expireat_readable_then_expires` | A key given a wall deadline 2 seconds out is readable at once and gone past the deadline, on every node |
| `test_expireat_missing_key_returns_zero` | An expireat on a missing key answers 0 and changes nothing |
| `test_expireat_past_deadline_deletes_immediately` | A past-deadline expireat deletes the key at once, answers 1 with `deleted`, and fires a del watch event |
| `test_pexpireat_milliseconds` | A pexpireat with a millisecond timestamp 1.5 seconds out is readable at once and gone past the deadline |
| `test_expireat_rejects_bad_timestamps` | A timestamp of 0, negative, non-integer, or boolean is a client error and appends no log entry |
| `test_expireat_clears_log_deadline_on_cluster` | An expireat drops the log deadline: the key survives the log advancing past it and still dies at its wall deadline |
| `test_session_expireat` | Session.expireat / pexpireat set wall deadlines, and read-your-writes still works before and after expiry |
| `test_pipeline_expireat` | Pipelined expireat / pexpireat ops set wall deadlines; a malformed timestamp is an error in its position |
| `test_expireat_cli` | The `expireat` / `pexpireat` CLIs set wall deadlines, print 1 / 0, and a bad timestamp is rejected instead of writing |
| `test_store_expire_sets_deadline_at_apply_index` | An expire at index 11 with 5 entries sets the deadline to 16 — alive at 15, gone at 16 |
| `test_store_expire_missing_key_returns_zero` | Expiring a missing key answers 0, records no deadline, and touches no other key |
| `test_store_expire_replaces_deadline` | Re-expiring replaces the deadline, whether it came from a set TTL or an earlier expire |
| `test_store_expire_without_index_raises` | An expire with no log position to anchor it raises instead of recording a deadline |
| `test_store_expire_after_deadline_is_missing` | A key whose deadline already passed is already gone when the expire entry applies, so it answers 0 |
| `test_expire_sets_deadline_and_key_expires` | An expire of 3 answers 1 with the deadline, the TTL counts 3, 2, 1, and the key is gone at the deadline on every node |
| `test_expire_missing_key_returns_zero` | Expiring a missing key answers 0 and still commits one log entry, like a failed CAS |
| `test_expire_replaces_deadline` | A key set with a long TTL and re-expired short dies at the new deadline, not the old one |
| `test_expire_from_follower_redirects` | An expire sent to a follower is redirected to the leader and still answers 1 with the right deadline |
| `test_expire_fires_del_watch_event` | A watch fires nothing for the expire itself, then a del event at the index of the entry whose apply purged the key |
| `test_expire_survives_snapshot_and_restart` | A deadline set by expire survives compaction and restart — the snapshot carries it |
| `test_expire_rejects_bad_values` | An expire of 0, negative, non-integer, boolean, or past the cap is a client error and appends no log entry |
| `test_expire_retry_with_same_request_id_appends_once` | A retried expire returns the first attempt's result and appends no second entry, so the deadline is not pushed out |
| `test_session_expire_is_read_your_writes` | Session.expire sets the deadline, advances the watermark, and a read after it sees the key until it expires |
| `test_expire_cli` | The `expire` CLI prints 1 for an existing key and 0 for a missing one, and a bad count is rejected |
| `test_store_plain_set_answers_one` | A plain set applies and answers `set` 1, with the value stored |
| `test_store_set_nx_wins_on_missing_key` | An NX set on a missing key answers 1 and writes the value |
| `test_store_set_nx_loses_on_existing_key` | An NX set on an existing key answers 0, and the value and deadline are untouched |
| `test_store_set_xx_wins_on_existing_key` | An XX set on an existing key answers 1 and overwrites the value |
| `test_store_set_xx_loses_on_missing_key` | An XX set on a missing key answers 0, and the key stays absent |
| `test_store_set_nx_after_delete_wins` | An NX set wins again after the key was deleted — existence is live state, not history |
| `test_store_set_keepttl_keeps_log_deadline` | A KEEPTTL overwrite changes the value but keeps the log-entry deadline; a plain set after it clears it |
| `test_store_set_keepttl_keeps_wall_deadline` | A KEEPTTL overwrite keeps the wall-clock deadline; a plain set after it clears it |
| `test_store_set_keepttl_on_missing_key_records_no_deadline` | A KEEPTTL set of a new key answers 1 and records no deadline |
| `test_store_set_xx_with_keepttl_keeps_deadline` | XX with KEEPTTL composes: the write happens and the deadline is kept, and a losing XX writes nothing |
| `test_set_nx_xx_replicate` | A winning NX and a winning XX replicate to every node |
| `test_set_nx_loses_on_existing_key_everywhere` | A losing NX changes the value on no node |
| `test_set_xx_loses_on_missing_key_everywhere` | A losing XX leaves the key absent on every node |
| `test_set_flags_rejected_with_no_log_entry` | NX with XX, KEEPTTL with a TTL, or a non-boolean flag is a client error and appends no log entry |
| `test_set_retry_returns_first_outcome` | A retried winning NX returns 1 and a retried losing NX returns 0, each appending no second entry |
| `test_set_keepttl_keeps_deadline_on_cluster` | A KEEPTTL overwrite keeps the same deadline on the cluster; a plain set clears it |
| `test_set_keepttl_keeps_wall_deadline_on_cluster` | A KEEPTTL overwrite keeps the wall deadline on the cluster |
| `test_set_fires_watch_event_only_on_win` | A watch fires on a winning set on leader and follower, and nothing on a losing NX or XX |
| `test_set_continues_after_leader_change` | A conditional set keeps working after a leader change, deciding against the new leader's state |
| `test_set_flags_survive_snapshot_and_restart` | A conditional set survives compaction and a restart — the key is still there, so NX still loses |
| `test_session_set_flags_is_read_your_writes` | Session.set with NX / XX answers 1 / 0, advances the watermark even on a losing set, and reads see the write |
| `test_pipeline_set_flags` | Pipelined set ops carry NX / XX / KEEPTTL; malformed flag combinations are errors in position |
| `test_set_flags_cli` | The `set` CLI prints 1 / 0 for --nx / --xx, rejects --nx with --xx as a usage error, and keeps the deadline with --keepttl |
| `test_store_get_on_missing_key_answers_none` | A GET set on a missing key answers `set` 1 and `old_value` None |
| `test_store_get_returns_old_value` | A GET set on an existing key answers the old value and replaces it |
| `test_store_plain_set_carries_no_old_value` | A plain set without GET carries no `old_value` in its reply |
| `test_store_losing_nx_with_get_answers_none` | A losing NX with GET answers `old_value` None, and the value and deadline are untouched |
| `test_store_losing_xx_with_get_answers_none` | A losing XX with GET answers `old_value` None, and the key stays absent |
| `test_store_get_clears_log_deadline_like_plain_set` | A winning GET set clears the log-entry deadline like a plain set |
| `test_store_get_with_keepttl_keeps_log_deadline` | A GET set with KEEPTTL keeps the log-entry deadline and reports the old value |
| `test_store_get_clears_wall_deadline_like_plain_set` | A winning GET set clears the wall-clock deadline like a plain set |
| `test_store_get_with_keepttl_keeps_wall_deadline` | A GET set with KEEPTTL keeps the wall-clock deadline and reports the old value |
| `test_store_get_with_fresh_ttl_sets_deadline` | A GET set with a fresh TTL reports the old value and records the new deadline |
| `test_set_get_replicates` | A GET set replicates to every node and answers the old value |
| `test_set_get_rejected_flag_with_no_log_entry` | A non-boolean GET is a client error and appends no log entry |
| `test_set_get_retry_returns_first_old_value` | A retried GET set returns the first attempt's old value and appends no second entry, winning or losing |
| `test_set_get_fires_watch_event_only_on_win` | A watch fires on a winning GET set on leader and follower, and nothing on a losing NX with GET |
| `test_session_set_get` | Session.set with `get=True` answers the old value, advances the watermark even on a losing set, and reads see the write |
| `test_pipeline_set_get` | Pipelined set ops carry GET and answer the old value in position; a malformed GET is an error in position |
| `test_set_get_cli` | The `set` CLI prints (nil) for --get on a missing key and the old value otherwise, and (nil) for a losing NX with --get |

Tests use real nodes (real TCP, real threads, real disk) on localhost —
no mocks of the consensus path.

## Benchmark

Measured with `scripts/bench.py` (real 3-node cluster on localhost,
200 writes, 10 threads, 32-byte values), Nov 23, 2026, on this dev VM
— one one-shot run, then two pooled runs with `--pool-size 10`. The
box is shared with sibling agents pushing on other repos, so the
numbers move run to run; the ranges below are what was actually
measured, not a best case picked out:

```
$ python3 scripts/bench.py                  # one fresh TCP connection per request
sequential writes          200 ops    84.0 ops/s   p50  9.0ms
concurrent writes x10      200 ops   680.2 ops/s   p50 12.3ms
sequential reads           200 ops  1030.5 ops/s   p50  0.7ms
concurrent reads x10       200 ops   172.4 ops/s   p50  3.8ms  p99 1011.7ms

$ python3 scripts/bench.py --pool-size 10  # persistent connections, 10 pooled per node
sequential writes          200 ops    90.9-102.3 ops/s   p50  8.2-8.6ms
concurrent writes x10      200 ops   740.9-757.7 ops/s   p50  9.0-10.3ms
sequential reads           200 ops  9385-16565 ops/s     p50  0.0-0.1ms
concurrent reads x10       200 ops  2983-5206 ops/s      p50  0.8-1.5ms  p99 4.5-36.7ms

$ python3 scripts/bench.py --pool-size 50 --threads 50  # thread-pool server, v0.28.0, six runs
sequential reads           200 ops  3373-9058 ops/s     p50  0.1-0.2ms
concurrent reads x50       200 ops  3496-6628 ops/s     p50  0.8-3.1ms  p99 3.2-7.5ms
```

And a longer, steadier load — 50 threads of pooled reads for 20
seconds against a real cluster, with per-process CPU sampled — before
and after the server change:

```
v0.27.0 (thread per connection):  3459 ops/s sustained (client 0.71 cores, leader 0.17)
v0.28.0 (reactor + worker pool):  6985 ops/s sustained (client 0.71 cores, leader 0.63)
```

This is latency-bound, not throughput-bound: every committed write
pays a full round trip to a majority plus a disk fsync, ~8-9ms each
on this VM, so a single sequential client manages ~105 writes/sec.
Group commit (v0.7.0) is what raised the concurrent number: ten
clients writing at once now share one fsync per batch instead of
one per write, so concurrent throughput went from ~360 to ~810
writes/sec. Pipelining (v0.5.0) does not raise the sequential number
— its win is elsewhere: a lagging follower catches up in a few
concurrent batches instead of one round trip per batch, and on a
real network (where RTT is not ~0.2ms) the overlapped round trips
matter. The leader lease (v0.8.0) is what raised the sequential-read
number: a read no longer pays a heartbeat round to a majority, it is
served straight from the leader's applied state in ~0.3-0.6ms, so
sequential reads went from ~250-730 to ~1300-3500 ops/s. Concurrent
reads did not move (~185-190 ops/s either way): with ten clients
hammering the leader the bottleneck is the per-connection TCP
handling, not the heartbeat round — a probe of 500 concurrent reads
showed zero confirmation rounds served from the lease, yet one read
still took ~1s in the transport layer. Persistent client connections
(v0.27.0) are what finally moved it: with `--pool-size 10` the same
concurrent reads run at ~3000-5200 ops/s with p99 under 40ms, and
sequential reads at ~9400-16600 ops/s, because a read no longer pays
a fresh TCP connection and a fresh server thread each time. Writes
did not move — they are fsync-bound, and pooling never claimed to
help them. At 50 clients the read ceiling was measured, not assumed,
before v0.28.0 changed anything: reads served straight from the
leader (no TCP at all) run at ~40,000 ops/s with 50 threads, and a
probe thread acquiring the Raft lock while 50 readers run waits ~1us
on average — the lock is not the bottleneck, so no lock-skipping read
path was built. The bottleneck was one thread per connection on the
server: 50 handler threads plus 50 client threads contending on the
GIL of a 1.5-CPU box, with the leader burning only 0.17 cores while
a read waited ~3.4ms. The thread-pool server (v0.28.0) is the fix
for exactly that: one reactor thread owns the sockets and dispatch
runs on a bounded pool of 32 workers, so 50 pooled connections cost
a reactor plus a few workers. Sustained concurrent reads doubled
(~3450 to ~7000 ops/s) and the bench's concurrent reads at 50
clients went from ~3100 to ~3500-6600 ops/s with p99 down from
~10ms to ~3-8ms. The cost is on the other side: a lone sequential
reader now pays one extra thread hop (reactor to worker), so
sequential reads run at ~3400-9100 ops/s instead of ~9400-16600,
p50 ~0.2ms instead of ~0.1ms — the server trades a little
single-client latency for a lot of concurrent throughput. The box
is now near CPU-saturated under the sustained load (1.36 of 1.5
cores, client 0.71 + leader 0.63), so the next ceiling is raw CPU
on this VM, not scheduling — a faster client or a real network
would move it before any more server threading will.

The faster client (v0.29.0) is that next step, and it moves the
single-client number without touching the server at all:

```
$ python3 scripts/bench.py --pool-size 50 --threads 50 --pipelined --mget  # three runs
sequential reads           200 ops  3894-5972 ops/s    p50  0.2ms
concurrent reads x50       200 ops  3440-4682 ops/s    p50  2.1-2.5ms
pipelined reads            200 ops  8144-17038 ops/s  mean 0.059-0.123ms/op  (batches of 50)
mget reads                 200 ops  197928-261647 ops/s  mean 0.004-0.005ms/op  (batches of 50)
```

The multi-get (v0.30.0) is the same measurement one level deeper:
a batch of 50 keys in one `mget` costs ~0.2ms total, so per key it
runs at ~198000-262000 ops/s — roughly 12x cheaper per key than 50
pipelined gets (~2.8-3.2ms per batch in the same runs), because the
per-request cost (one dispatch, one frame, one lease check, one
apply wait) is paid once and every key past the first is one
dictionary lookup. The batch time barely grows with size — a batch
of 10 costs ~0.1ms, a batch of 200 ~0.3ms, so the per-key rate
keeps rising with the batch (10: ~19000 ops/s, 200: ~590000) —
but that is a per-key rate inside one batch, and it says nothing
about independent clients: the sustained concurrent ceiling is
still ~7000 ops/s, CPU-bound on the leader, and a lone client
reading one key at a time still pays the ~0.06ms dispatch. The
honest use is a client that already has many keys to read at once:
it pays one request instead of fifty, and the 1000-key cap keeps
one frame bounded while it does.

A lone client sending reads 50 at a time over one connection runs
at ~13800-18300 ops/s in the v0.29.0 runs, roughly 2-5x the sequential client in the
same runs (~3900-6000 ops/s) — the round-trip wait between requests
was most of a sequential read's cost, and the server's per-request
processing (~0.06ms) is what is left. Depth 200 is no faster than
depth 50 in any meaningful way (18284 vs 17066 in runs that also
differ by load), so 50 stays the default: past it the batch just
holds more replies in flight on a server that still dispatches
them one at a time. The sustained concurrent ceiling does not move
— 50 threads of pooled reads still sit at ~7000 ops/s, CPU-bound
on the leader — which is the honest limit of this box: pipelining
lifts a single client to the server's per-request cost, it does not
make the server cheaper.

Pipelined writes (v0.35.0) are the same trick applied where it
cannot pay, and the bench says so plainly:

```
$ python3 scripts/bench.py --pool-size 10 --pipelined --pipelined-writes  # three runs
sequential writes          200 ops   83.9-99.1 ops/s   p50  8.4-8.8ms
pipelined writes           200 ops   85.3-95.9 ops/s   mean 10.4-11.7ms/op  (batches of 50)
```

A batch of 50 pipelined sets takes ~470-600ms — ~9.4-12ms per op,
the same as a sequential write — because every op still appends
its own log entry, still waits for a majority round, and still
pays its own fsync, and the server dispatches the frames from
one connection in order, so the fifty writes never overlap
server-side and never share an fsync the way ten concurrent
clients do under group commit (~1000 ops/s in the same runs).
The ~0.2ms round-trip wait pipelining removes is noise next to
an ~8-9ms commit on loopback. What the client does get is one
connection instead of fifty round trips and one session's dedup
ids across the batch, so a lost reply is retried safely instead
of applied twice — and over a real network, where the RTT is
milliseconds rather than ~0.2ms, the overlapped waits are the
same win pipelined replication already gets. On localhost the
number to beat for writes stays the concurrent one, not the
pipelined one.

## Architecture

```
raftkv/
  transport.py   Length-prefixed JSON framing, pooled, one-shot or
                 pipelined RPC, reactor + worker-pool TCP server
  raft.py        RaftNode: elections, log replication, commit, persistence
  store.py       KVStore: the deterministic state machine (SET/GET/DEL)
  linearizability.py  History/Op: record concurrent ops, verify linearizability
  server.py      Node CLI: --id --port --peers --data-dir
  client.py      Client CLI: set/get/del with leader-redirect following;
                 Session: read-your-writes client sessions
tests/
  harness.py     In-process 3-node cluster fixture
  test_raft.py       Election, replication, redirects, persistence
  test_integration.py  Leader-kill failover scenario
  test_readindex.py    ReadIndex reads, pending-read registry, deposed leader
  test_membership.py   Add/remove server, serialization, persistence
  test_dedup.py        Client session deduplication
  test_cas.py          Linearizable compare-and-swap
  test_linearizability.py  Linearizability checker: synthetic histories + live cluster
```

**Threading.** One reactor thread owns every socket (a selector
accepts, reads, and writes), a bounded pool of 32 daemon workers
runs dispatch, and one timer thread drives elections/heartbeats.
Client requests run on pool workers. All Raft state is guarded by a
single lock, and network I/O is always done *outside* the lock —
two nodes RPC-ing each other at the same time must never hold each
other's lock while waiting on the network.

**Persistence format.** Per node, in `--data-dir`:

- `meta.json` — `current_term`, `voted_for`, `commit_index`, rewritten
  atomically (tmp file + rename) on every change.
- `log.jsonl` — one JSON object per line,
  `{"term": n, "index": g, "command": {"op": "set", "key": "k", "value": "v"}}`,
  appended in batches with one fsync per batch (group commit),
  rewritten whole after a truncation or a snapshot. Each entry
  carries its global log index, so a restart can tell a
  pre-snapshot entry from a live one.
- `snapshot.json` — `{"last_included_index": n, "last_included_term": t,
  "state": {...}}`, the state machine as of index `n`, written
  atomically (tmp file + rename) when the log is compacted or a
  snapshot is installed. It also carries the voting config and the
  client-dedup keys (with their cached results, so a retried CAS
  gets its first outcome back) covered by the compacted prefix, so
  neither is lost to compaction. The in-memory log holds only entries after
  the snapshot.

On restart the node loads its snapshot into the state machine, then
re-applies the committed entries after the snapshot. SET/DEL are
deterministic, so replay is safe. A snapshot is written *before* the
log is truncated, so a crash mid-compaction is recoverable: covered
entries left in `log.jsonl` are dropped by their index on reload.

## Design decisions

- **Why Raft, not a primary-backup hack.** A single leader with a
  replicated log is the only design here that survives a leader crash
  without losing acknowledged writes or splitting the data. Paxos is
  harder to reason about; Raft's election + log matching gives the
  same safety with code a reader can actually follow.
- **Read path.** Reads go to the leader as ReadIndex reads
  (dissertation §6.4): record the commit index, confirm leadership
  with a heartbeat round to a majority, then wait until the state
  machine has applied up to that index. That closes the stale-read
  hole where a partitioned ex-leader keeps answering from old state,
  without writing a log entry per read. Pending reads register in a
  list that the apply path resolves and leadership loss fails; if
  apply stalls past a timeout while leadership still holds, the read
  falls back to a plain heartbeat-confirmed read of the applied state
  (on this leader apply is synchronous with commit advancement under
  the same lock, so the fallback is exactly the previous behaviour).
  Since v0.8.0 the heartbeat round itself is usually skipped: the
  leader holds a *lease* — a majority acked within the last 100ms,
  shorter than any follower's 150ms minimum election timeout, so no
  new leader can have been elected since those acks, and the read is
  served straight from applied state. A stale lease falls back to
  the round, and stepping down clears the lease, so a deposed leader
  can never serve from an old one. Since v0.16.0 a read may also
  carry a session watermark (the index of the client's last
  acknowledged write): the read index is then the max of the commit
  index and the watermark, so the read waits until the session's own
  writes are applied — across a failover as well as on the same
  leader — and a session read times out instead of falling back to
  stale applied state.
- **Commit rule.** A leader only advances `commit_index` for entries
  from its *own* term, counting replicas — never for old-term entries
  alone. Committing a current-term entry transitively commits
  everything before it. This is the subtle rule that keeps Raft safe
  across elections. A new leader therefore appends a **no-op entry in
  its own term** on election: it commits as soon as a majority acks
  it, which commits the whole prefix — without it, committed entries
  from earlier terms would sit unapplied (and invisible to reads)
  until the next client write arrived.
- **Heartbeat liveness.** The replication driver sends an empty
  AppendEntries as the heartbeat whenever the window is empty and
  there is nothing left to send — it must not depend on the peer's
  `match_index`, which starts at 0 for a fresh leader. Requiring an
  ack before the first heartbeat meant a leader elected with a
  non-empty log never sent anything at all until a write arrived, and
  the followers timed out and elected a new leader with the same
  problem, forever.
- **Log conflict handling.** On a mismatched `prev_log_index/term` the
  follower rejects and the leader backs `next_index` down and retries,
  so a new leader brings stale followers up to date instead of
  diverging.
- **Pre-vote.** Every election starts with a pre-vote round, and the
  voter rule is the whole point: refuse if you are the leader, if you
  heard from a leader recently, or if the candidate's log is stale —
  and change nothing either way. One subtlety: "heard from a leader
  recently" is tracked with its own timestamp, updated only by a valid
  AppendEntries / InstallSnapshot. The election timer is reset by vote
  grants and failed attempts too, so reusing it for the voter rule
  would make nodes that just attempted an election keep rejecting
  each other, and a fresh cluster could never elect a leader at all.
- **Membership changes.** Single-server changes, one at a time, in
  two phases — joint consensus (Raft dissertation §6): a
  `joint_config` entry opens the transition (C-old,new) and a
  `final_config` entry closes it (C-new). While the joint phase is
  open, every quorum — commit advancement, pre-vote and election
  wins, the leader lease, leadership confirmation — needs a majority
  of BOTH configs (`_has_quorum`), so an old-majority-only quorum
  cannot commit anything and two leaders in the same term stay
  impossible even while the configs differ. The single-entry scheme
  it replaced relied on old and new majorities overlapping by one
  server; joint consensus drops that assumption, which is what makes
  the change safe when the leader dies mid-transition: the next
  leader inherits the joint config and drives the final entry
  itself (from `_become_leader`, and from `_apply_config_entry`
  when it commits a predecessor's joint entry with its no-op), and
  exactly one thread drives it (`_joint_completion_running`), so the
  cluster can never wedge in joint phase. The config and the joint
  config both live in the log (and in `meta.json` /
  `snapshot.json`, and in InstallSnapshot), so a restart never
  resurrects a removed server, forgets an added one, or forgets a
  transition halfway. A new server is added to the address book as
  non-voting first and only joins the config once its change
  completes, after it has caught up. A removed server leaves the
  config only at the final entry (so it can still vote in C-old
  during the joint phase), but the leader keeps replicating to it
  until its commit index reaches the removal entry — the
  AppendEntries response carries the follower's commit index for
  exactly that check. Removing the last member and removing a server
  that is not a member are both rejected. Removal itself is an
  explicit event, not a reading of the config: a node is removed
  when it applies a config entry that takes it out, or when it
  installs a snapshot whose config leaves it out after it has been a
  member (`_removed` / `_was_member`, persisted in `meta.json`).
  It used to be derived — "not in the voting config means removed"
  — but a server being added is not in the config yet either, and it
  adopts the old config from the snapshot it installs to catch up:
  the derivation flipped a joining server to removed the moment the
  transfer landed, it refused every AppendEntries after it, and the
  add could never complete when catch-up needed a snapshot.
- **Client session deduplication.** The dedup table is derived from
  the applied log, not from leader memory: the `(client_id,
  request_id)` pair rides in the log entry and is recorded when the
  entry applies, so a new leader rebuilds the table by replay and a
  snapshot carries it — a retry after a leader change dedups exactly
  like one on the same leader. The in-flight half is the subtle part:
  a write that is appended but not yet committed registers its pair
  in `_dedup_inflight`, so a retry arriving before the first attempt
  commits joins the same waiter instead of appending a second entry.
  The inflight claim is dropped only when the waiter is woken, and by
  then the entry is committed (so the dedup table already holds it —
  apply runs before the commit notification) or the batch failed (so
  nothing was appended). A retry that arrives after a client-side
  timeout but before commit therefore still dedups, and one that
  arrives after a failed attempt appends fresh, which is correct: the
  first write never took effect.
- **Compare-and-swap.** A CAS is just a log entry whose outcome
  depends on the state at its position in the log, so it is decided
  by `KVStore.apply` — the same deterministic function every node
  runs — and it is linearizable for exactly the same reason a set
  is: the entry commits to a majority before the client hears back,
  and a read after it sees the new value (or the old one, if it
  failed). The only new machinery is returning the outcome to the
  client: the leader records each CAS entry's apply-time result by
  log index (`_apply_results`, pruned once the batch's waiters are
  woken), and the dedup table caches the full result, not just "ok",
  so a retry with the same session id gets the first attempt's exact
  outcome. Batches flush concurrently, so each batch prunes only its
  own results: pruning by index range once deleted another batch's
  unread outcome, and a failed CAS came back "ok" to the client. An
  apply result is recorded only when a local waiter is waiting on
  it, so a new leader applying the old leader's batch leaves nothing
  stranded. Snapshots carry `[client_id, request_id, result]`
  triples (old pair-only snapshots still load as ok), and
  InstallSnapshot carries the table too, so a lagging follower that
  installs a snapshot adopts the dedup results for the covered
  prefix.
- **Linearizability checker.** The checker only trusts what clients
  actually observed, so the timestamps have to mean what the check
  assumes: a retried write is recorded with its *first* attempt's
  invocation time, because the write may have committed any time
  after that — recording the retry's later invocation would make a
  read that legitimately saw the write look stale. Errored ops are
  skipped entirely: a client that heard nothing cannot contradict a
  linearization. The strict per-key rule needs each key written by
  one client in program order (true for the chaos workload, where
  each writer owns its keys); a key with several writers falls back
  to the weaker rule and is flagged in the result, so a run never
  looks stricter than it was. A successful CAS gets the same
  treatment for its precondition: its `expected` must be a value the
  key could have held inside the CAS's own interval — the latest
  completed write's value, a concurrent write's value, or `None` if
  nothing had completed — under the strict rule for single-writer
  keys and the weak rule for contended ones.
- **No dependencies.** Pure stdlib: `socket`, `threading`, `json`,
  `socketserver`. Nothing to install, nothing to break.

## Roadmap

- ~~Log compaction via snapshotting~~ — done in v0.2.0: snapshot the
  KV state + last included index/term, truncate the log, InstallSnapshot
  RPC for lagging followers, automatic compaction past 1000 entries,
  snapshot loading on restart.
- ~~Membership changes~~ — done in v0.6.0: single-server add/remove
  as log entries (one change at a time, no joint consensus — that
  changed in v0.21.0, see below), config persisted in the
  log/meta/snapshot, new servers catch up before voting, removed
  servers stop participating, a leader that removes itself steps
  down; plus the two liveness fixes the work exposed — a no-op entry
  on election so prior-term entries commit, and a heartbeat that
  does not wait for an ack first.
- Pre-vote to avoid disruptive re-elections when a partitioned node
  rejoins with a stale-but-high term — done in v0.3.0: RequestPreVote
  round before every election, voters refuse when they are the leader
  or heard from a live leader recently, granting changes no state.
- ~~ReadIndex / lease-based reads to serve reads without a heartbeat
  round on the hot path~~ — done in v0.4.0: ReadIndex reads record the
  commit index, confirm leadership with a heartbeat round, and wait
  for the state machine to apply up to that index, with a pending-read
  registry resolved by the apply path, redirect on leadership loss,
  and a heartbeat-confirmed fallback after a timeout.
- ~~Pipelined replication~~ — done in v0.5.0: up to 10 AppendEntries
  batches in flight per follower (32 entries each), in-flight
  tracking with an epoch that invalidates stale replies, retry from
  the follower's hint on rejection, one active driver per peer, and
  a five-timeout failure budget so a dead peer fails fast.
- ~~Group commit for higher write throughput (batch the fsyncs)~~ —
  done in v0.7.0: follower-side batching (one AppendEntries batch is
  written to `log.jsonl` with a single fsync, tested: 5 entries share
  1 fsync, a conflicting batch truncates then appends in 2 fsyncs, a
  duplicate batch costs 0) and leader-side batching (concurrent
  client writes in the same 2ms window share one fsync before
  replicating; tested: 5 concurrent writes cost the leader's log
  exactly 1 fsync, sequential writes still pay one each). Concurrent
  write throughput went from ~360 to ~810 ops/s on the benchmark.
- ~~A benchmark script (`scripts/bench.py`) with concurrent clients~~ — done Nov 22, 2026: `scripts/bench.py` starts a real 3-node cluster, measures sequential/concurrent committed writes and ReadIndex reads with p50/p95/p99 latencies, and verifies a sample of written keys read back correctly.
- ~~Leader lease for reads~~ — done in v0.8.0, Nov 22, 2026: a leader
  that heard acks from a majority within 100ms (shorter than the
  150ms minimum election timeout, so no new leader can exist) serves
  reads straight from its applied state with no heartbeat round;
  stale lease falls back to the ReadIndex round, step-down clears
  the lease, only voting members' acks count. Sequential reads went
  from ~250-730 to ~1300-3500 ops/s.
- ~~Client session deduplication for at-most-once writes~~ — done in
  v0.9.0, Nov 22, 2026: a write carrying a `(client_id, request_id)`
  session id is recorded when it applies, and a retry with the same
  pair returns the cached result instead of appending a second log
  entry — after a lost response, after a leader change (the new
  leader rebuilds the table by replay), or while the first attempt
  is still in flight (the retry joins its waiter). The table is
  bounded at 10,000 entries with deterministic oldest-first eviction
  and is carried in snapshots, so compaction and restart do not lose
  it. The CLI takes `--client-id` / `--request-id` on `set`/`del`.
- ~~Linearizable compare-and-swap~~ — done in v0.10.0, Nov 22, 2026:
  `cas key expected value` is a conditional write replicated through
  the log, decided at apply time, with distinct `missing_key` and
  `mismatch` failures; the outcome is returned to the waiting client
  and cached in the dedup table (including in snapshots and across
  InstallSnapshot), so a retry with the same session id returns the
  first attempt's exact result. The CLI takes `cas` with
  `--client-id` / `--request-id` like `set`/`del`.
- ~~Watch/subscribe primitive~~ — done in v0.11.0, Nov 22, 2026:
  `WatchManager` (`raftkv/watch.py`, `node.watch`): register a
  callback on a key or key prefix, fired from the apply path with
  the new value (or `None` on delete) exactly once per committed
  change, in log order, on every node that applies the entry; a
  failed CAS fires nothing, a raising callback cannot break the
  apply path or other watchers. Watches are local and in-memory
  only for now — no replication, persistence, or watch RPC yet.
- ~~Chaos/fault-injection harness~~ — done in v0.12.0, Nov 22, 2026:
  `scripts/chaos.py` runs a real 3-node cluster through a seeded
  random SIGKILL/restart schedule while writer threads keep writing
  with session ids, then verifies every acked write reads back and
  all three nodes report the same commit/applied index; the same
  scenario runs in-process as `tests/test_chaos.py`. Verified with
  seeds 7 and 42: 283 and 199 acked writes respectively, zero lost,
  all nodes converged, including a leader kill and re-election.
- ~~Linearizability checker on the chaos harness~~ — done in v0.13.0,
  Nov 22, 2026: `raftkv/linearizability.py` records the full history
  of concurrent operations during a chaos run (writers record acked
  writes with first-attempt invocation times, readers record every
  read they observe) and verifies it is linearizable — each read must
  return the latest write completed before it was invoked, or a
  concurrent write's value; failed CAS counts as a read, multi-writer
  keys fall back to a weaker rule and are reported. Runs at the end
  of `scripts/chaos.py` and `tests/test_chaos.py`, with synthetic
  histories plus a live-cluster test in
  `tests/test_linearizability.py`.
- ~~Jepsen-style partition test on the chaos harness~~ — done in
  v0.14.0, Nov 22, 2026: `RaftNode.partition()` / `heal()` drops peer
  RPCs in both directions (outgoing sends return nothing, incoming
  peer RPCs are dropped on arrival) while client and status traffic
  still flow, so a partitioned node still answers status and still
  claims leadership — a real split, not a crash — plus a `partition`
  control RPC so the subprocess chaos harness can split a live
  cluster too. `tests/test_partition.py` proves both shapes: isolating
  the leader (the two followers elect a new leader, writes keep
  acking through it, the isolated leader's commit index does not
  move and a write sent to it directly never acks) and a 2-vs-1
  follower split (the same leader stays leader, the minority falls
  behind). After the heal every acked write reads back on every node,
  all three state machines hold exactly the acked writes, and the
  recorded history is linearizable. `scripts/chaos.py --partition
  SECONDS` runs the leader-isolation split mid-chaos-run, covered by
  the same end-of-run verification. Verified with seeds 42 and 7
  plus a 3s partition: 242 and 191 acked writes respectively, zero
  lost, all nodes converged, linearizability ok.
- ~~Linearizability checking on the CAS-heavy chaos workload~~ — done
  in v0.15.0, Nov 22, 2026: the checker now verifies the
  precondition of every successful CAS — the key must have held
  `expected` at some instant inside the CAS's own interval (the
  latest completed write's value, a concurrent write's value, or
  None if nothing had completed) — under the strict rule for
  single-writer keys and the weak rule for contended ones, with
  failed CAS ops still checked only as reads. `scripts/chaos.py`
  (`--cas-threads`, `--cas-writes`) and `tests/test_chaos.py` run
  CAS threads through the fault schedule: each owns a counter key
  it increments with CAS, and all contend on one shared counter
  (read, then CAS expected = the value just read), verified at the
  end to equal the number of successful shared CAS ops. Building
  this caught a real bug — concurrent group-commit batches pruning
  each other's CAS apply results, so a failed CAS came back "ok" —
  fixed by pruning only each batch's own results and recording an
  apply result only when a local waiter is waiting on it. Verified
  with seeds 7 and 42: 276 and 610 successful CAS respectively, 49
  and 107 failed races, zero lost, all nodes converged,
  linearizability ok.
- ~~Read-your-writes client sessions~~ — done in v0.16.0, Nov 22,
  2026: `raftkv.client.Session` carries a watermark — the log index
  and term of the client's last acknowledged write — and every read
  it issues waits until the serving node has applied that far, so a
  client never sees its own write missing, including across a
  leader failover; write responses now carry their entry's index
  and term, a dedup retry reports the first attempt's index, and a
  session read times out rather than falling back to stale applied
  state. `tests/test_session.py` covers the watermark, reads from
  any node, failover, unknown-index and wrong-term errors, and
  dedup retries reporting the same index.
- ~~Watch/subscribe over RPC~~ — done in v0.17.0, Nov 22, 2026: the
  local watch primitive is now reachable over the wire as a
  long-poll RPC — a client sends `{"type": "watch", "key": ...,
  "prefix": ..., "timeout": ...}` and the node waits up to the
  timeout for the first committed change and replies with every
  event that arrived, each carrying the log index of the entry that
  caused it, so a client re-registering after a disconnect can
  order events and spot a gap. Any node serves a watch, leader or
  follower, since the apply path fires on every node; a timed-out
  watch leaves nothing registered, and the wait holds no lock, so
  it cannot stall the apply path. `Session.watch(key, prefix,
  timeout)` and the `watch` CLI subcommand (one JSON line per
  event, `--prefix` for a key prefix) expose it;
  `tests/test_watch_rpc.py` covers set/delete/prefix watches,
  follower watches, timeouts, empty-key rejection, the event index
  matching the write's log index, and the CLI.
- ~~Monotonic-reads client sessions~~ — done in v0.18.0, Nov 23,
  2026: the session now tracks a read watermark alongside the
  write watermark — every read reply carries the applied index and
  term the returned value reflects, and every later read carries
  the higher of the two watermarks, so the serving node waits
  until it has applied at least that far and a read never goes
  backwards to older state, including across a leader failover
  or when the client moves between followers. The CLI takes `get
  --min-read-index N --read-term T`, which wins over
  `--min-index` when it names the newer position.
  `tests/test_monotonic_reads.py` covers the read watermark
  advancing, reads never going backwards after a higher-index
  read, out-of-range and wrong-term watermarks erroring instead
  of serving stale state, follower reads waiting across a
  failover, and the CLI flags.
- ~~Chunked snapshot streaming~~ — done in v0.19.0, Nov 23,
  2026: InstallSnapshot now streams the snapshot in bounded
  chunks (64 KiB of serialized JSON each by default) instead of
  one RPC carrying the whole state machine — each chunk acked
  before the next is sent, the follower buffering keyed by
  (term, leader, last included index, chunk total) and installing
  only once every chunk has arrived, so a failed or superseded
  transfer can never leave a half-installed or mixed snapshot
  behind. `tests/test_snapshot_stream.py` covers end-to-end
  catch-up through 64-byte chunks, partial transfers installing
  nothing, out-of-order and duplicate chunks, stale-term
  rejection, and a superseded transfer never mixing pieces.
- ~~Follower lease reads~~ — done in v0.20.0, Nov 23, 2026: a
  follower that heard from the current term's leader within 100ms
  serves an explicit stale read (`get --stale`, `"stale_ok":
  true`) from its applied state instead of redirecting — no
  heartbeat round, no redirect hop — with the reply carrying the
  applied index and term and a `"lease": "follower"` marker.
  Bounded staleness, not linearizability: the read reflects the
  leader's committed state as of the last heartbeat, at most ~one
  heartbeat interval plus apply lag behind in a healthy cluster,
  and a partitioned follower stops serving within 100ms and
  redirects. The flag is opt-in on purpose, so a plain read
  without it still redirects to the leader and stays
  linearizable; session reads still redirect too.
  `tests/test_follower_lease.py` covers serving a stale read from
  the lease, the latest committed value, the applied index in the
  reply, a plain read still redirecting, lease expiry after
  isolation, the session-read redirect, and a node with no leader
  contact redirecting.
- ~~Joint-consensus membership changes~~ — done in v0.21.0, Nov 23,
  2026: a membership change is now two log entries, not one — a
  `joint_config` entry opens the transition (C-old,new) and a
  `final_config` entry closes it (C-new), per the Raft dissertation
  §6. While the joint phase is open, every quorum — commit
  advancement, pre-vote and election wins, the leader lease, and
  leadership confirmation — needs a majority of BOTH configs, so an
  old-majority-only quorum cannot commit anything. The joint config
  is persisted in `meta.json` and `snapshot.json` and rides along in
  InstallSnapshot, so a restart or a lagging follower mid-transition
  resumes in the joint phase; a leader that inherits a joint config
  (or commits one with its no-op) drives the final entry itself, so a
  leader dying mid-transition cannot wedge the cluster. Exactly one
  thread drives the final entry. `tests/test_joint_consensus.py`
  covers the old-majority-only commit refusal, the client add
  completing both phases, and a leader change mid-transition (frozen
  by partitioning two members, snapshot carrying the joint config,
  a restarted follower resuming in it, the new leader finishing
  the change).
- ~~Membership changes under chaos faults~~ — done in v0.22.0, Nov 23,
  2026: the chaos harness (`scripts/chaos.py --membership`) now
  drives a membership change mid-run — a fourth node is started and
  added while kill/restart faults (and the partition, if enabled)
  are active, then the leader is killed and restarted, and the run
  verifies the 4-node membership is durable and every acked write
  still reads back on the enlarged cluster. `tests/test_membership_chaos.py`
  covers the same combination in-process: adding a node while one
  follower is partitioned (the majority side plus the catching-up
  node4 still form a majority of both configs, so the joint and
  final entries commit without the isolated node's ack), removing a
  node while another follower is killed and restarted (the joint
  entry waits out the restart, then commits), and membership
  surviving a leader restart mid-chaos (writers and kill/restart
  faults running throughout, every acked write present on all four
  nodes afterwards, no node left in a joint phase). Verified with
  `scripts/chaos.py --membership` (seeds 7 and 42, the second with
  a 3s partition overlapping the add): 81 and 129 acked writes, zero
  lost, 4 nodes converged, linearizability ok.
- ~~Membership-change status reporting~~ — done in v0.23.0, Nov 23,
  2026: the status RPC now carries a `membership` object and the
  client exposes it as `membership-status` — the current voting
  config, the joint config while a transition is open, the phase
  (`stable`, `catching_up`, `joint_pending`, `joint_committed`,
  `final_pending`), and the change itself (op, server, joint/final
  log indexes), plus non-voting servers catching up and removals
  still being replicated. The op/server come from the joint entry
  in the log, or from diffing C-old against C-new when a snapshot
  taken mid-transition has compacted it away.
  `tests/test_membership_status.py` covers a stable cluster, an
  uncommitted joint entry on an isolated leader (and a follower
  still reporting stable), a frozen joint phase reported identically
  by leader and follower and back to stable once the change
  completes, and the CLI — including the `add-server` /
  `remove-server` CLI paths, which previously never matched the
  underscored op comparisons (the hyphenated subcommand name was
  sent to the server verbatim) and so errored instead of driving
  the change.
- ~~Chaos harness polls membership-status during membership
  changes~~ — done in v0.24.0, Nov 23, 2026: while `--membership`
  drives the add, a poller thread asks every node for its
  membership-status every 20ms and records the phases it sees, so
  the run output shows the transition the cluster actually went
  through (`catching_up -> joint_pending -> joint_committed ->
  final_pending -> stable`) instead of just the final config — the
  add RPC blocks until the change commits, so polling from a side
  thread is the only way to observe the intermediate phases. The
  poller keeps running for 0.5s after the add acks so the post-add
  stable phase is sampled too, and the timeline (each phase once, in
  first-seen order, plus the settled phase at the end — nodes report
  different phases at the same instant, so a merged per-sample
  timeline would oscillate) is printed with the sample count.
  On localhost the joint phases last milliseconds, so a run may
  only observe `catching_up` and `final_pending` between the two
  `stable` endpoints — that is the transition being faster than
  the 20ms poll, not a missed phase. `tests/test_membership_chaos.py` covers the poller
  in-process (a 50-key log so the catching-up phase lasts long
  enough to sample) and the timeline summarizer. Note: the
  pre-existing `test_add_node_under_partition` flakes under load
  on this box (the add times out or the leader does not answer —
  4/8 on the clean tree too), unrelated to this change.
- ~~Chaos coverage for snapshot transfer during membership
  change~~ — done in v0.25.0, Nov 23, 2026:
  `tests/test_membership_chaos.py` now drives an add whose catch-up
  needs InstallSnapshot (the leader compacted past the new node's
  start, 150 keys, 64-byte chunks) with writer/reader threads
  running through it, and a second test where a lagging follower
  that needs a snapshot restarts while the add is in flight, so two
  chunked transfers overlap one membership change. Both assert the
  transfers really streamed in chunks while the add RPC was open
  (chunk timestamps inside the add window), the new node ends in the
  4-node config with the right data, every acked write is present on
  every node, all states are identical, and the recorded history is
  linearizable. Building this caught a real bug: a joining server
  installed the snapshot, adopted the old config (which does not
  contain it), concluded from the config alone that it had been
  removed, and then refused every AppendEntries after the transfer
  — the add could never complete when catch-up needed a snapshot.
  Removal is now an explicit persisted event (`_removed` /
  `_was_member` in `meta.json`), set when a config entry takes a
  node out or a snapshot leaves out a server that had been a
  member — never by a joining server adopting the old config to
  catch up. A test-helper fix rides along: `_add_server_retry`
  takes a per-attempt timeout, since a slow catch-up that outruns
  the 12s client timeout leaves the first attempt running on the
  server and every retry answering "already in progress" instead of
  the change's outcome.
- ~~Configurable group commit~~ — done in v0.26.0, Nov 23, 2026:
  group commit (v0.7.0) had a hardcoded 2ms window and no
  visibility; now the window and the per-batch cap are knobs
  (`group_commit_window_ms`, `group_commit_max_batch`, on the
  `RaftNode` constructor and the server CLI), a full batch flushes
  as soon as it fills instead of waiting out the window, a writer
  arriving at a full batch waits for the flusher to take it and
  opens the next one (so no batch ever exceeds the cap), window 0
  disables batching entirely — every write its own batch and fsync,
  exactly as before group commit — and the status RPC carries a
  `group_commit` object with the config and the stats (batches,
  entries, fsyncs, largest batch). Safety is unchanged: the batch
  fsync still happens before any waiter is woken, so no entry is
  acked or considered committed before it is durable.
  `tests/test_groupcommit_config.py` proves it: 5 concurrent writes
  cost 1 fsync and the stats say so (and the status RPC agrees), 10
  acked batched writes all survive a leader stop/restart from the
  same data dir, window 0 costs 5 fsyncs for 5 concurrent writes
  and 1 per sequential write, and a max batch of 3 turns 6
  concurrent writes into exactly 2 batches of 3.
- ~~Persistent client connections / connection pooling~~ — done in
  v0.27.0, Nov 23, 2026: the concurrent-read bottleneck the
  benchmark measured (~185 ops/s, one read taking ~1s in the
  transport layer) was the fresh TCP connection per request, so
  `transport.py` gains a `ConnectionPool` — one connection checked
  out per in-flight request, so threads never share a socket;
  `max_size` (default 8) caps pooled connections per host, and past
  the cap a request opens an ephemeral connection instead of
  blocking, so the cap bounds idle sockets, never throughput; a
  failed call is retried once on a fresh connection, so a stale
  pooled socket (server closed it after 30s idle, or restarted) is
  invisible to the caller, and idle sockets older than 20s are
  dropped on checkout. `Session` owns a pool (`pool_size`, default
  8; 0 means one-shot as before), `request()` and `send_rpc()` take
  an optional pool, and `scripts/bench.py` takes `--pool-size`.
  Watches stay one-shot on purpose: a long-poll would pin a pooled
  connection for up to 25s. The server needed no change — its
  handler already loops on one connection. Measured honestly on
  this shared box (see Benchmark): concurrent reads 172 → 2983-5206
  ops/s with p99 from 1011.7ms to 4.5-36.7ms, sequential reads 1030
  → 9385-16565 ops/s; writes unchanged, as expected — they are
  fsync-bound. `tests/test_pool.py` proves it: 5 RPCs over 1 server
  connection, recovery after a server restart on the same port,
  idle expiry, 5 concurrent slow calls past a cap of 1 finishing in
  one round, one-shot `send_rpc` unchanged, and a shared pool
  serving concurrent reads correctly against a real cluster. Also
  in this release: `__version__` is bumped to 0.27.0 — v0.26.0 never
  updated it from 0.25.0. The next real thing is the remaining read
  ceiling the Benchmark section now names: the single Raft lock and
  one thread per connection on the server, under heavier concurrency
  than 10 clients — measure first, then decide whether that is a
  read path that skips the lock or a thread-pool server.
- ~~Pipelined client reads~~ — done in v0.29.0, Nov 23, 2026: the
  read ceiling the Benchmark section named was the client's wait,
  not the server — a lone sequential reader paid a round trip per
  read while the leader served each in ~0.06ms. `transport.py`
  gains a `PipelinedConnection`: one persistent socket, the whole
  batch encoded and sent in one `sendall`, replies read back in
  order, one `None` per unread position and a closed socket on a
  mid-batch failure. `client.get_many(keys, depth=50)` builds on
  it (via `request_many`, reads only — a re-sent batch repeats
  every message, so writes stay out), re-sending a batch once to
  the leader a follower names, and `scripts/bench.py --pipelined`
  adds a pipelined-reads phase (`--pipeline-depth` sets the batch
  size) that reports mean per-op latency, since per-op latencies
  are not observable inside a batch. Measured honestly on this
  shared box (see Benchmark): a single pipelined client reads at
  13820-18284 ops/s across three runs, against 3894-5972
  sequential in the same runs — the server's per-request cost is
  now the single-client ceiling, and the sustained concurrent
  ceiling (~7000 ops/s) is unchanged, CPU-bound on the leader.
  `tests/test_pipelined_client.py` proves it: 50 and 200 gets in
  key order with the right values, a missing key mid-batch, a
  redirect from a follower, an empty batch, Nones to a dead port,
  and reconnect after close; `tests/test_bench.py` runs the new
  bench phase end to end.
- ~~Multi-get reads~~ — done in v0.30.0, Nov 23, 2026: the
  per-request cost the v0.29.0 measurement named (~0.06ms a
  dispatch) is now paid once per batch instead of once per key —
  one `mget` RPC serves up to 1000 keys through the same
  ReadIndex/lease path as a single `get`, so it is exactly as
  linearizable, with `values` aligned with `keys` (None for a
  missing key) and the same `read_index` / `read_term` a session
  uses to advance its read watermark. `_serve_read` serves both
  shapes from one code path (a `_values()` payload built under the
  lock at the same three return sites), the read-parameter
  validation is shared too (`_parse_read_params`), and the client
  exposes it as `client.mget(keys)`, `Session.mget(keys)` (same
  watermark, same read-your-writes guarantees), and `mget k1 k2
  ...` on the CLI (one JSON list). `scripts/bench.py --mget`
  measures it (`--mget-batch` sets the batch size). Measured
  honestly on this shared box: a batch of 50 costs ~0.2ms total,
  ~0.004-0.005ms per key — ~12x cheaper per key than 50 pipelined
  gets in the same runs — and the batch time barely grows with
  size (10: ~0.1ms, 200: ~0.3ms), so the per-key rate is a
  property of the batch, not of independent clients: the
  sustained concurrent ceiling is unchanged, and a batch of 10 is
  barely faster per key than pipelining. Building this caught a
  real bug in the first draft: `_serve_read` gained its `keys`
  parameter ahead of `min_index`, so the single-key caller's
  positional `min_index` landed in `keys` and every plain `get`
  failed with "'int' object is not iterable" — the parameter order
  now keeps the old positional call working, and the single-key
  call site passes its arguments by keyword. `tests/test_mget.py`
  proves it: values in order, missing keys, redirect from a
  follower, stale service from a follower lease, bad key lists
  and bad read params rejected, session read-your-writes, and
  agreement with pipelined `get_many` on the same 50 keys.
- ~~Key enumeration~~ — done in v0.31.0, Nov 23, 2026: a `keys`
  RPC lists the store's keys through the same ReadIndex/lease path
  as a single `get`, so a scan is exactly as linearizable — it
  reflects the committed state as of one read index, never a
  half-applied prefix. `KVStore.keys(prefix)` returns the matching
  keys sorted (sorted so the answer is deterministic and a
  limit-based re-scan is well-defined); `_serve_read` serves the
  scan from the same `_values()` payload builder as `get`/`mget`,
  with `scan_prefix` / `scan_limit` parameters alongside `key` /
  `keys`, so the lease fast path, the pending-read wait, the
  fallback, and the redirect on leadership loss are all shared,
  not re-implemented. The reply carries `keys` (at most
  `MAX_KEYS_SCAN` = 1000, the same cap rationale as mget) plus
  `truncated` when more matched, and the same `read_index` /
  `read_term` a session uses to advance its read watermark. The
  client exposes it as `client.keys(prefix, limit)`,
  `Session.keys(prefix, limit)` (same watermark, same
  read-your-writes guarantees), and `keys --prefix p --limit N`
  on the CLI (one JSON list). `tests/test_keys.py` proves it: all
  keys sorted, prefix filtering, limit truncation, empty store,
  deletes reflected, redirect from a follower, stale service from
  a follower lease, bad prefixes/limits and bad read params
  rejected, session read-your-writes, and the CLI end to end.
- ~~Cursor-based paging for key enumeration~~ — done in v0.32.0,
  Nov 23, 2026: a `keys` scan takes a `start_after` cursor, an
  exclusive lower bound on the sorted key order, so a client pages
  through a large keyspace in bounded calls instead of re-scanning
  from the start — pass back the previous page's last key, or the
  reply's `next_start_after` (the last key returned when
  `truncated`, else None). `KVStore.keys(prefix, start_after)`
  filters after the cursor before sorting; `_serve_read` gained a
  `scan_start_after` parameter alongside `scan_prefix` /
  `scan_limit`, so the lease fast path and the pending-read wait
  still serve every page exactly like a single `get`. The client
  exposes it as `client.keys(prefix, limit, start_after)`,
  `Session.keys(prefix, limit, start_after)`, and `keys
  --start-after K` on the CLI, plus `keys_all` (module-level and
  on Session) which walks the pages and returns every key plus
  the page count. Documented honestly: each page is linearizable
  on its own, but the walk as a whole is not a snapshot — a key
  written or deleted between pages can be missed or appear in a
  later page — and the server still sorts the whole matching
  keyspace per page, so paging bounds the reply, not the work.
  `tests/test_keys.py` proves it: paging in order with no repeats
  or gaps, cursor with a prefix, cursor past the last key,
  one-key-at-a-time walk of the whole keyspace, bad cursors
  rejected server- and client-side, session paging and
  `keys_all`, and the CLI `--start-after` end to end.
- ~~Sorted index for key enumeration~~ — done in v0.33.0,
  Nov 23, 2026: the state machine keeps its keys in sorted
  order (`KVStore._keys`, a list maintained with `bisect` on
  write), so a scan page seeks to its cursor and walks at most
  one page past it — O(page + log n) instead of sorting the
  whole matching keyspace per page. `KVStore.keys(prefix,
  start_after, limit)` now returns `(page, truncated)` instead
  of the full sorted list; `_serve_read` serves the page from
  the same `_values()` payload builder as before, so the lease
  fast path, the pending-read wait, the fallback, and the
  redirect on leadership loss are all unchanged, and the reply
  shape (`keys`, `truncated`, `next_start_after`) is identical
  — no client or CLI change. The index is derived state:
  replaying the log rebuilds it entry by entry and `load`
  rebuilds it from snapshot state, so a restarted or
  snapshot-installed node scans exactly like one that replayed.
  Documented honestly: the index is a plain Python list, so a
  write of a new key or a delete of an existing one pays an
  O(n) memmove shifting the tail, and the index holds one
  pointer per key on top of the dict — a balanced tree would
  remove the memmove, but it would need a dependency or a
  hand-rolled tree for a store whose writes are fsync-bound
  anyway. `tests/test_keys.py` proves it: the index tracks
  sets, overwrites, deletes, re-sets, and CAS without drifting
  from the store's keys; prefix, cursor, and limit compose on
  the index; a page returns only the page; the index survives
  a snapshot load; paging 120 keys ten at a time returns every
  key in order; and a follower restarted after a snapshot
  serves a paged stale scan from its rebuilt index. The roadmap
  is exhausted again — every item is done — so the next real
  thing is a new roadmap item grounded in this project's
  purpose, proposed by the next run.
- ~~Batch set (mset)~~ — done in v0.34.0, Nov 23, 2026: one
  `mset` RPC writes many key/value pairs as a single log entry
  (`KVStore.apply` gains an `"mset"` op applying the pairs in
  order, duplicate key keeps its last value, the sorted index
  maintained per pair), so the batch applies atomically at one
  log position — a read after it commits sees every pair, never
  a prefix. It rides the same write path as a single `set`:
  `_on_mset` validates the batch (a list of 1-1000 `[key,
  value]` string pairs, `MAX_MSET_PAIRS`) and submits it
  through `_submit_write`, so group-commit batching, dedup by
  session id, and the response's log index/term all work
  unchanged; the apply path fires one watch event per pair, in
  batch order, all at the entry's index. The client exposes it
  as `client.mset(pairs)`, `Session.mset(pairs)` (same
  watermark, same read-your-writes guarantees), and `mset k1 v1
  k2 v2 ...` on the CLI (an odd argument count is a usage error,
  not a half-written batch). `tests/test_mset.py` proves it: 50
  pairs in one log entry, overwrite and last-duplicate-wins,
  replication to every follower as one entry, redirect from a
  follower, bad pair lists rejected, session read-your-writes,
  a dedup retry appending once, one watch event per pair at the
  batch index, mset keys in the sorted scan, and the CLI end to
  end.
- ~~Pipelined batch writes~~ — done in v0.35.0, Nov 23, 2026: a
  client-side batch-write path that pipelines many set/del/cas
  ops over one connection (`Session.pipeline(ops, depth=50)`,
  `client.pipeline(addr, ops)`, and `pipeline` on the CLI
  reading JSON ops one per line from stdin and printing one
  JSON response per line). Every op carries its own session
  request id, so a batch re-sent after a redirect, or a reply
  lost to a dead connection and retried once with the same ids,
  returns the first attempt's result instead of appending a
  second entry — the dedup table is what makes pipelining
  writes safe. Replies come back aligned by position, a failed
  op an `error` response in its place, a malformed op rejected
  client-side without going on the wire, and the session's write
  watermark advancing to the highest index any reply carries.
  Documented honestly: each op is still its own log entry with
  its own fsync, so the batch is not atomic and a batch of pure
  sets is cheaper as one `mset`; and the server dispatches
  frames from one connection in order, so pipelined writes
  never overlap server-side and cannot share an fsync — measured
  on this box at ~85-96 ops/s against ~84-99 sequential, no
  gain on localhost, the win being one connection and no per-op
  round trip over a real network RTT. `scripts/bench.py
  --pipelined-writes` adds the phase. `tests/
  test_pipeline_writes.py` proves it: mixed set/del in order,
  a failed CAS aligned in the middle with the ops around it
  still applied, malformed ops as errors in position, redirect
  from a follower applying each op exactly once, the session
  watermark advancing, 120 ops split by depth, a fake server
  swallowing a batch and the retry reusing the same request
  ids, and the CLI end to end.
- ~~TTL / key expiry in log-index units~~ — done in v0.36.0,
  Nov 23, 2026: a `set` may carry `ttl_entries`, and the key's
  deadline is its entry's log index + the TTL — every node
  purges the key before applying the entry at that index, so
  the key vanishes on every replica at exactly the same log
  position, with no wall clock anywhere (`KVStore._expiry`,
  `expire_up_to` called from `_apply_committed` before every
  entry type, since the log advancing is what moves TTL time).
  A plain `set` clears the deadline, as do an `mset` without
  a TTL and `del`; a successful CAS keeps it. The deadline rides in the
  snapshot (`snapshot.json` and the InstallSnapshot payload
  both carry an `expiry` map, loaded with the state, so a
  node that installs one keeps expiring on schedule), and
  expiry fires a `del` watch event at the purging entry's
  index. The client exposes it as `Session.set(k, v,
  ttl_entries=N)`, `set k v --ttl-entries N` on the CLI, and
  `"ttl_entries"` in a pipelined set op; the leader validates
  it (an integer 1..1,000,000, `TTL_MAX_ENTRIES`) before the
  command is ever logged. Documented honestly: the unit is log
  entries, not seconds — on a quiet cluster a key can live
  arbitrarily long in wall-clock time, and on a busy cluster
  it can expire quickly — and `mset` takes no TTL yet (that
  came in v0.39.0), and there is no `expire`/`ttl` query to
  read a key's remaining entries back. `tests/test_ttl.py` proves it: store-level deadline
  arithmetic, plain set / mset / del clearing the deadline,
  CAS keeping it, a TTL with no log index raising, snapshot
  load restoring the deadlines, expiry at the exact deadline
  on leader and followers, CAS on an expired key failing as
  missing_key, the expired key leaving the sorted scan, the
  `del` watch event at the purging index, the deadline
  surviving a leader kill and a snapshot + restart, bad TTLs
  rejected with no log entry appended, and the session,
  pipeline, and CLI paths end to end.
- ~~mset TTL~~ — done in v0.39.0, Nov 24, 2026: an `mset` may
  carry `ttl_entries`, and every pair in the batch gets the
  same deadline — the entry's log index + the TTL — so the
  whole batch expires together at one log position
  (`KVStore.apply` records `index + ttl` in `_expiry` for
  every pair; a TTL with no log index raises, like a single
  set's). The deadline rides the same purge path as any other
  TTL: `expire_up_to` drops every pair before the entry at
  the deadline applies, on every node, firing one `del` watch
  event per key at the purging entry's index, and the
  deadlines ride snapshots with the rest of `_expiry`, so a
  node that installs one keeps expiring the batch on schedule.
  A plain `mset` without a TTL still clears every pair's
  deadline, like a plain set. `_on_mset` validates the TTL on
  the leader (an integer 1..1,000,000, `TTL_MAX_ENTRIES`)
  before the command is ever logged, so a bad TTL is a client
  error and the batch is never written. The client exposes it
  as `Session.mset(pairs, ttl_entries=N)`, `client.mset(addr,
  pairs, ttl_entries=N)`, and `mset k1 v1 k2 v2 ...
  --ttl-entries N` on the CLI. `tests/test_mset.py` proves
  it: store-level deadline arithmetic for the whole batch, a
  TTL with no log index raising, a plain mset clearing the
  deadlines, expiry of the whole batch at the deadline on
  leader and followers with a `ttl` query counting it down,
  one `del` watch event per pair at the deadline index, the
  deadlines surviving a snapshot + restart, bad TTLs rejected
  with no log entry appended, and the session and CLI paths
  end to end.
- ~~Atomic counter (incr/incrby)~~ — done in v0.40.0,
  Nov 24, 2026: `incr key [by]` adds `by` (default 1) to the
  key's integer value and returns the new value as a string —
  a missing key counts as 0, a non-integer value fails as
  `incr_failed` / `not_an_integer`, a result outside the
  signed 64-bit range as `overflow`, both decided at apply
  time like a CAS, so a retry with the same session id
  returns the first attempt's exact result instead of
  incrementing twice. A successful incr keeps the key's TTL
  deadline, fires a `set` watch event with the new value, and
  rides the same write path as a `set` (group-commit
  batching, dedup, session watermark); `{"op": "incr"}` is a
  pipeline op too. `Session.incr`, `client.incr`, and `incr
  key [by]` on the CLI expose it. `tests/test_incr.py`
  proves it: store-level creation, negative and zero deltas,
  strict integer parsing (whitespace, underscores, and
  decimals rejected), out-of-range values and overflow,
  deadline kept across an incr and expiry still firing, the
  new key joining the sorted index, replication to every
  node, redirect from a follower, dedup of a successful and
  a failed retry, continuing after a leader change, the
  watch event on leader and follower with nothing fired on
  failure, surviving a snapshot + restart, session
  read-your-writes, pipelined incr ops with a malformed `by`
  in position, and the CLI end to end. The roadmap is
  exhausted again — group commit, the item the watermark
  named as next, was already shipped in v0.7.0 (and made
  configurable in v0.26.0), so the next real thing is a new
  roadmap item grounded in this project's purpose, proposed
  by the next run.
- ~~Set-if-not-exists (setnx)~~ — done in v0.41.0,
  Nov 24, 2026: `setnx key value` sets the key only when it
  is absent and answers 1 when it set it, 0 when the key
  already existed (the existing value untouched) — Redis
  SETNX, decided at apply time like a CAS, so two concurrent
  setnx on the same key race in log order and exactly one
  wins. A retry with the same session id returns the first
  attempt's result, a successful setnx fires a `set` watch
  event and rides the same write path as a `set`
  (group-commit batching, dedup, session watermark), and
  `{"op": "setnx"}` is a pipeline op too.
  `Session.setnx`, `client.setnx`, and `setnx key value` on
  the CLI expose it. `tests/test_setnx.py` proves it:
  store-level set and no-op, setting again after a delete,
  the new key joining the sorted index, replication to every
  node, a losing setnx leaving the value unchanged
  everywhere, a missing value rejected with no log entry,
  redirect from a follower, dedup of a winning and a losing
  retry, continuing after a leader change, the watch event
  on leader and follower with nothing fired on a loss,
  surviving a snapshot + restart, session
  read-your-writes, pipelined setnx ops with a missing value
  in position, and the CLI end to end. The roadmap is
  exhausted again, so the next real thing is a new roadmap
  item grounded in this project's purpose, proposed by the
  next run — candidates: getset-style string ops, or a
  wall-clock TTL variant.
- ~~Get-and-set (getset)~~ — done in v0.42.0,
  Nov 24, 2026: `getset key value` atomically sets the key
  and answers with the value it held before — `old_value`,
  None when the key did not exist, which the getset creates
  — Redis GETSET, decided at apply time like a CAS, so a
  retry with the same session id returns the first attempt's
  old value instead of setting twice, and a second getset
  sees the first one's value as the old value — the atomic
  swap Redis promises. A getset always writes, so it always
  fires a `set` watch event with the new value, keeps the
  key's TTL deadline like a CAS, and rides the same write
  path as a `set` (group-commit batching, dedup, session
  watermark); `{"op": "getset"}` is a pipeline op too.
  `Session.getset`, `client.getset`, and `getset key value`
  on the CLI expose it. `tests/test_getset.py` proves it:
  store-level missing-key None and replace, answering None
  after a delete, the TTL deadline kept across a getset and
  expiry still firing, the new key joining the sorted index,
  replication to every node, a missing value rejected with
  no log entry, redirect from a follower, dedup of a retry
  returning the first attempt's old value even after another
  getset moved the value, continuing after a leader change,
  the watch event on leader and follower with the new value
  on a missing and an existing key, surviving a snapshot +
  restart, session read-your-writes, pipelined getset ops
  with a missing value in position, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: a wall-clock TTL
  variant, or more Redis string ops (append, strlen, getdel).
- ~~Append / strlen / getdel~~ — done in v0.43.0,
  Nov 24, 2026: `append key value` appends to the string at
  the key and answers with the new length — Redis APPEND,
  decided at apply time like a CAS, so a retry with the same
  session id returns the first attempt's length instead of
  appending twice; a missing key is created, a successful
  append fires a `set` watch event with the new value and
  keeps the key's TTL deadline, and a non-string value fails
  with `append_failed` / `wrongtype`. `strlen key` answers
  the length of the string value, 0 for a missing key —
  Redis STRLEN — through the same ReadIndex path as a `get`.
  `getdel key` atomically answers with the value and deletes
  the key — Redis GETDEL — answering None and `getdel` 0 on
  a missing key, firing a `del` watch event when it found
  one, and taking the key's TTL deadline with it; a retry
  returns the first attempt's value instead of deleting a
  key a later write recreated. `{"op": "append"}` and
  `{"op": "getdel"}` are pipeline ops too.
  `Session.append` / `Session.strlen` / `Session.getdel`,
  `client.append` / `client.strlen` / `client.getdel`, and
  `append` / `strlen` / `getdel` on the CLI expose them.
  `tests/test_string_ops.py` proves them: store-level
  append create and concatenate, the TTL deadline kept
  across an append, the wrongtype failure leaving the value
  untouched, getdel returning the old value and dropping the
  key from the sorted index and its deadline, strlen on a
  missing, empty, and wrongtype value, replication to every
  node, a missing value rejected with no log entry, redirect
  from a follower, dedup of an append and a getdel retry,
  continuing after a leader change, the watch events on
  leader and follower with nothing fired on a miss or a
  failed append, surviving a snapshot + restart, session
  read-your-writes, pipelined append and getdel ops with a
  missing value in position, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: a wall-clock TTL
  variant, or more Redis string ops (getrange, setrange).
- ~~Getrange / setrange~~ — done in v0.44.0,
  Nov 24, 2026: `getrange key start end` answers the substring
  from start to end inclusive — Redis GETRANGE — negative indexes
  counting back from the end, out-of-range indexes clamped, a
  missing key answering "", through the same ReadIndex path as a
  `get`. `setrange key offset value` overwrites the string at the
  key from offset and answers with the new value and length —
  Redis SETRANGE — a missing key counting as empty, a gap past
  the end padded with zero bytes, decided at apply time like a
  CAS, so a retry with the same session id returns the first
  attempt's value and length instead of overwriting twice; a
  successful setrange fires a `set` watch event with the new
  value and keeps the key's TTL deadline, and a non-string value
  fails with `setrange_failed` / `wrongtype`. An offset must be
  an integer from 0 to 1,000,000 (`SETRANGE_MAX_OFFSET`); a
  negative or over-cap offset is a client error and appends
  nothing. `{"op": "setrange"}` is a pipeline op too.
  `Session.getrange` / `Session.setrange`,
  `client.getrange` / `client.setrange`, and `getrange` /
  `setrange` on the CLI expose them.
  `tests/test_string_ops.py` proves them: store-level getrange
  whole and partial, negative indexes, clamped out-of-range,
  missing key and empty value, wrongtype, setrange create,
  overwrite in the middle and past the end, zero-byte padding
  on an existing and a missing key, the TTL deadline kept
  across a setrange, the new key joining the sorted index,
  wrongtype leaving the value untouched, and a negative offset
  raising; replication to every node, a missing value and an
  invalid offset rejected with no log entry, redirect from a
  follower, dedup of a setrange retry returning the first
  attempt's value even after another write moved it,
  continuing after a leader change, the watch event on leader
  and follower with the new value, surviving a snapshot +
  restart, session read-your-writes, pipelined setrange ops
  with a bad offset and a missing value in position, and the
  CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: a wall-clock TTL
  variant, or GETEX (get-and-expire), or Redis bit ops
  (SETBIT / GETBIT).
- ~~GETEX~~ — done in v0.45.0,
  Nov 24, 2026: `getex key [EX n | PX n | EXAT t | PXAT t |
  PERSIST]` answers with the value the key held and optionally
  sets, refreshes, or clears its expiry in the same atomic
  operation — Redis GETEX — decided at apply time like a CAS,
  so a retry with the same session id returns the first
  attempt's value and deadline instead of re-expiring. EX / PX
  name a relative deadline (this entry's index + N, in the
  store's log-entry units — the Redis seconds / milliseconds
  are read as log entries, since this store has no wall clock);
  EXAT / PXAT name the absolute log index of the deadline;
  PERSIST clears it; no option leaves the value and the
  deadline both alone. A missing key answers None with `getex`
  0, a no-op; an absolute deadline already past deletes the key
  in its own entry, like Redis. A pure expiry change fires no
  watch event — only the purge fires a `del` event, when the
  deadline entry lands — except the past-deadline delete, which
  fires `del` in its own entry. At most one option: two options,
  an unknown option, or a bad value is a client error and
  appends nothing. `{"op": "getex"}` is a pipeline op too.
  `Session.getex` / `client.getex`, and `getex` on the CLI
  expose it.
  `tests/test_getex.py` proves it: store-level EX, PX, EXAT,
  PXAT, PERSIST, no-option, missing key, replacing a deadline,
  the past absolute deadline deleting the key and dropping it
  from the sorted index, and a relative deadline with no index
  raising; replication to every node, all five option forms
  through the TTL query, a missing key still committing one
  entry, PERSIST clearing a deadline, the past EXAT deleting
  the key on every node, no watch event on a pure expiry change
  and a del event at the purge and at a past-deadline delete,
  invalid option combinations rejected with no log entry,
  dedup of a retry returning the first attempt's value and
  deadline, redirect from a follower, surviving a snapshot +
  restart, continuing after a leader change, session
  read-your-writes, pipelined getex ops with a malformed op in
  position, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: a wall-clock TTL
  variant, or Redis bit ops (SETBIT / GETBIT), or HyperLogLog
  (PFADD / PFCOUNT).
- ~~SETBIT / GETBIT~~ — done in v0.46.0,
  Nov 24, 2026: `setbit key offset bit` sets one bit in the
  string at the key and answers with the old bit value and the
  new value, `getbit key offset` answers the bit at the offset
  — Redis SETBIT / GETBIT — bit 0 the most significant bit of
  the first byte, a missing key counting as empty, a gap past
  the end padded with zero bytes, a getbit past the end
  answering 0. Decided at apply time like a CAS, so a retry
  with the same session id returns the first attempt's old bit
  instead of setting twice; a successful setbit fires a `set`
  watch event with the new value and keeps the key's TTL
  deadline, and a value that is not a byte string fails with
  `setbit_failed` / `wrongtype`. An offset must be an integer
  from 0 to 1,000,000 (`SETBIT_MAX_OFFSET`); a negative offset
  or a bit other than 0 or 1 is a client error and appends
  nothing. A getbit rides the same ReadIndex path as a `get`.
  `{"op": "setbit"}` is a pipeline op too.
  `Session.setbit` / `Session.getbit`,
  `client.setbit` / `client.getbit`, and `setbit` /
  `getbit` on the CLI expose them.
  `tests/test_bit_ops.py` proves them: store-level setbit on a
  missing key, setting and clearing bits across byte
  boundaries, the old bit returned, zero-byte padding past the
  end, getbit on a missing key and past the end, the TTL
  deadline kept across a setbit, the new key joining the sorted
  index, wrongtype leaving the value untouched, and a negative
  offset and a bad bit raising; replication to every node, an
  invalid offset and bit rejected with no log entry, redirect
  from a follower, dedup of a setbit retry returning the first
  attempt's old bit, continuing after a leader change, the
  watch event on leader and follower with the new value,
  surviving a snapshot + restart, session read-your-writes,
  pipelined setbit ops with a bad offset and bit in position,
  and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: a wall-clock TTL
  variant.
- ~~HyperLogLog (PFADD / PFCOUNT)~~ — done in v0.47.0,
  Nov 24, 2026: `pfadd key element [element ...]` adds elements
  to the HyperLogLog at the key and answers `pfadd` 1 when at
  least one register rose and 0 when every element was already
  counted, plus `estimate`, the cardinality estimate after the
  add, and `pfcount key` answers the estimate, 0 when the key
  does not exist — Redis PFADD / PFCOUNT. The registers are
  16384 one-byte registers (precision 14, Redis's default),
  hashed with SHA-256 so every node applying the same log
  computes the same bytes, and the estimate is the standard
  HyperLogLog one with the small- and large-range corrections —
  measured under 1% error at 10,000 and 100,000 distinct
  elements. The registers ride in the keyspace as a latin-1
  string with a marker prefix, so snapshots, the sorted index,
  TTL expiry, and `get` treat an HLL key like any other key,
  and a plain string fails a pfadd with `pfadd_failed` /
  `wrongtype` instead of writing. Decided at apply time like a
  CAS, so a retry with the same session id returns the first
  attempt's pfadd flag and estimate instead of adding twice; a
  successful pfadd fires a `set` watch event with the new value
  only when a register rose, and keeps the key's TTL deadline.
  At most 1000 elements per pfadd. A pfcount rides the same
  ReadIndex path as a `get`. `{"op": "pfadd"}` is a pipeline op
  too. `Session.pfadd` / `Session.pfcount`,
  `client.pfadd` / `client.pfcount`, and `pfadd` / `pfcount`
  on the CLI expose them.
  `tests/test_hyperloglog.py` proves them: store-level pfadd on
  a missing key, re-adding a counted element answering 0 with
  the blob byte-identical, pfcount on a missing key, accuracy
  within 5% at 1000 elements and 3% at 10000, order-independent
  blobs, the TTL deadline kept across a pfadd, the new key
  joining the sorted index, wrongtype leaving the value
  untouched, bad elements raising, and the HLL surviving a
  snapshot load; replication to every node with identical blobs,
  invalid pfadds rejected with no log entry, wrongtype
  replicating with pfcount erroring, dedup of a pfadd retry
  returning the first attempt's flag and estimate, the watch
  event on leader and follower only when a register rose,
  continuing after a leader change, surviving a snapshot +
  restart, session read-your-writes, pipelined pfadd ops with
  malformed ops in position, and the CLI end to end.
- ~~Wall-clock TTL (setex)~~ — done in v0.48.0,
  Nov 24, 2026: `setex key value seconds` writes the key with a
  wall-clock TTL — Redis SETEX — the leader fixing the absolute
  deadline (its wall clock at log time + seconds) in the log
  entry itself, so every replica applies the same deadline, and
  the key dies when the wall clock reaches it: a background sweep
  every 100ms, a purge before each log entry applies, and a purge
  before serving a read, so a read never returns a key whose
  deadline passed between sweeps. A plain `set` clears a wall
  deadline and a `setex` clears a log deadline, so a key holds at
  most one kind of TTL; a successful CAS or incr keeps the wall
  deadline, like it keeps the log one; the deadline rides
  snapshots, and expiry fires a `del` watch event. The `ttl`
  query reports the wall side too — `wall_ttl` the seconds left
  and `wall_deadline` the absolute Unix time. Seconds must be an
  integer from 1 to 1,000,000 (`WALL_TTL_MAX_SECONDS`); a bad
  value is a client error and appends no log entry. It rides the
  same write path as a `set` (group-commit batching, dedup,
  session watermark), and `{"op": "setex"}` is a pipeline op too.
  `Session.setex`, `client.setex`, and `setex key value seconds`
  on the CLI expose it. `tests/test_wall_ttl.py` proves it:
  store-level setex recording its absolute deadline, a missing
  deadline raising, plain set / mset / del clearing the wall
  deadline, CAS and incr keeping it, setex clearing the log
  deadline, `wall_ttl` in Redis's convention, and a snapshot load
  restoring the wall deadlines; replication to every node with
  the key readable then gone past the deadline, the TTL query
  reporting the wall deadline, bad seconds rejected with no log
  entry, a plain set clearing the wall deadline on the cluster,
  the `del` watch event firing from the sweep with no log entry,
  surviving a snapshot + restart with the key still expiring at
  its original deadline, the expired key leaving the sorted
  scan, session read-your-writes, pipelined setex ops with a bad
  seconds value in position, and the CLI end to end.
- ~~Wall-clock `expireat` / `pexpireat`~~ — done in v0.49.0,
  Nov 24, 2026: `expireat key timestamp` / `pexpireat key
  timestamp_ms` set an absolute wall-clock deadline on a key
  that already exists — Redis EXPIREAT / PEXPIREAT, the
  wall-clock analogue of `expire`: the value is untouched, only
  the deadline changes, and a log-entry deadline the key had is
  dropped, so a key holds at most one kind of TTL. They answer 1
  when the key exists (the reply also carries `wall_deadline`,
  the absolute Unix time in seconds) and 0 when it does not, and
  a deadline already past deletes the key outright, still
  answering 1 with `deleted` set, and firing a `del` watch event.
  The leader fixes the deadline at log time (milliseconds divided
  by 1000 for `pexpireat`), so every replica applies the same
  deadline and it rides snapshots; the key then dies by the same
  three enforcements as a `setex` deadline — the background sweep,
  the purge before each log entry applies, and the purge before
  serving a read. A timestamp of 0, negative, non-integer, or
  boolean is a client error and appends no log entry. It rides
  the same write path as an `expire` (group-commit batching,
  dedup, session watermark), and `{"op": "expireat"}` /
  `{"op": "pexpireat"}` are pipeline ops too.
  `Session.expireat` / `Session.pexpireat`,
  `client.expireat` / `client.pexpireat`, and `expireat` /
  `pexpireat` on the CLI expose them.
  `tests/test_wall_ttl.py` proves them: store-level expireat
  recording its absolute deadline and clearing the log deadline,
  a missing key answering 0, a pexpireat recording the deadline
  in seconds, re-expiring replacing the deadline, a past
  deadline deleting the key outright (and still answering 0 on a
  missing key), and a missing deadline raising; replication to
  every node with the key readable then gone past the deadline,
  a missing key answering 0, a past deadline deleting immediately
  with the `del` watch event firing, a pexpireat in milliseconds
  with the TTL query reporting the deadline, bad timestamps
  rejected with no log entry, an expireat clearing the log
  deadline on the cluster, session read-your-writes, pipelined
  expireat / pexpireat ops with a bad timestamp in position, and
  the CLI end to end.
- ~~SET with NX / XX / KEEPTTL flags~~ — done in v0.50.0,
  Nov 24, 2026: `set key value [--nx | --xx] [--keepttl]` carries
  Redis's SET options — NX sets only when the key does not exist,
  XX only when it does, KEEPTTL preserves the deadline a plain set
  would clear (log-entry or wall-clock) — decided at apply time
  like a CAS, so a retry with the same session id returns the
  first attempt's result instead of setting twice. The reply
  carries `set` 1 when the key was written, 0 when the condition
  failed; a losing set writes nothing at all and fires no watch
  event, a winning one fires a `set` event with the new value.
  NX and XX together, or KEEPTTL with a fresh TTL, is a client
  error and appends no log entry. A plain `set` answers `set` 1
  too. `{"op": "set", "key": k, "value": v, "nx": true}` is a
  pipeline op too. `Session.set` and `set` on the CLI expose
  them.
  `tests/test_set_flags.py` proves them: store-level plain set
  answering 1, NX winning on a missing key and losing on an
  existing one with value and deadline untouched, XX winning on
  an existing key and losing on a missing one with the key still
  absent, NX winning again after a delete, KEEPTTL keeping a
  log-entry deadline and a wall-clock deadline across an
  overwrite, KEEPTTL on a missing key recording no deadline, and
  XX with KEEPTTL composing; replication to every node, a losing
  NX and a losing XX changing nothing on any node, invalid flag
  combinations rejected with no log entry, dedup of a winning
  and a losing retry returning the first attempt's result,
  KEEPTTL keeping both kinds of deadline on the cluster, the
  watch event firing only on a win, continuing after a leader
  change, surviving a snapshot + restart, session
  read-your-writes with the watermark advancing on a losing set
  too, pipelined set ops with flags and malformed ops in
  position, and the CLI end to end.
- ~~SET with GET~~ — done in v0.51.0,
  Nov 24, 2026: `set key value [--get]` carries Redis's SET GET
  option — one round trip both swaps the value and reports what
  it replaced: the reply carries `old_value`, the value the key
  held at the entry's exact position in the log, or None when
  the key was absent, and a losing conditional set answers
  `old_value` None, like Redis answering nil when the
  condition fails. GET changes nothing about the write: a
  winning GET set clears the deadline like a plain set, or
  keeps it with KEEPTTL, and composes with NX / XX and with a
  fresh TTL. It rides the same write path as a single `set` —
  group-commit batching, dedup of a retry returning the first
  attempt's old value, the response's log index advancing a
  session's watermark — and `{"op": "set", "key": k, "value":
  v, "get": true}` is a pipeline op too. `Session.set` and
  `set` on the CLI expose it.
  `tests/test_set_get.py` proves it: store-level old value on
  an existing key and None on a missing one, a losing NX and a
  losing XX answering `old_value` None with value and deadline
  untouched, GET clearing a log-entry and a wall-clock deadline
  like a plain set and KEEPTTL with GET keeping them, a winning
  GET set firing the watch event and a losing one firing
  nothing, replication to every node, dedup of a winning and a
  losing retry returning the first attempt's old value,
  pipelined set ops with GET and a malformed GET in position,
  and the CLI end to end.
- ~~SET with EX / PX~~ — done in v0.52.0,
  Nov 24, 2026: `set key value [--ex seconds | --px
  milliseconds]` carries Redis's SET EX / PX options — an
  inline wall-clock TTL on SET, instead of the separate
  `setex` op: the leader fixes the absolute deadline at log
  time (now + seconds, now + milliseconds / 1000) and stores
  it in the entry as `wall_deadline`, so every replica applies
  the same deadline and the key dies by the same three
  enforcements as a `setex` deadline — the background sweep
  every 100ms, the purge before each log entry applies, and
  the purge before serving a read — with a `del` watch event
  from the sweep when it goes. A winning EX/PX set is a fresh
  life for the key: any log-entry deadline it had is dropped,
  so a key still holds at most one kind of TTL, and a plain
  `set` clears an EX/PX deadline like any other wall deadline.
  EX and PX are mutually exclusive, and neither rides with a
  log-entry TTL or with KEEPTTL — all three are client errors
  that append no log entry — and the values are bounded
  (EX 1..1,000,000 seconds, PX 1..1,000,000,000
  milliseconds, the same horizon in both units). It composes
  with NX / XX and with GET exactly like the other flags: a
  losing conditional set writes nothing, deadline included,
  and answers `old_value` None with GET. The `ttl` query
  reports the deadline it sets, in `wall_ttl` /
  `wall_deadline`, exactly like a `setex` deadline. It rides
  the same write path as a single `set` — group-commit
  batching, dedup (a retry returns the first attempt's result
  and the deadline stays the first attempt's), the response's
  log index advancing a session's watermark — and `{"op":
  "set", "key": k, "value": v, "ex": n}` is a pipeline op too.
  `Session.set` (with `ex=` / `px=`) and `set` on the CLI
  (`--ex` / `--px`, mutually exclusive) expose it.
  `tests/test_set_ex_px.py` proves it: store-level EX
  recording a wall deadline and dropping a log deadline, GET
  with EX reporting the old value, a plain set clearing an EX
  deadline, a losing NX and a losing XX with EX writing
  nothing, and the expired key leaving the sorted scan;
  replication to every node with the key readable then gone
  past the deadline for EX and for PX, the TTL query
  reporting the deadline, an EX set clearing a log deadline
  on the cluster, invalid values and invalid combinations
  rejected with no log entry, dedup of a retry returning the
  first attempt's result with the first deadline kept, the
  `del` watch event firing from the sweep, surviving a
  snapshot + restart with the key still expiring at its
  original deadline, session read-your-writes, pipelined set
  ops with EX/PX and malformed ops in position, and the CLI
  end to end.
- ~~SET with EXAT / PXAT~~ — done in v0.53.0,
  Nov 24, 2026: `set key value [--exat timestamp | --pxat
  timestamp_ms]` carries Redis's SET EXAT / PXAT options —
  an absolute wall-clock deadline inline on SET, the absolute
  analogue of EX / PX: EXAT names the deadline as Unix
  seconds, PXAT as Unix milliseconds, and the timestamp
  itself is the deadline, recorded as-is by the leader, so
  every replica applies the same one and the key dies by the
  same three enforcements as a `setex` deadline — the
  background sweep every 100ms, the purge before each log
  entry applies, and the purge before serving a read. A
  winning EXAT/PXAT set is a fresh life for the key: any
  log-entry deadline it had is dropped, so a key still holds
  at most one kind of TTL, and a plain `set` clears an
  EXAT/PXAT deadline like any other wall deadline. EXAT and
  PXAT are mutually exclusive, and neither rides with EX or
  PX, with a log-entry TTL, or with KEEPTTL — all are client
  errors that append no log entry — and a timestamp must be a
  positive integer, the same validation `expireat` /
  `pexpireat` use. A deadline already past at log time
  deletes the key outright at apply time, like an `expireat`
  whose deadline was already past: the set still answers
  `set` 1, with `deleted` set when a key actually went, and
  the apply path fires a `del` watch event for it, while a
  past deadline on a missing key writes nothing and fires
  nothing and a losing conditional set deletes nothing. It
  composes with NX / XX and with GET exactly like the other
  flags, and the `ttl` query reports the deadline in
  `wall_ttl` / `wall_deadline`. It rides the same write path
  as a single `set` — group-commit batching, dedup of a retry
  returning the first attempt's result with the first deadline
  kept, the response's log index advancing a session's
  watermark — and `{"op": "set", "key": k, "value": v,
  "exat": t}` is a pipeline op too. `Session.set` (with
  `exat=` / `pxat=`) and `set` on the CLI (`--exat` /
  `--pxat`, mutually exclusive with `--ex` / `--px`) expose
  it. `tests/test_set_exat_pxat.py` proves it: store-level
  EXAT recording a wall deadline and dropping a log deadline,
  GET with EXAT reporting the old value, a plain set clearing
  an EXAT deadline, a losing NX and a losing XX with EXAT
  writing nothing, a past deadline deleting an existing key
  at apply time with `deleted` set and the old value reported
  with GET, a past deadline on a missing key writing nothing,
  and a losing NX with a past deadline deleting nothing;
  replication to every node with the key readable then gone
  past the deadline for EXAT and for PXAT, the TTL query
  reporting the exact timestamp, an EXAT set clearing a log
  deadline on the cluster, invalid values and invalid
  combinations rejected with no log entry, dedup of a retry
  returning the first attempt's result with the first deadline
  kept, the `del` watch event firing at apply time for a past
  deadline and from the sweep for a future one, session
  read-your-writes, pipelined set ops with EXAT/PXAT and
  malformed ops in position, and the CLI end to end.
- ~~INCRBYFLOAT~~ — done in v0.54.0,
  Nov 24, 2026: `incrbyfloat key [by]` carries Redis's
  INCRBYFLOAT — an atomic float increment, the float analogue
  of `incr`: a missing key counts as 0, so the first
  incrbyfloat creates it at `by`, and the outcome is decided at
  apply time, at the entry's exact position in the log, like an
  incr — a non-float value fails distinctly (`not_a_float`,
  with the current value in the reply) from a result that
  would be NaN or Infinity (`overflow`), and a failed
  incrbyfloat writes nothing but still committed its entry, so
  a retry with the same session id returns the first attempt's
  exact result instead of adding twice. A successful
  incrbyfloat keeps the key's TTL deadline, like an incr, and
  fires a `set` watch event with the new value; a failed one
  fires nothing. An integer string is a valid float, so
  incrbyfloat on "41" works, and the stored value is the
  formatted float — an integral result reads "2", not "2.0",
  like Redis, and 0.1 + 0.2 reads "0.30000000000000004" — so a
  later incr on it fails, since "41.5" is not an integer
  string. It rides the same write path as a single `set` —
  group-commit batching, dedup, the response's log index
  advancing a session's watermark — and `{"op": "incrbyfloat",
  "key": k, "by": x}` is a pipeline op too. `Session.incrbyfloat`
  (with `by=`) and `incrbyfloat` on the CLI (a float `by`,
  default 1.0) expose it. `tests/test_incrbyfloat.py` proves
  it: store-level float adds and subtracts, an integer value
  taking a float increment, Redis-style result formatting,
  loose spellings ("1_0", "inf", "nan", "1e999") rejected,
  exponent spellings ("1e3", ".5") accepted, a non-finite
  result rejected with the value untouched, the TTL deadline
  kept, a new key joining the sorted scan; replication to
  every node, a non-float value failing with nothing written,
  a bad `by` (a string, a bool, infinity) rejected with no log
  entry, a follower redirect, dedup of a retry returning the
  first attempt's result and of a failed retry returning the
  first failure, continuing after a leader change, the `set`
  watch event firing with the new value and nothing firing on
  failure, surviving a snapshot + restart, session
  read-your-writes, pipelined incrbyfloat ops with a malformed
  op in position, and the CLI end to end.
- ~~Hashes (HSET / HGET)~~ — done in v0.55.0,
  Nov 24, 2026: `hset key field value [field value ...]` sets
  fields in the hash at the key and answers with the number of
  fields that did not exist before — Redis HSET — and `hget key
  field` answers the value of one field, None when the key or
  the field is missing — Redis HGET. A missing key is created
  as an empty hash; a field overwritten with a new value is not
  counted, and a field repeated in one call counts once, at its
  last value. The fields ride in the store as a JSON object
  with a marker prefix, like the HLL blob — dumped with sorted
  keys and no spaces, so every node computes the same bytes —
  and the hash survives snapshots and replay like any other
  value. The outcome is decided at apply time, at the entry's
  exact position in the log, like a CAS, so a retry with the
  same session id returns the first attempt's count instead of
  setting twice. A key holding a plain string fails an hset
  with `hset_failed` and reason `wrongtype`, and an hget on
  one is a client error; a successful hset keeps the key's TTL
  deadline, like a CAS, and fires a `set` watch event with the
  new value, while a failed one fires nothing. An hget rides
  the same ReadIndex path as a `get`, so it is exactly as
  linearizable. At most 1000 pairs per hset, like a pfadd
  batch. `Session.hset` / `Session.hget`,
  `client.hset` / `client.hget`, and `hset` / `hget` on the
  CLI expose them, and `{"op": "hset", "key": k, "pairs": [[f,
  v], ...]}` is a pipeline op too.
  `tests/test_hash.py` proves them: store-level creation and
  counting, overwrites not counted, a repeated field counting
  once, missing key and missing field answering None, a plain
  string failing wrongtype with nothing written, an hget on a
  plain string raising, malformed pairs raising, the TTL
  deadline kept (set from expire), a new key joining the sorted
  scan, and a hash surviving a snapshot load; replication to
  every node, a missing key and field answering None on the
  cluster, a plain string failing with nothing written, an
  hget on a plain string a client error, bad pairs rejected
  with no log entry, a follower redirect, dedup of a retry
  returning the first attempt's count and of a failed retry
  returning the first failure, continuing after a leader
  change, the `set` watch event firing with the new value and
  nothing firing on failure, surviving a snapshot + restart
  with the hash still readable, session read-your-writes,
  pipelined hset ops with a malformed op in position, and the
  CLI end to end.
- ~~Hashes (HDEL / HGETALL)~~ — done in v0.56.0,
  Nov 24, 2026: `hdel key field [field ...]` deletes fields
  from the hash at the key and answers with the number of fields
  actually removed — Redis HDEL — and `hgetall key` answers the
  whole field map as one JSON object, an empty dict when the key
  does not exist — Redis HGETALL. A missing key or a missing
  field counts 0, not an error, and a field repeated in one call
  counts once; removing the last field deletes the key outright,
  like Redis — the key leaves the sorted index and takes its
  deadline with it. The outcome is decided at apply time, at the
  entry's exact position in the log, like a CAS, so a retry with
  the same session id returns the first attempt's count instead
  of deleting twice. A key holding a plain string fails an hdel
  with `hdel_failed` and reason `wrongtype`, and an hgetall on
  one is a client error; an hdel that leaves fields behind keeps
  the key's TTL deadline, like an hset, and fires a `set` watch
  event with the new value, an hdel that takes the last field
  fires a `del` event instead, and an hdel that removes nothing
  fires nothing. An hgetall rides the same ReadIndex path as a
  `get`, so it is exactly as linearizable. At most 1000 fields
  per hdel, like an hset batch. `Session.hdel` /
  `Session.hgetall`, `client.hdel` / `client.hgetall`, and
  `hdel` / `hgetall` on the CLI expose them, and `{"op":
  "hdel", "key": k, "fields": [f, ...]}` is a pipeline op too.
  `tests/test_hash.py` proves them: store-level removal and
  counting, a repeated field counting once, missing key and
  missing field answering 0, removing the last field deleting
  the key (sorted index, deadline, and plain `get` all agree it
  is gone), a plain string failing wrongtype with nothing
  written, an hgetall on a plain string raising, malformed
  fields raising, the TTL deadline kept while fields remain,
  and the whole field map surviving a snapshot load;
  replication to every node, a missing key and field answering
  0 on the cluster, a plain string failing with nothing
  written, an hgetall on a plain string a client error, bad
  fields rejected with no log entry, a follower redirect, dedup
  of a retry returning the first attempt's count and of a failed
  retry returning the first failure, continuing after a leader
  change, the `set` watch event firing while fields remain, the
  `del` event firing when the last field goes, and nothing
  firing when nothing is removed, surviving a snapshot +
  restart with the hash still listable, session
  read-your-writes, pipelined hdel ops with a malformed op in
  position, and the CLI end to end.
- ~~Hashes (HLEN / HEXISTS)~~ — done in v0.57.0,
  Nov 24, 2026: `hlen key` answers the number of fields in the
  hash at the key, 0 when the key does not exist — Redis HLEN —
  and `hexists key field` answers 1 when the field is set, 0
  when the key does not exist or the field is not set — Redis
  HEXISTS. Both are pure reads: no log entry, no state change,
  no watch event, and the TTL deadline is untouched — the size
  of a hash and one field's presence are read off the applied
  state machine exactly like an hget. A key holding a plain
  string makes both a client error, not a count or a 0. Both
  ride the same ReadIndex path as a `get`, so they are exactly
  as linearizable, and they survive snapshots and replay exactly
  like any other hash read — the blob is a plain string in the
  store, so nothing about the encoding changes.
  `Session.hlen` / `Session.hexists`, `client.hlen` /
  `client.hexists`, and `hlen` / `hexists` on the CLI expose
  them; like hget and hgetall they are reads, so they are not
  pipeline ops. `tests/test_hash.py` proves them: store-level
  counts of 0, 1, and 3 fields, a count that tracks hset and
  hdel, presence of 1 and 0 for a set and an unset field, a
  missing key answering 0 on both, an hlen and an hexists on a
  plain string raising, and the count surviving a snapshot load;
  replication to every node, a missing key answering 0 on the
  cluster, an hlen and an hexists on a plain string a client
  error, a non-string field rejected with no log entry, a
  follower redirect, continuing after a leader change,
  surviving a snapshot + restart with the count still right,
  session read-your-writes, and the CLI end to end.
- ~~Hashes (HKEYS / HVALS / HMGET)~~ — done in v0.58.0,
  Nov 24, 2026: `hkeys key` answers every field name in the
  hash at the key, sorted, an empty list when the key does not
  exist — Redis HKEYS — `hvals key` answers every field value,
  in sorted field order, an empty list when the key does not
  exist — Redis HVALS — and `hmget key field [field ...]`
  answers the values of the requested fields, aligned with the
  request, None per missing field and all None when the key
  does not exist — Redis HMGET. All three are pure reads: no
  log entry, no state change, no watch event, and the TTL
  deadline is untouched — the listings are read off the applied
  state machine exactly like an hget. A key holding a plain
  string makes all three a client error, not a list. All three
  ride the same ReadIndex path as a `get`, so they are exactly
  as linearizable, and they survive snapshots and replay exactly
  like any other hash read — the blob is a plain string in the
  store, so nothing about the encoding changes. The values
  `hvals` returns are aligned with `hkeys`, so the two calls
  together rebuild the map; `hmget` answers in the order the
  caller asked, and a field repeated in one call is answered
  once per occurrence, so the reply never shifts after a miss
  or a repeat, like an mget. At most 1000 fields per hmget,
  like an hdel batch. `Session.hkeys` / `Session.hvals` /
  `Session.hmget`, `client.hkeys` / `client.hvals` /
  `client.hmget`, and `hkeys` / `hvals` / `hmget` on the CLI
  expose them; like hget and hgetall they are reads, so they
  are not pipeline ops. `tests/test_hash.py` proves them:
  store-level sorted field names tracking hset and hdel,
  values aligned with the sorted names and rebuilding the map,
  hmget answering in requested order with None per missing
  field and per repeated field, a missing key answering empty
  on all three, an hkeys, an hvals, and an hmget on a plain
  string raising, and the listings surviving a snapshot load;
  replication to every node, a missing key answering empty on
  the cluster, an hkeys, an hvals, and an hmget on a plain
  string a client error, malformed hmget fields rejected with
  no log entry, continuing after a leader change, session
  read-your-writes, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run.
- ~~Hashes (HSCAN)~~ — done in v0.59.0,
  Nov 26, 2026: `hscan key cursor [MATCH pattern] [COUNT n]`
  answers one page of the hash at the key — the [field, value]
  pairs from the cursor on, in sorted field order, and the next
  cursor to pass back, 0 when the scan is done — Redis HSCAN.
  The cursor is an offset into the sorted field list, so 0
  starts the scan and a reply's cursor of 0 ends it; COUNT is
  how many fields one call examines (a hint, like Redis's
  COUNT — default 10, at most 1000), and MATCH is a glob
  pattern — `*`, `?`, `[abc]` — applied to field names, so a
  selective MATCH can answer a page with no pairs at all and a
  cursor still to go. A missing key answers cursor 0 with an
  empty page, and a cursor past the end finishes the scan the
  same way. It is a pure read — no log entry, no state change,
  no watch event — read off the applied state machine through
  the same ReadIndex path as a `get`, so each page is exactly
  as linearizable, and a plain string value is a client error,
  not a page. A bad cursor, match, or count is a client error
  and appends nothing. `Session.hscan` / `Session.hscan_all`,
  `client.hscan` / `client.hscan_all`, and `hscan` on the CLI
  expose it; like hget and hgetall it is a read, so it is not
  a pipeline op. `tests/test_hash.py` proves it: store-level
  paging through the fields with the cursor, a MATCH page that
  answers empty and still has a cursor to go, the `?` and
  `[...]` glob forms, a missing key and a cursor past the end
  answering empty, a plain string raising, bad cursors, matches,
  and counts raising, and the scan paging off a snapshot load;
  replication to every node, a missing key answering empty on
  the cluster, a plain string a client error, malformed args
  rejected with no log entry, continuing after a leader change,
  session read-your-writes with a full `hscan_all` walk, and
  the CLI end to end with `--match` and `--count`.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: BITOP (bitwise ops
  across string keys), or GEO, or streams.
- ~~BITOP (bitwise combination)~~ — done in v0.60.0,
  Nov 26, 2026: `bitop operation destkey key [key ...]`
  combines the string values at the source keys bitwise — AND,
  OR, XOR, or NOT (NOT takes exactly one source key) — stores
  the result at the destination, and answers with the result
  length (`bitop`) and the result value itself — Redis BITOP.
  The result is as long as the longest input, missing keys count
  as empty strings, shorter inputs are padded with zero bytes,
  and when every input is missing or empty the destination is
  deleted instead of storing an empty value, answering `bitop` 0.
  A bitop is a fresh set of its destination, so it clears the
  destination's TTL deadline, like a plain set, and fires a `set`
  watch event with the result — or a `del` event when the empty
  result deletes the destination. The outcome is decided at apply
  time, so a retry with the same session id returns the first
  attempt's length instead of combining twice; a non-byte-string
  source fails with `bitop_failed` / `wrongtype`, and a bad
  operation, an empty key list, or more than 1000 keys is a client
  error that appends nothing. `Session.bitop` /
  `client.bitop`, and `bitop` on the CLI, plus `{"op": "bitop"}`
  as a pipeline op. `tests/test_bit_ops.py` proves it: store-level
  AND / OR / XOR / NOT, missing keys as empty strings, different
  lengths padded with zeros, all-missing deleting the destination
  and its deadline, TTL cleared on the destination, the
  destination as a source, wrongtype leaving the destination
  untouched, the destination joining the sorted index, and bad
  operations and key lists raising at apply time; cluster-level
  replication to every node, invalid bitops rejected with no log
  entry, dedup of a bitop retry returning the first attempt's
  length, the watch events on leader and follower (set, del, and
  nothing on a failed bitop), surviving a snapshot + restart,
  session read-your-writes, pipelined bitop ops with a bad
  operation and a NOT with two keys in position, the module
  function from a follower, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: BITCOUNT, or GEO, or
  streams.
- ~~BITCOUNT (counting set bits)~~ — done in v0.61.0,
  Nov 26, 2026: `bitcount key [start end [BYTE|BIT]]` counts
  the bits set to 1 in the string at the key — 0 when the key
  does not exist, Redis BITCOUNT. With no range the whole value
  is counted; with `start` and `end` only that slice is — bytes
  in BYTE mode (the default), bits in BIT mode, bit 0 the most
  significant bit of the first byte, like getbit's numbering —
  negative bounds counting back from the end and out-of-range
  bounds clamped, like a getrange, so a range with start past
  end counts 0. It is a pure read through the same ReadIndex
  path as a `get`, so it is exactly as linearizable and a stale
  bitcount is served from a follower lease like a stale `get`;
  a value that is not a byte string is a client error, not a
  count, like a getbit on it. `start` and `end` come as a pair,
  a mode with no range is a client error, and the mode is
  matched case-insensitively and normalized to upper case
  before it is served. `Session.bitcount` / `client.bitcount`,
  and `bitcount` on the CLI (`--mode BYTE|BIT`); like getbit
  and strlen it is a read, so it is not a pipeline op.
  `tests/test_bit_ops.py` proves it: store-level whole value,
  byte ranges with negative and clamped bounds, BIT mode within
  one byte and across the byte boundary, wrongtype, and bad
  modes and bounds raising; cluster-level counting on every
  node, redirect from a follower, ranges and BIT mode with a
  lowercase mode, invalid bitcounts rejected with no log entry,
  wrongtype as a client error, continuing after a leader
  change, session read-your-writes, the module function from a
  follower, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: GEO, or streams.
- ~~GEO (positions and distance)~~ — done in v0.62.0,
  Nov 26, 2026: `geoadd key lon lat member [lon lat member ...]`
  adds members with positions to the geo set at the key and
  answers with the number of members that did not exist before
  — Redis GEOADD — and `geodist key member1 member2 [unit]`
  answers the distance between two members — Redis GEODIST — in
  metres by default, or km, mi, or ft. Longitude must be in
  -180..180 and latitude in -85.05112878..85.05112878, Redis's
  ranges; a member whose position is updated is not counted, and
  a member repeated in one call counts once, at its last position.
  A missing key is created as an empty geo set, and a geodist on
  a missing key or between a member and one that is not in the
  set answers None. The members ride in the store as a JSON blob
  with a marker prefix, like a hash — member names to [lon, lat]
  pairs, dumped with sorted keys and no spaces, so every node
  applying the same log computes the same bytes — and the distance
  is the haversine over the stored coordinates divided by the
  unit's metres, so every unit agrees on the same underlying
  distance. The outcome is decided at apply time, so a retry with
  the same session id returns the first attempt's count instead
  of adding twice; a plain string value fails a geoadd with
  `geoadd_failed` / `wrongtype`, and a geodist on one is a client
  error, not a distance. At most 1000 members per geoadd, and a
  bad coordinate, an empty member list, or a bad unit is a client
  error that appends nothing. A successful geoadd keeps the key's
  TTL deadline, like an hset, and fires a `set` watch event with
  the new value. A geodist is a pure read through the same
  ReadIndex path as a `get`, so it is exactly as linearizable and
  a stale geodist is served from a follower lease like a stale
  `get`. `Session.geoadd` / `Session.geodist`,
  `client.geoadd` / `client.geodist`, and `geoadd` / `geodist`
  on the CLI, plus `{"op": "geoadd"}` as a pipeline op; a
  geodist is a read, so it is not one. `tests/test_geo.py`
  proves it: store-level adding and counting new members only,
  updating a position without counting, a repeated member
  counting once at its last position, TTL kept, the new key
  joining the sorted index, wrongtype leaving the value
  untouched, bad members raising, missing keys and members
  answering None, the four units agreeing with each other and
  the metre value within a metre of Redis's documented
  166274.1516, bad units raising, and the scan surviving a
  snapshot load; cluster-level replication to every node, a
  redirect from a follower, invalid geoadds and geodists
  rejected with no log entry, dedup of a geoadd retry returning
  the first attempt's count, the watch event on leader and
  follower (and nothing on a failed geoadd), surviving a snapshot
  + restart, continuing after a leader change, session
  read-your-writes, pipelined geoadd ops with bad members in
  position, the module functions from a follower, and the CLI
  end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: streams.
- ~~Streams (XADD)~~ — done in v0.63.0,
  Nov 27, 2026: `xadd key [id] field value [field value ...]`
  appends one entry to the stream at the key and answers with
  the ID the entry got — Redis XADD. The ID is `*`
  (auto-generate), an explicit `ms-seq`, or `ms-*` (auto
  sequence): the auto millisecond is fixed by the leader at log
  time, so every replica resolves the same ID — a millisecond
  past the top takes sequence 0, one equal to it or behind it
  takes the top millisecond with the next sequence — and an
  explicit ID must be greater than the top, or the xadd fails
  with `xadd_failed` / `id_not_greater` and writes nothing. A
  field repeated in one call counts once, at its last value,
  like an hset. The entries ride in the store as a JSON blob
  with a marker prefix, like a hash — the entries in ID order
  plus the top ID — so they survive snapshots and replay exactly
  like any other value. The outcome is decided at apply time, so
  a retry with the same session id returns the first attempt's
  ID instead of appending twice; a plain string value fails with
  `xadd_failed` / `wrongtype`, and a bad ID, an empty pair list,
  or more than 1000 fields is a client error that appends
  nothing. A successful xadd keeps the key's TTL deadline, like
  an hset, and fires a `set` watch event with the new value.
  `Session.xadd` / `client.xadd`, and `xadd` on the CLI, plus
  `{"op": "xadd"}` as a pipeline op. `tests/test_streams.py`
  proves it: store-level auto IDs in order, explicit and
  partial IDs, an auto ID after an explicit future ID taking
  the top millisecond with the next sequence, TTL kept, the new
  key joining the sorted index, wrongtype leaving the value
  untouched, bad pairs and IDs raising, and the entries
  surviving a snapshot load; cluster-level replication to every
  node, a redirect from a follower, invalid xadds rejected with
  no log entry, dedup of an xadd retry returning the first
  attempt's ID and of a failed xadd retry returning the first
  attempt's failure, the watch event on leader and follower (and
  nothing on a failed xadd), surviving a snapshot + restart,
  continuing after a leader change, session read-your-writes,
  pipelined xadd ops with bad IDs and pairs in position, the
  module function from a follower, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: XREAD (reading a stream
  back), or XTRIM (MAXLEN trimming).
- ~~Streams (XLEN / XRANGE)~~ — done in v0.64.0,
  Nov 27, 2026: `xlen key` answers the number of entries in the
  stream at the key, 0 when the key does not exist — Redis XLEN —
  and `xrange key start end [COUNT n]` answers the entries whose
  IDs fall in [start, end], in ID order, as [id, {field: value}]
  pairs — Redis XRANGE. The bounds are "-", "+", a bare
  millisecond (that millisecond, sequence 0), or a full "ms-seq";
  a start past the end answers an empty list, and a missing key
  answers 0 / an empty list. COUNT caps how many entries one call
  returns — None means no cap, 0 answers an empty list. Both are
  pure reads through the same ReadIndex path as a `get`, so they
  are exactly as linearizable and a stale read is served from a
  follower lease like a stale `get`. A plain string value is a
  client error, not a count or a list, and a bad bound or count
  is one too. `Session.xlen` / `Session.xrange`,
  `client.xlen` / `client.xrange`, and `xlen` / `xrange` on the
  CLI; like other reads, neither is a pipeline op.
  `tests/test_streams.py` proves it: store-level counting and
  missing keys, full and partial ranges with "-" / "+" / bare
  milliseconds / explicit IDs, a start past the end answering
  empty, COUNT capping and 0 answering empty, wrongtype leaving
  the value untouched, and bad bounds and counts raising; and
  cluster-level reads from a follower redirecting to the leader,
  wrongtype and bad bounds as client errors with no log entry,
  session read-your-writes, the module functions from a
  follower, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: XREAD (blocking reads
  of new entries), or XTRIM (MAXLEN trimming).
- ~~Streams (XREAD)~~ — done in v0.65.0,
  Nov 27, 2026: `xread key id [key id ...] [COUNT n] [BLOCK ms]`
  answers the entries appended to one or more streams after one
  ID per stream — Redis XREAD — as [[key, [[id, {field: value}],
  ...]], ...], only the streams that hold at least one entry after
  their id riding along, in the order the keys were given. Each id
  is "$" (only entries after the stream's top at the read index),
  a bare millisecond, or a full "ms-seq"; COUNT caps how many
  entries one stream returns — None means no cap, 0 answers
  nothing for that stream. BLOCK waits up to that many
  milliseconds for a new entry when the first read finds none —
  the leader long-polls the watched stream keys, the same
  watch/condition pattern a watch RPC uses, so the wait holds no
  lock — and the reply carries `timed_out` when the wait expired
  with no new entry; BLOCK 0 (wait forever) is capped at 25s,
  like a watch, since the transport socket times out at 30s. A
  "$" is resolved once, at the read index, so a blocking read that
  wakes on a new entry still measures from the top the call
  started with. It is a pure read through the same ReadIndex path
  as a `get`, so it is exactly as linearizable and a stale read is
  served from a follower lease like a stale `get` — except a stale
  read never blocks, it answers immediately with current data. A
  plain string value is a client error, not a list, and a bad key,
  id, count, or block is one too. `Session.xread`,
  `client.xread`, and `xread` on the CLI; like other reads, it is
  not a pipeline op.
  `tests/test_streams.py` proves it: store-level multi-stream
  reads, "$" resolving to the top, COUNT capping per stream and 0
  answering nothing, missing keys and streams with nothing new
  absent from the reply, wrongtype leaving the value untouched,
  and bad keys, ids, and counts raising; and cluster-level reads
  from a follower redirecting to the leader, a BLOCK that returns
  as soon as an entry lands, a BLOCK with "$" that sees only the
  entry appended after the call, a BLOCK that times out empty,
  wrongtype and bad arguments as client errors with no log entry,
  session read-your-writes, the module function from a follower,
  and the CLI end to end.
- ~~Streams (XTRIM)~~ — done in v0.66.0,
  Nov 27, 2026: `xtrim key MAXLEN [~|=] threshold
  [KEEPREF|DELREF|ACKED]` or `xtrim key MINID [~|=] threshold
  [KEEPREF|DELREF|ACKED]` trims a stream from the front — Redis
  XTRIM — and answers with the number of entries removed. MAXLEN
  keeps at most the threshold newest entries; MINID drops every
  entry with an ID below the threshold ("-", "+", a bare
  millisecond, or a full "ms-seq"). A missing key answers 0, and
  a plain string value fails with `xtrim_failed` / `wrongtype`.
  The top ID never moves when entries are trimmed, so an xadd
  after a trim still refuses an ID at or below the old top — but
  a trim that empties the stream deletes the key outright, like an
  hdel that removes the last field, so a later xadd starts a fresh
  stream and the old top is forgotten with the key, exactly as
  Redis forgets it once the stream is gone. The outcome is decided
  at apply time, at the entry's exact position in the log, like a
  CAS, so a retry with the same session id returns the first
  attempt's count instead of trimming twice, and a successful
  xtrim keeps the key's TTL deadline when entries remain, like an
  xadd. A trim that removes entries fires a `set` watch event
  with the new value, a trim that empties the stream fires a
  `del`, and a trim that removes nothing fires nothing. The "~"
  flag is accepted and ignored — the trim is exact either way —
  and the KEEPREF / DELREF / ACKED modes are honoured: DELREF
  (and no mode at all) drops the pending reference of a trimmed
  entry, KEEPREF keeps it, and ACKED behaves like KEEPREF in
  this version.
  `Session.xtrim`, `client.xtrim`, and `xtrim` on the CLI; like
  xadd, it is a pipeline op.
  `tests/test_streams.py` proves it: store-level MAXLEN keeping
  the newest entries with the top ID unmoved, MAXLEN 0 deleting
  the key, MINID dropping strictly below the bound, missing keys
  answering 0, wrongtype leaving the value untouched, bad
  strategies and thresholds raising, "~" and the three modes
  accepted, snapshot loads rebuilding the trimmed stream with
  its top, and the TTL deadline surviving a trim that leaves
  entries behind; and cluster-level trimming replicated to every
  node, the module function from a follower, wrongtype and bad
  arguments as client errors with no log entry, dedup retries
  returning the first attempt's count, a trim to empty deleting
  the key and starting a fresh stream, watch events for a
  trimming set, a no-op trim, and a deleting trim, pipelined
  xtrim ops in position, snapshot + restart survival, and the CLI
  end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: XREADGROUP (consumer
  groups).
- ~~Streams (XREADGROUP)~~ — done in v0.67.0,
  Nov 27, 2026: `xgroup_create key group [start] [--mkstream]`,
  `xreadgroup key group consumer [id] [--count n] [--noack]`,
  `xack key group id ...`, and `xpending key group` are consumer
  groups — Redis XGROUP CREATE / XREADGROUP / XACK / XPENDING. A
  group starts reading from "$" (only entries appended after the
  group is created), "0" (from the very first entry), a bare
  millisecond, or a full "ms-seq", and MKSTREAM creates the stream
  when the key does not exist yet. XREADGROUP with ">" hands a
  consumer the entries appended after the group's last delivery and
  marks each one pending for that consumer, moving the last delivery
  to the last entry handed out, so two consumers reading ">" split
  the entries between them; with any other ID it re-reads the
  consumer's own pending entries at or after the ID, and each
  re-read raises that entry's delivery count by one. NOACK delivers
  without recording the entries pending, though the last delivery
  still advances. XACK acknowledges pending entries — for any
  consumer — and answers how many actually left the pending list.
  XPENDING answers the summary: the pending count, the smallest and
  largest pending ID, and the per-consumer counts sorted by consumer
  name. The groups ride in the stream blob with the entries, so
  they survive snapshots and replay exactly like the entries. A
  group that already exists fails with `group_exists`, a missing key
  or group fails a readgroup or an ack with `no_group`, and a
  missing key or group fails XPENDING as a client error, not a
  summary of zeros. The outcomes are decided at apply time, so a
  retry with the same session id returns the first attempt's entries
  or count instead of delivering or acking twice. XREADGROUP and
  XACK are writes, not reads — the mutation replicates through the
  log like any other — and XPENDING is a pure read through the same
  ReadIndex path as a `get`. Trimming drops the pending reference
  of a trimmed entry by default; KEEPREF keeps it. `Session`
  methods, `client` module functions, and the four commands on the
  CLI; xgroup_create, xreadgroup, and xack are pipeline ops, and
  XPENDING, like other reads, is not one.
  `tests/test_xreadgroup.py` proves it: store-level groups from
  "$" and "0", MKSTREAM creating an empty stream, duplicate groups,
  missing keys, and wrongtype; two consumers splitting the entries,
  explicit-ID re-reads raising delivery counts, NOACK delivering
  without pending, XACK acking any consumer's entries, the XPENDING
  summary, snapshot loads rebuilding groups with their pending
  lists and delivery counts, and XTRIM dropping pending references
  by default while KEEPREF and ACKED keep them; and cluster-level
  full flow replicated to every node, dedup retries delivering
  once, bad arguments as client errors with no log entry, session
  read-your-writes, the module functions from a follower, pipelined
  group ops in position, snapshot + restart survival, and the CLI
  end to end.
- ~~Streams (XREADGROUP BLOCK)~~ — done in v0.68.0,
  Nov 27, 2026: `xreadgroup key group consumer ">" [--count n]
  [--noack] [--block ms]` waits up to `block` milliseconds for a
  new entry when the group has nothing to hand out yet — Redis
  XREADGROUP BLOCK. The wait happens on the leader, before the
  delivery is logged: the leader peeks at the applied state (a
  read-only `xreadgroup_peek` on the store, which answers the
  entries a ">" read would hand out, or None when the key or group
  does not exist) and, when there is nothing to hand out, long-polls
  the watched stream key — the same watch/condition pattern a watch
  RPC and a blocking XREAD use, so the wait holds no lock — until an
  entry lands or the block expires, then submits the readgroup as
  usual. The delivery itself is still decided at apply time, at the
  entry's exact position in the log, so a blocked delivery still
  replicates through the log and still marks its entries pending on
  every node, and a retry with the same session id returns the first
  attempt's entries instead of delivering twice — and the retry
  skips the wait, since the answer is already known. The reply
  carries `timed_out` when the wait expired with no new entry;
  BLOCK 0 (wait forever) is capped at 25s, like a watch, since the
  transport socket times out at 30s. BLOCK is only honoured for a
  ">" read — an explicit-ID read re-reads pending entries that
  already exist, so there is nothing new to wait for and it answers
  at once, like Redis — and a missing key or group fails at once
  too, instead of waiting out the block for a group that no entry
  could make deliverable. A bad block is a client error and appends
  no log entry, and BLOCK is not a pipeline op — a blocking
  readgroup goes as its own request, since a block would stall the
  whole pipeline batch. `Session.xreadgroup`, `client.xreadgroup`,
  and `xreadgroup` on the CLI all carry it; a blocking session
  readgroup goes one-shot, not over a pooled connection, so a long
  wait never pins one, like a blocking xread.
  `tests/test_xreadgroup.py` proves it: store-level the peek
  answering the entries a ">" read would hand out — capped by
  count — without handing anything out, None for a missing key, a
  plain string, or a missing group, and a bad count raising; and
  cluster-level a BLOCK that returns as soon as an entry lands
  (and marks it pending on every node), a BLOCK that times out
  empty with `timed_out`, a BLOCK 0 that waits until an entry
  arrives, a BLOCK on an explicit-ID re-read answering at once
  with no `timed_out`, a BLOCK on a missing group failing at once
  with `no_group`, a blocked retry returning the first attempt's
  entries without waiting, bad blocks as client errors with no log
  entry, BLOCK rejected as a pipeline op, and the CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: XGROUP SETID / DESTROY /
  DELCONSUMER, or XPENDING in per-entry form.
- ~~Streams (XGROUP SETID / DESTROY / DELCONSUMER)~~ — done in
  v0.69.0, Nov 27, 2026: `xgroup_setid key group [id]
  [--entries-read n]`, `xgroup_destroy key group`, and
  `xgroup_delconsumer key group consumer` are consumer-group
  management — Redis XGROUP SETID / DESTROY / DELCONSUMER. SETID
  moves a group's last-delivered ID — "$" (the stream's top), "0"
  (from the very first entry), a bare millisecond, or a full
  "ms-seq", even one past the stream's top — so a group can be
  rewound to re-read entries or fast-forwarded past them, and the
  pending entries are untouched; ENTRIESREAD sets the group's
  entries-read count, stored alongside the group in the blob, so
  it survives snapshots and replay like the rest of the group. A
  SETID to the ID the group already holds, with no new
  entries-read, writes nothing at all. DESTROY drops the whole
  group, pending entries and all, answering 1 when the group
  existed and 0 when it did not, while a missing key fails as
  `no_group`; the stream itself is untouched, so a group can be
  created again from scratch. DELCONSUMER drops one consumer and
  every entry it held pending, answering how many it held, 0 when
  it held none or did not exist. All three are writes, so the
  mutation replicates through the log like any other, and the
  outcome is decided at apply time, so a retry with the same
  session id returns the first attempt's result instead of
  managing twice — a retry after a successful destroy answers 0,
  the group already gone. A missing key or group fails a setid or
  a delconsumer as `no_group`, and a plain string value fails all
  three as `wrongtype`. A setid that moves, a destroy that
  removes, and a delete that drops pending entries each fire a
  `set` watch event with the new blob value; a no-op one fires
  nothing. `Session` methods, `client` module functions, and the
  three commands on the CLI; all three are pipeline ops.
  `tests/test_xgroup_manage.py` proves it: store-level a SETID
  rewinding and fast-forwarding the read position, "$" moving to
  the top, ENTRIESREAD stored, kept, and replaced, a no-op SETID
  writing nothing, a destroy removing the group whole and
  answering 0 the second time, a delconsumer dropping only its
  own pending entries, missing keys and groups, and wrongtype;
  the managed groups surviving a snapshot load; and cluster-level
  the full flow replicated to every node, dedup retries managing
  once, bad arguments as client errors with no log entry, session
  methods, the module functions from a follower, pipelined manage
  ops in position, snapshot + restart survival, watch events for
  a move, a destroy, and a drop — and none for a no-op — and the
  CLI end to end.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidates: XPENDING in per-entry
  form, or XINFO for streams and groups.
- ~~Streams (XINFO)~~ — done in v0.70.0, Nov 27, 2026:
  `xinfo STREAM key`, `xinfo GROUPS key`, and
  `xinfo CONSUMERS key group` are stream introspection — Redis
  XINFO. STREAM reports the stream itself — its length, top ID,
  group count, and first / last entry; GROUPS reports one dict per
  group — its last-delivered ID, entries-read count, lag, and
  pending count; CONSUMERS reports one dict per consumer — its
  pending count and idle time. The idle time is tracked, not
  guessed: every xreadgroup stamps the consumer's last-seen
  millisecond — fixed by the leader at log time, like an xadd auto
  ID — in the group's "consumers" map in the stream blob, so it
  survives snapshots and replay like the rest of the group, and a
  NOACK delivery and a re-read stamp it too; a read that hands out
  nothing records nothing, so a consumer only appears once it has
  been handed at least one entry. DELCONSUMER drops the last-seen
  record with the consumer, and the reply carries
  `consumer_dropped` 1 when a record went, so a delete that only
  dropped a sighting still fires its watch event. All three are
  pure reads through the same ReadIndex path as a `get`, so they
  are exactly as linearizable, and a missing key or group — or a
  plain string value — fails as a client error, not an empty
  report. `Session` methods, `client` module functions, and the
  `xinfo` command on the CLI; like other reads, none is a pipeline
  op.
  `tests/test_xinfo.py` proves it: store-level the stream report
  on a full and an empty stream, the groups report with lag and
  entries-read after a SETID, the consumers report with exact idle
  times from fixed stamps and None for an unstamped delivery, a
  consumer that only polled an empty group unlisted, missing keys
  and groups, and wrongtype; a delconsumer dropping the last-seen
  record; the reports surviving a snapshot load; and cluster-level
  the full flow replicated to every node, idle times that grow as
  time passes, bad arguments as client errors with no log entry,
  session methods, the module functions from a follower, a
  pipelined readgroup stamping its consumer, snapshot + restart
  survival, and the CLI end to end.
- ~~Streams (XPENDING per-entry)~~ — done in v0.71.0, Nov 27, 2026:
  `xpending key group start end [count] [--consumer c]
  [--idle ms]` is XPENDING in per-entry form — Redis XPENDING with
  a range: one dict per pending entry, in ID order, with `id`,
  `consumer` — who holds it — `idle` — the milliseconds since it
  was last delivered — and `deliveries` — how many times it has
  been handed out. The range bounds the IDs ("-" the start of the
  stream, "+" the end, a bare millisecond naming that millisecond
  with sequence 0, like XRANGE), the count caps the list, the
  consumer keeps only the entries one consumer holds, and the
  minimum idle keeps only the entries idle at least that long.
  The idle time is tracked, not guessed: every xreadgroup stamps
  the wall-clock millisecond of the delivery — fixed by the leader
  at log time, like an xadd auto ID — on each pending entry it
  creates or re-delivers, in the stream blob, so it survives
  snapshots and replay like the rest of the group; a re-read
  raises the delivery count and re-stamps the idle, so the idle
  measures since the latest handover. An entry whose deliveries
  all came from replays of pre-v0.71.0 log entries carries no
  stamp, so its idle is None rather than a fabricated number, and
  a minimum idle skips it, since it cannot prove it has been idle
  that long. It is a pure read through the same ReadIndex path as
  a `get`, so it is exactly as linearizable, and like other reads
  it is not a pipeline op; a missing key or group — or a plain
  string value, or a bad bound, count, consumer, or minimum idle
  — fails as a client error, not an empty list. `Session` methods,
  `client` module functions, and the `xpending` command on the
  CLI, which still answers the summary form with two arguments.
  `tests/test_xpending_entries.py` proves it: store-level the
  entry list with exact idle times from fixed stamps, a re-read
  raising the delivery count and re-stamping the idle, an ack
  dropping the entry from the list, the range / count / consumer /
  minimum-idle filters composing, an unstamped entry with an idle
  of None and skipped by a minimum idle, a clock-ahead stamp
  clamping at 0, missing keys and groups, wrongtype, and bad
  arguments; the stamps surviving a snapshot load; and
  cluster-level the full flow replicated to every node, idle times
  that grow as time passes, the filters end to end (the positive
  idle filtering — a minimum keeping only the genuinely older
  entry — and the CLI `--idle` flag were only proven in v0.90.0,
  see below), an ack
  dropping the entry while the summary form still answers, bad
  arguments as client errors with no log entry, session methods,
  the module functions from a follower, snapshot + restart
  survival, and the CLI end to end.
- ~~Streams (XCLAIM)~~ — done in v0.72.0, Nov 27, 2026:
  `xclaim key group consumer min-idle-ms id [id ...] [--justid]
  [--force] [--retrycount n]` is XCLAIM — taking over a pending
  entry from a dead consumer: every named ID that is pending in
  the group and has been idle at least the minimum — the
  milliseconds since its last delivery, measured against the
  wall-clock millisecond the leader fixed at log time, like an
  xreadgroup stamp — moves to the claiming consumer, its delivery
  count rising by one (or set to the retry count when one is
  given), its delivery stamp re-set to the claim's time, so the
  idle measures since this claim. FORCE claims regardless of
  idle — even an entry delivered a moment ago, or one whose
  deliveries all came from replays of pre-v0.71.0 log entries
  and so carries no stamp and no provable idle. JUSTID answers
  only the claimed IDs, not the entries. An ID that is not
  pending, or whose entry was trimmed away under KEEPREF so
  there is no data left to return, is simply skipped. It is a
  write through the log like an xack, decided at apply time, so
  a retry with the same session id returns the first attempt's
  entries instead of claiming them twice, and a claim that takes
  nothing writes nothing at all; a missing key or group — or a
  plain string value, or a bad group, consumer, ID list, minimum
  idle, or option — fails as a client error, not an empty list.
  `Session` methods, `client` module functions, a pipelined
  xclaim, and the `xclaim` command on the CLI.
  `tests/test_xclaim.py` proves it: store-level the claim
  moving entries between consumers with exact idle times from
  fixed stamps, a too-fresh entry refused and FORCE taking it,
  an unstamped entry refused and FORCE taking it, RETRYCOUNT
  setting the delivery count, JUSTID answering only IDs, a
  non-pending ID skipped, an ack dropping a claimed entry from
  the pending list, missing keys and groups, wrongtype, and bad
  arguments; and cluster-level the full flow replicated to every
  node, idle times that grow as time passes, the options end to
  end, bad arguments as client errors with no log entry, session
  methods, the module functions from a follower, a pipelined
  claim, snapshot + restart survival, and the CLI end to end.
- ~~Streams (XAUTOCLAIM)~~ — done in v0.73.0, Nov 27, 2026:
  `xautoclaim key group consumer min-idle-ms [start] [--count n]
  [--justid]` is XAUTOCLAIM — claiming pending entries in bulk
  from a dead consumer, the reaper loop to XCLAIM's one-off
  takeover: it walks the group's pending list in ID order from
  just after `start` ("0-0" or "0" from the very first pending
  entry, a bare millisecond, or a full "ms-seq") and takes over
  every entry idle at least the minimum — the milliseconds since
  its last delivery, measured against the wall-clock millisecond
  the leader fixed at log time, like an xclaim — moving it to
  the claiming consumer, raising its delivery count by one, and
  re-stamping its delivery time to the claim's time, so the idle
  measures since this claim. COUNT caps how many pending
  entries one call examines (default 100), not how many it
  claims — a call can return fewer than COUNT claimed entries
  when the ones it examined were too fresh to take — and the
  reply carries `next`, the ID to pass as `start` on the next
  call, "0-0" when the scan reached the end of the pending
  list, so a reaper pages through the whole pending list one
  call at a time. A pending entry whose data is gone — trimmed
  away under KEEPREF, so there is nothing left to return — is
  dropped from the pending list and reported under `deleted`,
  like Redis's third reply element, and JUSTID answers only
  the claimed IDs. An entry with no provable idle — its
  deliveries all came from replays of pre-v0.71.0 log entries
  and so carries no stamp — is skipped, like an xclaim without
  FORCE, and there is no FORCE here: Redis has none for
  XAUTOCLAIM either. It is a write through the log like an
  xclaim, decided at apply time, so a retry with the same
  session id returns the first attempt's cursor and entries
  instead of claiming them twice, and a call that claims
  nothing and deletes nothing writes nothing at all; a missing
  key or group — or a plain string value, or a bad group,
  consumer, start, minimum idle, or count — fails as a client
  error, not an empty claim. `Session` methods, `client`
  module functions, a pipelined xautoclaim, and the
  `xautoclaim` command on the CLI.
  `tests/test_xautoclaim.py` proves it: store-level the claim
  moving entries in ID order with exact idle times from fixed
  stamps and the cursor at the end, the cursor paging through
  the pending list one entry at a time, COUNT bounding the
  entries examined rather than the entries claimed, too-fresh
  and unstamped entries skipped, JUSTID answering only IDs,
  a trimmed KEEPREF entry reported deleted and dropped from
  the pending list, COUNT 0 claiming nothing and leaving the
  cursor where it was, a start past the last pending entry
  answering empty, missing keys and groups, wrongtype, and bad
  arguments; and cluster-level the full flow replicated to every
  node, idle times that grow as time passes, the cursor paging
  through a fresh batch, the options end to end, bad arguments
  as client errors with no log entry, session methods, the
  module functions from a follower, a pipelined autoclaim,
  snapshot + restart survival, and the CLI end to end.
  The honest limit is the scan itself: COUNT bounds the work
  per call, but the entries examined are the pending list's,
  and the whole stream is still one blob, so a reaper over a
  huge pending list still walks it — just a bounded slice at a
  time.
- ~~Streams (XINFO per-consumer lag)~~ — done in v0.74.0, Nov 27,
  2026: XINFO CONSUMERS reports `lag` per consumer — the entries
  in the stream past the newest entry ever handed to that
  consumer, the per-consumer analogue of the group's lag in XINFO
  GROUPS: 0 when the consumer read to the head, more when entries
  it never saw were appended after its last delivery. Every
  delivery records the newest entry ID it handed the consumer in
  the group's `consumers` map in the stream blob, alongside the
  last-seen millisecond — a ">" read, a NOACK read, a re-read, and
  a claim all stamp it, a re-read or a claim of an older entry
  never moving it backwards — so the lag survives snapshots and
  replay exactly like the idle time, and a consumer whose
  deliveries all came from replays of pre-v0.74.0 log entries
  reports a lag of None rather than a fabricated number, like an
  idle of None for a pre-v0.70.0 delivery. No new RPC: the field
  rides the existing XINFO CONSUMERS reply through the Session
  methods, the module functions, and the CLI.
  `tests/test_xinfo.py` proves it: store-level the lag at 1 for a
  consumer one entry short of the head and 0 for one that read to
  it, a NOACK delivery moving the lag with no pending entries, a
  re-read leaving the lag alone, a claim recording the claimed
  entry as the new consumer's last delivery without moving an
  existing consumer's backwards, an unstamped consumer reporting
  None, and the lags surviving a snapshot load; and cluster-level
  the lags replicating to every node, the lag growing when a new
  entry lands past a consumer that stopped reading, and the lag
  surviving a snapshot + restart. The honest limit is the
  definition itself: entries handed to other consumers count as
  lag for this one, since it has not read them, and the lag is
  counted from the entries still in the stream, so a trim makes
  it undercount — the same caveat the group lag already carries.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: XREADGROUP with
  NOACK re-reads of pending entries by consumer.
- ~~Streams (XREADGROUP NOACK re-reads)~~ — done in v0.75.0,
  Nov 27, 2026: a NOACK re-read of a consumer's own pending
  entries — `xreadgroup key group consumer 0 [--count n] [--noack]`
  — hands the entries back without touching the pending record at
  all: the delivery count stays where the last real delivery left
  it and the delivery stamp is not re-stamped, so the entry's idle
  keeps running from that delivery instead of resetting on a mere
  peek, and a NOACK re-read is distinguishable from a fresh ">"
  delivery and from a plain re-read in XPENDING's per-entry form.
  The consumer's own last-seen stamp still moves — the consumer
  interacted and received entries — and its lag record still takes
  the newest entry handed, never moving backwards, like any other
  delivery; the entries stay pending afterwards, still ackable,
  and still claimable once idle long enough. This is a deliberate
  departure from Redis, where NOACK is ignored for a history read
  and the re-read still counts as a delivery: here NOACK means the
  delivery is not recorded, whichever ID form the read takes. No
  new RPC and no new Session, client, or CLI surface: NOACK already
  rides the existing `xreadgroup` everywhere, and the change is
  entirely in the store's apply path, so it replicates through the
  log like any other delivery.
  `tests/test_xreadgroup_noack.py` proves it: store-level a NOACK
  re-read returning the entries with the delivery count and stamp
  untouched and the idle un-reset, a plain re-read still raising
  the count and re-stamping, a NOACK re-read capped by COUNT with
  the entries still pending and ackable afterwards, and a NOACK
  re-read returning only the consumer's own pending entries; and
  cluster-level the NOACK re-read replicated to every node with
  the delivery counts and stamps unchanged on each one, and a
  plain re-read after it still raising the count everywhere. The
  honest limit is the one the departure creates: a consumer that
  re-reads with NOACK and then crashes leaves no record that it
  ever saw the entries a second time — the count says one
  delivery, not two — so a reaper judging by delivery count alone
  undercounts the attempts.
- ~~Streams (XREADGROUP CLAIM)~~ — done in v0.76.0,
  Nov 27, 2026: a ">" read may carry CLAIM — Redis 8.4's
  XREADGROUP CLAIM, `xreadgroup key group consumer [--claim
  min-idle-ms]` — which first claims the pending entries idle at
  least that long, from any consumer, longest idle first, moving
  each one to the reading consumer, raising its delivery count by
  one, and re-stamping its delivery time, like an xclaim inline
  in the read, and then reads new entries: COUNT is one shared
  budget across the claim and the new entries, so a claim that
  fills it leaves no room for new ones, and the reply carries
  `claimed` — one dict per claimed entry, with its idle at claim
  time and how many times it had been delivered before —
  alongside `entries`, claimed first, then new, like Redis. With
  an explicit ID the claim is ignored, like Redis, and NOACK does
  not apply to claimed entries: the transfer of ownership is the
  point, so they stay pending, now held by this consumer. A
  blocked CLAIM read answers at once when idle entries are
  already there to claim — the BLOCK wait peeks them too — and a
  claim that takes nothing writes nothing at all. An entry with no
  provable idle — its deliveries all came from replays of
  pre-v0.71.0 log entries and so carries no stamp — is skipped,
  like an xclaim without FORCE, and one whose data was trimmed
  away under KEEPREF is skipped too, like an xclaim on it. It
  rides the same write path as any other readgroup — group-commit
  batching, dedup (a retry with the same session id returns the
  first attempt's entries instead of claiming twice), the
  response's log index advancing a session's watermark — and
  `{"op": "xreadgroup", "key": k, "group": g, "consumer": c,
  "claim_min_idle_ms": n}` is a pipeline op too. `Session`,
  `client`, and the CLI (`--claim`) expose it.
  `tests/test_xreadgroup_claim.py` proves it: store-level the
  claim moving entries with exact idle times from fixed stamps,
  longest idle first, the shared COUNT budget, too-fresh and
  unstamped entries skipped, the claim ignored for an explicit-ID
  read, NOACK still recording claimed entries, a trimmed KEEPREF
  entry skipped, claim 0 taking everything, and bad claims
  rejected; and cluster-level the claim replicated to every node,
  the shared budget live, a dedup retry claiming once, a blocked
  CLAIM read answering at once, a pipelined claim, snapshot +
  restart survival, the module function from a follower, and the
  CLI end to end. The honest limit is the wait itself: an entry
  that crosses the idle threshold mid-BLOCK does not wake the
  wait — there is no wakeup timer for the threshold, only the
  watch on stream changes — so a blocked CLAIM read in a quiet
  stream waits out its block and then claims whatever is idle at
  apply time, instead of waking the moment an entry becomes
  claimable, like Redis 8.4's wakeup does. (The earlier roadmap
  note called this Redis 7.2's CLAIM; the option actually landed
  in Redis 8.4.)
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: multi-stream XREADGROUP /
  XREAD, one call reading across several streams, which is the
  remaining gap between this store's single-key reads and
  Redis's.
- ~~Streams (multi-stream XREADGROUP)~~ — done in v0.77.0,
  Nov 27, 2026: one call reads entries for one consumer of one
  group across several streams — Redis XREADGROUP with STREAMS,
  `xreadgroup_multi [[key, id], ...] group consumer [--count n]
  [--noack]` — with one [key, id] pair per stream and the same
  group on every stream: ">" hands out the entries appended after
  that group's last delivery on that stream, any other ID re-reads
  the consumer's own pending entries on that stream, COUNT is one
  shared budget across all the streams in the order they were
  given, and the reply carries `streams` — the [key, [[id,
  {field: value}], ...]] pairs for every stream that handed out at
  least one entry, in the order the streams were given, like
  XREAD. The whole call is one log entry, so the deliveries across
  streams are atomic: a missing key or group on any stream fails
  the whole call with `xreadgroup_failed` / `no_group`, and a
  plain string value fails with `wrongtype`, and the failure is
  decided before anything is delivered, so a failed call writes
  nothing on any stream. The single-stream delivery step is now
  one shared helper, `_xreadgroup_deliver`, used by both the
  single-stream readgroup and the multi-stream one, so the two
  agree on what a delivery is. It rides the same write path as
  any other readgroup — group-commit batching, dedup (a retry with
  the same session id returns the first attempt's streams instead
  of delivering them twice), the response's log index advancing a
  session's watermark — and `Session`, `client`, and the CLI
  (`xreadgroup-multi group consumer k1 id1 k2 id2 ...`) expose it.
  A delivery stamps the consumer per stream, so XINFO CONSUMERS
  reports the idle and the lag per stream. At most 1000 streams
  per call, like an xack batch.
  `tests/test_xreadgroup_multi.py` proves it: store-level the
  delivery across two streams with each stream's last delivery,
  pending list, and consumer stamp, the shared COUNT budget, a
  stream with nothing new absent from the reply, explicit-ID
  re-reads per stream with delivery counts rising, NOACK
  delivering without recording pending, COUNT 0 handing out
  nothing and writing nothing, a missing key, a missing group,
  and a wrongtype each failing the whole call atomically, bad
  arguments raising, and a key named twice reading the first
  delivery's effects on the second pass; and cluster-level the
  multi-stream read replicated to every node with XPENDING
  agreeing per stream, the shared budget live, a dedup retry
  delivering once, bad arguments as client errors with no log
  entry, snapshot + restart survival, the module function from a
  follower, and the CLI end to end. The honest limits are the
  scope: no BLOCK — a multi-stream wait would have to watch every
  stream at once — and no CLAIM, and no pipeline op, so a
  multi-stream read goes as its own request, like a blocking
  readgroup.
- ~~Streams (BLOCK for multi-stream XREADGROUP)~~ — done in
  v0.78.0, Nov 27, 2026: a multi-stream read may carry BLOCK —
  `xreadgroup_multi [[key, id], ...] group consumer [--block ms]`
  — which waits on the leader for a new entry on any of its ">"
  streams when no stream has anything to hand out yet, watching
  every ">" stream key at once, so an entry on the second stream
  wakes a wait that started on the first; the reply carries
  `timed_out` when the wait expired with nothing delivered, and
  BLOCK 0 waits up to the server's 25s cap, like a watch. A call
  with entries already waiting on any stream answers at once, as
  does a call whose key or group is missing on some stream, and
  with explicit IDs only the block is ignored, like a
  single-stream explicit-ID read. The wait happens on the leader
  before the delivery is logged, so the delivery is still decided
  at apply time, and a retry whose first attempt already applied
  skips the wait and returns the first attempt's streams. The
  peek behind the wait — `KVStore.xreadgroup_multi_peek` — runs
  the shared delivery step against freshly parsed stream blobs
  that are never written back, so it can never hand anything out,
  and a key named twice reads the first pass's would-be delivery
  on the second, like the apply path. `Session`, `client`, and
  the CLI (`xreadgroup-multi ... [--block ms]`) expose it.
  `tests/test_xreadgroup_multi_block.py` proves it: store-level
  the peek across two streams with the shared COUNT budget,
  explicit-ID re-reads peeking the consumer's own pending
  entries, a stream with nothing new absent, a missing key, a
  missing group, and a wrongtype each peeking None, bad arguments
  raising, and a key named twice reading the first pass's
  would-be delivery on the second; and cluster-level the block
  waiting for a new entry on the second stream, timing out with
  empty streams and `timed_out` true, BLOCK 0 waiting until an
  entry arrives, the block ignored for explicit IDs only, a
  missing group failing at once, a dedup retry delivering once
  without waiting, bad block arguments as client errors with no
  log entry, the module function from a follower, and the CLI end
  to end. The honest limit is the watch itself: only the ">"
  streams are watched, so a pending entry claimed over to this
  consumer mid-BLOCK on an explicit-ID stream does not wake the
  wait, and a change on a ">" stream that hands out nothing wakes
  it all the same, answering empty with `timed_out` false, like a
  single-stream wake on a non-delivery change.
- ~~Streams (CLAIM for multi-stream XREADGROUP)~~ — done in
  v0.79.0, Nov 27, 2026: a multi-stream read may carry CLAIM —
  Redis 8.4's XREADGROUP CLAIM, `xreadgroup_multi [[key, id], ...]
  group consumer [--claim min-idle-ms]` — which first claims, per
  ">" stream, the pending entries idle at least that long, from any
  consumer, longest idle first, moving each one to the reading
  consumer, raising its delivery count by one, and re-stamping its
  delivery time, like an xclaim inline in the read, and then reads
  new entries on that stream: COUNT is one shared budget across the
  claim and the new entries on every stream, in the order the
  streams were given, so a stream early in the list can take the
  whole budget — its claims and then its new entries — and the reply
  carries `claimed` — one [key, [{id, idle_ms, deliveries}, ...]]
  pair per stream that claimed at least one entry, in the order the
  streams were given — alongside `streams`, claimed first, then
  new, like Redis. With an explicit ID on a stream the claim is
  ignored on that stream, like Redis, and NOACK does not apply to
  claimed entries: the transfer of ownership is the point, so they
  stay pending, now held by this consumer. A blocked CLAIM read
  answers at once when idle entries are already there to claim on
  any ">" stream — the peek behind the wait,
  `KVStore.xreadgroup_multi_peek`, now takes the claim too and
  simulates it in its throwaway parsed copies, so a key named
  twice reads the first pass's claim on the second, like the apply
  path. It rides the same write path as any other readgroup —
  group-commit batching, dedup (a retry with the same session id
  returns the first attempt's streams instead of claiming twice),
  the response's log index advancing a session's watermark — and
  `Session`, `client`, and the CLI (`xreadgroup-multi ... [--claim
  ms]`) expose it.
  `tests/test_xreadgroup_multi_claim.py` proves it: store-level the
  claim moving entries across two streams with exact idle times
  from fixed stamps, longest idle first, the shared COUNT budget
  across streams in order, the claim ignored for explicit-ID
  streams, NOACK still recording claimed entries, too-fresh and
  unstamped entries skipped, claim 0 taking everything, bad claims
  rejected, and the peek seeing the claim without changing anything;
  and cluster-level the claim replicated to every node with
  XPENDING agreeing per stream, the shared budget live, a dedup
  retry claiming once, a blocked CLAIM read answering at once,
  snapshot + restart survival, the module function from a follower,
  and the CLI end to end. The honest limit is the wait itself: an
  entry that crosses the idle threshold mid-BLOCK does not wake the
  wait — there is no wakeup timer for the threshold, only the watch
  on stream changes — so a blocked CLAIM read in a quiet stream
  waits out its block and then claims whatever is idle at apply
  time, instead of waking the moment an entry becomes claimable,
  like Redis 8.4's wakeup does. The roadmap is exhausted again, so
  the next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run — candidate: XDEL,
  deleting named entries from a stream, which is the remaining gap
  between this store's stream writes and Redis's. (The earlier
  roadmap note's other candidate, multi-stream XREAD, is not a gap
  at all: XREAD has read across several streams since v0.65.0.)
- **Streams (XDEL)** — since v0.80.0 `xdel key id [id ...]`
  (`Session.xdel(k, *ids)`, `client.xdel(addr, k, *ids)`, `xdel
  key id ...` on the CLI) deletes named entries from the stream at
  the key and answers with how many actually went — Redis XDEL.
  An ID that is not in the stream simply does not count, and one
  named twice counts once, since the second naming finds nothing
  left to delete. A missing key answers 0 and writes nothing, like
  an expire on a missing key, and a plain string value fails with
  `xdel_failed` and reason `wrongtype` instead of writing. Unlike
  an xtrim that empties the stream, an xdel that takes the last
  entry leaves the key behind as an empty stream — Redis keeps it
  too, with its top ID remembered, so an xadd after a full delete
  still refuses an ID at or below the old top — and the groups
  stay, their pending lists pruned of the entries that went, like
  Redis dropping a deleted entry from the PEL, so XPENDING agrees
  with the stream. The outcome is decided at apply time, at the
  entry's exact position in the log, like a CAS: a retry with the
  same session id returns the first attempt's count instead of
  deleting twice. At most 1000 IDs per call, like an xack batch, so
  one entry never carries an unbounded list, and a bad ID — not an
  explicit "ms-seq" greater than 0-0 — is a client error and
  appends no log entry. A successful xdel keeps the key's TTL
  deadline, like an xadd, and fires a `set` watch event with the
  new blob value when it removed anything, nothing when it removed
  nothing. It rides the same write path as any other stream write
  — group-commit batching, dedup, the response's log index
  advancing a session's watermark — and `{"op": "xdel", "key": k,
  "ids": [...]}` is a pipeline op too.
  `tests/test_streams.py` (TestXdel) proves it: store-level the
  deletion of middle entries with the count and the top ID
  untouched, unknown and duplicate IDs not counting, a full
  delete leaving an empty stream whose top is still remembered,
  a missing key answering 0, wrongtype, bad ID lists raising,
  pending entries dropped from every group with XPENDING agreeing,
  the TTL deadline kept, and snapshot-load survival; and
  cluster-level the delete replicated to every node, the pending
  drop on every node, a dedup retry deleting once, bad arguments
  as client errors with no log entry, a pipelined xdel, snapshot +
  restart survival, the module function from a follower, watch
  events firing only when entries went, and the CLI end to end.
  The honest limit is the same growth as xadd: the whole stream is
  still one blob, so deleting one entry rewrites the blob whole —
  there is no per-entry storage — and an xdel never rewinds the
  stream: the top ID stays, so a deleted ID can never be reused.
  The roadmap is exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose, proposed by the
  next run — candidate: XREVRANGE, reading a stream's entries
  newest-first, the remaining gap between this store's range reads
  and Redis's.
- **Streams (XREVRANGE)** — done in v0.81.0,
  Nov 27, 2026: `xrevrange key end start [COUNT n]` answers the
  entries whose IDs fall in [start, end], in reverse ID order, as
  [id, {field: value}] pairs — Redis XREVRANGE. The arguments name
  the range the way Redis spells them, end first, then start, so
  the usual whole-stream call is `xrevrange key + -`, the mirror
  of `xrange key - +`; the bounds are the same "-", "+", bare
  millisecond, and full "ms-seq" as XRANGE, an end below the start
  answers an empty list, and a missing key answers an empty list.
  COUNT caps how many entries one call returns — None means no cap,
  0 answers an empty list — taken from the newest end, so COUNT 2
  answers the two newest entries in the range. It is a pure read
  through the same ReadIndex path as a `get`, so it is exactly as
  linearizable and a stale read is served from a follower lease
  like a stale `get`. A plain string value is a client error, not
  a list, and a bad bound or count is one too. `Session.xrevrange`,
  `client.xrevrange`, and `xrevrange` on the CLI; like xrange, it
  is a read, so it is not a pipeline op.
  `tests/test_streams.py` (TestXrevrange) proves it: store-level
  the full range as XRANGE reversed, partial ranges with explicit
  and bare-millisecond bounds, an end below the start answering
  empty, COUNT capping from the newest end and 0 answering empty,
  wrongtype leaving the value untouched, and bad bounds and counts
  raising; and cluster-level the reverse read from every node with
  a follower redirect, a partial range and a COUNT cap from a
  follower, a missing key answering empty, the module function from
  a follower, wrongtype and bad bounds as client errors with no log
  entry, session read-your-writes from the leader and a follower,
  and the CLI end to end.
  The honest limit is the same growth as xadd: the whole stream is
  still one blob, so a reverse range still reads the blob to filter
  it — there is no index over entries.
  The roadmap is exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose, proposed by the
  next run — candidate: XPENDING in per-entry form, listing the
  pending entries themselves with their idle times and delivery
  counts, the remaining gap between this store's pending summary
  and Redis's.- ~~Streams (XGROUP CREATECONSUMER)~~ — done in v0.82.0,
  Nov 27, 2026: `xgroup_createconsumer key group consumer`
  creates a consumer in a consumer group without handing it
  anything — Redis XGROUP CREATECONSUMER. The consumer joins the
  group's "consumers" map with the wall-clock millisecond the
  leader fixed at log time as its last-seen time, so XINFO
  CONSUMERS lists it at once, with pending 0, an idle measured
  from its creation, and a lag of None, since it has never been
  handed an entry — and the reply carries
  ``xgroup_createconsumer`` 1. A consumer that already exists —
  in the map, or holding pending entries from replays of
  pre-v0.70.0 log entries, which carry no sighting — answers 0
  and writes nothing at all, like a SETID to the ID the group
  already holds, and fires no watch event. A missing key or group
  fails with ``xgroup_createconsumer_failed`` / ``no_group``, and
  a plain string value fails with ``wrongtype``. It is a write, so
  the mutation replicates through the log like any other, and the
  outcome is decided at apply time, so a retry with the same
  session id returns the first attempt's result instead of
  creating the consumer twice — a retry after a successful create
  answers 0, the consumer already there. `Session` methods,
  `client` module functions, and the `xgroup_createconsumer`
  command on the CLI; it is a pipeline op too.
  `tests/test_xgroup_manage.py` proves it: store-level the
  created consumer listed in XINFO CONSUMERS with pending 0, an
  exact idle from its creation stamp, and a lag of None, a second
  create answering 0 with a byte-identical blob, a consumer
  holding pending entries without a sighting answering 0, a
  create after a DELCONSUMER re-creating the consumer, missing
  keys and groups, wrongtype, and bad arguments; the created
  consumer surviving a snapshot load with its stamp; and
  cluster-level the full flow replicated to every node with the
  same stamp everywhere, dedup retries creating once, bad
  arguments as client errors with no log entry, session methods,
  the module functions from a follower, a pipelined create in
  position, snapshot + restart survival, watch events for a
  create — and none for a duplicate — and the CLI end to end.
- ~~Streams (XGROUP CREATE with ENTRIESREAD)~~ — done in
  v0.83.0, Dec 3, 2026: `xgroup_create key group [start]
  [--mkstream] [--entries-read n]` sets the group's
  entries-read count at birth — Redis 7.0's XGROUP CREATE
  ENTRIESREAD — so XINFO GROUPS reports it at once instead of
  only after a later SETID, and a create without it leaves the
  count unset, exactly as before. The count rides in the group
  in the blob, so it survives snapshots and replay like the rest
  of the group, and a later SETID that does not name
  ENTRIESREAD keeps the count the create set. A bad count — a
  negative integer, a bool, or a non-integer — is a client
  error, never a log entry, at every layer: the leader's
  validation, the Session method, the module function, the
  pipeline op, and the CLI. `Session` methods, `client` module
  functions, and the `xgroup_create` command on the CLI; it is
  a pipeline op too.
  `tests/test_xgroup_manage.py` proves it: store-level the
  created group's entries-read in the blob and in XINFO GROUPS,
  a create without it leaving the count unset, bad counts
  raising at apply time and creating nothing, and a later SETID
  keeping the count; and cluster-level the count replicated to
  every node, a SETID keeping it, the Session method, the module
  function from a follower, a pipelined create in position —
  and a pipelined create with a bad count as an error in
  position — bad counts as client errors with no log entry, and
  the CLI end to end with `--entries-read` verified through
  `xinfo groups`.
  The roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: XPENDING in per-entry
  form, listing the pending entries themselves with their idle
  times and delivery counts, the remaining gap between this
  store's pending summary and Redis's.
- ~~Streams (XADD NOMKSTREAM)~~ — done in v0.84.0,
  Dec 3, 2026: `xadd key [id] field value ... [--nomkstream]`
  refuses to create the stream when the key does not exist —
  Redis 6.2's XADD NOMKSTREAM — answering ok with ``xadd``
  None, Redis's nil reply, and creating nothing at all: no key,
  no sorted-index entry, no watch event, since nothing changed.
  On an existing stream NOMKSTREAM appends exactly like a plain
  xadd, and on a plain string value it still fails with
  ``xadd_failed`` / ``wrongtype``. The decision is made at apply
  time, at the entry's exact position in the log, like a CAS, so
  a retry with the same session id returns the first attempt's
  result — None again for a no-op — instead of creating the
  stream on the retry, and a bad NOMKSTREAM (anything but a
  bool) is a client error at every layer — the leader's
  validation, the Session method, the module function, the
  pipeline op, and the CLI — never a log entry. `Session`
  methods, `client` module functions, and the `xadd` command on
  the CLI (`--nomkstream`, printing `(nil)` for the no-op); it
  is a pipeline op too.
  `tests/test_streams.py` proves it: store-level the no-op on a
  missing key with no key and no sorted-index entry, a plain
  xadd creating the stream afterwards, NOMKSTREAM appending on
  the existing stream, wrongtype still winning, and a non-bool
  NOMKSTREAM raising at apply time; and cluster-level the no-op
  replicated with no key on any node, a dedup retry returning
  None once, no watch event for the no-op, the Session method,
  the module function from a follower, a bad NOMKSTREAM as a
  client error with no log entry, a pipelined no-op in position
  — and a pipelined bad NOMKSTREAM as an error in position —
  and the CLI end to end.
  (The roadmap note above this one still named XPENDING in
  per-entry form as the next candidate — that was stale: it
  shipped in v0.71.0 as `xpending_entries`, and the note was
  never corrected. This run checked the code before writing
  anything and shipped NOMKSTREAM instead.)
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: XADD with an inline MAXLEN /
  MINID trim, capping the stream as entries are appended the
  way Redis's `XADD ... MAXLEN ~ n` does, the remaining gap
  between this store's append and Redis's.
- ~~Streams (XADD with inline MAXLEN / MINID trim)~~ — done in
  v0.85.0, Dec 3, 2026: `xadd key [id] field value ...
  [MAXLEN [~|=] n | MINID [~|=] id] [KEEPREF|DELREF|ACKED]`
  caps the stream as entries are appended — Redis's `XADD ...
  MAXLEN ~ n` — the same trim XTRIM does, applied after the
  entry is appended, so the new entry counts toward the length
  and can itself be trimmed, MAXLEN 0 trimming it straight back
  out. The reply carries the new ID and ``trimmed``, how many
  entries went, and a trim that empties the stream deletes the
  key outright, like an xtrim that took the last entry, with
  ``deleted`` set. The top ID never moves — unless the trim
  emptied the stream and deleted the key, in which case the old
  top is forgotten with it. The decision is made at apply time,
  at the entry's exact position in the log, like a CAS, so a
  retry with the same session id returns the first attempt's ID
  and trimmed count instead of appending twice, and a bad trim
  (a bad strategy, a threshold of the wrong shape, a threshold /
  approximate flag / mode without a strategy) is a client error
  at every layer — the leader's validation, the Session method,
  the module function, the pipeline op, and the CLI — never a
  log entry. `Session` methods, `client` module functions, and
  the `xadd` command on the CLI (`--maxlen [~|=]n`, `--minid
  [~|=]id`, `--trim-mode`); it is a pipeline op too. A trim
  that leaves entries fires a `set` watch event, a trim that
  empties the stream fires a `del`, and the mode governs
  consumer-group references exactly like xtrim's.
  `tests/test_streams.py` proves it: store-level MAXLEN keeping
  the newest entries with the top ID unmoved, MINID dropping
  below the bound, MAXLEN 0 deleting the key while still
  answering the ID, a fresh xadd reusing the old IDs, the TTL
  deadline kept when entries remain, bad trims raising, and the
  pending mode — DELREF dropping the trimmed entry's pending
  reference, KEEPREF keeping it; and cluster-level the trim
  replicated with the dedup retry returning the first ID and
  count, the Session method with MINID, the module function
  from a follower with an approximate MAXLEN, bad trims as
  client errors with no log entry, a pipelined trim in position
  — and a pipelined bad trim as an error in position — the CLI
  end to end, and the watch events, `set` while entries remain
  and `del` when the trim empties the stream.
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: XTRIM's ACKED mode actually
  enforced, dropping only entries already acked by every group
  instead of behaving like KEEPREF — the mode the store accepts
  today but does not honour, which needs the per-entry read
  tracking the store does not keep yet.
- **Streams (XTRIM ACKED mode enforced)** — done in v0.86.0,
  Dec 4, 2026: `xtrim key MAXLEN [~|=] n | MINID [~|=] id ACKED`
  — and the same mode on an XADD inline trim — now drops only
  entries already acked by every consumer group, instead of
  behaving like KEEPREF the way it did since v0.66.0. An entry
  counts as acked by a group when the group has read it — its ID
  is at or below the group's last_delivered — and it is no longer
  pending there, since an ack removes it from the pending list;
  a group that never read an entry blocks it, and a group created
  at "$" after the entries landed counts them as read, like a
  SETID past them. The trim is a prefix: it stops at the first
  entry some group has not acked, so a later acked entry behind
  an unacked one stays, and the stream never gains a hole in the
  middle. With no groups at all every entry is acked vacuously,
  so ACKED trims exactly like the default mode. The enforcement
  needed no new state — last_delivered plus the pending list is
  the per-entry read tracking the store already kept — and both
  trim paths share it: the xtrim apply path now calls the same
  `_trim_stream` the inline XADD trim uses, instead of carrying
  its own copy of the logic, so the two can never drift apart
  again. A dropped entry is acked everywhere by definition, so
  it is pending nowhere and there are no references left to drop.
  `Session.xtrim`, `client.xtrim`, `xtrim` on the CLI, and the
  inline trim through `Session.xadd` / `client.xadd` / the CLI
  `--trim-mode` / the pipeline op — the mode was already
  validated at every layer, so nothing about the wire shape
  changed, only what apply time does with it.
  `tests/test_streams.py` proves it: store-level MAXLEN and MINID
  dropping only fully-acked entries, a group that never read
  blocking the trim, a "$" group freeing it, a group created on
  an empty stream blocking until it reads and acks, two groups
  where one holds the trim until it acks, no groups trimming
  like the default, the inline trim dropping only the acked
  head, and cluster-level the Session trim replicated to every
  node; and `tests/test_xreadgroup.py` proves it from the
  group's side: a trim blocked by unacked entries leaves the
  entries and their pending references in place, and acking the
  oldest two frees exactly those two.
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: XINFO STREAM `entries-added`,
  the count of entries ever appended that survives trims — the
  one Redis stream field this store cannot report yet, because
  the stream blob keeps only the entries still in the stream
  and the top ID, so the count would need a counter carried in
  the blob and advanced at apply time.
- **Streams (XINFO STREAM `entries-added`)** — done in v0.87.0,
  Dec 4, 2026: XINFO STREAM now reports `entries-added`, the
  count of entries ever appended, which survives trims and
  deletes that shrink `length` — the count rides in the stream
  blob as an optional `entries_added` key and advances by one
  at xadd apply time, so an entry trimmed straight back out by
  an inline MAXLEN 0 still counts, while a stream deleted
  outright loses the counter with the key and a fresh stream
  starts at 0 again, like Redis. A stream created before
  v0.87.0 carries no counter until its next append, and reports
  the entries still present as the count until then — the
  entries it lost to trims before the upgrade are not counted.
  `Session.xinfo_stream`, `client.xinfo_stream`, and `xinfo
  STREAM` on the CLI all report it, and the counter rides
  snapshots and replay like the rest of the blob, so every node
  agrees on it. `tests/test_xinfo.py` proves it: store-level
  the count surviving XTRIM and XDEL, an inline-trimmed append
  still counting and the counter resetting when the stream is
  deleted, a pre-v0.87.0 blob reporting the entries still
  present and starting the counter from there, and
  cluster-level the count replicated to every node and reported
  by the Session after a trim.
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: XINFO STREAM
  `max-deleted-entry-id`, the ID of the last entry a trim or
  delete took, or "0-0" when nothing was ever deleted — the
  other Redis stream field this store cannot report yet, and
  the natural companion to `entries-added`: it would need the
  same treatment, a field carried in the blob and advanced at
  apply time whenever a trim or delete drops an entry.
- **Streams (XINFO STREAM `max-deleted-entry-id`)** — done in v0.88.0,
  Dec 4, 2026: XINFO STREAM now reports `max-deleted-entry-id`, the
  ID of the last entry a trim or delete took, or "0-0" when nothing
  was ever deleted — the ID rides in the stream blob as an optional
  `max_deleted_entry_id` key and advances at apply time to the
  greatest ID among the entries a trim or delete dropped, so it
  never moves backwards when an older entry goes after a newer one
  already did, while a stream deleted outright loses the record
  with the key and a fresh stream starts at "0-0" again, like
  Redis. A stream created before v0.88.0 carries no record until
  its first delete after the upgrade, and reports "0-0" until
  then — the entries it lost before the upgrade are not knowable.
  `Session.xinfo_stream`, `client.xinfo_stream`, and `xinfo
  STREAM` on the CLI all report it, and the record rides
  snapshots and replay like the rest of the blob, so every node
  agrees on it. `tests/test_xinfo.py` proves it: store-level the
  max tracking XTRIM and XDEL, never moving backwards, a MINID
  trim, an inline-trimmed append still counting as deleted with
  the record resetting when the stream is deleted, a pre-v0.88.0
  blob reporting "0-0" and starting the record from its first
  delete, and cluster-level the ID replicated to every node and
  reported by the Session after a trim.
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: XINFO GROUPS / CONSUMERS `lag`
  counted from `entries-added` instead of the entries still in
  the stream — the lag undercounts today whenever a trim takes
  entries a group never read, and now that both `entries-added`
  and `max-deleted-entry-id` are tracked, the lag can be
  computed from the counters instead of the surviving entries.
- **Streams (XINFO GROUPS / CONSUMERS `lag` from `entries-added`)** — done in v0.89.0,
  Dec 4, 2026: XINFO GROUPS and XINFO CONSUMERS now count `lag`
  from the `entries-added` counter — `entries-added` minus the
  entries appended at or before the group's last delivery, or
  the consumer's newest delivery — instead of counting the
  entries still in the stream, so a trim or delete that took
  entries a group or consumer never read no longer makes the lag
  undercount. The count rides in the stream blob as an optional
  `entries_upto` key on the group and on each consumer record:
  a create sets it from the start ID ("$" the entries added so
  far, "0" zero), a ">" delivery advances it past the entries it
  handed out, a SETID recomputes it from the ID it moved to, and
  a claim advances the claiming consumer's count when the
  counters can place the claimed entry — while `entries_read`,
  the count a SETID ... ENTRIESREAD sets, stays a reported field
  only: the lag follows the position, not the count a SETID set.
  A group or consumer from before v0.89.0 carries no count, so
  its lag is derived from the counters when they can prove it
  and counted from the surviving entries when they cannot, which
  still undercounts when a trim took entries past its last
  delivery; a claim the counters cannot place leaves a
  consumer's count where it was, so its lag can undercount until
  its next ">" delivery; and a delivery that carries a group
  past entries deleted from the middle of its unread range
  leaves its count short by those entries, so its lag can
  overcount by them until the counters can prove the position
  again. `Session.xinfo_groups`, `Session.xinfo_consumers`,
  `client.xinfo_groups`, `client.xinfo_consumers`, and `xinfo
  GROUPS|CONSUMERS` on the CLI all report it — the reply shapes
  are unchanged — and the counts ride snapshots and replay like
  the rest of the blob, so every node agrees on them.
  `tests/test_xinfo.py` proves it: store-level the group and
  consumer lag surviving an XTRIM and an XDEL of entries never
  read, a SETID rewind recomputing the lag from the new position,
  a "$" group counting only the entries added after it, a
  pre-v0.89.0 group falling back to the surviving entries when
  the counters cannot prove the count, and cluster-level the lag
  replicated to every node and reported by the Session after a
  trim.
  (The roadmap note after this one named XPENDING with an `IDLE`
  minimum-idle-time filter as the next candidate — that was stale:
  the filter shipped in v0.71.0 as `min_idle_ms` on
  `xpending_entries` and `--idle` on the CLI, and this run checked
  the code before writing anything, like the v0.84.0 run did for
  the per-entry form. What the filter never had was end-to-end
  proof that it filters by real idle time through the wire, so
  that is what this run shipped instead.)
- **Streams (XPENDING `IDLE` filter: end-to-end coverage)** — done in v0.90.0,
  Dec 4, 2026: the `IDLE` minimum-idle-time filter on the
  per-entry XPENDING — `min_idle_ms` on `Session.xpending_entries`
  and `client.xpending_entries`, `--idle` on the `xpending` CLI
  command, carried through the leader's validation and the
  ReadIndex path since v0.71.0 — is now proven end to end, not
  just at the store: a cluster test delivers two entries a second
  apart and shows a 500ms minimum keeping only the older one,
  with the idle values proving the gap is real, and the minimum
  composing with the consumer filter; the Session method and the
  module function from a follower both answer it, including a bad
  minimum idle rejected client-side; and the CLI answers
  `--idle 0` with the fresh entry and `--idle 1000000000` with
  nothing. No behaviour changed — the filter, the store read, and
  the wire shape are exactly as v0.71.0 shipped them — only the
  proof that they work through every layer.
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: waking a blocked XREADGROUP CLAIM
  read when a pending entry crosses the idle threshold mid-BLOCK
  (Redis 8.4's wakeup) — the Features section records the honest
  limit today: a blocked CLAIM read waits out its block and then
  claims whatever is idle at apply time, instead of waking the
  moment an entry becomes claimable; closing that gap needs a
  wakeup timer on the threshold, not just the watch on stream
  changes.
- **Streams (XREADGROUP CLAIM wakeup on idle-threshold crossing)** — done in v0.91.0,
  Dec 4, 2026: a blocked XREADGROUP CLAIM read now wakes the
  moment a pending entry crosses the idle threshold mid-BLOCK —
  Redis 8.4's wakeup — instead of waiting out its block and then
  claiming whatever is idle at apply time. The store answers the
  question the wait needs: `KVStore.xreadgroup_next_claim_ms`
  names the wall-clock millisecond at which the next pending
  entry on a stream becomes claimable — the earliest
  `delivered_ms + claim_min_idle_ms` over the pending entries
  that can prove their idle, skipping an entry with no delivery
  stamp or whose data was trimmed away under KEEPREF, exactly as
  the claim itself skips them, and never naming an entry already
  past its threshold, since that one is already claimable and the
  peek's job is to notice it — and
  `xreadgroup_multi_next_claim_ms` takes the earliest crossing
  across the ">" streams, an explicit-ID stream contributing
  nothing, like the claim. Both blocking waits sleep in slices
  now, re-peeking at the top of each one: a slice ends on a watch
  event, on the block deadline, or on the next threshold crossing
  — the sleep is capped at the earliest crossing — so the wait
  returns as soon as the peek finds something claimable, and the
  delivery itself is still decided at apply time, at the entry's
  exact position in the log, like any other xreadgroup. The peek
  and the threshold read happen outside the condition wait, so
  the watch callback — which takes only the condition — can never
  deadlock against the node's lock, and a threshold crossed in
  the microseconds since the peek still wakes on the next slice,
  which sleeps a tick and never zero, so the loop can never spin
  without waiting. No wire shape changed: the Session methods,
  the module functions, and the CLI already carried BLOCK and
  CLAIM together, so the wakeup rides them as they are. The fix
  also moved the leader's ``seen_ms`` stamp to after the BLOCK
  wait — the code's comment already claimed it was fixed there,
  but it was actually fixed before the wait, so a wakeup's claim
  would have measured the idle against the request's arrival and
  found the entry it woke for too fresh to claim; now the stamp
  is the moment the wait ended, so the entry is claimable at
  apply time. A blocked
  CLAIM read with no pending entries at all still waits out its
  block — the timer has nothing to wake for — and a claim that
  takes nothing still writes nothing.
  `tests/test_xreadgroup_claim.py` proves it: store-level the
  next-claim time naming the earliest crossing, None once it has
  passed, None with no claim or no now, None for a missing key or
  group, a bad claim raising, and the multi-stream form taking
  the earliest crossing across the ">" streams while ignoring an
  explicit-ID stream; and cluster-level a blocked CLAIM read
  returning ~0.7s into a 5s block with the entry claimed — it
  waited for the threshold, it did not answer at once, and it did
  not wait out the block — a blocked CLAIM read with nothing
  pending still timing out, and `tests/test_xreadgroup_multi_block.py`
  proves the same wakeup across two streams, both entries
  claimed. The honest limit is the clock itself: the threshold is
  a wall-clock millisecond, so a leader whose clock runs fast
  wakes early and one whose clock runs slow wakes late — the
  claim at apply time is still decided from the leader-fixed
  stamp, so every node agrees on what was claimed, only the
  moment the wait ends can drift with the leader's clock — and a
  delivery that re-stamps an entry mid-BLOCK moves its crossing
  later, so the wait re-reads the threshold every slice instead
  of trusting the first one it computed.
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: XINFO STREAM FULL, Redis's full
  introspection form reporting the stream's entries and its groups
  with their pending lists — the one XINFO form this store cannot
  report yet, since XINFO STREAM reports the summary fields only.
- **Streams (XINFO STREAM FULL)** — done in v0.92.0, Dec 4, 2026:
  `xinfo STREAM key --full [--count n]` is Redis XINFO STREAM
  FULL — the summary fields plus `entries`, every entry still in
  the stream as [id, {field: value}] pairs, at most `count` of
  them when a count is given, and `groups`, one dict per group
  with the XINFO GROUPS fields plus `pel`, the group's pending
  entries in ID order with `id`, `consumer`, `idle` and
  `deliveries`, and `consumers`, one dict per consumer with
  `name`, `seen_time` and `active_time` — the same measurement
  twice, since a delivery is the only interaction this store
  records — and `pel`, that consumer's pending entries. The
  count caps the entries only; the groups ride whole, like
  Redis's COUNT. It rides the same ReadIndex path as a `get`,
  so it is exactly as linearizable, and it is exposed as
  `Session.xinfo_stream(k, full=True, count=n)`,
  `client.xinfo_stream(addr, k, full=True, count=n)`, and
  `xinfo STREAM key --full [--count n]` on the CLI.
  `tests/test_xinfo.py` proves it: store-level the full report
  on a seeded stream — three entries, a group with two pending
  handed to one consumer — the COUNT cap leaving the groups
  whole, an empty MKSTREAM stream with an empty pel and no
  consumers, the missing-key / wrongtype / bad-count errors, and
  an ack shrinking both pending lists; and cluster-level the
  report replicating to every node, the Session method with and
  without COUNT, and the CLI with `--full` and `--count 0`.
  The honest limits are the same growth as xadd — the whole
  stream is one blob, so a FULL report still reads the blob
  whole — and the scope: there is no radix tree, so no
  `radix-tree-keys` / `radix-tree-nodes`.
- **Non-voting learners** — since v0.93.0 `add-learner server_id
  host:port` (`add-learner` / `remove-learner` on the CLI, or the
  `add_learner` / `remove_learner` client ops on the wire) adds a
  server as a learner: it catches up through
  replication like a server being added — the leader replicates
  the log to it and waits for it to catch up before committing
  the one `add_learner` entry — and it serves stale reads from
  its follower lease like any other follower, but it never votes
  (RequestVote and RequestPreVote are refused outright, with no
  term bump), never stands for election (its timer loop never
  times out into one), and is never counted toward a quorum: the
  learner set is kept out of the voting config, and every quorum
  check — commit, election, lease, leadership confirmation —
  intersects with the voting config(s), so a learner's ack can
  never commit an entry or elect a leader. The learner set rides
  meta.json, snapshot.json, and InstallSnapshot payloads like the
  config, so a learner survives restarts and a node catching up
  through a snapshot adopts the learner set it was written with;
  a removed learner keeps receiving replication until it has
  applied its own removal, like a removed voter, and the
  membership status reports the learners alongside the config
  (`membership-status` prints them as `learners (non-voting)`).
  A learner add is not a voting change, so it needs no joint
  consensus and runs independently of voting membership changes;
  a server that is a learner cannot be added as a voter with
  add-server until it is removed as a learner first — promotion
  is the way a learner becomes a voter. `tests/test_learner.py`
  proves it: the learner catches up and replicates, the voting
  config stays three nodes, a learner's vote rounds are refused,
  a new leader is elected from the voters alone after the old
  one dies, a write with only the leader and the learner up
  times out instead of committing, a stale read is served from
  the learner, removal drops it everywhere and stops replication
  to it, and restart and snapshot catch-up both keep it a
  learner. Since v0.94.0 the promotion is a first-class step:
  `promote-learner server_id` (`promote-learner` on the CLI, or
  the `promote_learner` client op on the wire) moves a caught-up
  learner into the voting config in one joint transition — no
  remove-learner first and no second catch-up from index 1: the
  learner has been replicating all along, so the leader only
  waits for its match_index to reach the log end and then runs
  the same two-phase change an add-server runs, with the joint
  entry's change_op recorded as `promote_learner`, and the
  final entry pops the server from the learner set as it adopts
  C-new, so the move is atomic. A learner that is down or behind
  fails the promote and stays a learner — its peer state is left
  alone, so replication resumes on its own and the promotion can
  be retried — and a remove-learner that lands during the wait
  is re-checked before the joint entry is submitted, so a
  promotion cannot resurrect a learner the cluster just removed.
  The membership status reports the pending op as
  `promote_learner` while the transition is in flight.
  `tests/test_learner.py` proves it: the promotion is a single
  joint entry (no remove_learner entry for the server), the
  voting config grows to four and the learner set empties on
  every node, the promoted node votes — killing the leader
  leaves three survivors of four voters, and a new leader is
  elected only because the promoted node votes — a non-learner
  cannot be promoted, a down learner fails the promote and stays
  a learner until it catches up, and a promoted node restarts
  as a voter, not a learner.
- **Sorted-set difference read (ZDIFF)** — done in v0.107.0:
  `zdiff key [key ...] [--withscores]` answers the members of
  the first source held by no later source, with their scores
  from the first source, in score order — Redis ZDIFF, the
  read-only counterpart of zdiffstore: a missing source counts
  as an empty set, one source alone is the set itself, and a
  plain-string source is a client error. It is a pure read
  through the ReadIndex/lease path, like a `get`, with the same
  session watermark, and `Session.zdiff` / `client.zdiff` /
  `zdiff` on the CLI expose it. `tests/test_sorted_set.py`
  proves it: the difference with and without WITHSCORES, the
  missing-source and single-source cases, the empty difference,
  WRONGTYPE at the wire and in the store, bad keys rejected,
  replication to every node, session read-your-writes, and the
  CLI end to end.
- **Unified ZRANGE (BYSCORE / BYLEX / REV / LIMIT /
  WITHSCORES)** — done in v0.108.0: `zrange key [start] [stop]
  [--byscore | --bylex] [--rev] [--limit offset count]
  [--withscores]` is Redis's one range command over the sorted
  set — by rank by default, by score or lex with the flags,
  REV reading in reverse with the bound order swapped for
  score / lex like Redis, LIMIT only by score / lex, and
  WITHSCORES never by lex. It is a pure read through the
  ReadIndex/lease path, like a `get`, with the same session
  watermark, and `Session.zrange` / `client.zrange` / `zrange`
  on the CLI expose it; the older zrangebyscore / zrangebylex /
  zrevrange spellings keep working unchanged.
  `tests/test_sorted_set.py` proves it: rank REV, BYSCORE and
  BYLEX with exclusive bounds, REV bound order, LIMIT into the
  order read, WITHSCORES, omitted bounds meaning the whole
  range, missing key, WRONGTYPE at the wire and in the store,
  bad options rejected (LIMIT by rank, WITHSCORES by lex),
  replication to every node, session read-your-writes, a stale
  follower-lease read, and the CLI end to end.
- **Sorted sets (ZADD / ZRANGE / ZSCORE / ZCARD)** — since v0.95.0
  `zadd key member score [member score ...]` (`zadd` on the CLI, or
  the `zadd` client op on the wire) adds members with scores to the
  sorted set at a key — a missing key is created as an empty sorted
  set — and answers the number of members that did not exist
  before, so updating a member's score is not counted and a member
  repeated in one call counts once, at its last score. The members
  ride in the state machine as a JSON blob with a sorted-set marker
  prefix, the same trick the hash and the geo set use, so they
  survive snapshots and replay exactly like any other value, and
  the blob is a pure function of the members, so every node
  computes the same bytes. A key holding a plain string fails with
  WRONGTYPE instead of parsing bytes as scores, and a zadd keeps
  the key's TTL deadline, like an hset. `zrange key [start] [stop]
  [--withscores]` (`zrange` on the CLI) reads the members from
  start to stop inclusive, in score order — score first, member
  name second, so ties break lexicographically — with negative
  indexes counting back from the end and out-of-range bounds
  clamped, like a getrange, and `--withscores` riding each member
  along with its score as a [member, score] pair. `zscore key
  member` answers one member's score — None when the key or the
  member is missing — and `zcard key` the member count, 0 when
  the key does not exist. All three reads ride the same ReadIndex
  path as a get, so they are exactly as linearizable, and a plain
  string value is a client error, not a member list, a score, or
  a count. `tests/test_sorted_set.py` proves it: the count and
  the score-update rule, the score-then-member order with
  WITHSCORES, negative indexes and clamping, the missing-key and
  missing-member answers, WRONGTYPE on a string key at the wire
  and in the store, bad pairs and bad bounds rejected, the dedup
  retry returning the first attempt's count, read-your-writes
  through a Session, the TTL deadline surviving a zadd, snapshot
  load, and a restart keeping the set.
  Since v0.96.0 the surface continues with removal and rank:
  `zrem key member [member ...]` (`zrem` on the CLI, or the
  `zrem` client op on the wire) deletes members from the sorted
  set at a key and answers the number actually removed — a
  missing key or a missing member counts 0, a member repeated
  in one call counts once — and removing the last member deletes
  the key outright, like an hdel, with `deleted` in the reply so
  the apply path fires a `del` watch event instead of a `set`
  one; a zrem that leaves members behind keeps the key's TTL
  deadline, like a zadd, and a plain string value fails with
  WRONGTYPE instead of writing. `zrank key member` answers the
  member's 0-based position in score order — None when the key
  or the member is missing — and `zrevrange key [start] [stop]
  [--withscores]` reads the members highest-scored first, with
  the same negative-index and clamping rules as zrange, ties
  broken by member name in reverse lexicographic order. Both
  reads ride the same ReadIndex path as a get, so they are
  exactly as linearizable, and a plain string value is a client
  error, not a rank or a member list. `zrem` is a pipeline op
  too, `{"op": "zrem", "key": k, "members": [m, ...]}`.
  `tests/test_sorted_set.py` proves it: the removal count and
  the last-member-deletes-the-key rule with its watch event, the
  rank with lexicographic ties and the missing answers,
  ZREVRANGE order with WITHSCORES and the same clamping as
  ZRANGE, WRONGTYPE on a string key at the wire and in the
  store, bad member lists and bad bounds rejected, the dedup
  retry returning the first attempt's count, read-your-writes
  through a Session, the TTL deadline surviving a zrem, a
  pipelined zrem, and a restart keeping the set.
  The next real thing on this surface is range by score:
  ZRANGEBYSCORE / ZREVRANGEBYSCORE to read members whose scores
  fall in a range, and ZCOUNT to count them.
  Since v0.97.0 the surface has it: `zrangebyscore key min max
  [--withscores] [--limit offset count]` (`zrangebyscore` on the
  CLI, or the `zrangebyscore` client op on the wire) reads the
  members whose scores fall in [min, max], in score order —
  score first, member name second, so ties break
  lexicographically — and `zrevrangebyscore key max min
  [--withscores] [--limit offset count]` reads the same members
  highest-scored first, with the bounds riding max first, like
  Redis. The bounds are numbers or Redis bound strings: "-inf"
  / "+inf" for the ends, "(N" for an exclusive bound just past
  N, so a range past the end or with min past max is [] rather
  than an error, and the LIMIT counts into the matching members
  — a negative offset counts as 0, a negative count means no
  cap. `zcount key min max` (`zcount` on the CLI, or the
  `zcount` client op on the wire) counts the members in the
  range, 0 when the key does not exist or the range matches
  nothing. All three reads ride the same ReadIndex path as a
  get, so they are exactly as linearizable, and a plain string
  value is a client error, not a list or a count. `tests/
  test_sorted_set.py` proves it: the inclusive and exclusive
  bounds with -inf / +inf, WITHSCORES and the LIMIT in both
  directions, the empty range and the missing key, WRONGTYPE on
  a string key at the wire and in the store, bad bounds and bad
  limits rejected, read-your-writes through a Session, and a
  restart keeping the set.
  Since v0.98.0 the surface has it: `zremrangebyscore key min max`
  (`zremrangebyscore` on the CLI, or the `zremrangebyscore` client
  op on the wire) deletes the members whose scores fall in [min,
  max] and answers the number actually removed — a missing key or
  a range matching nothing counts 0 — and `zremrangebyrank key
  [start] [stop]` (`zremrangebyrank` on the CLI, or the
  `zremrangebyrank` client op on the wire) deletes the members
  from start to stop inclusive, in score order, with the same
  negative-index and clamping rules as zrange. The bounds parse
  the same way as zrangebyscore's: numbers or Redis bound strings,
  "-inf" / "+inf" for the ends, "(N" for an exclusive bound just
  past N, and the leader parses them before the entry is logged,
  so a bad bound is a client error, not a log entry that would
  raise at apply time. Removing the last member deletes the key
  outright, like a zrem, with `deleted` in the reply so the apply
  path fires a `del` watch event instead of a `set` one; a removal
  that leaves members behind keeps the key's TTL deadline, like a
  zrem, and a plain string value fails with WRONGTYPE instead of
  writing. Both are pipeline ops too, `{"op": "zremrangebyscore",
  "key": k, "min": ..., "max": ...}` and `{"op":
  "zremrangebyrank", "key": k, "start": ..., "stop": ...}`. This
  release also fixes the CLI for `zrangebyscore`,
  `zrevrangebyscore`, and `zcount`, which shipped in v0.97.0 with
  parsers but never attached the key to the request, so they
  always failed server-side. `tests/test_sorted_set.py` proves
  it: the removal counts with inclusive and exclusive bounds and
  -inf / +inf, the rank removal with negative indexes and
  clamping, the last-member-deletes-the-key rule with its watch
  event, WRONGTYPE on a string key at the wire and in the store,
  bad bounds and bad ranks rejected, the dedup retry returning
  the first attempt's count, read-your-writes through a Session,
  the TTL deadline surviving a removal, a pipelined removal, and
  a restart keeping the set.
  Since v0.99.0 the surface has it: `zincrby key member
  [increment]` (`zincrby` on the CLI, or the `zincrby` client op
  on the wire) adds `increment` (default 1.0) to a member's score
  and answers the member's new score — a missing key is created
  as an empty sorted set and a missing member starts at 0, so the
  first zincrby creates the member at the increment — and
  `zpopmin key [count]` / `zpopmax key [count]` (`zpopmin` /
  `zpopmax` on the CLI, or the `zpopmin` / `zpopmax` client ops
  on the wire) remove and return the lowest- / highest-scored
  members as [member, score] pairs, lowest first for a zpopmin
  and highest first for a zpopmax — ties broken by member name,
  lexicographic for a zpopmin and reverse lexicographic for a
  zpopmax, the same order zrange / zrevrange read them in — at
  most `count` of them (default 1), fewer when the set holds
  fewer, an empty list when the key does not exist. A result that
  would not be finite — an increment past the float range — fails
  with `zincrby_failed` and reason `overflow` and writes nothing,
  like an incrbyfloat, and a plain string value fails any of the
  three with WRONGTYPE instead of writing. Popping the last member
  deletes the key outright, like a zrem, with `deleted` in the
  reply so the apply path fires a `del` watch event instead of a
  `set` one; a pop that leaves members behind — and a zincrby —
  keeps the key's TTL deadline, like a zrem and a zadd, and a pop
  that takes nothing fires nothing. All three are pipeline ops
  too, `{"op": "zincrby", "key": k, "member": m, "increment":
  x}` and `{"op": "zpopmin", "key": k, "count": n}` /
  `{"op": "zpopmax", "key": k, "count": n}`. `tests/
  test_sorted_set.py` proves it: the score update and the
  create-on-missing rule, the overflow failure, the pop order
  with ties and the count larger than the set, the
  last-member-deletes-the-key rule with its watch event, WRONGTYPE
  on a string key at the wire and in the store, bad increments
  and bad counts rejected, the dedup retry returning the first
  attempt's score and pairs, read-your-writes through a Session,
  the TTL deadline surviving a zincrby and a pop, a pipelined
  zincrby and pop, and a restart keeping the set.
  Since v0.100.0 the surface has it: `zmscore key member
  [member ...]` (`zmscore` on the CLI, or the `zmscore` client op
  on the wire) reads several members' scores in one call and
  answers one score per requested member, aligned with the
  request — None where a member is not in the set, and None in
  every position when the key does not exist — and `zrangebylex
  key [min] [max]` (`zrangebylex` on the CLI, or the
  `zrangebylex` client op on the wire) reads the members whose
  names fall in [min, max] in lexicographic order. The bounds
  are Redis bound strings: "-" / "+" for the ends, "[name" for
  an inclusive bound at that member, "(name" for an exclusive
  bound just past it, so a range with min past max — including
  the ends crossed, "+" to "-" — is [] rather than an error,
  and the LIMIT counts into the matching members — a negative
  offset counts as 0, a negative count means no cap. A member
  repeated in one zmscore is answered once per occurrence, at
  its score each time, like an hmget, and the member list is
  capped at 1,000, the same scale as a zadd. Both reads ride
  the same ReadIndex path as a get, so they are exactly as
  linearizable, and a plain string value is a client error, not
  a list. `tests/test_sorted_set.py` proves it: the scores in
  request order with misses and repeats, the inclusive and
  exclusive lex bounds with - / + and the crossed ends, the
  LIMIT, WRONGTYPE on a string key at the wire and in the
  store, bad member lists and bad bounds and bad limits
  rejected, read-your-writes through a Session, the CLI
  printing the scores and the members as JSON, and a restart
  keeping the set.
  Since v0.101.0 the surface has it: `zrevrangebylex key [max]
  [min] [--limit offset count]` (`zrevrangebylex` on the CLI, or
  the `zrevrangebylex` client op on the wire) reads the members
  whose names fall in [min, max] in reverse lexicographic order
  — the bounds riding max first, like Redis — and `zlexcount
  key [min] [max]` (`zlexcount` on the CLI, or the `zlexcount`
  client op on the wire) counts the members in the range, 0
  when the key does not exist or the range matches nothing. The
  bounds are the same Redis bound strings as zrangebylex's: "-"
  / "+" for the ends, "[name" for an inclusive bound at that
  member, "(name" for an exclusive bound just past it, so a
  range with max below min — including the ends crossed, "-" to
  "+" — is [] / 0 rather than an error, and the LIMIT counts
  into the matching members from the highest end — a negative
  offset counts as 0, a negative count means no cap. Both reads
  ride the same ReadIndex path as a get, so they are exactly as
  linearizable, and a plain string value is a client error, not
  a list or a count. `tests/test_sorted_set.py` proves it: the
  reverse order with inclusive and exclusive bounds and the
  crossed ends, the LIMIT from the highest end, the count with
  the same bounds, WRONGTYPE on a string key at the wire and in
  the store, bad bounds and bad limits rejected,
  read-your-writes through a Session, the CLI printing the
  members as JSON and the count, and a restart keeping the set.
  Since v0.102.0 the surface has it: `zremrangebylex key [min]
  [max]` (`zremrangebylex` on the CLI, or the `zremrangebylex`
  client op on the wire) deletes the members whose names fall
  in [min, max] and answers the number actually removed — 0
  when the key does not exist or the range matches nothing, and
  the key itself deleted when the last member goes, like a
  zrem. The bounds are the same Redis bound strings as
  zrangebylex's: "-" / "+" for the ends, "[name" for an
  inclusive bound at that member, "(name" for an exclusive
  bound just past it, so a range with min past max — including
  the ends crossed, "+" to "-" — removes nothing rather than
  erroring. The outcome is decided at apply time, at the
  entry's position in the log, so a retry with the same session
  id returns the first attempt's count instead of deleting
  twice, and a removal that leaves members behind keeps the
  key's TTL deadline, like a zrem. A plain string value fails
  with WRONGTYPE instead of writing, and bad bounds are a
  client error before anything is logged. `tests/test_sorted_set.py`
  proves it: the removal with inclusive and exclusive bounds
  and the crossed ends, the last-member-deletes-the-key rule
  with its watch event, WRONGTYPE on a string key at the wire
  and in the store, bad bounds rejected, the TTL deadline
  surviving a partial removal, read-your-writes through a
  Session, a pipelined zremrangebylex, the CLI printing the
  count, and a restart keeping the set.
  Since v0.103.0 the surface has it: `zrandmember key [count
  [WITHSCORES]]` (`zrandmember` on the CLI, or the `zrandmember`
  client op on the wire) draws random member(s) of the sorted
  set at a key — Redis ZRANDMEMBER. With no count it answers
  one member, None when the key does not exist or the set is
  empty; with a count it answers a list — a positive count
  draws distinct members, at most the size of the set, so a
  count larger than the set returns every member once, a
  negative count draws with replacement, so a member may appear
  more than once, and 0 draws []. With WITHSCORES each drawn
  member rides along with its score as a [member, score] pair,
  like zrange's WITHSCORES, and withscores needs a count, like
  Redis. The draw is a pure read through the same ReadIndex
  path as a get, so it is exactly as linearizable — a session
  draw after its own write draws from the members that write
  added — and a plain string value is a client error, not a
  member. `tests/test_sorted_set.py` proves it: the single draw
  and the distinct / with-replacement counts with the
  larger-than-the-set and zero cases, the WITHSCORES pairs, the
  missing key and WRONGTYPE on a string key at the wire and in
  the store, bad counts and withscores without a count rejected,
  read-your-writes through a Session, and the CLI printing one
  member bare, the drawn members as JSON, and the pairs. The
  honest limit is the draw itself: it happens at serve time off
  the applied state, so two identical calls may answer different
  members, exactly as in Redis — the randomness lives in the
  read, not in the log, so no entry is appended and replicas
  never diverge, but a retry of the read is a new draw, not the
  first attempt's member.
  Since v0.104.0 the surface has it: `zscan key cursor [--match
  pattern] [--count n]` (`zscan` on the CLI, or the `zscan`
  client op on the wire) answers one page of the sorted set at a
  key — Redis ZSCAN — as [member, score] pairs in score order,
  score first, member name second, the same order zrange reads
  them in, and the next cursor to pass back, 0 when the scan is
  done. The cursor is an offset into the score-ordered member
  list: start at 0 and keep going until a reply answers 0.
  COUNT is how many members one call examines (a hint, like
  Redis's COUNT — default 10, at most 1000), MATCH a glob
  pattern — `*`, `?`, `[abc]` — applied to member names, so a
  selective MATCH can answer a page with no pairs at all and a
  cursor still to go. A missing key answers cursor 0 with an
  empty page, and a cursor past the end finishes the scan with
  (0, []). Both reads ride the same ReadIndex path as a get, so
  they are exactly as linearizable, and a plain string value is
  a client error, not a page. `Session.zscan_all` /
  `client.zscan_all` walk the pages in one call and answer every
  pair in score order, plus `pages`, how many RPCs the walk
  took. Like hscan it is a read, so it is not a pipeline op.
  `tests/test_sorted_set.py` proves it: the pages in score order
  with the cursor resuming exactly where the last page left off,
  the MATCH filter and the COUNT hint with an empty page and a
  cursor still to go, the missing key and the cursor past the
  end, WRONGTYPE on a string key at the wire and in the store,
  bad cursors, matches, and counts rejected, read-your-writes
  through a Session, the full walk with zscan_all, the CLI
  printing the cursor and the pairs as JSON, and a restart
  keeping the set. The honest limit is the same one hscan has:
  each page is linearizable on its own, but the scan as a whole
  is not a snapshot — a member written or deleted between pages
  can be missed, or appear in a later page if it sorts ahead of
  the cursor, like the keys scan.
  Since v0.105.0 the surface has it: `zunionstore dest key
  [key ...] [--weights w ...] [--aggregate SUM|MIN|MAX]` and
  `zinterstore` the same way (`zunionstore` / `zinterstore` on
  the CLI, or the `zunionstore` / `zinterstore` client ops on the
  wire) store the union / intersection of the sorted sets at the
  source keys at the destination — Redis ZUNIONSTORE /
  ZINTERSTORE — and answer with the number of members in the
  stored set. Every source contributes its members with their
  scores multiplied by its weight (1 when no WEIGHTS are given),
  and the scores of a member present in several sources combine
  by AGGREGATE — SUM by default, or MIN / MAX — where the
  aggregate runs over the sources that hold the member, not the
  ones that do not, so a member in one set keeps its (weighted)
  score there. A union keeps a member present in any source, an
  intersection only one present in every source, and a missing
  source counts as an empty set, so an intersection with one is
  empty. All sources are read before anything is written, so the
  destination may be one of its own sources. The destination is
  a fresh set of the result, like a bitop: any deadline it had is
  cleared, and when the result is empty the destination is
  deleted outright instead of storing an empty set — the reply
  carries `deleted` so the apply path fires a `del` watch event
  for it, while an empty result with no destination key to delete
  changes nothing and fires nothing, and a stored result fires a
  `set` event with the new blob value. A source holding a plain
  string fails with WRONGTYPE instead of writing, and a combined
  score that would not be finite fails with `overflow` — every
  score a sorted set stores is finite, like a zadd's — and both
  write nothing at all. The outcome is decided at apply time, at
  the entry's exact position in the log, so a retry with the same
  session id returns the first attempt's count instead of
  combining twice, and the ops ride the same write path as a
  `set` (group-commit batching, dedup, session watermark);
  `{"op": "zunionstore", "key": d, "keys": [k1, ...]}` /
  `{"op": "zinterstore", ...}` are pipeline ops too.
  `Session.zunionstore` / `Session.zinterstore`,
  `client.zunionstore` / `client.zinterstore`, and `zunionstore`
  / `zinterstore` on the CLI expose them.
  `tests/test_sorted_set.py` proves them: the union summing
  scores with a member in one set only and a missing source
  counting as empty, the weights and the MIN / MAX aggregates
  with the aggregate running over the sources that hold the
  member, the intersection keeping only the shared members with
  an empty result on a missing source, the empty result deleting
  the destination with its deadline, the destination as one of
  its own sources, WRONGTYPE on a string source at the wire and
  in the store with the destination untouched, the overflow
  failure on scores that would sum past finite, the destination's
  TTL deadline cleared by a store, bad keys, weights, and
  aggregates rejected, replication to every node, the watch
  events on leader and follower with a `set` on a store and a
  `del` on an empty result, dedup of a retry returning the first
  attempt's count without combining twice, surviving a restart
  keeping the stored set, session read-your-writes, pipelined zunionstore
  and zinterstore ops with a malformed one in position, and the
  CLI end to end. The honest limit is the same growth as xadd:
  the whole stored set is one blob, so a union of large sets
  rewrites the blob whole — there is no index over members.
  Since v0.106.0 the surface has it too: `zrangestore dest src
  min max [--by RANK|SCORE|LEX] [--rev] [--limit offset count]`
  and `zdiffstore dest key [key ...]` (`zrangestore` /
  `zdiffstore` on the CLI, or the `zrangestore` / `zdiffstore`
  client ops on the wire) store a range of one sorted set, and
  the difference of several, at the destination — Redis
  ZRANGESTORE / ZDIFFSTORE — and answer with the number of
  members in the stored set. A zrangestore keeps the members in
  the range with their scores exactly as they stood in the
  source: by rank (integer indexes, negative counting back from
  the end, clamped like a zrange), by score (numbers or Redis
  bound strings, like a zrangebyscore), or by lex (Redis bound
  strings, like a zrangebylex), with bounds left out meaning
  the whole range in that mode. REV reverses the order the range
  is taken in before LIMIT applies, so a LIMIT with REV takes
  the highest-scored members first — and unlike Redis, the
  bounds keep their low / high meaning with REV, so a flag that
  silently swapped them would be a trap; LIMIT counts into the
  selected members, a negative offset counting as 0 and a
  negative count meaning no cap, like a zrangebyscore LIMIT. A
  zdiffstore keeps a member of the first source only when no
  later source holds it, with its score from the first source
  exactly as it stood — there are no weights or aggregate to
  combine, unlike a zunionstore. A missing source counts as an
  empty set, so a zrangestore of one stores nothing and a
  zdiffstore against one keeps the first set whole, and the
  destination may be one of its own sources — every source is
  read before anything is written. The destination is a fresh
  set of the result, like a zunionstore: any deadline it had is
  cleared, and when the result is empty the destination is
  deleted outright instead of storing an empty set — the reply
  carries `deleted` so the apply path fires a `del` watch event
  for it, while an empty result with no destination key to
  delete changes nothing and fires nothing, and a stored result
  fires a `set` event with the new blob value. A source holding
  a plain string fails with WRONGTYPE instead of writing, and
  writes nothing at all. The outcome is decided at apply time,
  at the entry's exact position in the log, so a retry with the
  same session id returns the first attempt's count instead of
  storing twice, and the ops ride the same write path as a
  `set` (group-commit batching, dedup, session watermark);
  `{"op": "zrangestore", "key": d, "src": s, "by": "RANK",
  "min": 0, "max": -1}` / `{"op": "zdiffstore", "key": d,
  "keys": [k1, ...]}` are pipeline ops too.
  `Session.zrangestore` / `Session.zdiffstore`,
  `client.zrangestore` / `client.zdiffstore`, and `zrangestore`
  / `zdiffstore` on the CLI expose them.
  `tests/test_sorted_set.py` proves them: the rank range with
  negative indexes and clamping, the score range with exclusive
  bounds and the lex range with its bounds, REV with LIMIT
  taking the highest-scored members first, the defaults storing
  the whole set, the empty range deleting the destination with
  its deadline, the destination as its own source, WRONGTYPE on
  a string source at the wire and in the store with the
  destination untouched, bad bounds, modes, and limits
  rejected, the difference keeping only the members no later
  source holds with a missing source keeping the first set
  whole, replication to every node, the watch events on leader
  and follower with a `set` on a store and a `del` on an empty
  result, dedup of a retry returning the first attempt's count
  without storing twice, surviving a restart keeping the stored
  set, session read-your-writes, pipelined zrangestore and
  zdiffstore ops with a malformed one in position, and the CLI
  end to end. The honest limit is the same growth as a
  zunionstore: the whole stored set is one blob, so a stored
  range of a large set rewrites the blob whole — there is no
  index over members.
  Since v0.107.0 the surface has the read-only half too:
  `zdiff key [key ...] [--withscores]` (`zdiff` on the CLI, or
  the `zdiff` client op on the wire) answers the members of the
  first source held by no later source, with their scores from
  the first source exactly as they stood — Redis ZDIFF — in the
  same score order zrange reads members in, or the [member,
  score] pairs with `--withscores`. A missing source counts as
  an empty set, so a difference against one keeps the first set
  whole, and one source alone is the set itself. It is a pure
  read: no log entry, no state change, no watch event — it rides
  the same ReadIndex/lease path as a `get`, so the members
  reflect the committed state as of the read index it names,
  exactly as linearizable, a session read carries the same
  watermark a get would, and a stale zdiff is served from a
  follower lease exactly like a stale `get`. A source holding a
  plain string is a client error, not a list, and at most 1000
  source keys per call, the same cap as a zdiffstore.
  `Session.zdiff`, `client.zdiff`, and `zdiff` on the CLI
  expose it. `tests/test_sorted_set.py` proves it: the
  difference keeping only the members no later source holds
  with the scores from the first source, in score order, with
  and without WITHSCORES, a missing source keeping the first
  set whole, one source alone, an empty difference answering
  an empty list, WRONGTYPE on a string source at the wire and
  in the store, bad keys rejected, replication to every node,
  session read-your-writes, and the CLI end to end. The honest
  limit is the same growth as a zunionstore: the difference is
  computed from the whole blobs, so a difference over large
  sets reads the blobs whole — there is no index over members.
  Since v0.108.0 the sorted-set surface has Redis's unified
  range read too: `zrange key [start] [stop] [--byscore |
  --bylex] [--rev] [--limit offset count] [--withscores]`
  (`zrange` on the CLI, or the `zrange` client op on the wire
  with `by` RANK / SCORE / LEX — BYSCORE / BYLEX accepted —
  `rev`, `offset`, `count`) reads one sorted set by rank by
  default (indexes into score order, negative counting back
  from the end, clamped like a getrange), by score with
  BYSCORE (numbers or Redis bound strings, "(N" exclusive,
  like a zrangebyscore), or by lex with BYLEX (Redis lex bound
  strings, like a zrangebylex). REV reads in reverse —
  highest score first by rank or score, highest name first by
  lex — and, like Redis, swaps which bound is which for score
  and lex, so a REV score range rides (max, min) and a REV lex
  range ("+", "-") ends first, while a REV rank range indexes
  into the reversed order exactly like a zrevrange; that bound
  swap is deliberately unlike this store's zrangestore, whose
  min / max keep their low / high meaning under REV, because
  ZRANGE's start / stop are positional in Redis and the swap
  is the documented meaning of the command. LIMIT rides as
  offset / count counted into the selected members in the
  order they are read, so a REV LIMIT takes the highest
  first, a negative offset counts as 0 and a negative count
  means no cap — and LIMIT is only legal with BYSCORE or
  BYLEX, WITHSCORES only by rank or score, both like Redis,
  rejected as client errors rather than silently ignored.
  Bounds left out mean the whole range in the order read
  (rank 0..-1, score -inf..+inf, lex "-".."+", swapped under
  REV), a missing key answers an empty list in every mode,
  and a plain-string key is a client error, not a list. It is
  a pure read: no log entry, no state change, no watch event
  — it rides the same ReadIndex/lease path as a `get`, so the
  members reflect the committed state as of the read index it
  names, exactly as linearizable, a session read carries the
  same watermark a get would, and a stale unified zrange is
  served from a follower lease exactly like a stale `get`.
  `Session.zrange`, `client.zrange`, and `zrange` on the CLI
  expose it, and the older zrangebyscore / zrevrangebyscore /
  zrangebylex / zrevrangebylex / zrevrange spellings keep
  working unchanged — the unified form is one more spelling
  of the same reads, not a replacement. `tests/
  test_sorted_set.py` proves it: rank REV with WITHSCORES,
  BYSCORE with an exclusive bound and WITHSCORES, REV score
  bound order with LIMIT into the reversed order, BYLEX and
  REV BYLEX with LIMIT, omitted bounds, a missing key in every
  mode, WRONGTYPE on a string key at the wire and in the
  store, bad options rejected (a bad `by`, a non-bool REV,
  LIMIT by rank, WITHSCORES by lex, bad bounds and limits,
  checked before the lookup so they error on a missing key
  too), replication to every node, session read-your-writes,
  a stale follower-lease read, and the CLI end to end. The
  honest limit is the same growth as a zrangebyscore: the
  range is computed from the whole blob, so a range over a
  large set reads the blob whole — there is no index over
  members.
  Since v0.109.0 the sorted-set surface has the reverse rank
  and the score beside either rank: `zrevrank key member
  [--withscore]` (`zrevrank` on the CLI, or the `zrevrank`
  client op on the wire) answers the member's 0-based position
  in reverse score order — highest score first, ties broken by
  member name in reverse lexicographic order, so the
  highest-scored member ranks 0 and the two ranks of a member
  sum to the set size minus one — Redis ZREVRANK, None when the
  key or the member is missing, and `zrank key member
  --withscore` / `zrevrank key member --withscore` carry
  Redis's WITHSCORE option on either rank: the reply also
  carries the member's `score` beside its `rank`, so one read
  answers both, and a missing key or member answers both None,
  never a pair with a hole in it, like Redis answering nil.
  In the store the same option answers the [rank, score] pair
  itself (`store.zrank(k, m, withscore=True)`,
  `store.zrevrank(k, m, withscore=True)`), and without it both
  keep answering the bare rank, so every existing caller is
  unchanged. Both are pure reads: no log entry, no state
  change, no watch event — they ride the same ReadIndex/lease
  path as a `get`, so the rank and score reflect the committed
  state as of the read index the reply names, exactly as
  linearizable, a session read carries the same watermark a
  get would, and a stale zrevrank is served from a follower
  lease exactly like a stale `get`. A plain-string key is a
  client error, not a rank, and a non-bool withscore is one
  too, checked before the lookup so it errors on a missing key
  as well. `Session.zrank` / `Session.zrevrank`,
  `client.zrank` / `client.zrevrank`, and `zrank` / `zrevrank`
  on the CLI expose it; the CLI prints the bare rank (or
  `(nil)`) and, with `--withscore`, the [rank, score] pair as
  JSON. Like the other sorted-set reads they are not pipeline
  ops. `tests/test_sorted_set.py` proves it: the reverse order
  with lexicographic ties and the ranks summing to size - 1,
  WITHSCORE pairs in both directions at the wire, in the
  store, and on every node's state machine once replicated,
  the missing-key and missing-member answers with and without
  WITHSCORE, WRONGTYPE on a string key at the wire and in the
  store, bad members and bad withscore values rejected,
  session read-your-writes, a stale follower-lease read, and
  the CLI end to end. The honest limit is the same growth as
  a zrank: the rank is counted over the whole blob, so a rank
  in a large set reads the blob whole — there is no index over
  members.
  Since v0.110.0 the read-only half is complete:
  `zunion key [key ...] [--weights w ...] [--aggregate SUM|MIN|MAX]
  [--withscores]` and `zinter` the same way (`zunion` / `zinter`
  on the CLI, or the `zunion` / `zinter` client ops on the wire)
  answer the union / intersection of the sources without storing
  it — Redis ZUNION / ZINTER, the non-store counterparts of
  zunionstore / zinterstore, mirroring the read-only ZDIFF.
  Scores are multiplied by each source's weight (1 by default)
  and combined by AGGREGATE — SUM by default, or MIN / MAX,
  case-insensitive — exactly as the store forms combine: a union
  keeps a member present in any source, its aggregate running
  over the sources that hold it, an intersection only one present
  in every source. Members come back in score order, ties
  lexicographic, or as [member, score] pairs with WITHSCORES. A
  missing source counts as an empty set, so a union with one
  keeps the other sets whole and an intersection with one is
  empty; one source alone is itself, weighted. Both are pure
  reads: no log entry, no state change, no watch event — they
  ride the same ReadIndex/lease path as a `get`, so the members
  reflect the committed state as of the read index the reply
  names, exactly as linearizable, a session read carries the
  same watermark a get would, and a stale zunion is served from
  a follower lease exactly like a stale `get`. A plain-string
  source is a client error, not a list; bad keys (at most 1000
  sources, the same cap as a zunionstore), weights (one finite
  number per key), aggregate, or withscores are client errors
  checked before any source is looked up, and a combined score
  that would not be finite is an error, like a zunionstore
  overflow, never an infinity in the reply. `Session.zunion` /
  `Session.zinter`, `client.zunion` / `client.zinter`, and
  `zunion` / `zinter` on the CLI expose them; like the other
  sorted-set reads they are not pipeline ops.
  `tests/test_sorted_set.py` proves it: union and intersection
  with SUM / MIN / MAX, weights, and WITHSCORES in the store, at
  the wire, and on every node's state machine once replicated,
  the missing-source and single-source cases, WRONGTYPE on a
  string source at the wire and in the store, bad keys /
  weights / aggregate / withscores rejected, overflow rejected,
  session read-your-writes, a stale follower-lease read, and
  the CLI end to end. The honest limit is the same growth as a
  zunionstore: the combination is computed from the whole
  blobs, so a union over large sets reads the blobs whole —
  there is no index over members.
  Since v0.111.0 the counting counterpart is here too:
  `zintercard key [key ...] [--limit n]` (`zintercard` on the
  CLI, or the `zintercard` client op on the wire) answers how
  many members are present in every source — Redis ZINTERCARD
  — without returning them or combining any scores, so there
  are no weights or aggregate. A positive LIMIT caps the
  count: counting stops as soon as it reaches the limit and
  answers the limit, so an answer equal to the limit means
  "at least limit" while one below it is exact, and LIMIT 0
  (the default) means no limit, exactly as Redis. Counting
  walks the smallest source and probes the rest, so a small
  set against large ones stays cheap. A missing source counts
  as an empty set, so an intersection with one counts 0, and
  one source alone answers its own cardinality, capped by
  the limit. It is a pure read: no log entry, no state
  change, no watch event — it rides the same ReadIndex/lease
  path as a `get`, so the count reflects the committed state
  as of the read index the reply names, exactly as
  linearizable, a session read carries the same watermark a
  get would, and a stale zintercard is served from a follower
  lease exactly like a stale `get`. A plain-string source is
  a client error, not a count — every source is checked, even
  one after a missing source — and bad keys (at most 1000
  sources, the same cap as a zinter) or a bad limit (not an
  integer, a bool, or negative) are client errors checked
  before any source is looked up. `Session.zintercard`,
  `client.zintercard`, and `zintercard` on the CLI expose
  it; like the other sorted-set reads it is not a pipeline
  op. `tests/test_sorted_set.py` proves it: the count with
  LIMIT below, at, and above the true cardinality and LIMIT
  0, the missing-source and single-source cases, WRONGTYPE
  on a string source at the wire and in the store (including
  after a missing source), bad keys / limit rejected,
  replication to every node, session read-your-writes, a
  stale follower-lease read, and the CLI end to end. The
  honest limit is the same growth as a zinter: the sources
  are whole blobs, so a count over large sets reads the
  blobs whole before counting — the LIMIT early exit saves
  the probing, not the parsing, and there is no index over
  members.
  Since v0.112.0 the multi-key pop is here too: `zmpop key
  [key ...] [--where MIN|MAX] [--count n]` (`zmpop` on the
  CLI, or the `zmpop` client op on the wire) pops from the
  first non-empty sorted set among the keys — Redis ZMPOP.
  The keys are tried in the order given, missing ones are
  skipped, and the first key holding members pops up to
  `count` of them (default 1) — lowest first under MIN (the
  default), highest first under MAX, ties broken by member
  name exactly as a zpopmin / zpopmax breaks them — even
  when a later key holds a lower (or higher) score, and even
  when `count` asks for more than that first set holds: the
  pop never spills into the next key. The reply names the
  key it popped from, `[key, [[member, score], ...]]`, since
  the caller offered several, or is nil when every key is
  missing — a no-op that still commits its entry, like a
  zpopmin on a missing key. The first key that exists
  decides the type too: a plain string there fails with
  WRONGTYPE (`zmpop_failed`) and writes nothing, even when a
  later key holds a sorted set, while a plain string after
  the key popped from is never looked at. Popping the last
  member deletes that key outright, deadline and all, with
  `deleted` in the reply so the apply path fires a `del`
  watch event on it; a pop that leaves members behind keeps
  its TTL deadline and fires a `set` event, and one that
  pops nothing fires nothing. It rides the same write path
  as a zpopmin — one log entry deciding the key and the
  pairs at apply time, group-commit batching, dedup by
  session id so a retry returns the first attempt's key and
  pairs instead of popping twice, the reply's index
  advancing a session's watermark even on a WRONGTYPE
  failure — and it is a pipeline op too, `{"op": "zmpop",
  "keys": [...], "where": "MIN", "count": n}` (it names its
  candidate keys, so it carries no single `key`). Keys (1 to
  1000 strings, the same cap as a zunionstore), `where`
  (MIN / MAX, matched case-insensitively), and `count` (a
  positive integer) are client errors checked before the
  entry is logged. `Session.zmpop`, `client.zmpop`, and
  `zmpop` on the CLI expose it; the CLI prints the
  `[key, pairs]` reply as JSON, or `(nil)` when every key
  is missing. `tests/test_sorted_set.py` proves it: the
  first-non-empty rule with missing keys skipped and no
  spill into later keys, MIN and MAX order with a count past
  the set, the nil answer when every key is missing,
  WRONGTYPE at the first existing key (and a plain string
  after the popped key never looked at) at the wire and in
  the store, bad keys / where / count rejected, the
  last-member-deletes-the-key rule with its watch events,
  the TTL deadline surviving a pop, the dedup retry
  returning the first attempt's key and pairs, replication
  to every node, session read-your-writes, a pipelined
  zmpop, and the CLI end to end. The honest limit is the
  one the pop family already has, widened: the candidate
  sets are whole blobs, so finding the first non-empty one
  parses each existing candidate it examines whole — there
  is no index over members — and this is the non-blocking
  form only.
  Since v0.113.0 the blocking form is here too: `bzmpop
  timeout key [key ...] [--where MIN|MAX] [--count n]`
  (`Session.bzmpop(keys, timeout, where, count)`,
  `client.bzmpop(addr, keys, timeout, ...)`, `bzmpop` on the
  CLI) — Redis BZMPOP. When every key is missing/empty the
  leader waits up to `timeout` seconds (0 waits up to the 25s
  server cap, like a watch) for a member to land on any
  candidate key, watching every candidate at once — the stream
  blocking waits' pattern — then pops from the first
  non-empty key in order, exactly like a zmpop; the reply
  carries `bzmpop` ([key, pairs], or nil when the wait
  expired) plus `timed_out`. A plain string at the first
  existing key fails at once with WRONGTYPE
  (`bzmpop_failed`) instead of waiting, since a later key
  filling could never change that the first existing key
  decides. The timeout rides in the message, not the log
  entry — a wait instruction for this leader, not part of the
  deterministic apply — so the pop that finally logs is
  decided at apply time, deduped by session id (a retry
  returns the first attempt's result without waiting again),
  fires the same set/del watch event, and keeps/deletes the
  TTL deadline exactly like a zmpop. Bad keys, timeout
  (non-negative finite seconds), where, or count are client
  errors before any wait; it is not a pipeline op, since a
  blocking pop would stall the batch. `tests/test_bzmpop.py`
  proves it: the ready check, waiting for a member on the
  second key, timeout answering nil, immediate pop and
  WRONGTYPE not waiting, bad args, the dedup retry skipping
  the wait, and session/module/CLI end to end. The honest
  limits: timeout 0 is capped at 25s rather than forever (the
  transport socket dies at 30s), and a competing popper that
  logs between this wait waking and this pop's entry can take
  the member first, answering nil with `timed_out` false —
  the wait and the log append are not one atomic step.
  Since v0.114.0 the single-member blocking pops are here
  too: `bzpopmin timeout key [key ...]` and `bzpopmax
  timeout key [key ...]` (`Session.bzpopmin` /
  `Session.bzpopmax`, `client.bzpopmin` / `client.bzpopmax`,
  both on the CLI) — Redis BZPOPMIN / BZPOPMAX. Exactly one
  member pops, the lowest (or highest) of the first non-empty
  sorted set among the keys in order, and the reply is the
  flat `[key, member, score]` triple (or nil on expiry) plus
  `timed_out`, where a bzmpop answers `[key, pairs]`. They
  ride the same leader wait as a bzmpop — every candidate
  watched at once, a plain string at the first existing key
  failing at once with WRONGTYPE (`bzpopmin_failed` /
  `bzpopmax_failed`) instead of waiting, the timeout in the
  message rather than the log entry, the pop decided and
  deduped at apply time so a retry returns the first result
  without waiting again, the same set/del watch event and
  TTL keep/delete rule, and no pipeline form, since a
  blocking pop would stall the batch. Bad keys or timeout
  are client errors before any wait. `tests/test_bzpop.py`
  proves it: the ready check, waiting for a member on the
  second key and popping exactly one, timeout answering nil
  at both ends, immediate pop and WRONGTYPE not waiting, bad
  args, the dedup retry skipping the wait, and
  session/module/CLI end to end. The honest limits are the
  bzmpop ones: timeout 0 is capped at 25s rather than
  forever, and a competing popper that logs between this
  wait waking and this pop's entry can take the member
  first, answering nil with `timed_out` false.
  Since v0.115.0 the keyspace reads are here: `exists key
  [key ...]` (`Session.exists(keys)`, `client.exists(addr,
  keys)`, `exists` on the CLI) counts how many of the named
  keys exist — a key named twice counts twice, every value
  kind counts the same, and an empty string value is
  present — Redis EXISTS; and `type key` (`Session.type(key)`,
  `client.type(addr, key)`, `type` on the CLI) names the
  value's type — "none" for a missing key, else "string" /
  "hash" / "zset" / "stream", a geo set answering "zset"
  and a HyperLogLog "string" exactly as Redis TYPE answers
  for its own geo sets and HyperLogLogs. The reply fields
  are `exists` and `key_type` (`type` already names the
  frame kind in every reply). Both ride the same
  ReadIndex/lease path as a `get` — one leadership
  confirmation and one apply wait for the whole exists
  batch, like an mget — so they are exactly as
  linearizable, a session read carries the same watermark
  and advances it from `read_index`, and a stale read is
  served from a follower lease. Exists takes 1-1000 string
  keys, the mget cap; bad keys are client errors, and
  neither is a pipeline op, since the pipeline carries
  writes only. `tests/test_exists_type.py` proves it:
  every value kind at the store, duplicates counting per
  naming, last-field deletion and log-TTL expiry turning
  a key back to "none", bad args, follower redirect and
  stale follower-lease reads, and session/module/CLI end
  to end. The honest limits are Redis's own, kept: TYPE
  cannot tell a geo key from a plain sorted set or an
  HLL key from a plain string, and a plain string
  hand-built to a blob's exact shape reads as that blob's
  type — the same marker collision every WRONGTYPE check
  already has.
  Since v0.116.0 the keyspace write is here too: `rename key
  newkey` (`Session.rename(key, newkey)`,
  `client.rename(addr, key, newkey)`, `rename` on the CLI)
  moves a key's value — whatever kind it is — to a new name,
  overwriting `newkey` when it exists, and `renamenx key
  newkey` (`Session.renamenx`, `client.renamenx`, `renamenx`
  on the CLI) moves it only when `newkey` does not exist,
  answering `renamenx` 0 and touching neither key when it
  does — Redis RENAME / RENAMENX. The deadline moves with the
  value, log-entry and wall-clock alike, replacing whatever
  deadline the overwritten destination had, exactly as Redis
  carries the TTL across. A missing source is an error, not a
  no-op (`rename_failed` / `renamenx_failed`, reason
  `no_such_key`), and naming the source itself is a client
  error rejected before anything logs — Redis answers
  "source and destination objects are the same" there, it is
  not a successful no-op. The outcome is decided at apply
  time, at the entry's position in the log, so a retry with
  the same session id returns the first attempt's result
  instead of renaming whatever a later write put at the
  source, and a failed rename still committed its entry, so
  its index is a valid watermark. A rename that moves the key
  fires both watch halves at the entry's index — a `set` on
  the destination with the moved value, then a `del` on the
  source, in that order so a prefix watcher never sees the
  value nowhere — while a losing renamenx and a missing
  source fire nothing. Both are pipeline ops
  (`{"op": "rename", "key": k, "newkey": k2}`), validated
  client-side like every other. `tests/test_rename.py`
  proves it: move and overwrite, renamenx win/lose, missing
  source and same-name failures, a hash moving verbatim with
  its type, log and wall deadlines moving (and purging at
  the new name), replication, dedup retries of both a
  success and a failure, the watch pair, and
  session/module/pipeline/CLI end to end. The honest limit
  is the watch vocabulary: Redis fires `rename_from` /
  `rename_to` keyspace notifications, here the move is a
  `set` plus a `del`, so a watcher cannot tell a rename from
  a set-then-delete pair at the same index.
  Since v0.117.0 COPY, the non-destructive sibling, is here
  too: `copy key newkey [--replace]` (`Session.copy(key,
  newkey, replace=False)`, `client.copy(addr, key, newkey,
  replace=...)`, `copy` on the CLI) duplicates a key's value
  — whatever kind it is — under a new name and leaves the
  source exactly as it was, Redis COPY. Without REPLACE an
  existing destination answers `copy` 0 and touches neither
  key, like a losing renamenx; with it the destination is
  overwritten, value and deadline alike. A missing source
  also answers 0 — a no-op, unlike RENAME's error — and
  naming the source itself is a client error rejected before
  anything logs, Redis's "source and destination objects are
  the same". The source's deadline is copied with the value,
  log-entry and wall-clock alike, replacing whatever deadline
  an overwritten destination had, and the source keeps its
  own — so both copies purge at the same deadline. Every
  value kind rides in the store as an immutable string blob,
  so the copy can never alias state the source later mutates:
  an hset on either key rewrites only that key's blob. The
  outcome is decided at apply time, at the entry's position
  in the log, so a retry with the same session id returns the
  first attempt's result instead of copying whatever a later
  write put at the source, and a 0 copy still committed its
  entry, so its index is a valid watermark. A copy that lands
  fires one watch event — a `set` on the destination with the
  copied value at the entry's index — while a 0 copy fires
  nothing. It is a pipeline op (`{"op": "copy", "key": k,
  "newkey": k2, "replace": True}`), validated client-side
  like every other, `replace` a bare boolean. `tests/
  test_copy.py` proves it: copy and REPLACE win/lose, missing
  source answering 0, same-name and bad-args client errors, a
  hash copying verbatim and staying independent under later
  mutation, log and wall deadlines copying (and both copies
  purging), replication, dedup retries of both a 1 and a 0,
  the single watch event, and session/module/pipeline/CLI
  end to end. The honest limits: Redis COPY also takes a
  `DB destination-db` option, and this store has one keyspace
  and no logical databases, so there is nowhere else to copy
  to; and the watch vocabulary is the rename one — a `set`,
  so a watcher cannot tell a copy from a plain set of the
  same value at the same index.
  Since v0.118.0 DUMP / RESTORE, the portable sibling of
  COPY, is here: `dump key` (`Session.dump(key)`,
  `client.dump(addr, key)`, `dump` on the CLI) serializes the
  value at a key — whatever kind it is — into a payload a
  client can carry away, and `restore key ttl serialized
  [--replace]` (`Session.restore(key, serialized, ttl=0,
  replace=False)`, `client.restore(addr, key, serialized,
  ttl=..., replace=...)`, `restore` on the CLI) creates a key
  from such a payload, Redis DUMP / RESTORE. The payload is
  this store's own format, not Redis's RDB:
  `raftkv-dump-v1:<base64url of the value blob>:<first 16 hex
  of its SHA-256>`, the checksum the integrity gate Redis's
  payload gets from its CRC64 — a truncated or edited payload
  is a client error rejected before anything logs, never a
  silently different value (it is not a signature; anyone can
  mint a payload for a value they choose, exactly as anyone
  can set that value, and payloads do not cross between this
  store and Redis). A missing key dumps as nil; an empty
  string dumps like any other value. Dump rides the same
  ReadIndex/lease path as a `get` — one leadership
  confirmation and one apply wait, a session read carrying
  the same watermark and advancing it from `read_index`, a
  stale read served from a follower lease — so the payload
  names the value as of the read index it reports. The
  deadline does not ride in the payload, as Redis's does not;
  restore takes its own `ttl`, a count of log entries in
  this store's TTL units (Redis's milliseconds read as log
  entries): 0 leaves the key with no deadline, a positive
  count records the deadline that many entries past the
  restore's own, and either way any wall-clock deadline the
  overwritten key had is dropped, so a key holds at most one
  kind of TTL. An existing key without REPLACE fails with
  `restore_failed` / `busykey` (Redis's BUSYKEY) and is left
  untouched; with it the key is overwritten, value and
  deadline alike. The outcome is decided at apply time, at
  the entry's position in the log, so a retry with the same
  session id returns the first attempt's result — a busykey
  failure included — instead of restoring over whatever a
  later write put at the key, and a failed restore still
  committed its entry, so its index is a valid watermark. A
  restore that lands fires one watch event — a `set` on the
  key with the restored value at the entry's index — while a
  busykey failure fires nothing. Restore is a pipeline op
  (`{"op": "restore", "key": k, "serialized": p, "ttl": n,
  "replace": True}`), validated client-side like every
  other, payload checksum included; dump is not, since the
  pipeline carries writes only. `tests/test_dump_restore.py`
  proves it: round-trips of string, empty, unicode, and hash
  values (the hash restoring as a hash and mutating
  independently), missing-key nil, busykey and REPLACE,
  tampered and malformed payloads, log-TTL expiry and
  wall-deadline clearing, bad args logging nothing,
  replication, dedup retries of both a success and a
  busykey, the single watch event, follower redirect and
  stale follower-lease dump, and session/module/pipeline/CLI
  end to end. The honest limits: Redis RESTORE also takes
  ABSTTL, IDLETIME, and FREQ — there is no absolute-TTL
  spelling here (the ttl is always a log-entry count), and
  this store tracks neither idle time nor access frequency,
  so there is nothing for those to restore; and the watch
  vocabulary is COPY's — a `set`, so a watcher cannot tell a
  restore from a plain set of the same value at the same
  index.
  Since v0.119.0 SORT is here: `sort key [--by pattern]
  [--limit offset count] [--get pattern ...] [--desc]
  [--alpha]` (`Session.sort(key, by=..., limit=(offset,
  count), get=[...], desc=..., alpha=...)`,
  `client.sort(addr, key, ...)`, `sort` on the CLI printing
  the flat result as a JSON list) orders the members of the
  sorted set at a key, Redis SORT in its read-only form.
  By default members order numerically ascending by their
  own value — a non-numeric member is an error, Redis's
  "one or more scores can't be converted into double" —
  `--alpha` orders lexicographically, and `--desc`
  reverses either. `--by pattern` weights each member by
  an external key instead: `*` stands for the member, the
  substituted key's string value is the weight (a missing
  key, a non-string value, or a non-numeric value weighs
  0, or "" under ALPHA), `key->field` reads that field of
  the hash at the substituted key, and `--by nosort`
  answers in score order. `--limit` windows the ordered
  members (a negative count means all from the offset),
  and each `--get pattern` then expands every surviving
  member into one value per pattern — the same lookup,
  `#` the member itself, null where the lookup misses —
  as one flat list, like Redis; at most 1000 GET patterns,
  since each one multiplies the reply. A missing key sorts
  to an empty list and any other value kind is WRONGTYPE,
  a hash included, as in Redis; a geo set sorts by its
  members, as TYPE already calls it a zset. Ties break by
  member name, so the answer is a pure function of the
  state. It rides the same ReadIndex/lease path as a
  `get` — one leadership confirmation and one apply wait,
  a session read carrying the same watermark and advancing
  it from `read_index`, a stale read served from a
  follower lease — so the order and every BY/GET lookup
  reflect the committed state as of the read index it
  names, and bad options are client errors rejected
  before anything is served. It is not a pipeline op,
  since the pipeline carries writes only, and it fires no
  watch event, being a pure read. `tests/test_sort.py`
  proves it: numeric/ALPHA/DESC/nosort ordering and tie
  breaks, BY weights from string keys and hash fields with
  misses weighing 0, GET expansion with `#` and nulls,
  LIMIT windows, WRONGTYPE and non-numeric errors, geo
  members, bad args logging nothing, follower redirect
  and stale follower-lease reads, and
  session/module/pipeline/CLI end to end. The honest
  limits: there is no STORE — this store has no list type
  to store the result into — and no list or set type to
  sort, so the sortable collections are the sorted set
  and the geo set only; and BY/GET lookups read the same
  applied state, so a pattern naming a key another client
  is concurrently rewriting orders by whichever value the
  read index caught, exactly as Redis orders by whatever
  it reads.
  Since v0.120.0 TOUCH is here: `touch key [key ...]`
  (`Session.touch(keys)`, `client.touch(addr, keys)`, `touch`
  on the CLI) counts how many of the named keys exist — a key
  named twice counts twice, every value kind counts the same,
  and an empty string value is present — Redis TOUCH, the
  reply field `touch`. The design question was whether it is
  a write: in Redis TOUCH also updates each key's LRU clock
  so eviction treats it as recently used, but that clock is
  local eviction metadata — Redis marks the command readonly
  and never replicates it — and this store keeps no access
  metadata at all (no LRU/LFU clock, no eviction, no OBJECT
  IDLETIME/FREQ), so there is no clock for a touch to update
  and no replicated state a log entry would change. TOUCH is
  therefore a read here, honestly: it rides the same
  ReadIndex/lease path as a `get` — one leadership
  confirmation and one apply wait for the whole batch, like
  an exists — so the count is exactly as linearizable, a
  session read carries the same watermark and advances it
  from `read_index`, and a stale read is served from a
  follower lease. It takes 1-1000 string keys, the exists
  cap; bad keys are client errors, it moves no deadline and
  fires no watch event, and it is not a pipeline op, since
  the pipeline carries writes only. `tests/test_touch.py`
  proves it: every value kind at the store, duplicates
  counting per naming, no state or deadline change, log-TTL
  expiry, bad args, follower redirect and stale
  follower-lease reads, and session/module/CLI end to end.
  The honest limit is the missing clock itself: a client
  touching keys to keep them alive under eviction gets the
  count Redis would answer, but nothing here is kept alive,
  because nothing here evicts — if eviction or idle-time
  reporting ever lands, last-access tracking has to be
  designed first (a local clock, like Redis, or a log-index
  stamp, like this store's TTLs) and TOUCH revisited to feed
  it.
  Since v0.121.0 there is a list type: `lpush key element
  [element ...]` (`Session.lpush(key, elements)`,
  `client.lpush(addr, key, elements)`, `lpush` on the CLI, and
  a pipeline write op) prepends each element to the head in
  argument order — LPUSH k a b c leaves c, b, a — and answers
  the new length in the `lpush` field, Redis LPUSH; `lrange
  key start stop` (`Session.lrange(key, start, stop)`,
  `client.lrange(addr, key, start, stop)`, `lrange` on the
  CLI) reads the inclusive slice head-first in `elements`,
  negative indexes counting back from the tail, out-of-range
  bounds clamping and an empty range (or a missing key)
  answering an empty list, Redis LRANGE. A list rides in the
  keyspace as a marker-prefixed JSON blob, the same trick the
  hash uses, so snapshots, TTL expiry, copy/rename, and
  DUMP/RESTORE treat a list key like any other key, TYPE
  answers `list`, and EXISTS/TOUCH count it; a plain `get`
  returns the encoded blob, not an element, exactly as it
  does for a hash. LPUSH is a log write decided at apply
  time — a retry with the same session id returns the first
  attempt's length instead of pushing twice, a successful
  push fires a `set` watch event with the new blob and keeps
  the key's deadline like an hset, and a non-list key fails
  `lpush_failed`/`wrongtype` writing nothing; at most 1000
  elements per push, the hset cap. LRANGE rides the same
  ReadIndex/lease path as a `get` — one leadership
  confirmation and one apply wait, a session read carrying
  the same watermark and advancing it from `read_index`, a
  stale read served from a follower lease — a non-list key
  is a client error, bad bounds are rejected before anything
  is served, and it is not a pipeline op, since the pipeline
  carries writes only. `tests/test_list.py` proves it: push
  order and range normalization/clamping at the store,
  WRONGTYPE both ways, bad args, deadline kept across a push
  and log-TTL expiry, follower redirect and stale
  follower-lease reads, and session/module/pipeline/CLI end
  to end. The honest limits: this is the smallest list slice
  — no RPUSH/LPOP/RPOP/LLEN/LINDEX yet, no SORT STORE into a
  list yet (the type now exists for it), and every push
  re-encodes the whole JSON blob, so a push is O(list), fine
  at this scale and not a quicklist.
  Since v0.122.0 the list surface grows its other end:
  `rpush key element [element ...]` (`Session.rpush(key,
  elements)`, `client.rpush(addr, key, elements)`, `rpush` on
  the CLI, and a pipeline write op) appends each element to
  the tail in argument order — RPUSH k a b c leaves a, b, c —
  and answers the new length in the `rpush` field, Redis
  RPUSH, LPUSH mirrored: same 1000-element cap, same
  apply-time decision and dedup, same `set` watch event with
  the new blob, deadline kept, non-list key failing
  `rpush_failed`/`wrongtype` writing nothing. `lpop key
  [count]` (`Session.lpop(key, count=None)`,
  `client.lpop(addr, key, count=...)`, `lpop` on the CLI, and
  a pipeline write op) removes and returns the head element
  in the `lpop` field — None for a missing key — or, with a
  count (0 or more; a negative count is a client error
  rejected before anything logs), the list of up to that many
  head elements, head first, an empty list for a missing key
  or a count of 0: Redis LPOP's reply-type switch. Popping
  the last element deletes the key outright, deadlines and
  all, and fires a `del` watch event; a pop that leaves
  elements behind keeps the deadline and fires `set` with
  the new blob; a missing-key pop changes nothing, fires
  nothing, and still commits its entry, so its index is a
  valid watermark and a dedup retry returns the first
  attempt's element instead of popping the next one. `llen
  key` (`Session.llen(key)`, `client.llen(addr, key)`, `llen`
  on the CLI) counts the elements in the `llen` field, 0 for
  a missing key, Redis LLEN, riding the same ReadIndex/lease
  path as LRANGE — a non-list key is a client error, and it
  is not a pipeline op, since the pipeline carries writes
  only. The CLI's `--client-id`/`--request-id` dedup flags
  now actually wire through for `lpush` too (they were
  accepted but dropped), alongside `rpush` and `lpop`.
  `tests/test_list.py` proves it: tail order and LPUSH/RPUSH
  meeting in the middle, single/count/zero/over-count pops,
  last-element deletion taking the deadline with it,
  WRONGTYPE all three ways, bad args logging nothing,
  deadline kept across push and pop and log-TTL expiry, the
  watch set/set/del sequence with a missing-key pop firing
  nothing, a dedup retry returning the first popped element,
  stale follower-lease LLEN, and session/module/pipeline/CLI
  end to end. The honest limits are the encoding's, as
  before: every push and pop re-encodes the whole JSON blob,
  so both are O(list) — fine at this scale, not a quicklist —
  and there is still no RPOP/LINDEX/LREM or SORT STORE into a
  list yet.
  Since v0.123.0 the list surface is finished at both ends:
  `rpop key [count]` (`Session.rpop(key, count=None)`,
  `client.rpop(addr, key, count=...)`, `rpop` on the CLI with
  the `--client-id`/`--request-id` dedup flags, and a pipeline
  write op) is LPOP mirrored at the tail — it removes and
  returns the tail element in the `rpop` field, None for a
  missing key, or with a count (0 or more; a negative count is
  a client error rejected before anything logs) the list of up
  to that many tail elements, tail first, the order they pop,
  an empty list for a missing key or a count of 0. Popping the
  last element deletes the key outright, deadlines and all,
  and fires a `del` watch event; a pop that leaves elements
  behind keeps the deadline and fires `set`; a missing-key pop
  changes nothing, fires nothing, still commits, and a dedup
  retry returns the first attempt's element instead of popping
  the next one; a non-list key fails
  `rpop_failed`/`wrongtype` writing nothing. `lindex key index`
  (`Session.lindex(key, index)`, `client.lindex(addr, key,
  index)`, `lindex` on the CLI) reads one element in the
  `lindex` field — 0 the head, -1 the tail, negative indexes
  counting back from the tail, None for a missing key or an
  out-of-range index either way, Redis LINDEX — riding the
  same ReadIndex/lease path as LLEN, a non-list key or a
  non-integer index a client error, and not a pipeline op,
  since the pipeline carries writes only. `tests/test_list.py`
  proves it: head/tail/negative/out-of-range indexes,
  single/count/zero/over-count tail pops in pop order,
  empty-string elements, last-element deletion taking the
  deadline, WRONGTYPE both ways, bad args logging nothing,
  deadline kept and log-TTL expiry, the watch set/set/del
  sequence with a missing-key pop firing nothing, a dedup
  retry returning the first popped element, stale
  follower-lease LINDEX, and session/module/pipeline/CLI end
  to end. The honest limits are the encoding's, as before:
  every pop re-encodes the whole JSON blob, so it is O(list)
  — fine at this scale, not a quicklist — and there is still
  no LREM/LINSERT/LSET or SORT STORE into a list yet.
  Since v0.124.0 list mutation is rounded out: `lrem key
  count element` (`Session.lrem(key, count, element)`,
  `client.lrem(addr, key, count, element)`, `lrem` on the CLI
  with the dedup flags, and a pipeline write op) removes
  occurrences of the element — count > 0 up to that many
  scanning from the head, count < 0 up to that many from the
  tail, count 0 every occurrence, Redis LREM — and answers
  how many were removed in the `lrem` field, 0 for a missing
  key or no match (changing and firing nothing). Removing
  the last element deletes the key outright, deadlines and
  all, and fires `del`; a removal leaving elements keeps the
  deadline and fires `set`; a non-list key fails
  `lrem_failed`/`wrongtype`, and a dedup retry returns the
  first count instead of removing more. `lset key index
  element` (`Session.lset(key, index, element)`,
  `client.lset(addr, key, index, element)`, `lset` on the CLI
  printing OK, and a pipeline write op) replaces the element
  at the index — 0 the head, -1 the tail — answering `lset`
  1, keeping the deadline and firing `set` even when the new
  element equals the old; a missing key fails
  `lset_failed`/`no_such_key`, an out-of-range index either
  way `index_out_of_range`, a non-list key `wrongtype`, all
  writing nothing. Bad counts/indexes/elements are client
  errors rejected before anything logs.
  `tests/test_list.py` proves it: head/tail/all removal,
  no-match, empty-string elements, last-element deletion
  taking the deadline, LSET head/tail/out-of-range/missing,
  WRONGTYPE both ways, bad args, deadline kept and log-TTL
  expiry, the watch set/del sequence with a no-match removal
  firing nothing, a dedup retry returning the first count,
  and session/module/pipeline/CLI end to end. The honest
  limits are the encoding's, as before: every removal and
  replacement re-encodes the whole JSON blob, so both are
  O(list) — fine at this scale, not a quicklist — and there
  is still no LINSERT/LTRIM/LPOS or SORT STORE into a list
  yet.
  Since v0.125.0 `ltrim key start stop`
  (`Session.ltrim(key, start, stop)`,
  `client.ltrim(addr, key, start, stop)`, `ltrim` on the CLI
  printing OK with the dedup flags, and a pipeline write op)
  keeps only the inclusive start..stop slice — negative
  indexes count back from the tail and indexes past either
  end clamp, exactly as LRANGE normalizes them, Redis LTRIM
  — and answers the length left in the `ltrim` field (plus
  `removed`), 0 for a missing key, which is a no-op, or a
  range that keeps nothing. Trimming everything deletes the
  key outright, deadline and all, and fires `del`; a trim
  leaving elements keeps the deadline and fires `set`;
  keeping the whole list changes and fires nothing; a
  non-list key fails `ltrim_failed`/`wrongtype`, and a dedup
  retry returns the first length instead of trimming the
  already-trimmed list again. Bad start/stop values are
  client errors rejected before anything logs.
  `tests/test_list.py` proves it: inclusive/negative/clamped
  slices, keep-everything and missing-key no-ops, the three
  empty-range shapes deleting the key, empty-string
  elements, WRONGTYPE, bad args, deadline kept and log-TTL
  expiry, the watch set/del sequence with no-change trims
  firing nothing, a dedup retry returning the first length,
  and session/module/pipeline/CLI end to end. The honest
  limit is the encoding's, as before: every trim re-encodes
  the whole JSON blob, so it is O(list) — fine at this
  scale, not a quicklist — and there is still no
  LINSERT/LPOS or SORT STORE into a list yet.
  Since v0.126.0 `linsert key BEFORE|AFTER pivot element`
  (`Session.linsert(key, position, pivot, element)`,
  `client.linsert(addr, key, position, pivot, element)`,
  `linsert` on the CLI printing the length with the dedup
  flags, and a pipeline write op) inserts the element next
  to the first occurrence of the pivot — position matched
  case-insensitively and normalized to upper case before
  logging, Redis LINSERT — and answers the length after
  inserting in the `linsert` field, 0 for a missing key
  (a no-op that creates nothing) and -1 when the pivot is
  not in the list (also changing nothing). A successful
  insert keeps the deadline and fires `set`; the two
  no-ops fire nothing; a non-list key fails
  `linsert_failed`/`wrongtype`, and a dedup retry returns
  the first length instead of inserting a second copy.
  Bad positions/pivots/elements are client errors rejected
  before anything logs. `tests/test_list.py` proves it:
  before/after the first of repeated pivots, head insert,
  missing-key and absent-pivot no-ops, empty-string pivot
  and element, WRONGTYPE, bad args, deadline kept and
  log-TTL expiry, the watch set sequence with no-op
  inserts firing nothing, a dedup retry returning the
  first length, and session/module/pipeline/CLI end to
  end. The honest limit is the encoding's, as before:
  every insert re-encodes the whole JSON blob, so it is
  O(list) — fine at this scale, not a quicklist — and
  there is still no LPOS or SORT STORE into a list yet.
  Since v0.127.0 `lpos key element [--rank N] [--count N]
  [--maxlen N]` (`Session.lpos(key, element, rank=1,
  count=None, maxlen=0)`, `client.lpos(addr, key, element,
  rank=..., count=..., maxlen=...)`, `lpos` on the CLI
  printing the index, `(nil)`, or a JSON list in the count
  form) answers the position of an element in a list, Redis
  LPOS: without a count, the zero-based index of the
  rank-th match — 1 the first from the head, a negative rank
  searching from the tail — or None for a missing key or no
  match; with a count, a list of up to that many indexes in
  search order (0 for all of them, descending for a
  negative rank, as Redis answers), an empty list when
  nothing matches; `--maxlen` caps how many elements are
  compared, from the search end, 0 scanning the whole list.
  It is a pure read on the same ReadIndex/lease path as
  LINDEX — no log entry, no watch event, a stale query
  served from a follower lease — and not a pipeline op,
  since the pipeline carries writes only. A non-list key is
  a client error, as are a zero rank, a negative count or
  maxlen, and a non-string element. `tests/test_list.py`
  proves it: the Redis documentation example exactly
  (rank, negative rank, count, count 0, combined), maxlen
  from both ends, missing-key and no-match nil vs empty
  list, empty-string elements, WRONGTYPE, bad options, no
  watch event, stale follower-lease LPOS, and
  session/module/CLI end to end. The honest limit is the
  encoding's, as before: the search parses the whole JSON
  blob, so it is O(list) even when MAXLEN stops the
  comparisons early — fine at this scale, not a quicklist —
  and there is still no SORT STORE into a list yet.
  Since v0.128.0 SORT can store: `sort key [--by pattern]
  [--limit offset count] [--get pattern ...] [--desc]
  [--alpha] --store destination`
  (`Session.sort(key, ..., store=destination)`,
  `client.sort(addr, key, ..., store=destination)`, `sort
  --store` on the CLI printing the stored count with the
  `--client-id`/`--request-id` dedup flags, and a pipeline
  write op — a pipelined sort without a store is still
  rejected, since the pipeline carries writes only) is Redis
  SORT ... STORE: the same ordering the read form answers,
  landed at the destination as a list, answering how many
  elements were stored in the `sort` field (the
  GET-expanded count when patterns are given, a GET miss
  stored as an empty string, as Redis stores it). With a
  store destination the command stops being a read: it is a
  log write decided at apply time like a zrangestore, so a
  dedup retry returns the first attempt's count instead of
  storing again over a changed source, and the ordering is
  computed whole before anything is written, so the
  destination may be the source itself and BY/GET patterns
  naming the destination read it as it stood. The
  destination is a fresh set of the result — whatever kind
  it held is replaced and any deadline it had is cleared —
  and an empty result (a missing source, a LIMIT window
  past the end) deletes the destination outright instead
  of storing an empty list, firing a `del` watch event; a
  stored result fires `set` on the destination, and an
  empty result with nothing to delete fires nothing. A
  source of any other kind fails `sort_failed`/`wrongtype`
  and a non-numeric member under a numeric sort
  `sort_failed`/`not_a_number`, both committed entries
  writing nothing; bad options are client errors rejected
  before anything logs. `tests/test_sort.py` proves it:
  BY/GET/LIMIT/DESC stored results and counts, GET misses
  as empty strings, overwrite clearing the deadline,
  empty-result deletion both ways, destination-is-source,
  WRONGTYPE and non-numeric failures writing nothing, bad
  args, the watch set/set/del sequence with failed and
  no-change stores firing nothing, a dedup retry, and
  session/module/pipeline/CLI end to end. The honest
  limits: lists and sets are still not sortable (only the
  sorted set and the geo set are, as before — so the list
  SORT STORE produces cannot itself be sorted yet), and
  the stored list is the same JSON blob as every list
  here, re-encoded whole on every later push or pop.
  Since v0.129.0 SORT takes a list source too: `sort key`
  orders the elements of the list at the key exactly as it
  orders sorted-set members — numeric by element value by
  default (a non-numeric element the same
  `sort_failed`/`not_a_number` under STORE, a client error
  on the read form), `ALPHA`, `BY`/`GET` patterns, `LIMIT`,
  and `DESC` all unchanged — so the list SORT STORE produces
  can itself be sorted again, including in place with the
  destination naming the source. Duplicates are kept, as
  Redis keeps them, and `BY nosort` answers in list order
  (the source's own order, as score order is a sorted set's).
  No new plumbing: the read form rides the same
  ReadIndex/lease path and the STORE form the same log write,
  dedup, and watch events, since only the store's source-kind
  check widened. `tests/test_sort.py` proves it: numeric /
  alpha / desc ordering with duplicates kept, nosort in list
  order with desc/alpha ignored, BY/GET/LIMIT over elements,
  non-numeric failure writing nothing, STORE from a list and
  in-place re-sort of a stored list, an empty LIMIT window
  deleting the destination, and cluster read/session/
  pipeline/module/CLI end to end. The honest limits: sets
  are still not sortable (there is no set type here yet),
  and sorting parses the whole JSON blob, O(list) before the
  sort itself.
  Since v0.130.0 there is a set type: `sadd key member
  [member ...]` (`Session.sadd(key, members)`,
  `client.sadd(addr, key, members)`, `sadd` on the CLI with
  the dedup flags, and a pipeline write op) adds members and
  answers how many were not already present in the `sadd`
  field — a member repeated in one call counts once, adding
  only existing members answers 0 and changes nothing, Redis
  SADD — and `smembers key` (`Session.smembers(key)`,
  `client.smembers(addr, key)`, `smembers` on the CLI
  printing a JSON list) answers every member in the
  `members` field, sorted, an empty list for a missing key,
  Redis SMEMBERS. A set rides in the keyspace as a
  marker-prefixed JSON blob of sorted unique members, the
  same trick the list uses, so snapshots, TTL expiry,
  copy/rename, and DUMP/RESTORE treat a set key like any
  other key, TYPE answers `set`, EXISTS/TOUCH count it, and
  a plain `get` returns the encoded blob, exactly as for a
  hash or list. The stored order being sorted makes the
  encoding a pure function of the members — every replica
  computes the same bytes — and SMEMBERS deterministic,
  where Redis promises no order. SADD is a log write decided
  at apply time: a dedup retry returns the first attempt's
  count, a successful add keeps the key's deadline like an
  hset and fires a `set` watch event with the new blob, an
  add that added nothing fires nothing, and a non-set key
  fails `sadd_failed`/`wrongtype` writing nothing; at most
  1000 members per call, the lpush cap. SMEMBERS rides the
  same ReadIndex/lease path as LLEN — a non-set key is a
  client error, a stale query is served from a follower
  lease, and it is not a pipeline op. SORT now takes a set
  source too, read and STORE forms alike, with `BY nosort`
  answering in member-name order, and a set blob weighs as a
  miss in BY/GET lookups like every other non-string kind.
  `tests/test_set.py` proves it: add counts with repeats and
  empty-string members, no-new-member no-op, WRONGTYPE both
  ways against string and list, bad args logging nothing,
  deadline kept and log-TTL expiry, SORT numeric/alpha/
  nosort/STORE over a set, the watch sequence with no-op,
  failed, and dedup-retry adds firing nothing, stale
  follower-lease SMEMBERS, and session/module/pipeline/CLI
  end to end. The honest limits: this is the smallest set
  slice — no SREM/SCARD/SISMEMBER or set algebra yet — and
  every add re-encodes the whole JSON blob, O(set), fine at
  this scale and not a hash table.
  Since v0.131.0 the set surface grows removal and queries:
  `srem key member [member ...]` (`Session.srem(key, members)`,
  `client.srem(addr, key, members)`, `srem` on the CLI with the
  dedup flags, and a pipeline write op) removes members and
  answers how many were actually present in the `srem` field —
  a member repeated in one call counts once, an absent member
  or a missing key answers 0, Redis SREM — and removing the
  last member deletes the key outright, deadline and all, like
  an hdel. `scard key` answers the set's size in the `scard`
  field (0 for a missing key, Redis SCARD) and
  `sismember key member` answers 1/0 presence in the
  `sismember` field (Redis SISMEMBER), both through Session,
  module, and CLI forms on the same ReadIndex/lease path as
  SMEMBERS, and neither a pipeline op. SREM is a log write
  decided at apply time: a dedup retry returns the first
  attempt's count, a removal that removed something keeps the
  deadline while members remain and fires a `set` watch event
  with the new blob (a `del` when the key goes), a removal of
  nothing fires nothing, and a non-set key fails
  `srem_failed`/`wrongtype` writing nothing; at most 1000
  members per call, the sadd cap. `tests/test_set.py` proves
  it: remove counts with repeats and absent members, last-member
  deletion, WRONGTYPE on all three ops, bad args logging
  nothing, deadline kept and dropped with the key, the watch
  sequence with no-op, failed, and dedup-retry removes firing
  nothing, stale follower-lease SCARD, and session/module/
  pipeline/CLI end to end. The honest limits: no set algebra
  (SINTER/SUNION/SDIFF) or SPOP/SRANDMEMBER yet, and every
  removal re-encodes the whole JSON blob, O(set).
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: OBJECT IDLETIME/FREQ on top of
  last-access tracking designed for it (which TOUCH would then
  feed), or set algebra (SINTER/SUNION/SDIFF, then the STORE
  forms).
  Since v0.132.0 the set surface gains read-only algebra:
  `sinter key [key ...]`, `sunion key [key ...]`, and
  `sdiff key [key ...]` (`Session.sinter/sunion/sdiff(keys)`,
  `client.sinter/sunion/sdiff(addr, keys)`, and the same names
  on the CLI printing a JSON list) answer the members present
  in every source, in any source, or in the first source and
  no later one, in the `members` field, sorted — Redis
  SINTER/SUNION/SDIFF (Redis promises no order; sorted is the
  deterministic order a replica read needs, as SMEMBERS). A
  missing source counts as an empty set — an intersection
  with one is empty, a union ignores it, a difference against
  one keeps the first set whole — one source alone is the set
  itself for all three, and a non-set source is a client
  error wherever it sits. All three ride the same
  ReadIndex/lease path as SMEMBERS, take 1 to 1000 source
  keys, and are not pipeline ops. `tests/test_set.py` proves
  it: intersection/union/difference over two and three
  sources, single-source and repeated-source forms, missing
  sources, WRONGTYPE in every position, bad key lists,
  stale follower-lease SUNION, and session/module/CLI end to
  end with the pipeline rejection. The honest limits: no
  SINTERSTORE/SUNIONSTORE/SDIFFSTORE or SPOP/SRANDMEMBER yet,
  and every source blob is parsed whole, O(total members).
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: the set STORE forms
  (SINTERSTORE/SUNIONSTORE/SDIFFSTORE), SPOP/SRANDMEMBER, or
  OBJECT IDLETIME/FREQ on top of last-access tracking designed
  for it (which TOUCH would then feed).
  Since v0.133.0 the set algebra gains its STORE forms:
  `sinterstore dest key [key ...]`,
  `sunionstore dest key [key ...]`, and
  `sdiffstore dest key [key ...]`
  (`Session.sinterstore/sunionstore/sdiffstore(dest, keys)`,
  `client.sinterstore/sunionstore/sdiffstore(addr, dest, keys)`,
  the same names on the CLI with the dedup flags, and pipeline
  write ops) store the intersection / union / difference at
  the destination and answer how many members were stored in
  the op-named field — Redis SINTERSTORE/SUNIONSTORE/
  SDIFFSTORE. A missing source counts as an empty set, as in
  the read forms, the destination may be one of its own
  sources, and whatever kind the destination held is replaced
  with any deadline it had cleared, like a zdiffstore; an
  empty result deletes the destination outright instead of
  storing an empty set. Each is a log write decided at apply
  time: a dedup retry returns the first attempt's count, a
  store that stored members fires a `set` watch event with
  the new blob (a `del` when an empty result took the
  destination, nothing when there was no destination to
  delete), and a non-set source fails `<op>_failed`/
  `wrongtype` writing nothing; 1 to 1000 source keys, the
  read forms' cap. `tests/test_set.py` proves it: all three
  forms over two sources with missing and single sources,
  destination-as-source and destination-kind replacement,
  empty-result deletion and no-destination no-op, WRONGTYPE
  in every position, bad key lists, destination deadline
  cleared, the watch sequence with empty/failed/bad-arg/
  dedup-retry stores firing nothing, and session/module/
  pipeline/CLI end to end. The honest limits: no
  SPOP/SRANDMEMBER yet, and every source blob is parsed
  whole, O(total members).
  The roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: SPOP/SRANDMEMBER (randomness
  decided at apply time, like a zrandmember), or OBJECT
  IDLETIME/FREQ on top of last-access tracking designed for
  it (which TOUCH would then feed).
  Since v0.134.0 the set surface gains random draws:
  `spop key [count]` (`Session.spop(key, count)`,
  `client.spop(addr, key, count)`, `spop` on the CLI with the
  dedup flags, and a pipeline write op) removes and answers
  random member(s) in the `spop` field — one member with no
  count (None for a missing key), a list of up to `count`
  distinct members with one (a count of 0 pops nothing, a
  count past the size pops the whole set) — Redis SPOP, and
  `srandmember key [count]` (`Session.srandmember(key,
  count)`, `client.srandmember(addr, key, count)`,
  `srandmember` on the CLI) draws the same shapes without
  removing anything — a positive count distinct, a negative
  count with replacement, 0 empty — Redis SRANDMEMBER.
  SRANDMEMBER is a pure read on the same ReadIndex/lease path
  as SMEMBERS, drawn at serve time, so two identical calls may
  answer different members and it is not a pipeline op. SPOP
  removes, so its randomness has to reach the log: the leader
  fixes a random seed in the entry itself, and every replica's
  apply draws `random.Random(seed).sample` over the sorted
  members at that exact log position — a pure function of the
  state and the command, so all replicas pop the same members,
  a dedup retry returns the first attempt's members instead of
  popping more, and two concurrent pops can never name the
  same member the way leader-picked members from a stale
  applied state could. Popping the last member deletes the key
  outright, deadline and all, like an srem; a pop that leaves
  members keeps the deadline and fires a `set` watch event (a
  `del` when the key goes, nothing for a missing key or a
  count of 0), and a non-set key fails `spop_failed`/
  `wrongtype` writing nothing; a negative count is a client
  error and appends nothing. `tests/test_set.py` proves it:
  the same seed popping the same members on two stores, count
  forms with 0/oversize/missing, WRONGTYPE and bad count/seed,
  deadline kept and dropped with the key, SRANDMEMBER distinct/
  replacement/oversize draws removing nothing, the watch
  sequence with missing/count-0/failed/bad-arg/dedup-retry pops
  firing nothing, stale follower-lease SRANDMEMBER, and
  session/module/pipeline/CLI end to end. The honest limits:
  the seed rides in the log entry in the clear, so the draw is
  predictable to anyone who can read the log — fine for a
  portfolio store, not a lottery — and every pop re-encodes
  the whole JSON blob, O(set).
  Since v0.135.0 a member can move between sets:
  `smove source destination member` (`Session.smove(source,
  destination, member)`, `client.smove(addr, source,
  destination, member)`, `smove` on the CLI with the dedup
  flags, and a pipeline write op) answers 1 in the `smove`
  field when the member was in the source — and now is in the
  destination, created if it did not exist — and 0 when the
  source does not exist or does not hold the member, in which
  case nothing changes and the destination is not even
  created — Redis SMOVE. The checks run in Redis's order: a
  non-set source fails `smove_failed`/`wrongtype`, an absent
  member answers 0 without looking at the destination at all
  (so a non-set destination only fails when the member is
  actually there to move), and a non-set destination then
  fails writing nothing, the member staying in the source.
  Moving within one key is a successful no-op answering 1,
  unlike a rename. It is a log write decided at apply time,
  so a dedup retry returns the first attempt's 1 instead of
  moving a member a later write put back. Taking the
  source's last member deletes the source outright, deadline
  and all, like an srem; a source that keeps members keeps
  its deadline, as does a destination that already existed,
  like an sadd. A move fires both watch halves at the
  entry's index, destination first (a `set` with the new
  blob, but only when the destination actually gained the
  member — the reply's `added` flag — since already holding
  it changed nothing there), then the source (`del` when its
  last member went, else `set`), so a prefix watcher never
  sees the member nowhere; a 0, a same-key move, a failure,
  and a dedup retry fire nothing. `tests/test_set.py` proves
  it: move forms with destination creation, already-present
  member, absent member/missing source creating nothing,
  last-member source deletion, and same-key no-op, WRONGTYPE
  in both positions with Redis's check order, bad args
  logging nothing, both deadlines kept, the watch sequence
  destination-before-source, dedup retry after the member is
  put back, and session/module/pipeline/CLI end to end. The
  honest limit: both blobs are re-encoded whole, O(source +
  destination), like every set write here.
  Since v0.136.0 keys carry last-access metadata:
  `object idletime key` (`Session.object_idletime(key)`,
  `client.object_idletime(addr, key)`, `object idletime` on
  the CLI) answers whole seconds since the serving node
  last noted an access, in the `idletime` field, and
  `object freq key` answers the LFU logarithmic counter in
  the `freq` field — Redis OBJECT IDLETIME/FREQ, both None
  (Redis's nil, `(nil)` on the CLI) for a missing key, a
  bad subcommand a client error. The tracking is local
  metadata, never replicated and never in a snapshot, like
  Redis's LRU/LFU clock: a node notes access for the keys
  of every write it applies (created, updated, or looked
  up by a losing conditional), for GET/MGET and TOUCH
  reads it serves — TOUCH feeds the clock now, as the
  v0.120.0 section anticipated — and a rename carries the
  metadata to the new name, while a delete or expiry drops
  it with the key and a snapshot install restamps every
  key, the way a Redis restart resets its clock. The
  counter follows Redis's LFU: 5 at creation, rising with
  probability 1/((counter-5)*10+1) per access, decaying
  one per idle minute, capped at 255. The query itself
  notes no access, and it rides the ReadIndex/lease path
  like a `get`, so existence is measured at the read index
  the reply names while the clock is the serving node's —
  a stale follower read answers from that follower's
  clock, and nodes can honestly disagree, as Redis
  replicas do; it is not a pipeline op, since the pipeline
  carries writes only. `tests/test_object.py` proves it:
  missing/creation and query-is-not-an-access, every value
  kind, logarithmic growth and the 255 cap, per-minute
  decay, TOUCH and writes feeding the clock,
  delete/rename/expiry/snapshot-install handling, GET and
  TOUCH raising the counter and restarting idleness on a
  cluster, bad subcommands, stale follower-lease answers
  from the follower's own clock, and session/module/CLI
  end to end. The honest limits: both halves are tracked
  at once and both queries always answer, where Redis
  gates IDLETIME and FREQ on opposite eviction policies —
  this store has no maxmemory policy and still evicts
  nothing, so the counter is reporting metadata, not an
  eviction input; typed reads other than GET/MGET (HGET,
  LRANGE, ...) did not note access yet, so a key read only
  through them idled from its last write (closed in
  v0.138.0, below); and an overwrite
  keeps the counter where Redis's fresh object would
  restart it at 5.
  Since v0.137.0 OBJECT also answers ENCODING:
  `object encoding key` (`Session.object_encoding(key)`,
  `client.object_encoding(addr, key)`, `object encoding`
  on the CLI) answers the value's internal encoding name
  in the `encoding` field — Redis OBJECT ENCODING, None
  (Redis's nil, `(nil)` on the CLI) for a missing key, a
  bad subcommand still a client error. The names describe
  this store's actual representation, not Redis's: a
  plain string is `raw`, stored as itself with no
  int/embstr split (a numeric-looking string and a long
  one are the same Python string), each typed kind is
  its marker-prefixed JSON blob (`hash-json`,
  `list-json`, `set-json`, `zset-json`, `geo-json`,
  `stream-json`), and a HyperLogLog is `hll-registers`,
  the marker plus one latin-1 character per register.
  So ENCODING tells apart the two kinds TYPE deliberately
  merges — a geo set from a plain sorted set, an HLL
  from a plain string — while never claiming a listpack
  or skiplist this store does not have, and the name
  never changes with size, where Redis converts small
  collections to hashtables and the like, because the
  blob is re-encoded whole at every size. It rides the
  same ReadIndex/lease path as IDLETIME/FREQ, but the
  answer is a pure function of the applied value, so
  every node at the read index the reply names answers
  it the same, a stale follower lease included; the
  query notes no access, and it is not a pipeline op,
  since the pipeline carries writes only.
  `tests/test_object.py` proves it: missing key,
  every value kind's name (empty/numeric/long strings
  all `raw`), query-is-not-an-access, an overwrite
  re-encoding and a delete returning to nil, a
  hand-built non-string value refused, cluster answers
  for string and hash with the counter unmoved, a stale
  follower-lease answer, and session/module/CLI end to
  end. The honest limit: the names are this store's own,
  so a client expecting Redis's encoding vocabulary
  (listpack, hashtable, skiplist, int, embstr) will not
  find it — answering those names would describe a
  representation that is not here.
  Since v0.138.0 every served read notes access, not just
  GET/MGET and TOUCH: a typed read (HGET, LRANGE, ZRANGE,
  SMEMBERS, XLEN, STRLEN, GEODIST, XREAD, and the rest of
  the ReadIndex read forms) notes each key it names once
  in the serving node's local access metadata, like
  Redis's lookupKeyRead, so a key read only through its
  type's commands no longer idles from its last write and
  its OBJECT FREQ counter rises with typed reads exactly
  as it does with GET. Multi-key reads (SINTER, ZDIFF,
  XREAD, ...) note every named key, duplicates included,
  like MGET. The notouch queries still note nothing —
  OBJECT itself, TYPE, EXISTS, TTL, and the keyspace scan
  (enumerating keys is not reading each one) — and neither
  does a read that answers an error (a wrongtype HGET
  leaves the counter where it was) or a miss. Noting is
  once per served request: a blocking XREAD re-reads while
  it waits, and those re-reads are one logical read, not
  several accesses. A stale typed read notes on the
  follower that served it, not the leader, the same
  locality a stale GET already had. `tests/test_object.py`
  proves it: hash/list/set/zset/stream/string typed reads
  each raising a fresh key 5 to 6 and restarting idleness,
  a multi-key SINTER raising both sources, wrongtype and
  miss noting nothing, TYPE/EXISTS/TTL/scan noting
  nothing, and a stale follower HGET raising only the
  follower's counter. The honest limit: SORT notes its
  source key only — the BY/GET pattern target keys are
  looked up per member inside the store and are not named
  by the request, so they do not note.
  Since v0.139.0 OBJECT also answers REFCOUNT:
  `object refcount key` (`Session.object_refcount(key)`,
  `client.object_refcount(addr, key)`, `object refcount`
  on the CLI) answers the value's reference count in the
  `refcount` field — Redis OBJECT REFCOUNT, None (Redis's
  nil, `(nil)` on the CLI) for a missing key, a bad
  subcommand still a client error. For a present key it
  is always 1, and that is this store's actual ownership,
  not a placeholder: each key owns its value string
  outright, there is no shared-object pool and no
  shared-integer cache for a second reference to come
  from, a COPY duplicates the entry so each copy answers
  1 for itself (and deleting the source leaves the
  copy's count where it was), and two keys holding equal
  strings — a numeric-looking one included — are two
  objects that compare equal, not one object with two
  references. Redis answers more than 1 only for its
  shared objects; this store shares nothing, so it never
  does. It rides the same ReadIndex/lease path as the
  other OBJECT queries, and the answer is a pure function
  of the applied state, so every node at the read index
  the reply names answers it the same, a stale follower
  lease included; the query notes no access, and it is
  not a pipeline op, since the pipeline carries writes
  only. `tests/test_object.py` proves it: missing key,
  every value kind at 1 (empty and numeric strings
  included), equal-valued twins each at 1, COPY giving
  each copy its own 1 and a source delete leaving the
  copy at 1, query-is-not-an-access, a hand-built
  non-string value refused, cluster answers for string
  and hash with the counter unmoved, a stale
  follower-lease answer, and session/module/CLI end to
  end. The honest limit: the count can never rise, so it
  reports ownership, not sharing — a client looking for
  Redis's shared-integer signal will always read 1.
  Since v0.140.0 SORT notes its BY/GET pattern targets
  too, closing the v0.138.0 limit above: the target keys
  a sort actually looked up note access in the serving
  node's local metadata, so a weight or expansion key
  read only through SORT no longer idles from its last
  write and its OBJECT FREQ counter rises like a GET's.
  The store collects the consulted keys while ordering
  (`sort(..., accessed=...)` — collection only, the
  answer stays a pure function of the state) and the
  caller notes them once the sort has succeeded: the
  Raft read path for the read form, the apply wrapper
  for SORT ... STORE, so a stored sort notes its
  targets on every node that applies the entry, like
  any other write's keys, pipeline form included. BY
  consults every member, so its targets note even
  outside the LIMIT window; GET expands only the
  survivors, so a GET target past the window does not
  note. Each distinct target notes once per served
  request or STORE entry, however many duplicate
  members or duplicate patterns named it, and not
  again when it is the source or the STORE destination
  itself — one request, one access per key, where
  Redis's per-lookup clock update would count a large
  sort's repeated lookups of one key many times. A
  consulted key notes whether it supplied a value,
  missed a hash field, or held the wrong kind (a miss
  weight either way); a missing target, a missing
  source (no lookups happen), an errored sort, `GET #`,
  and `BY nosort` note nothing, and an empty STORE
  result still deletes the destination and drops its
  metadata even when a BY lookup read it first. A stale
  SORT read notes its targets on the follower that
  served it, not the leader, the same locality every
  served read has. `tests/test_object.py` proves it:
  duplicate members/patterns noting each target once
  (counted directly), BY-outside-LIMIT versus
  GET-inside-LIMIT, hash-field and wrong-kind targets,
  nosort/# consulting nothing, failed and
  missing-source sorts noting no target, the
  destination-as-target counted once and dropped when
  deleted, and cluster read/STORE/pipeline/stale-
  follower answers with fresh keys rising 5 to 6. The
  honest limit is the once-per-request rule itself: a
  key one huge sort consults ten thousand times and a
  key one small sort consults once gain the same single
  access, so FREQ measures sorts that touched the key,
  not lookups.
  Since v0.141.0 SORT_RO is here: `sort-ro key [--by pattern]
  [--limit offset count] [--get pattern ...] [--desc]
  [--alpha]` (`Session.sort_ro(key, ...)`,
  `client.sort_ro(addr, key, ...)`, `sort-ro` on the CLI
  printing the flat result as a JSON list, and
  `KVStore.sort_ro(...)` at the store) is Redis SORT_RO, the
  read-only SORT form. The ordering is SORT's exactly — list,
  set, sorted-set, and geo sources, numeric/ALPHA/DESC,
  BY weights and `nosort`, LIMIT windows, GET expansion with
  `#` and nulls, WRONGTYPE and non-numeric errors — and it
  rides the same ReadIndex/lease path as the SORT read form,
  session watermark, stale follower-lease reads, and access
  noting for the source and its BY/GET pattern targets
  (v0.140.0) included. What differs is the guarantee: there
  is no STORE to ask for. The Session, module, and store
  forms take no store parameter, the CLI has no `--store`
  flag, the `sort_ro` wire op refuses a `store` destination
  outright (`sort_ro is read-only: STORE is not allowed`)
  before anything is served or logged — whatever shape the
  destination took — and it is never a pipeline op, refused
  client-side with or without a destination, since the
  pipeline carries writes only. So a SORT_RO can never
  append a log entry, create, overwrite, or delete a
  destination, or fire a watch event; a hand-built log
  command naming `sort_ro` is an unknown op, since the read
  form never logs. That is the point Redis added it for: a
  caller (a read-only replica, an ACL-restricted user, a
  reporting job) can order a collection with a promise that
  no write happened, where plain SORT might have stored.
  The shared Session read helper also fixes the SORT read
  watermark comparison, which compared the read index to
  itself and so never carried a monotonic-read watermark
  past the write watermark. `tests/test_sort.py` proves it:
  store-level ordering/options/accessed collection with no
  store parameter and an unknown-op log command, cluster
  BY/GET/LIMIT/DESC reads logging nothing, STORE refused
  with the destination and watch untouched, wrongtype /
  non-numeric / bad-option errors, session read-your-writes,
  pipeline refusal beside a running op, fresh source and BY
  targets rising 5 to 6, follower redirect and stale
  follower-lease reads, and CLI end to end including
  `--store` rejected as an unknown flag. The honest limit:
  this store has no ACLs or read-only replica mode for
  SORT_RO to be the permitted spelling under — the
  guarantee is in the command itself, not in a permission
  system around it.
  Since v0.142.0 EXPIRETIME / PEXPIRETIME are here: `expiretime key`
  / `pexpiretime key` (`Session.expiretime(key)` /
  `Session.pexpiretime(key)`, `client.expiretime(addr, key)` /
  `client.pexpiretime(addr, key)`, both spellings on the CLI
  printing the bare answer, and `KVStore.expiretime(...)` /
  `KVStore.pexpiretime(...)` at the store) report when a key dies as
  an absolute Unix time — seconds / milliseconds, Redis EXPIRETIME /
  PEXPIRETIME: -2 the key does not exist, -1 it exists with no wall-
  clock deadline, otherwise its wall deadline (whole seconds,
  fraction dropped, for EXPIRETIME; rounded to the nearest
  millisecond for PEXPIRETIME, since the stored deadline is float
  seconds). They ride the same ReadIndex/lease path as `ttl` —
  session watermark, stale follower-lease reads included — note no
  access, are never pipeline ops, and never append a log entry; a
  hand-built log command naming either is an unknown op. The honest
  part is the second deadline kind: a key expiring by log position
  has no Unix time to report, and inventing one from the clock would
  promise a moment the log may reach much sooner or later, so it
  answers -1 for the wall side while the reply still names its purge
  index in `deadline`, beside `wall_deadline`, the exact wall
  deadline or None — the same dual reporting the TTL query does, so
  -1 here means "no wall-clock deadline", not Redis's "no expiry at
  all", and `deadline` is how a caller tells the two apart. Landing
  it also closed the one gap in the at-most-one-kind-of-TTL rule:
  `expire` set a log deadline without dropping a wall one (and
  `getex`'s log options and PERSIST did the same), so such a key
  died at whichever came first while each query reported only its
  own side; now setting either kind drops the other, and PERSIST
  clears whichever is recorded. `tests/test_expiretime.py` proves
  it: store-level -2/-1/deadline in both units, a log key answering
  -1 with its index, deadline-kind transitions (expire, expireat,
  plain set, getex options and PERSIST), expired/deleted keys at -2,
  unknown-op log commands, and cluster answers for wall (seconds and
  millisecond), log-entry, plain, and missing keys logging nothing
  and firing no watch event, no access noted, session read-your-
  writes for both kinds, pipeline refusal beside a running op,
  module forms, follower redirect and stale follower-lease reads,
  and CLI end to end. The honest limit: EXPIRETIME cannot name a
  log-entry key's death in Unix time at all — that is the price of a
  deadline every replica agrees on without a clock — so a caller
  that needs a wall moment must set a wall deadline. The roadmap is
  exhausted again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the next run —
  candidate: PTTL, the remaining wall-clock milliseconds, with the
  same honest dual reporting of the log-entry side.
  Since v0.143.0 PTTL is here: `pttl key` (`Session.pttl(key)`,
  `client.pttl(addr, key)`, `pttl` on the CLI printing the bare
  answer, and `KVStore.pttl(key, now)` at the store) reports how
  many more wall-clock milliseconds a key has left before it
  expires — Redis PTTL: -2 the key does not exist, -1 it exists
  with no wall-clock deadline, otherwise the milliseconds left
  (rounded to the nearest millisecond, since the stored deadline
  is float seconds, and never below zero — the purge runs before
  a read is served, so a live key never sits past its deadline).
  It rides the same ReadIndex/lease path as `ttl` — session
  watermark, stale follower-lease reads included — notes no
  access, is never a pipeline op, and never appends a log entry;
  a hand-built log command naming it is an unknown op. The honest
  part is the second deadline kind, exactly as EXPIRETIME has it:
  a key expiring by log position has no wall-clock duration to
  report, and inventing one from the clock would promise a
  moment the log may reach much sooner or later, so it answers -1
  for the wall side while the reply still names its purge index
  in `deadline`, beside `wall_deadline`, the exact wall deadline
  or None — the same dual reporting the TTL query does, so -1
  here means "no wall-clock deadline", not Redis's "no expiry at
  all", and `deadline` is how a caller tells the two apart.
  `tests/test_pttl.py` proves it: store-level -2/-1/milliseconds
  left with rounding and the zero clamp, a log key answering -1
  with its index, deadline-kind transitions (expire, expireat,
  plain set), expired/deleted keys at -2, an unknown-op log
  command, and cluster answers for wall, log-entry, plain, and
  missing keys logging nothing and firing no watch event, no
  access noted, session read-your-writes for both kinds, pipeline
  refusal beside a running op, the module form, follower redirect
  and stale follower-lease reads, and CLI end to end. The honest
  limit is the same clock as `setex`: the deadline is identical
  on every node, but the milliseconds left are measured against
  the serving node's own clock at the read index the reply names,
  so two nodes may report slightly different remainders for the
  same key — and a log-entry key has no remainder in milliseconds
  at all. The roadmap is exhausted again, so the next real thing
  is a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: PERSIST as its own
  command, clearing whichever deadline kind is recorded, with the
  same honest dual reporting of which kind went.
  Since v0.144.0 PERSIST is here: `persist key`
  (`Session.persist(key)`, `client.persist(addr, key)`,
  `persist` on the CLI printing the bare answer) removes a
  key's deadline — Redis PERSIST: 1 when a timeout was
  removed, 0 when the key does not exist or has no timeout,
  both no-ops rather than errors. Whichever kind is recorded
  is the one cleared — log-entry or wall-clock, a key holds
  at most one — the value is untouched, and the reply names
  what went: `deadline`, the cleared purge index, and
  `wall_deadline`, the cleared absolute Unix time, each None
  when that kind was not recorded, the same dual reporting
  the TTL queries do, so a caller can tell which expiry it
  cancelled. Unlike the queries before it, PERSIST is a
  write: it appends a log entry, carries a session request
  id (a retry returns the first attempt's 1 from the dedup
  table instead of the second clear's 0), advances the
  session watermark, and is a pipeline op; a pure expiry
  change fires no watch event, like an `expire`.
  `tests/test_persist.py` proves it: store-level clearing of
  both kinds with the cleared deadline named, the key
  surviving both purges afterwards, plain and missing keys
  at 0, a second persist at 0, clearing after a deadline-kind
  switch, and cluster answers for wall, log-entry, plain,
  and missing keys logging an entry and firing no watch
  event, session and pipeline forms beside a running op, the
  module form, follower redirect, and CLI end to end
  including the dedup retry. The honest limit: PERSIST
  cannot say how long the key would have lived beyond naming
  the deadline it removed — a log-entry index is exact, but
  the wall-clock time it stood for was never knowable. The
  roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: EXPIRE with the NX /
  XX / GT / LT condition flags Redis 7 added, decided at
  apply time against whichever deadline kind is recorded.
  Since v0.145.0 conditional expiry is here: `expire` /
  `expireat` / `pexpireat` take Redis 7's NX / XX / GT / LT
  flags (`nx=` / `xx=` / `gt=` / `lt=` on the session and
  module forms, `--nx` / `--xx` / `--gt` / `--lt` on the
  CLI, the bare flags on pipelined `expireat` / `pexpireat`
  ops), decided at apply time against whichever deadline
  kind is recorded at that point in the log: NX only with
  no deadline, XX only with one, GT / LT only strictly
  greater / less than the recorded one, a persistent key
  counting as infinite so GT never sets on it and LT always
  does, XX allowed with GT / LT, NX with nothing, GT and LT
  never together — invalid combinations are client errors
  appending nothing. A condition not met answers 0, deletes
  nothing even when the new deadline is already past, and
  names the recorded deadline in `deadline` /
  `wall_deadline`; a winning one switches deadline kind
  like an unconditional expire, and a past deadline deletes
  outright only when its condition is met.
  `tests/test_expire_flags.py` proves it: store-level NX / XX
  kind-blindness in both directions, strict GT / LT in both
  kinds (equal is neither), the infinite-TTL rule with XX
  combined, cross-kind GT / LT refusing both ways with the
  recorded deadline named, conditional past-deadline
  deletion, and cluster answers for session, pipeline,
  module, follower-redirect, dedup-retry, and CLI forms,
  invalid combinations appending nothing, and no watch
  event for a pure deadline change. The honest limit is the
  cross-kind comparison itself: a log index and a Unix time
  name no order, so GT / LT across kinds is never met
  rather than converted — a caller who wants to extend a
  wall deadline must say so in wall time. The roadmap is
  exhausted again, so the next real thing is a new roadmap
  item grounded in this project's purpose, proposed by the
  next run — candidate: PEXPIRE, the relative wall-clock
  millisecond expiry, leader-fixed like `setex` and carrying
  the same NX / XX / GT / LT conditions.
  Since v0.146.0 PEXPIRE is here: `pexpire key milliseconds`
  (`Session.pexpire(key, ms)`, `client.pexpire(addr, key,
  ms)`, `pexpire` on the CLI printing the bare answer) sets
  a relative wall-clock deadline on an existing key — Redis
  PEXPIRE: 1 when the key exists, 0 when it does not, the
  value untouched and any log-entry deadline dropped. The
  leader fixes the absolute deadline at log time (its clock
  plus the count, like a `setex`), so every replica applies
  the same deadline and a dedup retry returns the first
  attempt's deadline rather than re-fixing a later one; the
  NX / XX / GT / LT flags ride along and are decided at
  apply time like the rest of the family, and the count is
  capped at 1..1,000,000,000, the SET ... PX cap, a bad
  value appending nothing. `tests/test_pexpire.py` proves
  it: store-level deadline recording with the log kind
  dropped, a missing key at 0, no leader-fixed deadline
  raising, the wall purge taking the key, and the flags
  kind-blind with strict GT / LT, the infinite-TTL rule,
  and cross-kind refusal naming the recorded deadline; and
  cluster answers for the leader-fixed deadline read back
  through `ttl` / `pttl`, a short count actually killing
  the key, no watch event for the pure deadline change,
  bad counts and invalid flag combinations appending
  nothing, session and pipeline forms with malformed ops
  refused in position, the module form through a follower
  redirect, the dedup retry's identical deadline, and CLI
  end to end. The honest limit is the same clock as
  `setex`: the deadline is identical on every node, but
  each node enforces it against its own clock. The roadmap
  is exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose, proposed
  by the next run — candidate: PSETEX, the relative
  wall-clock millisecond set, leader-fixed like `setex`.
  Since v0.147.0 PSETEX is here: `psetex key value
  milliseconds` (`Session.psetex(key, value, ms)`,
  `client.psetex(addr, key, value, ms)`, `psetex` on the CLI
  printing OK) writes a key that dies a relative count of
  wall-clock milliseconds after the leader logs the entry —
  Redis PSETEX, the millisecond analogue of `setex`
  (argument order follows this repo's `setex key value
  seconds`). The leader fixes the absolute deadline at log
  time (its clock plus the count, like a `pexpire`), so
  every replica applies the same deadline and a dedup retry
  returns the first attempt's index with its deadline
  unchanged; any deadline the key had is replaced, the
  write fires a `set` watch event, and the count is capped
  at 1..1,000,000,000, the SET ... PX cap, a bad count or a
  missing value appending nothing. `tests/test_psetex.py`
  proves it: store-level deadline recording with the log
  kind dropped, no leader-fixed deadline raising, and the
  wall purge taking the key at the deadline; and cluster
  answers for the leader-fixed deadline read back through
  `ttl` / `pttl`, a short count actually killing the key,
  the `set` watch event, bad counts and a missing value
  appending nothing, session and pipeline forms with
  malformed ops refused in position, the module form
  through a follower redirect, the dedup retry's identical
  index and deadline, and CLI end to end. The honest limit
  is the same clock as `setex`: the deadline is identical
  on every node, but each node enforces it against its own
  clock. The roadmap is exhausted again, so the next real
  thing is a new roadmap item grounded in this project's
  purpose, proposed by the next run — candidate: MSETNX,
  the atomic multi-key set-if-none-exist, decided at apply
  time like a CAS.
  Since v0.148.0 MSETNX is here: `msetnx k1 v1 k2 v2 ...`
  (`Session.msetnx(pairs)`, `client.msetnx(addr, pairs)`,
  `msetnx` on the CLI printing 1 or 0) appends the whole
  batch as one log entry and decides at apply time, like a
  CAS: every pair is set and it answers 1, or one named key
  already exists, nothing is written, and it answers 0. A
  duplicate key inside one call does not block its own
  batch (the check runs before any write, as in Redis) and
  keeps its last value; a winning batch fires one `set`
  watch event per pair, a losing one fires nothing; a dedup
  retry returns the first attempt's result instead of
  re-deciding against keys it created; and there is no TTL,
  as in Redis — a `ttl_entries` field is refused rather
  than silently ignored. `tests/test_msetnx.py` proves it:
  store-level all-or-nothing with values, deadlines, and
  the sorted index untouched on a loss, and duplicate keys
  last-wins; and cluster answers for one-entry replication,
  a blocked batch writing nothing on any node, malformed
  batches and a TTL appending nothing, session and pipeline
  forms with malformed ops refused in position, the module
  form through a follower redirect, dedup retries of both a
  winning and a losing batch, and CLI end to end. The
  roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: LMPOP, the
  multi-key list pop, decided at apply time like a CAS.
  Since v0.149.0 LMPOP is here: `lmpop k1 k2 ...
  [--where LEFT|RIGHT] [--count n]`
  (`Session.lmpop(keys, where, count)`,
  `client.lmpop(addr, keys, where, count)`, `lmpop` on the
  CLI printing `[key, [element, ...]]` as JSON or `(nil)`)
  pops from the first non-empty list among the keys —
  missing keys skipped, head first under LEFT, tail first
  under RIGHT, at most `count` elements — decided at apply
  time like a CAS, so a dedup retry returns the first
  attempt's key and elements. A non-list at the first
  existing key fails WRONGTYPE writing nothing; popping the
  last element deletes that key with a `del` watch event, a
  pop leaving elements keeps its deadline and fires `set`.
  `tests/test_lmpop.py` proves it: store-level first-key
  selection in both directions, defaults, all-missing nil,
  wrongtype ordering, bad arguments raising, and deadline
  kept then taken on delete; and cluster answers for
  one-entry replication, watch events, malformed requests
  appending nothing, session and pipeline forms with
  malformed ops refused in position, the module form
  through a follower redirect, the dedup retry, and CLI end
  to end. The honest limit is that it never waits — no
  blocking form yet. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run — candidate:
  BLMPOP, the blocking multi-key list pop, mirroring
  `bzmpop`'s wait on the leader.
  Since v0.150.0 BLMPOP is here: `blmpop timeout k1 k2 ...
  [--where LEFT|RIGHT] [--count n]`
  (`Session.blmpop(keys, timeout, where, count)`,
  `client.blmpop(addr, keys, timeout, where, count)`,
  `blmpop` on the CLI printing `[key, [element, ...]]` as
  JSON or `(nil)`) waits on the leader — up to `timeout`
  seconds, 0 up to the 25s cap — for an element to land on
  any candidate key, then pops from the first non-empty
  list in order, head first under LEFT, tail first under
  RIGHT, at most `count` elements. The reply carries
  `blmpop` plus `timed_out`; a non-list at the first
  existing key fails WRONGTYPE at once instead of waiting;
  the timeout never enters the log entry, so the pop is
  decided at apply time and a dedup retry returns the
  first attempt's result without waiting again. It is not
  a pipeline op, like `bzmpop`. `tests/test_blmpop.py`
  proves it: store-level readiness (missing keys wait, a
  first-existing non-list submits at once) and apply in
  both directions with defaults, wrongtype, nil, delete
  on last element, and bad arguments raising; and cluster
  answers for blocking until a push lands, timeout nil
  with `timed_out`, immediate pop and wrongtype not
  waiting, malformed requests appending nothing, the
  dedup retry skipping the wait, session and module forms
  (the module through a follower redirect), pipeline
  rejection, and CLI end to end. The honest limit is the
  25s cap on a 0 timeout. The roadmap is exhausted again,
  so the next real thing is a new roadmap item grounded
  in this project's purpose, proposed by the next run —
  candidate: LMOVE, the atomic list-to-list move.
  Since v0.151.0 LMOVE is here: `lmove source destination
  [LEFT|RIGHT] [LEFT|RIGHT]`
  (`Session.lmove(source, destination, wherefrom, whereto)`,
  `client.lmove(addr, source, destination, wherefrom,
  whereto)`, `lmove` on the CLI printing the element or
  `(nil)`) atomically pops one element from the head
  (WHEREFROM LEFT, the default) or tail (RIGHT) of the
  source and pushes it onto the head (WHERETO LEFT, the
  default) or tail (RIGHT) of the destination, answering
  the element moved, or None when the source does not
  exist — in which case the destination is not even
  created and never looked at, so a non-list destination
  only fails WRONGTYPE when there is an element to move,
  writing nothing. Decided at apply time, so a dedup retry
  returns the first attempt's element; moving within one
  key rotates it (LEFT-to-LEFT changes nothing and fires
  nothing) and keeps its deadline, taking the source's
  last element deletes it with a `del` watch event after
  the destination's `set`, and a source keeping elements
  and an existing destination keep their deadlines.
  `tests/test_lmove.py` proves it: store-level all four
  directions with defaults and an empty-string element,
  missing-source nil with the destination uncreated and
  unexamined, wrongtype on both sides writing nothing, bad
  arguments raising, same-key rotations and deadline
  keeping (including a one-element list), and source /
  destination deadlines kept then taken on delete; and
  cluster answers for one-entry replication, watch events
  destination-first then source set/del, malformed
  requests appending nothing, session and pipeline forms
  with malformed ops refused in position, the module form
  through a follower redirect, the dedup retry, and CLI
  end to end. The honest limit is that it never waits —
  no blocking form yet. The roadmap is exhausted again, so
  the next real thing is a new roadmap item grounded in
  this project's purpose, proposed by the next run —
  candidate: BLMOVE, the blocking list-to-list move,
  mirroring `blmpop`'s wait on the leader.
  Since v0.152.0 BLMOVE is here: `blmove timeout source
  destination [LEFT|RIGHT] [LEFT|RIGHT]`
  (`Session.blmove(source, destination, timeout,
  wherefrom, whereto)`, `client.blmove(addr, source,
  destination, timeout, wherefrom, whereto)`, `blmove`
  on the CLI printing the element or `(nil)`) waits on
  the leader — up to `timeout` seconds, 0 up to the 25s
  cap — for an element to land on a missing/empty
  source, then moves it like an `lmove`: head or tail of
  the source onto head or tail of the destination,
  answering the element moved, or None when the wait
  expired, in which case the destination is not even
  created. The reply carries `blmove` plus `timed_out`;
  a non-list source fails WRONGTYPE at once instead of
  waiting, the destination is only examined once there
  is an element to move, and the timeout never enters
  the log entry, so the move is decided at apply time
  and a dedup retry returns the first attempt's element
  without waiting again. It is not a pipeline op, like
  `blmpop`. `tests/test_blmove.py` proves it:
  store-level readiness (missing source waits, a
  non-list source submits at once) and apply in both
  directions with defaults, missing-source nil with the
  destination uncreated and unexamined, wrongtype on
  both sides, same-key rotation and deadline keeping,
  delete on last element, an empty-string element, and
  bad arguments raising; and cluster answers for
  blocking until a push lands (watch destination-first
  then source), timeout nil with `timed_out` and no
  destination created, immediate move and wrongtype not
  waiting, malformed requests appending nothing, the
  dedup retry skipping the wait, session and module
  forms (the module through a follower redirect),
  pipeline rejection, and CLI end to end. The honest
  limit is the 25s cap on a 0 timeout. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: BLPOP / BRPOP,
  the blocking single-list pops, mirroring `blmpop`'s
  wait on the leader.
  Since v0.153.0 BLPOP / BRPOP are here: `blpop timeout
  key [key ...]` and `brpop timeout key [key ...]`
  (`Session.blpop(keys, timeout)` /
  `Session.brpop(keys, timeout)`,
  `client.blpop(addr, keys, timeout)` /
  `client.brpop(addr, keys, timeout)`, `blpop` / `brpop`
  on the CLI printing `[key, element]` as JSON or
  `(nil)`) wait on the leader — up to `timeout` seconds,
  0 up to the 25s cap — for an element to land on any
  candidate key, then pop one element from the first
  non-empty list in order, the head under BLPOP, the tail
  under BRPOP. The reply carries `blpop` / `brpop` plus
  `timed_out`; a non-list at the first existing key fails
  WRONGTYPE at once instead of waiting; the timeout never
  enters the log entry, so the pop is decided at apply
  time and a dedup retry returns the first attempt's
  result without waiting again. Neither is a pipeline op,
  like `blmpop`. `tests/test_blpop.py` proves it:
  store-level readiness (missing keys wait, a
  first-existing non-list submits at once) and apply in
  both directions, wrongtype, nil, delete on last
  element, deadline kept then taken, an empty-string
  element, and bad arguments raising; and cluster answers
  for blocking until a push lands, timeout nil with
  `timed_out`, immediate pop and wrongtype not waiting,
  malformed requests appending nothing, the dedup retry
  skipping the wait, session and module forms (the module
  through a follower redirect), pipeline rejection, and
  CLI end to end. The honest limit is the 25s cap on a 0
  timeout. The roadmap is exhausted again, so the next
  real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: WAIT, blocking until a write is acknowledged
  by a given number of replicas.
  Since v0.154.0 WAIT is here: `wait numreplicas timeout`
  (`Session.wait(numreplicas, timeout_ms)`,
  `client.wait(addr, numreplicas, timeout_ms)`, `wait` on
  the CLI printing the count) blocks on the leader — up to
  `timeout` milliseconds, 0 up to the 25s cap — until that
  many followers have acknowledged the target log index,
  Redis WAIT with Raft's `match_index` as the
  acknowledgement. The target is the session's last
  acknowledged write when a session names one (Redis's
  previous writes on this connection), else the leader's
  commit index at arrival, so a bare WAIT covers every
  write committed before it. The reply carries `wait`
  (followers at the target when it answered; the leader
  itself never counts, like Redis's master), `timed_out`,
  and the `index` / `term` waited on; `numreplicas` 0
  answers at once with the current count, and learners
  count, being replicas that hold the log even though
  they never vote. Nothing is appended — WAIT is a wait
  instruction for this leader, not a log entry, so it
  cannot move its own target — and it is not a pipeline
  op, like `blpop`. A committed write already has a
  majority, so WAIT only ever blocks for the followers
  past that majority: naming every follower is the "on
  every replica" guarantee commit alone does not give.
  `tests/test_wait.py` proves it: both followers acking
  with nothing logged, `numreplicas` 0 answering at
  once, a stopped follower timing out at count 1 and a
  blocked WAIT waking when it returns and acks,
  malformed requests appending nothing, and session,
  module (through a follower redirect), pipeline
  rejection, and CLI end to end — including asking for
  more replicas than exist, which times out answering
  the count there is. The honest limits are the 25s cap
  on a 0 timeout and the acknowledgement itself: a
  follower counts when the leader knows it holds the
  entry, which is what `match_index` proves — there is
  no separate fsync acknowledgement to wait on. The
  roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: WAITAOF, WAIT's
  fsync sibling.
  Since v0.155.0 WAITAOF is here: `waitaof numlocal
  numreplicas timeout` (`Session.waitaof(numlocal,
  numreplicas, timeout_ms)`, `client.waitaof(addr,
  numlocal, numreplicas, timeout_ms)`, `waitaof` on the
  CLI printing `[local, replicas]` as JSON) blocks on the
  leader — up to `timeout` milliseconds, 0 up to the 25s
  cap — until the target log index is fsynced on the
  leader (`numlocal` 1) and on that many followers, Redis
  WAITAOF with `log.jsonl` as the AOF. There is no
  appendonly-off mode to refuse `numlocal` for: the log is
  always fsynced before an append returns. The local leg
  reads a tracked `durable_index` (also in the status
  RPC), advanced only after an append's or a log
  rewrite's fsync, or by loading snapshot + log from disk
  at restart — never ahead of the disk; the replica leg
  counts followers whose `match_index` reaches the
  target, which proves their fsync too, since a follower
  appends and fsyncs before acking AppendEntries and
  fsyncs `snapshot.json` before acking an install.
  Target, redirect, and learners-count rules match WAIT:
  the session's last acknowledged write when a session
  names one, else the leader's commit index at arrival.
  The reply carries `waitaof` ([local, replicas],
  Redis's pair), `local` / `replicas`, `timed_out`, the
  `index` / `term` waited on, and the leader's
  `durable_index`; nothing is appended and it is not a
  pipeline op, like `wait`. Since appends fsync
  synchronously, a target at or below the leader's log
  end is already local-durable, so the local leg only
  ever blocks for a target past the log end — a watermark
  from a previous leader this one has not caught up to —
  and the real wait remains the followers past the commit
  majority, now with the fsync guarantee named.
  `tests/test_waitaof.py` proves it: [1, 2] with nothing
  logged and `durable_index` at the log end in the reply
  and status, 0 0 answering at once, a stopped follower
  timing out at [1, 1] and a blocked WAITAOF waking when
  it returns and fsyncs, the local leg timing out [0, 0]
  on a future target, answering at once under numlocal
  0, and waking when the next append fsyncs past it,
  malformed requests appending nothing, and session,
  module (through a follower redirect), pipeline
  rejection, and CLI end to end — including asking for
  more replicas than exist. The honest limits are the
  25s cap on a 0 timeout and the synchronous fsync
  itself: WAITAOF can never observe a local write that
  is appended but not yet fsynced, because no such state
  is ever exposed. The roadmap is exhausted again, so
  the next real thing is a new roadmap item grounded in
  this project's purpose, proposed by the next run —
  candidate: INFO, a Redis-shaped server/cluster info
  reply over the status fields.
  Since v0.156.0 INFO is here: `info [section ...]`
  (`Session.info(sections)`, `client.info(addr, sections)`,
  `info` on the CLI printing the text form) answers
  node-locally, like Redis — any node reports itself and
  never redirects, so a follower says `role:slave` with its
  own commit index and its leader's address, and even a
  removed node answers, with `removed:1`. Five sections,
  the ones this store can fill honestly: server (version,
  node id, Raft role, port, pid, uptime), replication
  (Redis's master/slave spelling, connected slaves, term,
  commit/applied/log indexes, one `slaveN` line per peer
  with `match_index` and lag in log entries), persistence
  (`aof_enabled:1` — the log is always fsynced —
  `durable_index`, log length, snapshot index/term, group
  commit batches/entries/fsyncs/largest batch), keyspace
  (`db0:keys=N,expires=M`, wall-expired keys purged first
  so the count is what a read would see), and cluster
  (size, learners, membership phase, removed). No
  clients/memory/cpu/stats sections: nothing tracks those
  honestly yet, and an invented number is worse than a
  missing section. Section names are case-insensitive,
  `all` / `default` mean every section, and an unknown
  name matches nothing — INFO of only unknown sections
  answers empty, as in Redis. The reply carries `info`
  (the Redis text form: `# Server` headers, `key:value`
  lines, CRLF) plus `sections`, the same fields
  structured, so a program never parses the text. Nothing
  is appended, no leadership is confirmed — it is a local
  snapshot and can lag the leader — and it is not a
  pipeline op, since the pipeline carries writes only.
  `tests/test_info.py` proves it: the leader reporting all
  five sections with both followers at lag 0 and nothing
  logged, a follower reporting itself with no redirect,
  section filtering (case, order, duplicates, all/default,
  unknown empty, unknown mixed with known), malformed
  requests appending nothing, and session, module (against
  a follower), pipeline rejection, and CLI end to end.
  The honest limit is the missing sections above. The
  roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: ROLE, Redis's
  compact master/slave + replication-offset reply.
  Since v0.157.0 ROLE is here: `role` (`Session.role()`,
  `client.role(addr)`, `role` on the CLI printing the reply
  as JSON) is Redis's compact replication reply, the
  one-line sibling of INFO's replication section, answered
  node-locally like INFO — any node reports itself and
  never redirects, and even a removed node answers. The
  reply carries `role` in Redis's shape with log indexes
  as the replication offsets (entries, not bytes — the
  honest unit here): a leader answers `["master",
  last_log_index, [[host, port, match_index], ...]]`, one
  replica triple per peer in sorted peer order, learners
  included as in INFO and WAIT since they hold the log,
  the port an integer; any other node answers `["slave",
  leader_host, leader_port, state, last_log_index]`,
  state `"connected"` with a known leader. Redis has no
  candidate, so a candidate — and a follower that knows
  no leader, or a removed node — answers slave with `""`
  / 0 and state `"connect"`, Redis's needs-to-connect
  state, while `raft_role` alongside carries the true
  Raft role so the candidate case is never hidden; the
  reply also carries `node_id`, `term`, `leader_id`,
  `commit_index`, `last_applied`, and `removed`. There
  is no sentinel form: nothing here monitors masters the
  way Sentinel does. Nothing is appended, no leadership
  is confirmed — a local snapshot that can lag the
  leader — and it is not a pipeline op, since the
  pipeline carries writes only. `tests/test_role.py`
  proves it: the leader's master shape with both
  replicas caught up to its offset and nothing logged, a
  follower's slave shape naming the leader with no
  redirect, the no-leader and candidate connect answers,
  a single-node master with no replicas, and session,
  module (against a follower), pipeline rejection, and
  CLI end to end. The honest limits are the offsets
  being log entries rather than Redis's byte offsets,
  and the slave spelling covering candidates. The
  roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: PING / ECHO,
  Redis's connection-liveness replies.
  Since v0.158.0 PING / ECHO are here: `ping [message]`
  and `echo message` (`Session.ping(message=None)` /
  `Session.echo(message)`, `client.ping(addr, message)` /
  `client.echo(addr, message)`, `ping [message]` /
  `echo message` on the CLI) are Redis's
  connection-liveness replies, answered node-locally like
  INFO and ROLE — any node answers for itself and never
  redirects, and even a removed or candidate node answers,
  because the point is proving that node's process is up.
  `ping` with no message answers `"PONG"`; `ping message`
  and `echo message` answer the message back verbatim, an
  empty string included. ECHO requires its message, as in
  Redis, and a non-string message is a client error,
  answered locally by the client forms and appending
  nothing either way. The reply carries the answer under
  `ping` / `echo` plus `node_id`, `raft_role`, `term`,
  `leader_id`, and `removed`, so pinging around a cluster
  tells you who answered. Nothing is appended, no
  leadership is confirmed, no watermark moves, and neither
  is a pipeline op, since the pipeline carries writes
  only. `tests/test_ping_echo.py` proves it: the leader's
  PONG / message / echo answers with nothing logged, a
  follower answering itself with no redirect, malformed
  requests appending nothing, unstarted and candidate
  nodes answering, and session, module (against a
  follower), pipeline rejection, and CLI end to end. The
  honest limit is what a PONG means: that node is up, not
  that it leads, can commit, or is caught up — ROLE / INFO
  report state and WAIT reports durability. The roadmap is
  exhausted again, so the next real thing is a new roadmap
  item grounded in this project's purpose, proposed by the
  next run — candidate: TIME, Redis's server-clock reply.
  Since v0.159.0 TIME is here: `time` (`Session.time()`,
  `client.time(addr)`, `time` on the CLI printing the pair
  as JSON) is Redis's server-clock reply, answered
  node-locally like INFO, ROLE, and PING / ECHO — any node
  answers with its own wall clock and never redirects, and
  even a removed or candidate node answers, because the
  point is reading that node's clock, e.g. to spot skew
  between replicas before trusting a wall-clock deadline
  (EXPIREAT / SET EXAT) one of them fixed. The reply
  carries `time` in Redis's shape, `[unix seconds,
  microseconds]`, both integers here (Redis sends bulk
  strings; this wire is JSON), derived from a single
  `time.time_ns()` snapshot so the pair can never straddle
  a second boundary inconsistently, plus `node_id`,
  `raft_role`, `term`, `leader_id`, and `removed`, so
  sweeping a cluster tells you whose clock each answer is.
  TIME takes no arguments, as in Redis; an extra field is
  a client error appending nothing. Nothing is appended,
  no leadership is confirmed, no watermark moves, and it
  is not a pipeline op, since the pipeline carries writes
  only. `tests/test_time.py` proves it: the leader's
  fresh, non-decreasing clock pair with nothing logged, a
  follower answering itself with no redirect, arguments
  rejected, unstarted and candidate nodes answering, and
  session, module (against a follower), pipeline
  rejection, and CLI end to end. The honest limit is what
  the answer is: that node's clock, faithfully reported
  even when skewed — TIME exposes skew, it does not
  correct it, and it says nothing about commit or
  replication. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: LASTSAVE, Redis's last-successful-snapshot
  timestamp.
  Since v0.160.0 LASTSAVE is here: `lastsave`
  (`Session.lastsave()`, `client.lastsave(addr)`, `lastsave`
  on the CLI printing the timestamp as JSON) is Redis's
  last-successful-snapshot timestamp, answered node-locally
  like INFO, ROLE, PING / ECHO, and TIME — any node answers
  for its own `snapshot.json` and never redirects, and even
  a removed or candidate node answers, because each replica
  compacts on its own schedule and the point is reading
  that node's snapshot age. The reply carries `lastsave` in
  Unix seconds — stamped only after the snapshot write's
  atomic replace lands, so a failed write never moves it,
  covering both local compaction and an installed snapshot,
  and seeded from the file's mtime on restart so a node
  reports the snapshot it resumed from — or null when the
  node has never written a snapshot, where Redis would
  report its start time: a save that never happened is not
  fabricated here. `snapshot_index` / `snapshot_term` say
  what the snapshot covers and `durable_index` rides along
  for the honest context, plus `node_id`, `raft_role`,
  `term`, `leader_id`, and `removed`. INFO's persistence
  section carries the same stamp as `rdb_last_save_time`
  (0 there means never) and `rdb_changes_since_last_save`,
  the applied entries the snapshot does not cover yet.
  LASTSAVE takes no arguments, as in Redis; an extra field
  is a client error appending nothing. Nothing is appended,
  no snapshot is triggered, no leadership is confirmed, no
  watermark moves, and it is not a pipeline op, since the
  pipeline carries writes only. `tests/test_lastsave.py`
  proves it: no snapshot yet answering null on leader and
  follower with the write still durable in the log, a fresh
  per-node stamp matching the snapshot file's mtime once
  compaction lands, INFO agreeing, a restart seeding the
  same stamp from disk, a failed snapshot write never
  stamping, arguments rejected, and session, module
  (against a follower), pipeline rejection, and CLI end to
  end. The honest limit is what the timestamp means:
  compaction freshness, not write durability — writes after
  the snapshot sit in the fsynced `log.jsonl` (see
  WAITAOF), so an old or null LASTSAVE is lag, not data at
  risk. The roadmap is exhausted again, so the next real
  thing is a new roadmap item grounded in this project's
  purpose, proposed by the next run — candidate: BGSAVE,
  forcing a snapshot compaction on demand.
  Since v0.161.0 BGSAVE is here: `bgsave`
  (`Session.bgsave()`, `client.bgsave(addr)`, `bgsave` on
  the CLI) is Redis's background snapshot, forcing a
  snapshot compaction of the answering node's applied
  state on demand instead of waiting for the threshold.
  Node-local like INFO, ROLE, PING / ECHO, TIME, and
  LASTSAVE: any node snapshots its own `snapshot.json`
  and never redirects, and even a removed or candidate
  node answers, because each replica compacts its own
  disk — BGSAVE on a follower says nothing about the
  leader's snapshot. The reply is Redis's
  `"Background saving started"` (plus the pre-save
  `snapshot_index`, `last_applied`, `durable_index`,
  `node_id`, `raft_role`, `term`, `leader_id`, and
  `removed`) and returns before the write lands; a
  background thread takes the node lock and compacts
  whatever is applied when it gets it, which can include
  writes applied after the request arrived. With nothing
  new to compact it still rewrites `snapshot.json` at the
  same index, like Redis rewriting the RDB. Completion
  is observed through LASTSAVE — the stamp moves only
  when the atomic replace lands — and INFO's persistence
  section, which now carries `rdb_bgsave_in_progress`,
  `rdb_last_bgsave_status` (`ok` / `err`, or `never`
  before any explicit BGSAVE since start; threshold
  compaction is not a BGSAVE and does not move it),
  `rdb_last_bgsave_time_sec`, and
  `rdb_current_bgsave_time_sec` (-1 when none applies).
  One at a time: a second BGSAVE while one runs is
  Redis's `"Background save already in progress"` error
  and starts nothing. A failed write leaves the previous
  snapshot, LASTSAVE, snapshot index, and log standing —
  compaction now rolls its in-memory index back if the
  snapshot file never lands — and reports `err` through
  INFO. BGSAVE takes no arguments here; Redis's
  `SCHEDULE` form is a client error, not silently
  ignored. Nothing is appended, no leadership is
  confirmed, no watermark moves, and it is not a
  pipeline op, since the pipeline carries writes only.
  `tests/test_bgsave.py` proves it: the leader compacting
  below the threshold with INFO / LASTSAVE agreeing and
  nothing appended, a follower compacting only itself,
  already-in-progress and argument errors, unstarted and
  candidate nodes answering, a failed write leaving
  snapshot and log standing before a retry lands, and
  session, module (against a follower), pipeline
  rejection, and CLI end to end. The honest limit is
  what BGSAVE compacts: entries already applied on that
  node. It does not make uncommitted writes durable —
  the fsynced `log.jsonl` (see WAITAOF) is that story —
  and the write itself holds the node lock like
  threshold compaction, so "background" means the reply
  does not wait, not that the node never pauses. The
  roadmap is exhausted again, so the next real thing is
  a new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: SAVE, the
  blocking form that replies only once the snapshot has
  landed.
  Since v0.162.0 SAVE is here: `save`
  (`Session.save()`, `client.save(addr)`, `save` on the
  CLI printing `OK`) is Redis's blocking snapshot, the
  synchronous counterpart of BGSAVE — it forces a
  snapshot compaction of the answering node's applied
  state and replies only once `snapshot.json` has
  landed, so an ok reply is proof the snapshot is on
  disk with no LASTSAVE / INFO polling to observe
  completion. Node-local like INFO, ROLE, PING / ECHO,
  TIME, LASTSAVE, and BGSAVE: any node snapshots its own
  `snapshot.json` and never redirects, and even a removed
  or candidate node answers, because each replica
  compacts its own disk — SAVE on a follower says
  nothing about the leader's snapshot. The reply is
  Redis's `"OK"` plus the post-save `snapshot_index` /
  `snapshot_term`, `last_applied`, the new `lastsave`
  stamp, `durable_index`, `node_id`, `raft_role`,
  `term`, `leader_id`, and `removed`. The write holds
  the node lock, exactly like threshold compaction and
  BGSAVE's thread (both now share one compaction path),
  so the snapshot is a consistent cut at the
  `last_applied` it reports and a SAVE racing a BGSAVE
  or another SAVE serializes behind that write instead
  of erroring or writing the same temp file at once.
  With nothing new to compact it still rewrites
  `snapshot.json` at the same index, like Redis
  rewriting the RDB. A failed write is an error reply
  and leaves the previous snapshot, LASTSAVE, snapshot
  index, and log standing. SAVE is not a BGSAVE: INFO's
  `rdb_bgsave_in_progress` / `rdb_last_bgsave_status`
  do not move for it — only `rdb_last_save_time` and
  `rdb_changes_since_last_save`, as for any landed
  snapshot. SAVE takes no arguments, as in Redis; an
  extra field is a client error and snapshots nothing.
  Nothing is appended, no leadership is confirmed, no
  watermark moves, and it is not a pipeline op, since
  the pipeline carries writes only. `tests/test_save.py`
  proves it: the leader compacting below the threshold
  with the file already on disk when the reply returns
  and INFO / LASTSAVE agreeing, a follower compacting
  only itself, argument errors, SAVE succeeding while a
  BGSAVE is marked in flight, unstarted and candidate
  nodes answering, a failed write erroring with snapshot
  and log standing before a retry lands, and session,
  module (against a follower), pipeline rejection, and
  CLI end to end. The honest limit is what SAVE blocks
  on: the write holds the node lock, so the answering
  node pauses for the snapshot — that pause is the point
  of the blocking form, and BGSAVE is the one that does
  not make the caller wait — and like BGSAVE it compacts
  only entries already applied on that node, making no
  uncommitted write durable. The roadmap is exhausted
  again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: BGREWRITEAOF, rewriting
  `log.jsonl` on demand to drop entries a snapshot
  already covers.
  Since v0.163.0 BGREWRITEAOF is here: `bgrewriteaof`
  (`Session.bgrewriteaof()`, `client.bgrewriteaof(addr)`,
  `bgrewriteaof` on the CLI) is Redis's background AOF
  rewrite, over the answering node's `log.jsonl` — a
  background thread rewrites the file atomically from the
  in-memory log, which holds only the entries after
  `snapshot_index`, so entries a snapshot already covers
  that still sit in the file are dropped from disk. That
  state is real here: a crash between writing
  `snapshot.json` and rewriting `log.jsonl` leaves covered
  entries in the file, load drops them in memory, and
  until now nothing dropped them from disk short of the
  next compaction; legacy lines are normalized to the
  current format on the way through. Node-local like
  INFO, ROLE, PING / ECHO, TIME, LASTSAVE, BGSAVE, and
  SAVE: any node rewrites its own `log.jsonl` and never
  redirects, and even a removed or candidate node
  answers, because each replica's file is its own —
  BGREWRITEAOF on a follower says nothing about the
  leader's log. The reply is Redis's `"Background append
  only file rewriting started"` (plus the pre-rewrite
  `snapshot_index`, `log_length`, `aof_current_size`,
  `last_applied`, `durable_index`, `node_id`, `raft_role`,
  `term`, `leader_id`, and `removed`) and returns before
  the write lands; the thread takes the node lock and
  rewrites whatever the log holds when it gets it, which
  can include entries appended after the request arrived.
  Completion is observed through INFO's persistence
  section, which now carries `aof_rewrite_in_progress`,
  `aof_last_bgrewrite_status` (`ok` / `err`, or `never`
  before any explicit BGREWRITEAOF since start; internal
  rewrites for truncation, compaction, and snapshot
  install are not BGREWRITEAOFs and do not move it),
  `aof_last_rewrite_time_sec`,
  `aof_current_rewrite_time_sec` (-1 when none applies),
  and `aof_current_size`, the bytes of `log.jsonl` on
  disk. One at a time: a second BGREWRITEAOF while one
  runs is an error and starts nothing, while a BGSAVE or
  SAVE in flight serializes on the node lock instead of
  erroring. A failed write leaves the previous
  `log.jsonl` standing — the rewrite is an atomic replace
  of a temp file — and reports `err` through INFO.
  BGREWRITEAOF takes no arguments, as in Redis; an extra
  field is a client error and rewrites nothing. Nothing
  is appended, no leadership is confirmed, no watermark
  moves, and it is not a pipeline op, since the pipeline
  carries writes only. `tests/test_bgrewriteaof.py`
  proves it: covered entries planted back in front of the
  suffix dropping from disk with INFO's size agreeing and
  coverage, LASTSAVE, and the BGSAVE fields unmoved, a
  rewrite with no snapshot keeping every entry and
  creating none, a follower rewriting only itself,
  already-in-progress and argument errors, BGREWRITEAOF
  succeeding while a BGSAVE is marked in flight,
  unstarted and candidate nodes answering, a failed
  write leaving the log standing before a retry lands,
  and session, module (against a follower), pipeline
  rejection, and CLI end to end. The honest limit is
  what a rewrite can drop: only entries a snapshot
  already covers. Unlike Redis's rewrite, which
  synthesizes a minimal command stream from memory, the
  Raft log suffix is the replication and recovery record,
  so un-snapshotted entries stay however redundant they
  look — BGSAVE / SAVE are how coverage advances, and
  BGREWRITEAOF only reclaims the file space coverage
  already freed. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: DBSIZE, Redis's key count for the answering
  node's state machine.
  Since v0.164.0 DBSIZE is here: `dbsize`
  (`Session.dbsize()`, `client.dbsize(addr)`, `dbsize` on
  the CLI) is Redis's key count — how many keys the store
  holds, every value kind counting once (a hash with a
  hundred fields is still one key) and an empty string
  value counting as present. It is a data read, not
  node-local introspection like INFO, ROLE, PING / ECHO,
  TIME, LASTSAVE, BGSAVE, SAVE, and BGREWRITEAOF: the count
  is a fact about the replicated keyspace, so it rides the
  same ReadIndex/lease path as `exists` and `keys` — one
  leadership confirmation and one apply wait, the count
  reflecting the committed state as of the `read_index` /
  `read_term` the reply names, exactly as linearizable, a
  session count carrying the same watermark a get would
  (a count after your own write includes the key it
  created), and a stale count served from a follower
  lease. A plain count asked of a follower redirects to
  the leader rather than reporting that follower's
  possibly-lagging local number — INFO's keyspace `keys=`
  remains that node-local operator view, now read through
  the same `KVStore.dbsize()` so the two can never count
  differently, only at different applied indexes. The
  count itself is O(1), the state machine dict's own
  length, not a `keys` scan of the keyspace, and it notes
  no access on any key. Wall-expired keys are purged
  before counting, like every read, so the count never
  includes a key a `get` would call missing, and
  log-entry expiry has already removed its keys at apply
  time. DBSIZE takes no arguments, as in Redis; an extra
  field beyond the read's own session fields is a client
  error. Nothing is appended, and it is not a pipeline
  op, since the pipeline carries writes only.
  `tests/test_dbsize.py` proves it: every value kind
  counting once at the store level with overwrites,
  deletes, last-field removal, log-TTL expiry, and no
  access noted, the cluster count through writes with
  INFO agreeing, argument and bad-read-param errors, the
  follower redirect, a wall-expired key dropping out of
  the count, a stale count served from a follower lease,
  and session, module (against a follower), pipeline
  rejection, and CLI end to end. The honest limit is
  what a count cannot say: it is one number at one read
  index, with no breakdown by type or expiry (INFO's
  keyspace `expires=` is the closest companion) and no
  snapshot held open — a count and a following `keys`
  scan are each linearizable, but writes between them
  can make the pair disagree. The roadmap is exhausted
  again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: FLUSHDB, clearing the keyspace
  as one replicated log entry.
  Since v0.165.0 FLUSHDB is here: `flushdb`
  (`Session.flushdb()`, `client.flushdb(addr)`, `flushdb`
  on the CLI, and a pipeline op) removes every key in the
  store as one replicated log entry — Redis FLUSHDB, with
  the reply carrying `flushdb`, how many keys the entry
  removed at its position in the log (Redis answers plain
  OK; flushing an empty store answers 0). It is a write,
  not node-local introspection: it rides the same write
  path as `del` — group-commit batching, dedup by session
  id (a retry returns the first attempt's count instead
  of flushing keys written since), the response's index
  advancing a session's watermark — so every replica
  empties at exactly the same log point, a read before
  the entry sees the old keyspace and a read after it
  sees none of it, never a half-flushed prefix, and a
  flush asked of a follower redirects to the leader
  instead of clearing only itself. Values of every kind,
  both kinds of deadline, the sorted index, and the local
  access metadata clear together, so a key recreated
  after the flush inherits no deadline or access clock
  from the flushed one; one `del` watch event fires per
  removed key, sorted, all at the flush entry's index.
  There is one database here, so FLUSHDB is the whole
  store — the log, snapshots, membership, and dedup
  table are not keyspace and are untouched. FLUSHDB
  takes no arguments: Redis's ASYNC/SYNC modifier is not
  offered, since the state machine empties synchronously
  at apply time on every replica, and an extra field is
  a client error that appends nothing.
  `tests/test_flushdb.py` proves it: every value kind,
  both deadline kinds, and access metadata clearing at
  the store level with the empty flush answering 0, the
  cluster flush through a follower redirect with sorted
  `del` watch events at the entry's index, argument
  errors flushing nothing, a dedup retry returning the
  first count and sparing keys written since, and
  session, module (against a follower), pipeline (in
  order, malformed rejected in position), and CLI end to
  end. The honest limit is the cost and the blast
  radius: a flush is O(n) in the keyspace it drops on
  every replica at apply time, with one watch event per
  key, and there is no undo — the entry is committed
  like any other write, so the only way back is writing
  the keys again. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: SCAN, a cursor walk over the sorted
  keyspace.
  Since v0.166.0 SCAN is here: `scan`
  (`Session.scan()` / `Session.scan_all()`,
  `client.scan(addr)` / `client.scan_all(addr)`,
  `scan <cursor> [--match GLOB] [--count N] [--type TYPE]`
  on the CLI) is Redis's cursor walk over the keyspace —
  the keys from the cursor on, at most `count` keys
  examined per page (a hint, like Redis's COUNT, default
  10, at most 1000), filtered by the `match` glob and the
  type name (Redis's TYPE, riding as `key_type` because
  `type` names the frame kind; a geo set counts as `zset`
  and a HyperLogLog as `string`, exactly as TYPE answers)
  when given, plus the next cursor, 0 when the scan is
  done. The cursor is an offset into the sorted key index,
  like hscan's into the sorted field list, so the pages
  together rebuild the keyspace in sorted order and a page
  costs O(count) examined keys off the index, never a sort
  of the whole keyspace — and a selective MATCH or TYPE can
  answer an empty page with a cursor still to go, since
  count is keys examined, matching or not. It is a data
  read, not a replicated write and not node-local
  introspection: it rides the same ReadIndex/lease path as
  `dbsize` and `keys` — one leadership confirmation and
  one apply wait, each page reflecting the committed state
  as of the `read_index` / `read_term` the reply names,
  exactly as linearizable, a session page carrying the
  same watermark a get would, and a stale page served from
  a follower lease; a plain page asked of a follower
  redirects to the leader. Wall-expired keys are purged
  before a page is read, like every read, so no page names
  a key a `get` would call missing, and enumerating the
  keyspace notes no access on any key in it. A bad cursor,
  match, count, or type is a client error, and so is an
  extra field — SCAN names no key, that is hscan. Nothing
  is appended, and it is not a pipeline op, since the
  pipeline carries writes only. `tests/test_scan.py`
  proves it: pages rebuilding the sorted keyspace at the
  store level with match and type filters examining count
  keys (empty page, cursor to go), bad-argument errors,
  and no access noted, the cluster walk through writes
  with argument errors, the follower redirect, a
  wall-expired key dropping out of the walk, a stale page
  served from a follower lease, and session (read your
  writes, `scan_all` paging), module (against a follower),
  pipeline rejection, and CLI end to end. The honest limit
  is the walk itself: each page is linearizable, but the
  scan as a whole is not a snapshot — a key written or
  deleted between pages can be missed, or appear in a
  later page if it sorts ahead of the cursor, and the
  offset cursor means a burst of inserts ahead of it
  shifts what later pages examine, where the `keys`
  resume key does not. The roadmap is exhausted again, so
  the next real thing is a new roadmap item grounded in
  this project's purpose, proposed by the next run —
  candidate: RANDOMKEY, one key picked from the keyspace
  as a linearizable read.
  Since v0.167.0 RANDOMKEY is here: `randomkey`
  (`Session.randomkey()`, `client.randomkey(addr)`,
  `randomkey` on the CLI) picks one key uniformly from the
  keyspace — Redis RANDOMKEY, `(nil)` on the CLI and a null
  `randomkey` in the reply when the store is empty, every
  value kind (and an empty string value) equally likely.
  The pick is a uniform index into the sorted key index
  `scan` and `keys` walk, so it costs O(1) with no
  enumeration and no rejection sampling over a hash table
  the way Redis itself picks. It is a data read, not a
  replicated write and not node-local introspection: it
  rides the same ReadIndex/lease path as `dbsize` and
  `scan` — one leadership confirmation and one apply wait,
  the key drawn from the committed state as of the
  `read_index` / `read_term` the reply names, exactly as
  linearizable (the named key existed at that index), a
  session pick carrying the same watermark a get would,
  and a stale pick served from a follower lease; a plain
  pick asked of a follower redirects to the leader. The
  randomness is the serving node's alone and is never
  replicated — nothing is appended, so two picks at the
  same read index can name different keys, which is the
  command. Wall-expired keys are purged before the draw,
  like every read, so the pick never names a key a `get`
  would call missing, and picking notes no access on the
  key it names. RANDOMKEY takes no arguments; an extra
  field is a client error. It is not a pipeline op, since
  the pipeline carries writes only.
  `tests/test_randomkey.py` proves it: empty, single-key,
  and uniform-index picks across value kinds at the store
  level (each quarter of the draw naming its key, a bad
  draw an error, no access noted, log-TTL expiry), the
  cluster pick through writes with argument and
  bad-read-param errors, the follower redirect, a
  wall-expired sole key dropping to a null pick, a stale
  pick served from a follower lease, and session
  (read-your-writes), module (against a follower),
  pipeline rejection, and CLI end to end including `(nil)`
  on an empty store. The honest limit is what a sample
  cannot promise: the key existed at the read index, but
  a delete committed right after it can remove the key
  before a following `get`, and repeated picks are
  independent draws, not a walk — `scan` is the way to see
  every key once. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: UNLINK, deleting keys as one replicated log
  entry.
  Since v0.168.0 UNLINK is here: `unlink`
  (`Session.unlink(keys)`, `client.unlink(addr, keys)`,
  `unlink k1 k2 ...` on the CLI, and a pipeline op)
  removes the named keys as one replicated log entry —
  Redis UNLINK, with the reply carrying `unlink`, how
  many keys actually went (a missing key counts 0, a key
  named twice counts once). It is a write like `del`,
  except many keys at once and a count: group-commit
  batching, dedup by session id (a retry returns the
  first attempt's count instead of unlinking keys
  recreated since), the response's index advancing a
  session's watermark, and an unlink asked of a follower
  redirecting to the leader instead of deleting only
  locally, so every replica removes the same keys at the
  same log position. Values of every kind, both kinds of
  deadline, the sorted-index entries, and the local
  access metadata go with their keys, so a recreated key
  inherits nothing from the unlinked one; one `del` watch
  event fires per key actually removed, in the order
  named, all at the entry's index — missing and repeated
  names fire nothing. Keys are a list of 1 to 1000
  strings, the same cap an `exists` batch carries, so one
  frame and one log entry stay bounded; a bad list or an
  extra field is a client error that appends nothing.
  `tests/test_unlink.py` proves it: every value kind,
  both deadline kinds, duplicate and missing names, and
  bad key lists at the store level, the cluster unlink
  through a follower redirect with ordered `del` watch
  events at the entry's index, argument errors removing
  nothing, a dedup retry returning the first count and
  sparing keys recreated since, and session, module
  (against a follower), pipeline (in order, malformed
  rejected in position), and CLI end to end. The honest
  limit is the one Redis's name promises and this store
  does not: there is no asynchronous reclamation — no
  lazy-free thread — so the values drop synchronously at
  apply time on every replica. The observable semantics
  are Redis's (the keys are gone at the entry's position
  and the count is exact), but a huge value costs its
  drop on the apply path, exactly as a `del` does; the
  win over repeated `del` is one entry, one fsync, and
  the count, not a cheaper free. The roadmap is exhausted
  again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: DEL with many keys and a count,
  Redis's own multi-key form.
  Since v0.169.0 DEL takes many keys: `del key [key ...]`
  (`Session.delete(k, ...)`, `client.delete(addr, k, ...)`,
  `del k1 k2 ...` on the CLI, and a pipeline op in both
  its `keys` form and the old single-`key` form) removes
  the named keys as one replicated log entry — Redis DEL,
  with the reply carrying `del`, how many keys actually
  went (a missing key counts 0, a key named twice counts
  once). It is the same write `unlink` is — group-commit
  batching, dedup by session id (a retry returns the
  first attempt's count instead of deleting keys
  recreated since), the response's index advancing a
  session's watermark, a follower redirecting to the
  leader — and the same removal: values of every kind,
  both kinds of deadline, the sorted-index entries, and
  the local access metadata go with their keys, and one
  `del` watch event fires per key actually removed, in
  the order named, all at the entry's index. Keys are a
  list of 1 to 1000 strings, the same cap an `exists`
  batch carries; a bad list, both key forms at once, or
  an extra field is a client error that appends nothing.
  The pre-v0.169.0 forms keep working: a wire request
  naming one `key` is normalized to a one-element `keys`
  in the log entry and now answers its 1 or 0, and a log
  entry written before v0.169.0 still applies on replay,
  so neither old clients nor old logs need a migration.
  `tests/test_del.py` proves it: every value kind, both
  deadline kinds, duplicate and missing names, the
  legacy entry form, and bad key lists at the store
  level, the cluster delete through a follower redirect
  with ordered `del` watch events at the entry's index,
  argument errors removing nothing, a dedup retry
  returning the first count and sparing keys recreated
  since, the legacy wire form answering 1 then 0, and
  session, module (against a follower), pipeline (both
  forms in order, malformed rejected in position), and
  CLI end to end. The honest limit is that DEL and
  UNLINK now differ only in name here: Redis frees
  UNLINK's values on a lazy-free thread and DEL's on the
  main thread, and this store has no lazy-free thread,
  so both drop synchronously at apply time — the win
  over one `del` per key is one entry, one fsync, and
  the count. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in
  this project's purpose, proposed by the next run —
  candidate: MEMORY USAGE, one key's approximate size as
  a linearizable read.
  Since v0.170.0 one key's approximate size is a read:
  `memory usage key [--samples n]` (`Session.memory_usage(key)`,
  `client.memory_usage(addr, key)`) answers `memory_usage`,
  the bytes the key approximately occupies, or nil when it
  does not exist — Redis MEMORY USAGE. It is a data read,
  not node-local introspection like INFO: which key and
  value are measured is a fact about the replicated
  keyspace, so it rides the same ReadIndex/lease path as
  `object` / `dbsize` — the value measured is the committed
  one as of the read index the reply names, exactly as
  linearizable, a session read carries the same watermark
  a get would, a follower redirects to the leader, and a
  stale read is served from a follower lease. The figure
  itself is the serving node's estimate of its own
  representation, not Redis's allocator number and not
  RSS: `sys.getsizeof` of the key and value strings (every
  value kind is one flat blob here — a hash, list, set,
  zset, geo set, or stream its marker-JSON blob, a
  HyperLogLog its 16 KiB register blob — so the blob's size
  is the value's size), plus an amortized charge for the
  dict entry and sorted-index slot, plus the deadline
  entry when the key carries one, plus the local
  access-metadata entry when this node has one. The
  key/value/deadline parts agree on every node at the same
  index; the access entry is node-local, like OBJECT
  IDLETIME's clock, so two nodes can honestly differ by
  that entry, the way Redis replicas' figures differ.
  Shared interpreter overhead, dict spare capacity, and
  the log/snapshot copies are not charged to the key.
  Redis's SAMPLES count (default 5, 0 samples everything)
  is accepted and validated at every layer — store,
  leader, Session, module function, CLI — but cannot
  change the answer, because there is no nested value for
  sampling to estimate; the whole blob is always measured.
  A bad subcommand, key, samples count, or extra field is
  a client error, and the query notes no access. Not a
  pipeline op: the pipeline carries writes only.
  `tests/test_memory_usage.py` proves it: store-level a
  missing key answering nil, an empty value measuring
  positive, growth tracking the value byte for byte, every
  value kind measuring its blob (the HyperLogLog past
  16 KiB), SAMPLES invariant and bad counts raising even
  for a missing key, deadline and access entries counting,
  the query noting no access, and a non-string value
  raising; and cluster-level the linearizable read with
  its read index, SAMPLES over the wire, bad arguments as
  client errors, a follower redirect agreeing with the
  leader, a wall-expired key measuring as missing, a
  stale figure from a follower lease, and session
  read-your-writes, module (against a follower), pipeline
  rejection, and CLI end to end including `(nil)`. The
  honest limit is the figure's meaning: it compares keys
  inside this store — which key is big, whether a value
  grew — and does not predict process memory, where the
  log, snapshots, and interpreter dominate. The roadmap is
  exhausted again, so the next real thing is a new roadmap
  item grounded in this project's purpose, proposed by
  the next run — candidate: MEMORY STATS, the keyspace-wide
  roll-up of these per-key estimates as a linearizable
  read.
  Since v0.171.0 the per-key estimates roll up keyspace-wide:
  `memory stats` (`Session.memory_stats()`,
  `client.memory_stats(addr)`) answers `memory_stats` —
  Redis MEMORY STATS, the subset this store can answer
  honestly: `keys.count`, `keys.bytes-per-key` (dataset
  bytes per key, 0 on an empty keyspace), `dataset.bytes`
  (the summed key and value strings), `overhead.total`
  (the summed dict/index, deadline, and local
  access-metadata charges), and `total.allocated`, which
  is exactly the sum of `memory usage` over every key by
  construction, both figures splitting through the same
  per-key accounting. The rest of Redis's reply is
  allocator accounting this store does not have —
  `peak.allocated`, `startup.allocated`, the
  `allocator.*` and fragmentation figures, client/AOF/Lua
  buffers — and percentages of an allocator total that
  does not exist here, so those fields are absent rather
  than invented, and `total.allocated` estimates the
  dataset's representation on the serving node, not RSS.
  Like MEMORY USAGE it is a data read, not node-local
  introspection like INFO: the keyspace totalled is the
  committed one as of the read index the reply names, on
  the same ReadIndex/lease path, a session read carries
  the same watermark a get would, a follower redirects to
  the leader, and a stale read is served from a follower
  lease (whose local access-metadata overhead can differ
  from the leader's, as Redis replicas' figures can).
  STATS takes no key and no SAMPLES count; either, a bad
  subcommand, or an extra field is a client error, and
  the query notes no access on any key. Not a pipeline
  op: the pipeline carries writes only.
  `tests/test_memory_stats.py` proves it: store-level the
  empty keyspace answering zeros, the roll-up equalling
  the summed per-key figures with dataset and overhead
  splitting the total, growth tracking the value byte for
  byte, deletion dropping a key's whole figure, deadline
  and access entries landing in overhead, the query
  noting no access, no allocator fields invented, and a
  non-string value raising; and cluster-level the
  linearizable read with its read index, bad arguments as
  client errors, a follower redirect agreeing with the
  leader, a wall-expired key dropping out of the count, a
  stale roll-up from a follower lease, and session
  read-your-writes, module (against a follower), pipeline
  rejection, and CLI end to end (`name: value` lines,
  `memory usage` unchanged, key/samples with stats and a
  missing usage key as CLI errors). The honest limit is
  the same one MEMORY USAGE carries, widened: the total
  compares keyspaces inside this store and does not
  predict process memory, where the log, snapshots, and
  interpreter dominate, and there is no peak or
  fragmentation story to tell without an allocator. The
  roadmap is exhausted again, so the next real thing is a
  new roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: MEMORY DOCTOR,
  advice derived from these stats (overhead share,
  bytes-per-key) as a linearizable read.
  Since v0.172.0 the estimates come with advice:
  `memory doctor` (`Session.memory_doctor()`,
  `client.memory_doctor(addr)`) answers `memory_doctor` —
  Redis MEMORY DOCTOR, the subset this store can answer
  honestly. Redis's doctor reports allocator trouble
  (fragmentation, peak RSS, allocator overhead); this store
  has no allocator accounting, so none of that advice is
  invented. What the per-key estimates do support, computed
  in one pass over the same accounting `memory stats` rolls
  up, so every figure quoted agrees with a STATS reply at
  the same index: overhead's share of `total.allocated`
  with `keys.bytes-per-key` (at or above 40% overhead, many
  small keys are paying the per-key dict/index, deadline,
  and access-metadata charges, and merging related small
  keys into fewer hash/list/set values — one blob under one
  key here — or dropping keys is the lever), the largest
  key's share (at or above 25% of the total across more
  than one key, that key is named so it can be inspected
  with `memory usage`), and the HyperLogLogs' share (each
  holds its 16 KiB register blob however few elements it
  counted, so at or above 25% of the total they are worth a
  second look against a plain counter or a set). With none
  of those, the reply says no issue was found and quotes
  the same shares, so a healthy answer is checkable against
  STATS rather than a bare OK; an empty keyspace says there
  is nothing to examine, and every reply closes by naming
  the limit — the figures estimate the serving node's
  representation, not RSS, and there is no fragmentation or
  peak story without an allocator. Like MEMORY STATS it is
  a data read, not node-local introspection like INFO: the
  keyspace advised on is the committed one as of the read
  index the reply names, on the same ReadIndex/lease path,
  a session read carries the same watermark a get would, a
  follower redirects to the leader, and a stale read is
  served from a follower lease (whose local
  access-metadata overhead can differ from the leader's, as
  Redis replicas' figures can). DOCTOR takes no key and no
  SAMPLES count; either, a bad subcommand, or an extra
  field is a client error, and the query notes no access on
  any key. Not a pipeline op: the pipeline carries writes
  only. `tests/test_memory_doctor.py` proves it:
  store-level the empty keyspace, the healthy answer
  quoting the STATS figures with no allocator advice
  invented, high overhead from many small keys clearing as
  the values grow, a dominant key named with its
  `memory usage` figure (a single key not counting as
  dominant), an HLL past a quarter of the total, the query
  noting no access, and a non-string value raising; and
  cluster-level the linearizable read with its read index,
  bad arguments as client errors, a follower redirect
  agreeing with the leader, a wall-expired dominant key
  dropping out of the advice, a stale answer from a
  follower lease, and session read-your-writes, module
  (against a follower), pipeline rejection, and CLI end to
  end (the advice text as-is, `memory stats` unchanged,
  key/samples with doctor as CLI errors). The honest limit
  is that the thresholds are heuristics over estimates: 40%
  overhead and 25% dominance are rules of thumb, the advice
  compares shapes inside this store, and it cannot see
  process memory, where the log, snapshots, and interpreter
  dominate. The roadmap is exhausted again, so the next
  real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run — candidate:
  BIGKEYS, the largest key of each type (the scan
  MEMORY DOCTOR's dominant-key line points at) as a
  linearizable read.
  Since v0.173.0 the largest key of each type is one
  read: `bigkeys` (`Session.bigkeys()`,
  `client.bigkeys(addr)`) answers `bigkeys` — redis-cli
  `--bigkeys` as a single request instead of a
  client-side SCAN walk, the scan MEMORY DOCTOR's
  dominant-key line points at. The reply carries `keys`
  (the keyspace size) and `types`, one entry per type
  name TYPE answers (`string`, `hash`, `list`, `set`,
  `zset`, `stream`): `count` keys of that type,
  `biggest` the largest one's name (nil when the type
  has none), `size` that key's size, and `avg_size` the
  mean size across the type. Size is redis-cli's
  measure, the type's own length — a string's
  characters, a hash's fields, a list's elements, a
  set's and a sorted set's members, a stream's entries
  — not bytes: a hash of three huge fields is smaller
  here than a hash of four tiny ones, which is
  --bigkeys' own limit, and `memory usage` is the byte
  figure for the key this names. A geo set counts as a
  zset and a HyperLogLog as a string sized by its
  register blob, exactly as TYPE answers for both, and
  ties break to the lexicographically smallest key
  name, so every node at the same index names the same
  biggest key. Like DBSIZE and MEMORY it is a data
  read, not node-local introspection like INFO: which
  keys are biggest is a fact about the replicated
  keyspace, so it rides the same ReadIndex/lease path
  — the keyspace measured is the committed one as of
  the read index the reply names, a session read
  carries the same watermark a get would, a follower
  redirects to the leader, and a stale read is served
  from a follower lease. BIGKEYS takes no arguments;
  an extra field is a client error, and the scan notes
  no access on any key it measures. Not a pipeline op:
  the pipeline carries writes only.
  `tests/test_bigkeys.py` proves it: store-level the
  empty keyspace answering every type empty, the
  biggest and average per type across all six types,
  deletion promoting the runner-up, ties breaking to
  the smallest name, a geo set counting as a zset, an
  HLL as the biggest string, length beating bytes for
  hashes, the scan noting no access, and a non-string
  value raising; and cluster-level the linearizable
  read with its read index, bad arguments as client
  errors, a follower redirect agreeing with the
  leader, a wall-expired biggest key dropping out, a
  stale scan from a follower lease, and session
  read-your-writes, module (against a follower),
  pipeline rejection, and CLI end to end. The honest
  limit is the cost and the measure: one pass over the
  whole keyspace decoding every collection blob to
  count it, O(keyspace) paid server-side in one read
  where redis-cli pays a SCAN plus a length call per
  key over the wire, and a length ranking that cannot
  see bytes. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in
  this project's purpose, proposed by the next run —
  candidate: MEMKEYS, the largest key of each type by
  MEMORY USAGE estimate (redis-cli `--memkeys`), the
  byte-ranked sibling of BIGKEYS as a linearizable
  read.
  Since v0.174.0 the largest key of each type by
  memory estimate is one read: `memkeys`
  (`Session.memkeys()`, `client.memkeys(addr)`) answers
  `memkeys` — redis-cli `--memkeys` as a single request
  instead of a client-side SCAN walk calling MEMORY
  USAGE per key, the byte-ranked sibling of BIGKEYS.
  The reply has BIGKEYS' shape: `keys` (the keyspace
  size) and `types`, one entry per type name TYPE
  answers (`string`, `hash`, `list`, `set`, `zset`,
  `stream`): `count` keys of that type, `biggest` the
  largest one's name (nil when the type has none),
  `size` that key's size, and `avg_size` the mean size
  across the type. Size is bytes here, not length:
  exactly the key's `memory usage` estimate, so the
  named key's size agrees with a MEMORY USAGE reply at
  the same index, and a hash of three huge fields beats
  a hash of four tiny ones — the ranking BIGKEYS'
  length measure cannot see. It inherits that
  estimate's limits: this node's representation, not
  RSS, and the access-metadata part is node-local, so
  two nodes can honestly differ by that entry and, on a
  near tie, name different biggest keys, the way Redis
  replicas' allocator figures differ. A geo set counts
  as a zset and a HyperLogLog as a string sized by its
  register blob, exactly as TYPE answers for both, and
  ties break to the lexicographically smallest key
  name. Like BIGKEYS and MEMORY it is a data read, not
  node-local introspection like INFO: which keys hold
  the bytes is a fact about the replicated keyspace, so
  it rides the same ReadIndex/lease path — the keyspace
  measured is the committed one as of the read index
  the reply names, a session read carries the same
  watermark a get would, a follower redirects to the
  leader, and a stale read is served from a follower
  lease. MEMKEYS takes no arguments; an extra field is
  a client error, and the scan notes no access on any
  key it measures. Not a pipeline op: the pipeline
  carries writes only. `tests/test_memkeys.py` proves
  it: store-level the empty keyspace answering every
  type empty, the biggest and average per type across
  all six types agreeing with `memory_usage`, deletion
  promoting the runner-up, bytes beating length for
  hashes (the inverse of BIGKEYS), ties breaking to
  the smallest name, a geo set counting as a zset, an
  HLL as the biggest string, the scan noting no
  access, and a non-string value raising; and
  cluster-level the linearizable read with its read
  index, bad arguments as client errors, a follower
  redirect agreeing with the leader, a wall-expired
  biggest key dropping out, a stale scan from a
  follower lease, and session read-your-writes, module
  (against a follower), pipeline rejection, and CLI
  end to end. The honest limit is the cost and the
  estimate: one pass over the whole keyspace, O(keyspace)
  paid server-side in one read where redis-cli pays a
  SCAN plus a MEMORY USAGE call per key over the wire,
  and a byte ranking only as honest as the per-key
  estimate behind it. The roadmap is exhausted again,
  so the next real thing is a new roadmap item grounded
  in this project's purpose, proposed by the next run
  — candidate: HOTKEYS, the most-accessed keys by LFU
  frequency (redis-cli `--hotkeys`, off the access
  metadata OBJECT FREQ already reads) as a linearizable
  read.
  Since v0.175.0 the most-accessed keys by LFU
  frequency are one read: `hotkeys`
  (`Session.hotkeys()`, `client.hotkeys(addr)`) answers
  `hotkeys` — redis-cli `--hotkeys` as a single request
  instead of a client-side SCAN walk calling OBJECT
  FREQ per key, the access-ranked sibling of BIGKEYS
  and MEMKEYS. The reply carries `keys` (the keyspace
  size) and `hot`: at most ten entries, hottest first,
  each `key`, `freq` (the LFU logarithmic counter,
  exactly as OBJECT FREQ answers it, decay due applied
  the same lazy way), and `type` (the name TYPE
  answers, so a geo set is a `zset` and a HyperLogLog
  a `string`). Only keys above the counter's initial
  value are named: a just-created key sits at 5 without
  ever being read, so naming baseline keys would
  report creation, not heat — an untouched keyspace
  answers an empty list — and ties break to the
  lexicographically smallest key name. The honest
  split is the counters: the keyspace ranked is the
  committed one as of the read index the reply names,
  on the same ReadIndex/lease path as MEMKEYS (a
  session read carries the same watermark a get would,
  a follower redirects to the leader, a stale read is
  served from a follower lease), but access metadata
  is node-local and never replicated, exactly as
  OBJECT FREQ's is — writes every node applied note
  access everywhere, a read notes it only on the node
  that served it, so the leader ranks by its reads
  plus every write and a follower lease mostly by the
  writes, the way Redis replicas' LFU counters differ.
  The counter is logarithmic and probabilistic, so the
  ranking is a heuristic ordering, not an access count:
  the first access past creation always raises 5 to 6,
  but 6 to 7 lands with probability 1/11 per access, so
  freq 7 is roughly a dozen accesses past creation, not
  seven. HOTKEYS takes no arguments; an extra field is a
  client error, and the scan notes no access on any
  key it ranks — scanning for hot keys must not make
  keys hot. Not a pipeline op: the pipeline carries
  writes only. `tests/test_hotkeys.py` proves it:
  store-level the empty and untouched keyspaces
  answering no hot keys, ranking and types across
  string/hash/geo/HLL agreeing with `object_freq`,
  ties breaking to the smallest name, deletion
  promoting the runner-up, the ten-entry limit, decay
  dropping a key back out of the list, the scan noting
  no access and creating no entry, and a non-string
  value raising; and cluster-level the linearizable
  read with its read index, bad arguments as client
  errors, a follower redirect agreeing with the
  leader, a wall-expired hot key dropping out, a stale
  scan from a follower lease ranking by that
  follower's own counters (a leader-only-read key hot
  on the leader, baseline on the follower), and session
  read-your-writes, module (against a follower),
  pipeline rejection, and CLI end to end. The honest
  limit is the cost and the counter: one pass over the
  whole keyspace, O(keyspace) paid server-side in one
  read where redis-cli pays a SCAN plus an OBJECT FREQ
  call per key over the wire, and a ranking only as
  honest as the node-local logarithmic counter behind
  it. The roadmap is exhausted again, so the next real
  thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: per-op latency samples in INFO/status
  (the foundation a LATENCY LATEST/DOCTOR read would
  need, redis-cli `--latency`'s server-side analogue),
  since no command timing is tracked anywhere yet.
  Since v0.176.0 every client op a node handles is timed,
  and the samples are readable: the status RPC carries
  `op_latency` and INFO gains a sixth section,
  commandstats, one `cmdstat_<op>` line per handled op.
  The timing wraps the whole client dispatch, so a sample
  is handler elapsed microseconds — a write's includes its
  group-commit window and commit wait, a blocking op's
  includes its block — the latency a client of this node
  felt, not CPU time, and the field names say so
  (`total_us` / `avg_us` / `max_us` / `last_us`, not
  Redis's `usec`). Every outcome counts, ok, error, and
  `not_leader` redirect alike, with errors also counting
  as `failed_calls`; a redirect is charged to the follower
  that answered it, since the table is node-local like
  INFO itself, so comparing replicas' commandstats shows
  where clients actually land. Status carries what the
  INFO text cannot: `samples`, the op's most recent 16
  durations oldest first, so a recent tail is visible
  instead of hiding inside the average, while the INFO
  line reports `samples=N` retained. A pipeline is one
  call — its inner writes are not timed separately — and
  an INFO call is recorded after its reply is built, so
  it first appears in the next INFO and a fresh node
  answers an empty commandstats section. The table is
  bounded and in-memory only: at most 256 distinct op
  names, malformed or invented names past the cap folding
  into an `unknown` bucket, and a restart starts the
  samples over, like Redis's commandstats. Nothing is
  appended to the log. `tests/test_op_latency.py` proves
  it: aggregation and the 16-sample cap with the reply a
  copy, unknown-name folding and the bounded table, and
  cluster-level the empty fresh section, set/get/info
  counts with the malformed INFO failed, status samples
  agreeing with the INFO line, nothing logged beyond the
  writes themselves, and a follower redirect charged to
  the follower and not the leader. The honest limits are
  the 16-sample window (a percentile over it would be a
  recent-window percentile, not a lifetime one) and
  elapsed-not-CPU above. The roadmap is exhausted again,
  so the next real thing is a new roadmap item grounded
  in this project's purpose, proposed by the next run —
  candidate: a node-local `latency` op (LATEST reading
  the per-op samples back as recent-window percentiles,
  RESET clearing the table), the LATENCY analogue this
  foundation was laid for. Since v0.177.0 that op exists:
  `latency` with subcommand LATEST reads the table back per
  op, sorted by name — the lifetime calls, failed calls,
  and avg/max/last handler microseconds commandstats
  reports, plus p50/p95/p99 as nearest-rank percentiles
  over only the retained recent samples (`samples` says
  how many, at most 16, so p95 and p99 land on the window
  maximum: a recent-window tail, honestly not a lifetime
  one) — and RESET clears the table, every op or only the
  named events (case-insensitive, duplicates counting
  once, an unknown name resetting nothing), answering how
  many op entries went, as Redis counts reset events.
  Node-local like INFO: a follower reports and clears its
  own table and never redirects, and even a removed node
  answers, since comparing replicas' handler times is the
  point. A latency call is recorded after its reply is
  built, so LATEST on a fresh node answers empty and a
  RESET leaves exactly its own `latency` entry behind.
  DOCTOR / GRAPH / HISTORY are not offered — no event
  history is kept to graph or diagnose — and another
  subcommand, events with LATEST, a malformed events
  field, or an extra field is a client error that clears
  nothing. Nothing is appended to the log; not a pipeline
  op. `tests/test_latency.py` proves it: nearest-rank
  percentiles and the window/lifetime split at the
  16-sample cap, and cluster-level the empty fresh LATEST,
  set/get counts agreeing with the status table, named and
  full RESET with the self-recording entry left behind,
  bad arguments clearing and logging nothing, a follower
  reporting and clearing only its own table, and session,
  module (against a follower), CLI, and pipeline
  rejection. The honest limit stays the window: 16 samples
  make p50 meaningful and p95/p99 a window maximum, so a
  real tail needs a bigger retained window or a histogram
  the table does not keep yet. The roadmap is exhausted
  again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: a latency DOCTOR reading the
  LATEST figures back as advice (slowest recent p50,
  failed-call share, ops whose window maximum dwarfs
  their p50), the MEMORY DOCTOR analogue for handler
  time.
  Since v0.178.0 that DOCTOR exists: `latency` with
  subcommand DOCTOR replies `latency_doctor`, advice text
  derived from the same figures LATEST reports, each claim
  quoted so it is checkable against a LATEST reply — a
  slowest recent p50 at or above 10ms (named with its
  window size and lifetime avg/max, with the honest caveat
  that a write's handler time includes its commit wait and
  a blocking op's its block, and the advice to compare
  replicas), a tail spike whose window maximum is at or
  above both 10ms and ten times its p50 over at least four
  samples, a failed-call share worth reporting (at least
  five failures and at least a tenth of all calls, naming
  the op with the most failures and noting failed includes
  client errors and not_leader redirects, so clients
  landing on followers are checked before the node is), and
  an `unknown` bucket of malformed or invented op names.
  With none of those it says no latency issue was found and
  quotes the slowest p50 and the failed share; an empty
  table says there are no samples to examine. Every reply
  closes by naming the limit — handler elapsed time on this
  node only, not CPU, over at most 16 samples whose p95/p99
  are the window maximum, and no event history kept, so
  Redis's fork/fsync event diagnosis is not invented and
  GRAPH / HISTORY stay un-offered. Node-local like LATEST:
  a follower diagnoses its own handler times and never
  redirects, a DOCTOR on a fresh node examines an empty
  table (the call is recorded after its reply), events
  with DOCTOR or an extra field is a client error that
  clears nothing, and nothing is appended to the log; not
  a pipeline op. `tests/test_latency_doctor.py` proves it:
  node-level the empty and healthy answers quoting the
  LATEST figures with the table untouched, all four issues
  with their quoted figures, and the thresholds not firing
  below their floors (p50 just under 10ms, a spike over too
  few samples, four failures, five failures under a tenth
  of calls); and cluster-level the fresh follower's empty
  examination, a seeded leader diagnosed over the wire, bad
  arguments clearing and logging nothing, the follower's
  table unaffected, and session, module (against a
  follower), CLI (doctor with events a CLI error), and
  pipeline rejection. The honest limit stays the window
  and the missing history: the advice is only as deep as
  16 recent samples per op, with no timestamps to say when
  a spike happened. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run — candidate:
  LATENCY HISTORY over a small retained ring of timestamped
  slow samples (only calls at or above a threshold, capped),
  the event history DOCTOR currently has to disclaim.
  Since v0.179.0 that HISTORY exists: every call a node
  handles at or above 10ms handler time — the DOCTOR slow
  floor — also lands in a node-local ring, timestamped in
  Unix seconds with its op (folded to `unknown` like the
  table), elapsed microseconds, and failed flag, at most
  128 entries retained oldest first. `latency` with
  subcommand HISTORY replies `latency_history` with that
  ring, every op or only the named events filtered
  case-insensitively (an unknown name matches nothing),
  plus the threshold and cap, so an empty reply reads
  honestly as no slow call retained — fast calls never
  enter, older slow ones fall off the ring, a restart
  starts it over, and LATENCY RESET clears it with the
  table (a named reset drops that op's entries; the reply
  still counts table entries cleared). DOCTOR now quotes
  how many slow calls HISTORY retains instead of
  disclaiming any history, while still inventing no
  fork/fsync event diagnosis: the ring records handler
  calls, so a write's stamp is when its commit wait ended
  and a blocking op's when its block did. Node-local like
  LATEST: a follower reports its own slow calls and never
  redirects, a HISTORY on a fresh node answers empty (the
  call is recorded after its reply), a malformed events
  field or an extra field is a client error that clears
  nothing, and nothing is appended to the log; not a
  pipeline op. `tests/test_latency_history.py` proves it:
  node-level the threshold edge (just under never enters,
  at the floor does), filtering, reply copies, the
  128-entry cap evicting oldest first, and the default
  wall-clock stamp; and cluster-level the fresh
  follower's empty ring with threshold/cap quoted, a
  seeded leader read back oldest first and filtered, bad
  arguments clearing and logging nothing, named and full
  RESET clearing the ring, the follower's ring
  unaffected, and session, module (against a follower),
  CLI (history with an op filter; latest/doctor with
  events still CLI errors), and pipeline rejection. The
  honest limit is the ring itself: 128 slow calls with no
  per-op quota, so one noisy op can evict every other
  op's history, and nothing below 10ms is ever stamped.
  The roadmap is exhausted again, so the next real thing
  is a new roadmap item grounded in this project's
  purpose, proposed by the next run — candidate: LATENCY
  GRAPH, an ASCII sparkline of the HISTORY ring bucketed
  by time, the last Redis LATENCY subcommand this table
  can now answer honestly. Since v0.180.0 that GRAPH
  exists, completing the Redis LATENCY set (LATEST,
  RESET, DOCTOR, HISTORY, GRAPH): `latency` with
  subcommand GRAPH replies `latency_graph`, the retained
  slow-call ring spread over at most 32 equal-width
  buckets from its earliest to its latest stamp, as a
  one-character-per-bucket ASCII sparkline — a space
  where no slow call is retained, otherwise a level
  scaled by that bucket's peak handler time against the
  ring's peak, so the shape is relative to the worst
  retained call and never an absolute scale — with the
  exact figures alongside: per-bucket start, slow-call
  count, and peak microseconds, plus the total count,
  peak, span, bucket width, threshold, and cap. The
  named events filter it exactly as HISTORY (an unknown
  name graphs nothing); one stamp is one bucket rather
  than 32 buckets of invented empty future, and an
  empty ring is an empty sparkline, meaning no slow
  call retained, not none ever. Node-local like
  HISTORY: a follower graphs its own slow calls and
  never redirects, a GRAPH on a fresh node answers
  empty (the call is recorded after its reply), RESET
  clears the ring it reads, a malformed events field or
  an extra field is a client error that clears nothing,
  and nothing is appended to the log; not a pipeline
  op. The CLI prints the sparkline over a one-line
  caption (count, threshold, peak, span, bucket width).
  `tests/test_latency_graph.py` proves it: node-level
  the empty and single-stamp graphs, bucketing with
  gaps, peak-relative scaling, filtering recomputing
  span and peak, and reply copies; and cluster-level
  the fresh follower's empty graph, a seeded leader
  graphed and filtered, bad arguments clearing and
  logging nothing, named and full RESET emptying the
  graph, the follower's ring unaffected, and session,
  module (against a follower), CLI (graph with an op
  filter; latest/doctor with events still CLI errors),
  and pipeline rejection. The honest limit is the ring
  under it: at most 128 slow calls and nothing below
  10ms, so a quiet stretch and a merely fast stretch
  graph identically — as space. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: a fixed
  per-op latency histogram (log-spaced buckets) in
  status, so a tail percentile survives past the
  16-sample window LATEST and DOCTOR currently
  disclaim.
  Since v0.181.0 that histogram exists: every call a node
  handles also increments one fixed log-spaced bucket in
  its op's table — upper bounds from 100us to 5s, each
  2-2.5x the previous, plus a final overflow count past
  5s — and the status RPC's `op_latency` entry carries
  `histogram_bounds_us`, `histogram_counts` (summing to
  `calls`, never evicting, unlike the 16 retained
  samples), and `histogram_p50_us` / `histogram_p95_us` /
  `histogram_p99_us`, lifetime nearest-rank percentiles
  read as the upper bound of the bucket the rank lands
  in, so a slow tail still shows in p99 long after those
  calls leave the sample window LATEST reads. A
  percentile landing in the overflow bucket is null —
  there is no finite bound to quote past 5s, only
  `max_us` beside it — and LATENCY RESET clears the
  histogram with the table it lives in, named or full.
  Node-local and in-memory like the rest of the table: a
  follower histograms its own handler times, a restart
  starts the counts over, and nothing is appended to the
  log. `tests/test_op_latency_histogram.py` proves it:
  bucket edges (at a bound, one past it, overflow) with
  reply copies, a p99 tail surviving eviction from the
  sample window, overflow percentiles answering null,
  RESET clearing the counts, and cluster-level status
  over the wire with counts summing to calls and reading
  status logging nothing. The honest limit is the bucket
  width: a histogram percentile is known only to within
  its bucket (a p99 quoted as 50ms means above 25ms, at
  most 50ms), never an exact figure. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: surface the
  lifetime histogram percentiles in LATENCY LATEST and
  DOCTOR, so the advice quotes the lifetime tail beside
  the recent window instead of disclaiming it.
  Since v0.182.0 those percentiles are surfaced there:
  every LATENCY LATEST entry also carries
  `histogram_p50_us` / `histogram_p95_us` /
  `histogram_p99_us` beside the recent-window `p50_us` /
  `p95_us` / `p99_us`, the same lifetime bucket-upper-bound
  figures status reports (null in the overflow bucket), so
  a tail that has left the 16-sample window is quoted in
  the same reply that shows the window forgetting it.
  LATENCY DOCTOR quotes them too: the slow-median and
  tail-spike advice each carry the op's lifetime histogram
  line, a no-issue answer names the slowest lifetime
  histogram p99 beside the slowest recent p50 and the
  failed share, and an op the window no longer flags can
  still be named for a lifetime tail — at least 100 calls
  (below that a histogram p99 is only the maximum of a
  handful of calls, quoted in LATEST but not diagnosed
  from), a histogram p99 at or above the 10ms floor or in
  the overflow bucket past 5s, and either a histogram p50
  itself at or above the floor or a p99 at least ten times
  that p50 — with the recent window's figures quoted
  beside it, whether it still shows slow calls or no
  longer does, and advice to check HISTORY's timestamps,
  compare replicas, and RESET and watch whether the tail
  rebuilds. An op already named for a slow median or a
  tail spike is not named twice. Node-local and pure-read
  like the rest of LATENCY: nothing is appended, RESET
  clears the histogram with the table, and the CLI needs
  no new spelling — `latency latest` prints the new fields
  in its JSON and `latency doctor` prints the new advice.
  `tests/test_latency_histogram_latest_doctor.py` proves
  it: node-level LATEST quoting an evicted tail matching
  status exactly, DOCTOR naming that lifetime tail (and
  the overflow and uniformly-slow-lifetime shapes), the
  under-100-calls shape quoted but not diagnosed, a
  healthy answer quoting the slowest lifetime p99, and
  slow/tail advice carrying the histogram line without a
  duplicate lifetime naming; and cluster-level LATEST and
  DOCTOR over the wire, through a session and the CLI,
  logging nothing. The honest limit is unchanged bucket
  resolution, plus the diagnosis floor itself: a real tail
  on an op with 99 calls is visible in LATEST and in the
  no-issue quote, but DOCTOR will not call it an issue
  until the hundredth call makes the p99 a top percentile
  rather than a maximum. The roadmap is exhausted again,
  so the next real thing is a new roadmap item grounded
  in this project's purpose, proposed by the next run —
  candidate: the lifetime histogram percentiles in INFO
  commandstats, so the `cmdstat_<op>` line carries the
  same tail LATEST, DOCTOR, and status now quote instead
  of stopping at calls/total/avg/max/last.
  Since v0.183.0 the `cmdstat_<op>` line carries them:
  it ends with `histogram_p50_us` / `histogram_p95_us` /
  `histogram_p99_us`, the same lifetime bucket-upper-bound
  figures status and LATENCY LATEST report, so an operator
  scraping INFO text sees the tail that has left the
  16-sample window without a second RPC. A percentile in
  the overflow bucket past 5s reads `null` — the same null
  status and LATEST answer in JSON, never a fabricated
  bound past the last one and never 0, which would read as
  instant — with `max_us` beside it quoting the real worst
  call. The samples and histogram counts themselves stay
  on the status RPC, where lists fit; the line carries
  only the scalars the text form can hold honestly.
  Node-local and pure-read like the rest of INFO: a
  follower reports its own handler times, an INFO call is
  recorded after its reply is built so it first appears
  in the next INFO, a fresh node answers an empty section,
  and nothing is appended to the log; the CLI needs no new
  spelling — `info commandstats` prints the longer line.
  `tests/test_info_commandstats_histogram.py` proves it:
  node-level an evicted tail quoted in the line matching
  status exactly with the text form carrying the line
  verbatim, and an overflow p99 reading `null` beside the
  real `max_us`; and cluster-level commandstats over the
  wire agreeing with status, through a session and the
  CLI, logging nothing. The honest limit is unchanged
  bucket resolution: a `histogram_p99_us=50000` line means
  the lifetime p99 is above 25ms and at most 50ms, and
  `null` says only past 5s, however far past. The roadmap
  is exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: an INFO
  errorstats section over per-op error kinds, so the
  `failed_calls` commandstats lumps together (client
  errors and not_leader redirects alike) split into the
  kinds an operator can act on separately.
  Since v0.184.0 that section exists: INFO gains a
  seventh section, errorstats, one
  `errorstat_<op>_<kind>:count=N` line per non-ok
  outcome kind this node has answered, sorted by op
  then kind. Client errors split into the kinds an
  operator acts on separately — `wrongtype`, `removed`,
  `unknown`, `in_progress`, and `client_error` for every
  other validation or argument error, so free-form
  messages never become unbounded table keys —
  apply-time failures keep their reason
  (`not_an_integer`, `overflow`, `mismatch`,
  `wrongtype`, ...), and `not_leader` redirects and
  `timeout`s count under their own names, charged to
  the node that answered them. It is deliberately wider
  than commandstats' `failed_calls`, which still counts
  only `error` replies and exceptions: a redirect or a
  CAS mismatch is not a failed call, but it is an
  outcome worth counting separately, and the two
  figures now say so instead of lumping them. The same
  per-op counts ride the status RPC's `op_latency`
  entry as `errors`, LATENCY RESET clears them with
  the table they live in, a fresh node answers an empty
  section, and nothing is appended to the log; the CLI
  needs no new spelling — `info errorstats` prints it.
  `tests/test_info_errorstats.py` proves it: kind
  classification for every shape, node-level sorting
  with status agreeing and redirects counted but not
  failed, and cluster-level a follower redirect, a
  malformed INFO, and an incr on a non-integer each
  landing under their own kind over the wire, through
  a session and the CLI, RESET emptying the section,
  logging nothing. The honest limit is the
  classification: `client_error` is still one bucket
  for every argument error, because the messages are
  free-form and inventing a key per message would let
  client input grow the table. The roadmap is exhausted
  again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: surface the errorstats kinds
  in LATENCY DOCTOR, so its failed-call advice names
  the dominant kind (redirects vs client errors vs
  apply-time failures) instead of quoting one lumped
  share.
  Since v0.185.0 DOCTOR names them: the failed-call
  advice quotes the top errorstats kinds over all non-ok
  outcomes (`'client_error' 6, 'not_leader' 3,
  'mismatch' 2 of 11`), counted against that outcome
  total rather than `failed_calls` — kinds are wider,
  counting redirects, timeouts, and apply-time failures
  that are not failed calls — and aims its advice at the
  dominant kind: redirects at client leader discovery,
  timeouts at quorum health, client errors at the
  request, apply-time reasons at the shape of the stored
  values, and unclassified kinds at this node's own
  logs. A node whose failures stay under the floor but
  whose non-ok outcomes clear it (at least five, at
  least a tenth of calls) on a kind that is not a failed
  call is named for those outcomes instead of passing as
  healthy — a follower absorbing a redirect storm now
  diagnoses as one — while kinds that are failed calls
  stay judged by the failed-share floor alone, and
  `wrongtype`, which arrives both ways, takes neither
  shortcut. A no-issue answer quotes the dominant kind
  beside the slowest p50 and failed share. Node-local
  and pure-read like the rest of LATENCY, nothing
  appended, and the CLI needs no new spelling —
  `latency doctor` prints the new advice.
  `tests/test_latency_doctor_errorstats.py` proves it:
  node-level the failed advice splitting kinds against
  the outcome total, a redirect storm, timeouts, and
  apply-time failures each named with their own advice
  and no failures, failed kinds staying under the
  failed floor, and the below-floor and no-kind healthy
  quotes; and cluster-level six real writes landing on
  a follower diagnosing as a redirect storm over the
  wire, agreeing with INFO errorstats, through a session
  and the CLI, logging nothing. The honest limit is the
  classification it inherits: `client_error` is still
  one bucket, and `wrongtype` cannot say whether it was
  rejected before or at apply. The roadmap is exhausted
  again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: carry the per-op errorstats
  kinds in LATENCY LATEST, so the entry DOCTOR's advice
  quotes against shows the same kind split status and
  INFO already report.
  Since v0.186.0 LATEST carries them: each per-op entry
  gains `errors`, the same sorted per-kind counts the
  status RPC's `op_latency` entry and INFO errorstats
  report — empty for an op that has answered nothing
  non-ok — beside `failed_calls`, so the split DOCTOR
  names is checkable against the very entry its advice
  quotes, without a second RPC. It stays wider than
  `failed_calls`: a `not_leader` redirect, a `timeout`,
  or an apply-time failure reason counts in `errors`
  without counting as a failed call, while a client
  error counts in both, and the two figures now sit
  side by side saying so. Node-local and pure-read
  like the rest of LATENCY, LATENCY RESET clears the
  kinds with the table they live in, nothing is
  appended to the log, and the CLI needs no new
  spelling — `latency latest` prints the longer entry
  as JSON. `tests/test_latency_latest_errorstats.py`
  proves it: node-level kinds sorted per op agreeing
  with status exactly, an ok-only op answering empty,
  the copy isolated from the live table, and the
  wider-than-failed split; and cluster-level follower
  redirects and a leader apply-time incr failure each
  landing under their kind over the wire, agreeing
  with INFO errorstats, through a session and the CLI,
  logging nothing. The honest limit is the
  classification it inherits: `client_error` is still
  one bucket, and `wrongtype` cannot say whether it
  was rejected before or at apply. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: errorstats
  kinds in LATENCY HISTORY, so a retained slow call
  says not only that it failed but under which kind.
  Since v0.187.0 HISTORY carries them per call: each
  retained slow entry gains `error_kind`, that call's own
  errorstats kind — `not_leader`, `timeout`, an apply-time
  reason, `client_error`, `error` for a failed call with
  no kind, `other` for an unshaped one — or null for an
  ok slow call, beside `failed`, so a retained call says
  not only that it failed but under which kind. It stays
  wider than `failed` exactly as the per-op `errors`
  counts do: a slow redirect or apply-time failure names
  its kind without being a failed call, while a client
  error is both, and counting the kinds off the ring
  agrees with the LATEST aggregate for the calls the ring
  retains. Fast non-ok calls still never enter the ring,
  node-local and pure-read like the rest of LATENCY,
  LATENCY RESET clears the kinded entries with the ring,
  nothing is appended to the log, and the CLI needs no
  new spelling — `latency history` prints the longer
  entry as JSON. `tests/test_latency_history_errorstats.py`
  proves it: node-level ok, redirect, apply-time, client
  error, kindless, and unshaped slow calls each carrying
  their kind through the events filter, ring kinds
  agreeing with LATEST, a fast redirect staying out, and
  the copy isolated; and cluster-level seeded slow kinds
  over the wire agreeing with INFO errorstats, through a
  session and the CLI, a named RESET dropping them,
  logging nothing. The honest limit is the classification
  it inherits: `client_error` is still one bucket, and
  `wrongtype` cannot say whether it was rejected before
  or at apply. The roadmap is exhausted again, so the
  next real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: per-bucket error-kind counts in LATENCY
  GRAPH, so the sparkline's buckets say whether a slow
  stretch was redirects, timeouts, or real failures.
  Since v0.188.0 GRAPH buckets carry them: each bucket
  gains `errors`, the sorted per-kind errorstats counts
  of the retained slow calls in that bucket — empty for
  an ok-only or empty bucket — beside `count` and
  `max_us`, so a slow stretch on the sparkline says
  whether it was redirects, timeouts, or real failures
  without leaving the graph for HISTORY. It stays wider
  than failed calls exactly as HISTORY's per-call
  `error_kind` does, and summing `errors` over the
  buckets counts the kinds off the filtered ring,
  agreeing with HISTORY and, for the calls the ring
  retains, with the LATEST aggregate. Fast non-ok calls
  still never enter the ring, node-local and pure-read
  like the rest of LATENCY, LATENCY RESET clears the
  kinded buckets with the ring, nothing is appended to
  the log, and the CLI needs no new spelling —
  `latency graph` prints an `error kinds by bucket:`
  line under its caption when any bucket carries a
  kind. `tests/test_latency_graph_errorstats.py` proves
  it: node-level kinds sorted per bucket with empty and
  ok-only buckets empty, bucket sums agreeing with
  HISTORY and LATEST, the events filter re-bucketing
  only what it keeps, a fast redirect staying out, and
  the copy isolated; and cluster-level seeded slow kinds
  over the wire agreeing with INFO errorstats, through
  a session and the CLI, a named RESET dropping them,
  logging nothing. The honest limit is the
  classification it inherits: `client_error` is still
  one bucket, and `wrongtype` cannot say whether it was
  rejected before or at apply. The roadmap is exhausted
  again, so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: a per-bucket failed-call count
  in LATENCY GRAPH beside `errors`, so a bucket says
  how many of its kinded calls were actual failures
  rather than redirects or apply-time outcomes the
  wider kind counts cannot separate.
  Since v0.189.0 GRAPH buckets also carry the narrower
  count: each bucket gains `failed_calls`, how many of
  its retained slow calls were actual failed calls
  (HISTORY's per-call `failed`) beside `errors`, so a
  bucket says how many of its kinded calls were real
  failures rather than redirects, timeouts, or
  apply-time outcomes the wider kind counts cannot
  separate — a bucket of pure redirects reads kinded
  with `failed_calls` 0, and summing `failed_calls`
  over the buckets counts the filtered ring's failed
  calls, agreeing with HISTORY and never exceeding the
  kind total. Fast failed calls still never enter the
  ring, node-local and pure-read like the rest of
  LATENCY, LATENCY RESET clears the counted buckets
  with the ring, nothing is appended to the log, and
  the CLI needs no new spelling — `latency graph`
  prints a `failed calls by bucket:` line under its
  error-kinds line when any bucket holds a failure.
  `tests/test_latency_graph_failed.py` proves it:
  node-level kinded-but-not-failed buckets reading 0
  beside a two-failure bucket, bucket sums agreeing
  with HISTORY under the kind total, the events filter
  re-bucketing only what it keeps, a fast failure
  staying out, and the copy isolated; and cluster-level
  seeded slow kinds over the wire, through a session
  and the CLI, a named RESET dropping them, logging
  nothing. The honest limit is the classification it
  inherits: `client_error` is still one bucket, and
  `wrongtype` cannot say whether it was rejected
  before or at apply. The roadmap is exhausted again,
  so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by the
  next run — candidate: a top-level `failed_calls`
  total in the LATENCY GRAPH reply beside `count`, so
  the headline says how many retained slow calls
  failed without summing the buckets.
  Since v0.190.0 the GRAPH reply carries that headline
  total: a top-level `failed_calls` beside `count`,
  how many of the retained slow calls in the filtered
  ring were actual failed calls — the per-bucket
  `failed_calls` sum (v0.189.0) without summing the
  buckets, agreeing with HISTORY's per-call `failed`
  flags, 0 on an empty ring, and never exceeding
  `count`. It stays narrower than the wider per-bucket
  `errors` kind total, which also counts redirects,
  timeouts, and apply-time outcomes. Fast failed calls
  still never enter the ring, node-local and pure-read
  like the rest of LATENCY, LATENCY RESET clears it
  with the ring, nothing is appended to the log, and
  the CLI needs no new spelling — the `latency graph`
  caption now reads how many of its slow calls failed
  beside the threshold.
  `tests/test_latency_graph_failed_total.py` proves it:
  node-level empty and kinded-but-not-failed rings
  reading 0 beside a two-failure total agreeing with
  the bucket sum and HISTORY, the events filter
  recounting only what it keeps, a fast failure
  staying out, and the copy isolated; and
  cluster-level seeded slow kinds over the wire,
  through a session and the CLI caption, a named RESET
  dropping the total, logging nothing. The honest
  limit is the classification it inherits:
  `client_error` is still one bucket, and `wrongtype`
  cannot say whether it was rejected before or at
  apply. The roadmap is exhausted again, so the next
  real thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: a top-level `errors` kind total in the
  LATENCY GRAPH reply beside `failed_calls`, so the
  headline carries the wider kind split without
  summing the buckets.
  Since v0.191.0 the GRAPH reply carries the wider
  headline split too: a top-level `errors` beside
  `failed_calls`, the per-bucket `errors` kind counts
  (v0.188.0) summed over the filtered ring, sorted by
  kind and empty on an empty or ok-only ring, so the
  headline says whether the retained slow calls were
  redirects, timeouts, apply-time outcomes, or real
  failures without summing the buckets. It agrees with
  HISTORY's per-call `error_kind` flags, stays wider
  than the top-level `failed_calls` total (v0.190.0),
  and its values sum to at most `count`. Fast kinded
  calls still never enter the ring, node-local and
  pure-read like the rest of LATENCY, LATENCY RESET
  clears it with the ring, nothing is appended to the
  log, and the CLI needs no new spelling — `latency
  graph` prints an `error kinds total:` line under its
  per-bucket lines when any kind is present.
  `tests/test_latency_graph_errors_total.py` proves
  it: node-level empty and ok-only rings reading {}
  beside a four-kind total agreeing with the bucket
  sum and HISTORY, the events filter recounting only
  what it keeps, a fast kinded failure staying out,
  and the copy isolated; and cluster-level seeded slow
  kinds over the wire, through a session and the CLI
  total line, a named RESET dropping that op's kinds,
  logging nothing. The honest limit is the
  classification it inherits: `client_error` is still
  one bucket, and `wrongtype` cannot say whether it
  was rejected before or at apply. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: a top-level
  `errors` kind total in the LATENCY HISTORY reply
  beside its entries, so the retained ring's wider
  kind split is readable without scanning every call.
  Since v0.192.0 the HISTORY reply carries that wider
  split beside its entries too: a top-level
  `latency_history_errors`, the filtered entries'
  per-call `error_kind` flags (v0.187.0) counted by
  kind, sorted by kind and empty on an empty or ok-only
  ring, so the retained ring's kind split is readable
  without scanning every call. It agrees with GRAPH's
  top-level `errors` total (v0.191.0) for the same
  filter — both count the same filtered ring through
  one shared helper — stays wider than the entries'
  `failed` flags, and its values sum to at most the
  entry count. Fast kinded calls still never enter the
  ring, node-local and pure-read like the rest of
  LATENCY, LATENCY RESET clears it with the ring, and
  nothing is appended to the log. The CLI needs no new
  spelling and is unchanged: `latency history` still
  prints the entries as JSON, so existing JSON
  consumers keep parsing it; the total rides the wire
  reply for sessions and raw clients.
  `tests/test_latency_history_errors_total.py` proves
  it: node-level empty and ok-only rings reading {}
  beside a four-kind total agreeing with the entries
  and GRAPH, the events filter recounting only what it
  keeps, a fast kinded failure staying out, and the
  copy isolated; and cluster-level seeded slow kinds
  over the wire, through a session and the CLI's JSON
  entries, a named RESET dropping that op's kinds,
  logging nothing. The honest limit is the
  classification it inherits: `client_error` is still
  one bucket, and `wrongtype` cannot say whether it
  was rejected before or at apply. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: a top-level
  failed-call total in the LATENCY HISTORY reply
  beside its entries, mirroring GRAPH's `failed_calls`
  (v0.190.0), so how many retained slow calls actually
  failed is readable without scanning every call.
  Since v0.193.0 the HISTORY reply carries the
  failed-call headline beside its entries too: a
  top-level `latency_history_failed_calls`, how many
  of the filtered entries actually failed, 0 on an
  empty or ok-only ring, so how many retained slow
  calls failed is readable without scanning every
  call. It mirrors GRAPH's top-level `failed_calls`
  (v0.190.0) and agrees with it for the same filter —
  both count the same filtered ring through one
  shared helper — stays narrower than the
  `latency_history_errors` kind total (v0.192.0),
  which also counts redirects, timeouts, and
  apply-time outcomes, and never exceeds the entry
  count. Fast failed calls still never enter the
  ring, node-local and pure-read like the rest of
  LATENCY, LATENCY RESET clears it with the ring, and
  nothing is appended to the log. The CLI needs no new
  spelling and is unchanged: `latency history` still
  prints the entries as JSON, so existing JSON
  consumers keep parsing it; the total rides the wire
  reply for sessions and raw clients.
  `tests/test_latency_history_failed_total.py` proves
  it: node-level empty and ok/kinded-only rings
  reading 0 beside a two-failure total agreeing with
  the entries and GRAPH, the events filter recounting
  only what it keeps, and a fast failure staying out;
  and cluster-level seeded slow calls over the wire,
  through a session and the CLI's JSON entries, a
  named RESET dropping that op's failures, logging
  nothing. The honest limit is the flag it inherits:
  `failed` still cannot say why a call failed — that
  is what the kind total beside it is for. The
  roadmap is exhausted again, so the next real thing
  is a new roadmap item grounded in this project's
  purpose, proposed by the next run — candidate: a
  top-level peak handler time in the LATENCY HISTORY
  reply beside its entries, mirroring GRAPH's
  `peak_us`, so the worst retained slow call is
  readable without scanning every call.
  Since v0.194.0 the HISTORY reply carries the peak
  handler time beside its entries too: a top-level
  `latency_history_peak_us`, the largest `elapsed_us`
  among the filtered entries, 0 on an empty ring, so
  the worst retained slow call is readable without
  scanning every call. It mirrors GRAPH's `peak_us`
  and agrees with it for the same filter — both peak
  the same filtered ring through one shared helper —
  and never sits below the history threshold on a
  non-empty ring. Fast calls still never enter the
  ring, node-local and pure-read like the rest of
  LATENCY, LATENCY RESET clears it with the ring, and
  nothing is appended to the log. The CLI needs no new
  spelling and is unchanged: `latency history` still
  prints the entries as JSON, so existing JSON
  consumers keep parsing it; the peak rides the wire
  reply for sessions and raw clients.
  `tests/test_latency_history_peak.py` proves it:
  node-level empty ring reading 0 beside a peak
  agreeing with the entries and GRAPH, the events
  filter peaking only what it keeps, and a fast call
  staying out; and cluster-level seeded slow calls
  over the wire, through a session and the CLI's JSON
  entries, a named RESET dropping that op's peak,
  logging nothing. The honest limit is the figure it
  inherits: one worst call says nothing about how
  many were nearly as slow — that is what the entries
  and GRAPH's buckets are for. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: the retained
  span (`from_at` / `to_at`) in the LATENCY HISTORY
  reply beside its entries, mirroring GRAPH's span,
  so how far back the retained slow calls reach is
  readable without scanning every call.
  Since v0.195.0 the HISTORY reply carries that
  retained span beside its entries too: top-level
  `latency_history_from_at` / `latency_history_to_at`,
  the earliest and latest `at` stamps among the
  filtered entries in Unix seconds, both None on an
  empty ring and one stamp for a single retained
  call, so how far back the retained slow calls
  reach is readable without scanning every call. It
  mirrors GRAPH's `from_at` / `to_at` and agrees
  with it for the same filter — both span the same
  filtered ring through one shared helper, min/max
  rather than first/last so out-of-order stamps
  still span every retained call. Fast calls still
  never enter the ring, so they never stretch the
  span, node-local and pure-read like the rest of
  LATENCY, LATENCY RESET clears it with the ring, and
  nothing is appended to the log. The CLI needs no new
  spelling and is unchanged: `latency history` still
  prints the entries as JSON, so existing JSON
  consumers keep parsing it; the span rides the wire
  reply for sessions and raw clients.
  `tests/test_latency_history_span.py` proves it:
  node-level empty ring reading None/None beside a
  span agreeing with the entries and GRAPH even when
  recorded out of stamp order, the events filter
  spanning only what it keeps, and a fast call
  staying out; and cluster-level seeded slow calls
  over the wire, through a session and the CLI's JSON
  entries, a named RESET dropping that op's stamps,
  logging nothing. The honest limit is the stamps it
  inherits: the span says when the retained slow
  calls landed, not whether the gaps between them
  were quiet or merely fast — that is what the
  entries and GRAPH's buckets are for. The roadmap is
  exhausted again, so the next real thing is a new
  roadmap item grounded in this project's purpose,
  proposed by the next run — candidate: a top-level
  entry count in the LATENCY HISTORY reply beside
  its entries, mirroring GRAPH's `count`, so how
  many slow calls are retained is readable without
  counting every call.
  Since v0.196.0 the HISTORY reply carries that
  entry count beside its entries too: a top-level
  `latency_history_count`, how many entries exactly
  the filtered view retains, 0 on an empty ring and
  never past the history cap, so how many slow calls
  are retained is readable without counting every
  call. It mirrors GRAPH's `count` and agrees with
  it for the same filter — both count the same
  filtered ring — and it bounds the headlines beside
  it: `latency_history_failed_calls` and the
  `latency_history_errors` values never exceed it.
  Fast calls still never enter the ring, so they
  never inflate the count, node-local and pure-read
  like the rest of LATENCY, LATENCY RESET clears it
  with the ring, and nothing is appended to the log.
  The CLI needs no new spelling and is unchanged:
  `latency history` still prints the entries as
  JSON, so existing JSON consumers keep parsing it;
  the count rides the wire reply for sessions and
  raw clients.
  `tests/test_latency_history_count.py` proves it:
  node-level empty ring reading 0 beside a count
  agreeing with the entries and GRAPH, the events
  filter counting only what it keeps, and a fast
  call staying out; and cluster-level seeded slow
  calls over the wire, through a session and the
  CLI's JSON entries, a named RESET dropping that
  op's entries from the count, logging nothing. The
  honest limit is the figure it inherits: the count
  says how many slow calls are retained, not how
  many ever happened — older ones fall off the ring
  at the cap, which is what the threshold and cap
  beside it are for. The roadmap is exhausted again,
  so the next real thing is a new roadmap item
  grounded in this project's purpose, proposed by
  the next run — candidate: a top-level total
  handler time (`latency_history_total_us`) in the
  LATENCY HISTORY reply beside its entries, summing
  the filtered entries' `elapsed_us`, so the retained
  slow calls' combined handler time is readable
  without scanning every call.
  Since v0.197.0 the HISTORY reply carries that
  total handler time beside its entries too: a
  top-level `latency_history_total_us`, the sum of
  the filtered entries' `elapsed_us`, 0 on an empty
  ring and never below `latency_history_peak_us` on
  a non-empty one, so the retained slow calls'
  combined handler time is readable without
  scanning every call — and with
  `latency_history_count` beside it, their mean
  handler time is one division away. Fast calls
  still never enter the ring, so they never inflate
  the total, node-local and pure-read like the rest
  of LATENCY, LATENCY RESET clears it with the
  ring, and nothing is appended to the log. The CLI
  needs no new spelling and is unchanged: `latency
  history` still prints the entries as JSON, so
  existing JSON consumers keep parsing it; the
  total rides the wire reply for sessions and raw
  clients.
  `tests/test_latency_history_total.py` proves it:
  node-level empty ring reading 0 beside a total
  agreeing with the entries' own sum and bounded by
  the peak and count beside it, the events filter
  summing only what it keeps, and a fast call
  staying out; and cluster-level seeded slow calls
  over the wire, through a session and the CLI's
  JSON entries, a named RESET dropping that op's
  entries from the total, logging nothing. The
  honest limit is the figure it inherits: the total
  sums only the retained slow calls, not every
  call's handler time — older ones fall off the
  ring at the cap, and fast calls never enter it.
  The roadmap is exhausted again, so the next real
  thing is a new roadmap item grounded in this
  project's purpose, proposed by the next run —
  candidate: a top-level `total_us` in the LATENCY
  GRAPH reply beside its `count` and `peak_us`,
  mirroring HISTORY's `latency_history_total_us`,
  so the graphed ring's combined handler time is
  readable without summing its buckets.
