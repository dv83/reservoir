# Design

## Context

- The store is 256 shard maps of `*StoredValue`, guarded by per-shard RWMutexes.
  Commands, CRDT merges, TTL registers and tombstones all operate on these maps
  and on side maps (`tombstones`, `ttlRecs`, `expiry`).
- Several operations scan every key: anti-entropy digests (one shard at a time),
  KEYS, the expiry reaper, FLUSHALL, tombstone and TTL garbage collection, stats.
- Durability is the commit log plus recovery replay; convergence state (element
  stamps, generations, tombstones) is not persisted and is rebuilt by
  anti-entropy after a restart.
- The target workload is many small keys, where per-key RAM is the limit.

## Goals / Non-Goals

**Goals:**
- Number of keys bounded by disk; RAM bounded by `--max-memory`.
- Same commands, Redis semantics and multi-master convergence as memory mode.
- Restart without replaying a log; convergence state persisted.

**Non-Goals:**
- Containers larger than RAM (one container is still loaded whole; a per-element
  layout is a follow-up).
- Partitioning the keyspace across nodes.
- Migrating an existing memory-mode commit log (a node can be re-seeded by
  anti-entropy from its peers).

## Decisions

### Decision 1: Pebble as the engine

Pure Go (no cgo), production-proven in CockroachDB, with batches, snapshots,
range iteration and a configurable block cache. Alternatives: BadgerDB (value
log separation, but heavier GC tuning and less active), RocksDB via cgo (build
and deployment cost), bbolt (B+tree, write amplification for random small
writes).

### Decision 2: the shard maps become a write-through cache

Rewriting every command against an iterator API is the cost that made an LSM
engine the Phase 2 option. Instead, each shard map stays the working set: a
command loads the key on a miss, runs its existing logic on the in-memory
`StoredValue` under the shard lock, and persists the key's resulting state
before releasing the lock. All entries are therefore clean and can be evicted at
any time, using the CLOCK bit Phase 1 added.

- Map access goes through `shard.get`, `shard.put` and `shard.del`, so a miss
  loads and a change persists in one place; a test checker compares cache and
  engine after every operation in the whole store suite.
- Containers are encoded whole, which is fine for the target (small values);
  large containers are the non-goal above.

### Decision 3: key layout and codec

Pebble keys are `kind | shard | user key` with one-byte kind and shard prefixes:

| kind | value |
|---|---|
| `v` | the encoded `StoredValue`: type, LWW stamp, value or CRDT state, TTL deadline and TTL register, generation |
| `t` | key tombstone stamp and deletion time |
| `x` | expiry index: `x | deadline | shard | key`, for the reaper |
| `g` | global records: flush stamp, node origin |

The codec is a versioned binary encoding of every CRDT (LWW set adds and
removes, hash fields, RGA elements, PN-counter slots), with round-trip property
tests. A shard digest is one range scan over `v | shard` and `t | shard`.

### Decision 4: durability through Pebble's WAL

In LSM mode the commit log is off. Each command writes one Pebble batch; batches
are committed without fsync and the WAL is synced every 100ms, matching today's
commit-log window (an acknowledged write can be lost only in a crash within that
window). `--lsm-sync-writes` syncs every batch for stricter durability.

### Decision 5: memory budget

`--max-memory` is split between the key cache (shard maps) and Pebble's block
cache and memtables. The cache evicts by CLOCK when its share is full; nothing is
ever lost by eviction because entries are clean.

## Risks / Trade-offs

- Every write costs an encode and a Pebble batch: lower peak write throughput
  than memory mode. Benchmarks decide whether to batch across commands.
- Cache misses cost an LSM read; random reads over a cold keyspace are bound by
  the disk.
- Whole-container encoding makes a write to a large container O(size)
  (resolved for sets and hashes by task 5.3; lists are still encoded whole).
- A missed persist call would make the cache and the engine diverge until the
  entry is evicted; the cache-vs-engine checker over the full suite guards it.

## Store-level measurements after task 2.3

`go test ./internal/store/ -run x -bench BenchmarkStorage -benchtime 2s`
(4 goroutines on 4 cores, 16-byte keys and values, no network):

| | memory | LSM, cache holds all | LSM, 4MB cache |
|---|---|---|---|
| SET (new keys) | 0.8-1.0 us | 4.6 us | 4.6 us |
| GET (random of 200K) | 120-160 ns | 142 ns | 1.2-1.3 us |

- A GET from the cache costs what it costs in memory mode; a miss costs about
  1.2us (Pebble read from its block cache, then a cache fill).
- A SET costs about 3.6us more than in memory mode, a store-level ceiling of
  roughly 220K SETs per second on this machine, close to today's end-to-end
  rate (100-160K), so LSM mode will lower peak write throughput until task 5.2.
  Profile: about a third of the time is the existence read for a new key
  (Pebble's Get builds an iterator; bloom filters, now enabled, help only for
  data already in sstables), about 13% the commit, about 12% compaction.

## End-to-end measurements (task 5.1)

redis-benchmark against one server on 4 cores, 50 clients, 32-byte values,
random keys from a 2.5M range (~1.58M distinct keys with 2.5M requests,
~0.82M with 1M). "RSS" is the server's resident memory after the phase.

Pipelined (`-P 16`, 2.5M requests per phase):

| mode | SET rps | SET p99 | GET rps | GET p99 | RSS after SET / GET | disk |
|---|---|---|---|---|---|---|
| memory | 268K | 11.7 ms | 412K | 7.9 ms | 546 / 666 MB | - |
| memory + commit log | 207K | 15.9 ms | 402K | 8.2 ms | 619 / 772 MB | 182 MB |
| LSM, 64 MB budget | 65K | 8.4 ms | 67K | 6.8 ms | 156 / 165 MB | 29 MB |
| LSM, 1 GB budget (all cached) | 90K | 23.0 ms | 241K | 12.0 ms | 745 / 871 MB | 29 MB |

Not pipelined (`-P 1`, 1M requests per phase):

| mode | SET rps | SET p99 | GET rps | GET p99 | RSS after SET / GET |
|---|---|---|---|---|---|
| memory | 80K | 1.1 ms | 79K | 1.0 ms | 248 / 310 MB |
| memory + commit log | 73K | 2.0 ms | 77K | 1.1 ms | 286 / 364 MB |
| LSM, 64 MB budget | 48K | 5.4 ms | 53K | 4.6 ms | 147 / 159 MB |

Findings:

- The memory bound holds: with a 64 MB budget the server stays at ~160 MB
  RSS (cache, Pebble block cache and memtables, Go runtime) for a dataset that
  takes 670-770 MB in memory mode, and reads no longer grow it (before the
  key-aliasing fix RSS reached ~700 MB after the GET phase).
- Without pipelining LSM mode delivers 60-70% of memory mode's throughput
  with p99 around 5 ms; pipelined clients expose the per-write cost: SETs run
  at about a third of memory mode with the commit log, even when every key is
  cached (90K vs 207K). This is the cost task 5.2 targets.
- Cache misses dominate GET with a small budget (67K vs 241K all-cached),
  as expected for uniformly random reads over a keyspace 10x the budget.
- Pebble's compressed sstables take 29 MB for data whose commit log takes
  182 MB.

## Per-write cost (task 5.2)

Profile of a store-level SET of a new key before this task: 51% the existence
read (`Pebble.Get` builds an iterator and seeks every level), 35% the flush
(of which the Pebble commit is about half), the rest the store itself.

**Key filter.** Each shard keeps an in-memory Bloom filter of the keys that
have a record in the engine (`internal/store/lsm_filter.go`). A key the filter
has never seen has no record, so the read is skipped. Keys are added when
their record is written and never removed; the filter is rebuilt from the
startup scan (which already counts keys) and reset per shard by FLUSHALL. It
grows in doubling layers. Cost: about 12 bits (1.5 bytes) of RAM per key ever
written, on top of the cache budget; reported as `key_filter_bytes` in
`/api/lsm`. The cache-vs-engine checker also asserts that every record's key
is in the filter.

**Commit outside the shard lock: rejected.** After the filter the Pebble
commit is about a third of a SET, most of it the WAL append and memtable
insert, which a group commit does not remove; the shard lock is one of 256,
so holding it across the commit costs little concurrency. Releasing the lock
before the commit would break the invariant the read path relies on — when a
shard is unlocked the engine is current, so a cache miss may read it — and
need a pending-write overlay for evicted and deleted keys. Expected gain
under 15%, not worth the risk. A 32 MB memtable (instead of 4 MB) was also
tried: no gain.

Store-level SET of a new key: 4.6 us -> 3.3 us (memory mode 1.0 us).

End to end, same setup as 5.1, also including the reply-flush fix (one write
per pipelined batch) that landed in between and lifts every mode:

| mode | SET rps | GET rps | RSS after GET |
|---|---|---|---|
| memory + commit log, -P 16 | 404K | 827K | 771 MB |
| LSM 64 MB, -P 16 | 151K (was 65K) | 145K (was 67K) | 175 MB |
| LSM 1 GB (all cached), -P 16 | 239K (was 90K) | 927K (was 241K) | 748 MB |
| LSM 64 MB, -P 1 | 86K (was 48K) | 92K (was 53K) | 154 MB |

Without pipelining LSM mode now matches memory mode (about 80K rps: the
network round trip dominates). Open: a GET that misses the cache costs about
3 us at the store level (it was 1.2 us before eviction was made strict),
because every miss fills the cache and triggers eviction.

## Per-element records for large sets and hashes (task 5.3)

A set or hash with more than 128 entries is stored split
(`internal/store/lsm_split.go`): the key's record keeps a header (type,
stamps, accounted size, a "split" flag) and each element has its own record
under `'e' | shard | uvarint(len(key)) | key | element`, holding membership
and the element's CRDT stamps (for a hash field: value, stamp, tombstone).

- Containers record which elements changed since the last flush, through the
  same mutation helpers that keep their byte counts; a flush writes only
  those records and the header. A rebuilt container (reset by a flush stamp or
  key tombstone) loses its tracking and is rewritten in full.
- The cache still holds a container whole: a miss reads the header and scans
  the element records.
- A container stays split until its key is deleted, expires or gets another
  value; its element records are then removed by one range delete, placed
  before the batch's writes so a new value written in the same lock section
  survives. Small containers stay inline, so the many-small-keys case pays
  no range tombstones.
- The cache-vs-engine checker reads split containers back from their element
  records and rejects orphan element records; under the checker the
  threshold is 3, so the whole store suite exercises the split form.

2000 SADD + 2000 HSET at the store level: 15 ms into small containers, 21 ms
into 200K-element ones (before: the suite's 10-minute limit was not enough).
End to end, redis-benchmark SADD/HSET growing one set and one hash to 300K
elements in LSM mode: 50K rps each (memory mode: about 100K).

Not covered: lists (their RGA is encoded whole), and reads — SISMEMBER or
HGET on an uncached large container load all of it.
