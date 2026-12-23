## Context

Accounting is the sum of per-value sizes kept in `shard.memoryUsage` and `totalMemory`, updated by every write. The sizes count payload bytes only: string lengths, sometimes the 96-byte value header, never the map slot, the key's allocation, allocator rounding, or per-element map overhead. LSM mode already adds a per-entry overhead (`cachedEntries x 144`) after the same problem showed there.

## Goals / Non-Goals

**Goals:** accounted memory within about 25% of the Go heap used by the data, for every type, standalone and cluster; O(1) per write; create/delete symmetry preserved.

**Non-Goals:** exact accounting (Go's maps and allocator make that impractical); accounting for the runtime, connection buffers or the commit log; eviction.

## Decisions

1. **Per-key overhead applied at the read side.** Used memory is `totalMemory + keys x 144` (per shard: `memoryUsage + keyCount x 144`), one function used by the limit check, tiering and reporting. Writes keep their current deltas, so the two dozen accounting sites and their symmetry are untouched. The constant is the measured cost of a small string key beyond its payload and equals the LSM cache's `lsmEntryOverhead`, which becomes this same constant. *Alternative:* add the overhead in every create/delete site — more invasive, same result.
2. **Allocation size classes for string values.** A string's bytes are rounded to the Go allocator's size class (`allocSize`), which matters for mid-size values (a 1030-byte value occupies 1152).
3. **Per-element overheads inside the container byte counters.** The incremental counters of sets and hashes (and their CRDT maps) add a calibrated constant per element, so container sizes stay O(1) and symmetric.
4. **Counters and lists.** A PN-counter's estimate covers its maps; the cluster list estimate counts each RGA element once (today it counts the element struct and value on top of the deque, three times the heap).
5. **Calibration is enforced by a test** that builds each kind of data, reads `runtime.MemStats`, and requires accounted/heap within [0.75, 1.35]. Constants live in one file with the measurement they came from.

**Convergence:** none of this is replicated or logged; each node derives sizes from its own data, so no conflict rule is involved.

## Risks / Trade-offs

- Existing deployments hit the limit earlier with the same setting → documented as breaking; it is the limit that was promised.
- Constants depend on the Go version's map and allocator → the calibration test fails when they drift.
- LSM records store a value's accounted size; records written before this change carry old sizes → cache accounting stays symmetric (the stored size is used on both load and eviction) and corrects itself as keys are rewritten.

## Results

Accounted / heap after the change (`TestAccountedMemoryTracksHeap`), standalone and cluster:

| data | before | after |
|---|---|---|
| strings, 16 B key and value | 0.18 | 1.00 |
| strings, 40 B key, 100 B value | 0.48 | 1.03 |
| strings, 1 KB / 40 KB value | 0.79 / 0.97 | 0.99 / 0.99 |
| counters (standalone / cluster) | 0.11 / 0.07 | 1.04 / 1.03 |
| one large set (standalone / cluster) | 0.25 / 0.38 | 0.99 / 1.00 |
| many small sets | 0.35 / 0.41 | 1.03 / 1.00 |
| one large hash | 0.37 / 0.48 | 1.01 / 1.01 |
| many small hashes | 0.39 / 0.42 | 0.96 / 0.86 |
| many small lists | 0.87 / 2.77 | 1.06 / 0.97 |
| one large list (cluster) | 42 | 0.91 |

Found on the way and fixed here: a write to a replicated (CRDT) list added the
list's whole accounted size again instead of the difference, because lists do
not cache their size (the 42x above), and the list size walked every element on
each write.

End to end, `--max-memory=256MB`, redis-benchmark SET of random 16-byte values:
before, the server held 5.8M keys at 1440 MB RSS and still accepted writes;
after, it rejects writes at 1.5M keys and 408 MB RSS. RSS exceeds the limit by
the garbage collector's headroom; a Go soft memory limit derived from
`--max-memory` would narrow that at some CPU cost near the limit (not done).

Not addressed: a push to a CRDT list still rebuilds the list's read view,
O(n log n) per push.
