## Why

`--max-memory` is enforced against an accounted size that is far from the memory the process really uses. Measured against the Go heap (500K small strings, 300K counters, sets, hashes, lists):

| data | real heap / accounted |
|---|---|
| small strings (16-byte key and value) | 5.5x |
| counters | 9.4x |
| one set of 500K members | 4.6x |
| 50K sets or hashes of 10 elements | 2.2-2.8x |
| 1 KB strings | 1.26x |
| lists in cluster mode | 0.34x (over-counted) |

A node given `--max-memory=1GB` and filled with small keys grows to about 5 GB before it rejects a write; a node holding replicated lists rejects writes at a third of its budget. Tiered storage spills at the same wrong point.

## What Changes

- Accounted memory approximates the heap the data occupies: allocation size classes for strings, a per-key overhead (map slot, key, value header), per-element overheads for sets and hashes and their CRDT stamps, and corrected estimates for counters and lists.
- The memory limit, tiered-storage budget and reported memory usage all use the corrected figure. **BREAKING**: with the same `--max-memory`, a node now accepts fewer keys — as many as actually fit in that much RAM.
- A test measures the Go heap for each data type, in standalone and cluster mode, and requires the accounted figure to stay within a tolerance of it.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `memory-management`: accounted memory must track real memory use within a stated tolerance.

## Impact

- `internal/store`: size formulas (`StoredValue`, containers, counters, lists), limit checks, usage reporting, tiering budget.
- No wire-protocol or replication change: accounting is local to a node and derived from the data, so replicas and the commit log are unaffected.
- Operators: existing `--max-memory` values admit fewer keys than before; LSM mode is unaffected in behavior (its cache already counted a per-entry overhead).
