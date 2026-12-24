## Context

`rgaList` holds a map from element id to element. Every list operation calls `visible()` or `values()`, which collect the live elements and sort them by (pos, id), then `rematerialize` builds a new deque from the result. `posBounds()` and `length()` scan the map. Local pushes only ever add at the ends; remote inserts and deletes may land anywhere.

## Goals / Non-Goals

**Goals:** O(1) amortized push/pop at the ends in cluster mode; cheap near-end inserts from a concurrently pushing peer; identical visible results and identical replicated state.

**Non-Goals:** changing positions, ids or the interleaving behavior of concurrent pushes; sub-linear middle operations (LREM, LSET by index and LTRIM stay as they are in Redis terms).

## Decisions

1. **Order index.** `rgaList` keeps its live elements sorted by (pos, id) in a chunked sequence (`seq`): a ring of ring-buffer chunks of at most 512 elements. Ends are O(1); a position in the middle is found by binary search over chunks and costs a shift inside one chunk. *Alternatives:* a flat ring buffer — tried first; fine at the ends, but a peer's concurrent pushes land hundreds of thousands of elements from the end and each one moved half the array (700 applies a second). A balanced tree or skip list — O(log n) everywhere but slower at the ends, which is where almost all operations happen, and more memory per element.
2. **The read deque uses the same structure.** `Deque` is rebuilt on `seq`, so the read view takes the same middle inserts cheaply. Plain (standalone) lists use it too; their end operations cost the same as before, an index lookup in the middle of a long list walks the chunks (about 0.2 µs at 100K elements instead of 0.07).
3. **View steps instead of rebuild.** Index changes are recorded as steps (insert at i, remove at i, set at i) and applied to the read deque under the list lock; if the steps cannot be used (a decoded list whose index is not built yet, an adopted incarnation) the deque is rebuilt from the index once.
4. **Counters.** Live count and min/max position are kept incrementally. Bounds only move outward (they are not shrunk when tombstones are collected), which the position scheme already tolerates: any position beyond everything seen is valid.
5. **Not persisted.** The index is derived state: a decoded list starts with a stale index and builds it by one sort on first use. The deque's accounted size now depends only on its element count and bytes, so the capacity field of the stored format is written but no longer read.

**Convergence:** unchanged. The visible list is still the live elements ordered by (pos, id); a randomized test compares the incremental index against a from-scratch sort after every step, under reordered and duplicated delivery.

## Risks / Trade-offs

- A bug in incremental maintenance would show a node a wrong order without affecting replicated state → the randomized model test, plus the existing convergence tests, run against it.
- Extra 8-16 bytes per element → included in the accounted per-element overhead and checked by the calibration test.
- The deque is shared with standalone lists → benchmarked before and after (below); the model test drives the structure through chunk splits and merges against a plain slice.

## Results

Store level, one replicated list:

| | before | after |
|---|---|---|
| 5000 push/pop rounds (both ends) on a 300K-element list | did not finish (each write re-sorted 300K elements) | 11 ms (9 ms on a 10-element list) |
| applying a peer's 100K pushes that interleave with 100K local ones | 727 a second with a flat ring index | 138 ms in total |

Three-node cluster on one machine, redis-benchmark with 50 clients and pipeline 16:

| | before | after |
|---|---|---|
| RPUSH to one list, 20K elements | 265 rps | 70-116K rps |
| RPUSH to one list, 400K elements | not feasible | 80-88K rps |
| LPOP on another node at the same time | not feasible | 57-70K rps |

Standalone lists (store-level, ns per operation, three runs each): push/pop pairs 310-480 before and 350-470 after; LRANGE 0 99 on 100K elements 1150 → 1060; LINDEX in the middle of 100K elements 75 → 235.

Found while measuring, not caused by this change and not fixed here: under sustained load the cluster transport drops incoming replication messages when its 1000-message queue is full ("Incoming queue full, dropping message"); the sender is not told and does not resend, so the receivers stay behind until anti-entropy reaches the key's shard. It affects every data type (400K SETs at 220K rps left the other nodes 5% short) and is visible on a hot list because list writes are now fast enough to outrun the receiver.

Measured afterwards: with 400K RPUSH on one node, the other two stayed at about 256K-295K elements and reached 400K after 22 minutes, through anti-entropy; the full LRANGE output was then identical on all three.
