## Why

In cluster mode every list write — a push, a pop, an applied replication delta — re-sorts all of the list's elements and rebuilds its read view, and also scans every element to find the next position and the length. A write therefore costs O(n log n) in the list's length: 200 pushes of 1000 elements onto one list did not finish in two minutes, so a queue of a few hundred thousand entries is unusable on a clustered node, while the same list on a standalone node takes microseconds per push.

## What Changes

- A replicated list keeps its live elements in list order between writes, so a push or pop at either end is O(1) and an element landing anywhere else (a concurrent push from another node) costs about a microsecond regardless of list length.
- The list's length and position bounds are maintained incrementally instead of by scanning.
- The read view is updated in place by the same steps instead of being rebuilt.
- No change to the replicated state, the wire format, the commit log format or the convergence rule: the order is still (position, element id), only how a node maintains it changes.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `list-commands`: adds a requirement that the cost of end operations does not grow with list length, in cluster mode as well.

## Impact

- `internal/store`: the list CRDT (`crdt_list.go`, `crdt_list_store.go`), the list deque (rebuilt on a chunked sequence, shared with standalone lists), list decoding, the per-element memory constant.
- Memory: about 8-16 bytes more per element of a replicated list (the order index), covered by accounted memory.
