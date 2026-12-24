## 1. Order index

- [x] 1.1 Add a chunked sequence with insert/remove/search at any index, rebuild the list deque on it (`InsertAt`/`RemoveAt`), test both against a slice model
- [x] 1.2 Keep live elements ordered in `rgaList` with incremental length and bounds; record view steps; rebuild fallback
- [x] 1.3 Use the index in push, pop, LSET, LREM, LTRIM and delta application; update the read view in place

## 2. Tests

- [x] 2.1 Randomized test: incremental order equals a from-scratch sort after every local and remote step, with reordered and duplicated deltas
- [x] 2.2 Cost test: pushes and pops on a large replicated list cost about the same as on a small one
- [x] 2.3 Multi-node test in `internal/server/cluster_e2e_test.go`: concurrent pushes to one large list converge to the same order on every node

## 3. Verify

- [x] 3.1 Recalibrate the per-element memory constant; `go test ./... -race` and the LSM-mode store suite pass
- [x] 3.2 Measure RPUSH/LPOP throughput on a clustered node before and after
