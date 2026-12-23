## 1. Calibration test

- [x] 1.1 Add a test that measures the Go heap for strings (small, medium, large), counters, sets, hashes and lists, standalone and cluster, and requires accounted memory within [0.75, 1.35] of it (fails today)

## 2. Accounting

- [x] 2.1 Add `allocSize` and the per-key overhead; route the limit check, tiering budget and usage reporting through one used-memory function
- [x] 2.2 Add per-element overheads to set and hash byte counters and their CRDT maps
- [x] 2.3 Correct the counter and list estimates

## 3. Verify

- [x] 3.1 Update tests that assert exact byte counts; `go test ./... -race` and the LSM-mode store suite pass
- [x] 3.2 Document the change of `--max-memory` meaning in CLAUDE.md
