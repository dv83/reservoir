## 1. Transport

- [x] 1.1 Add `peerStream`: own connection, bounded queue, waiting send, lagging state, shard resync, break detection
- [x] 1.2 Apply data messages in the receiving connection's goroutine; close and wait for accepted connections on stop
- [x] 1.3 Broadcast to every known peer with background reconnection; drop connections of an id replaced at the same address

## 2. Cluster manager

- [x] 2.1 Send replication batches and anti-entropy traffic over streams; block writers when the event queue is full
- [x] 2.2 Remove the retry, failed-event and persistent queues; report per-peer statistics
- [x] 2.3 Return a timed-out peer to the membership when its heartbeats resume

## 3. Tests

- [x] 3.1 A slow receiver gets every event of a burst and stays in the membership
- [x] 3.2 A receiver that stops reading does not block writers for long, and catches up when it reads again
- [x] 3.3 Multi-node: a burst larger than all queues converges without anti-entropy rounds; a broken connection and a joining node are resynced
- [x] 3.4 A peer silent past the node timeout returns

## 4. Verify

- [x] 4.1 `go test ./... -race` and the LSM-mode store suite pass
- [x] 4.2 Repeat the three-node measurement (400K RPUSH, 400K SET) before and after; freeze a node under load
