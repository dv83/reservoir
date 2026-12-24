## Why

Under sustained writes the cluster silently loses replication events. After 400K RPUSH on one node of three, the other two held 256K elements and caught up only 22 minutes later, through anti-entropy; 400K SETs left them 5% short. Messages are dropped at three points in a row: the per-connection send queue, the receiver's 1000-message queue (the sender never learns), and the sender's event queue, whose overflow store itself discards old events. A peer that was cut off for more than five seconds is worse off: it is removed from the membership and never returns, even when its heartbeats resume.

## What Changes

- Replication events and anti-entropy digests travel on their own connection per peer, separate from heartbeats and votes, and the receiver applies them as it reads. A receiver that cannot keep up slows the sender through TCP instead of losing messages, and heartbeats are not delayed by it.
- When a peer's outgoing queue is full, writers on the sending node wait: write throughput settles at what the peers can apply.
- The wait is bounded. A peer that stops making progress is declared lagging: its queue is discarded, writers stop waiting for it, and once it reads again it is brought up to date by sending it the state of every shard. The same full resync follows a broken connection and a node joining, so a new node receives the data set at once rather than over several anti-entropy rounds.
- A peer removed after the node timeout returns to the membership when its heartbeats resume.
- The retry queue, failed-event map and in-memory "persistent" queue are removed; nothing needs them once delivery does not drop.
- Replication statistics report each peer's queue, lag and resyncs.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `cluster-replication`: adds requirements for delivery under load and for bringing a lagging, reconnected or new peer up to date.
- `cluster-membership`: failure detection is independent of replication load, and a peer that is heard from again returns.

## Impact

- `internal/cluster`: transport, replication loop, anti-entropy, membership; `internal/server/ui.go` (statistics).
- Wire format unchanged: the same messages over one more connection, so old and new nodes interoperate.
- Behavior: a burst of writes on a cluster node may now be slowed to the speed of its peers; before, it was fast and the peers diverged.
