## Context

A write is queued (50,000 events), batched by 100, handed to a transport-wide queue, then a per-peer queue (256 messages), written to TCP, read by the peer into a queue of 1000 messages shared by all senders and message types, and handled by one goroutine that also handles heartbeats and votes. Every hand-off drops when full.

Every replicated operation converges under duplicate and reordered delivery, and the anti-entropy digest of a shard contains its whole CRDT state, so state can always be used to repair a gap in events.

## Goals / Non-Goals

**Goals:** no silent loss between live nodes; heartbeats unaffected by replication load; a dead or hung peer cannot stop writes for more than a few seconds; prompt catch-up after a gap.

**Non-Goals:** synchronous replication or acknowledged writes; surviving the loss of the sending node before its events left; a durable replication log.

## Decisions

1. **A separate data connection per peer** (`peerStream`) carries replication pushes and anti-entropy traffic. Heartbeats, votes and membership messages keep the existing connection and queue. *Alternative:* priorities within one connection — the receiver would still have to read past data to find a heartbeat.
2. **The receiver applies data messages in the connection's own goroutine.** No queue means nothing to overflow: while it applies, it does not read, and TCP stops the sender. Order per sender is kept, senders are applied in parallel. Accepted connections are closed and waited for on shutdown so nothing is applied to a stopped store.
3. **Bounded queue per peer, writers wait.** A stream holds up to 1024 messages or 64 MB. When it is full, the replication loop waits, the event queue fills and writers block in `queueReplication`, after their local apply and without holding any lock. *Alternative:* never block and rely on resync — a sustained burst would send the whole data set over and over.
4. **Lagging peers.** If no room appears within 2 s, or the oldest queued message is older than 10 s when the queue is full, the peer is lagging: its queue is dropped and its events are skipped. When its connection accepts data again the flag is cleared first and all shards are marked for resync after that, so an event is either sent or included in a digest taken later.
5. **Resync is the existing shard digest, pushed.** The stream's worker sends the marked shards one by one, interleaved with live events. A peer's anti-entropy request marks one shard; a full resync marks all. The worker computes digests itself, so no message handler ever blocks on sending.
6. **A broken data connection implies a gap** (bytes in socket buffers are lost), so reconnecting marks all shards. A reader on the connection detects the break even when nothing is being sent. A new stream starts with all shards marked, which also covers joining nodes.
7. **Membership.** A timed-out peer is kept aside; a heartbeat from it restores it. Broadcasts go to every known peer address and reconnect in the background instead of forgetting a peer whose connection failed. When a node registers under an address another id used (a restart generates a new id), the old id's connections are closed so that it is not sent everything twice.

**Convergence:** resync and live events may overlap, arrive twice or out of order. Every entry applies under the type's existing conflict rule (LWW stamp, max-merge, element merge, reset points), all idempotent and commutative, so the result does not depend on it. Skipped events are covered because the digest is taken after skipping stops.

## Risks / Trade-offs

- One slow peer slows writes on the others → bounded by the lagging rule; visible in the statistics.
- A joining or reconnecting node receives the full state from every peer → redundant traffic, but each peer may hold writes the others have not received yet.
- A peer that is always slower than the write rate keeps being resynced → it converges when the load drops; the lagging count shows it.
- Old nodes send replication on their heartbeat connection → while such a node's data is applied, its heartbeats wait; only during a rolling upgrade.

## Results

Three nodes on one 4-core machine, redis-benchmark on node 1 with 50 clients and pipeline 16:

| | before | after |
|---|---|---|
| 400K RPUSH to one list | 116K rps; the others stop at 258K elements (22 minutes to converge) | 73K rps; all equal 4.0 s after the last write |
| 400K SET | 319K rps; the others 1.2% short after 20 s | 290K rps; all equal 0.2 s after the last write |

One node frozen (SIGSTOP) while 1.5M SETs were written: writes finished at 222K rps, the frozen node was marked lagging and removed from the membership; after SIGCONT it returned and held all 1.49M keys within 2.3 s.

In TestSlowReceiverGetsEveryEvent a peer that needs about 50 us per event receives 80K events without one being skipped; in TestHungReceiverDoesNotBlockWriters the longest writer stall equals the configured wait (0.3 s in the test, 2 s by default).
