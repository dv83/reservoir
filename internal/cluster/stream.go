package cluster

import (
	"encoding/gob"
	"net"
	"sync"
	"time"

	"reservoir/pkg/logger"
)

// Limits of a peer's data stream. Variables so tests can shorten them.
var (
	streamMaxMessages = 1024
	streamMaxBytes    = int64(64 << 20)
	// streamMaxWait bounds how long a full queue holds up the sender before
	// the peer is declared lagging.
	streamMaxWait = 2 * time.Second
	// streamMaxAge declares a peer lagging as soon as its queue is full of
	// messages this old: it makes progress, but far too slowly to wait for.
	streamMaxAge = 10 * time.Second
	// streamWriteTimeout bounds one chunk of a write. A peer applies what it
	// reads before reading on, so this must exceed the time it takes to
	// apply one message.
	streamWriteTimeout = 30 * time.Second
)

const (
	// streamEventsPerShard is how many queued messages go out between two
	// shard digests while a resync is running, so live events keep flowing.
	streamEventsPerShard = 8
	streamWriteChunk     = 256 << 10
)

// digestSource supplies shard digests for resyncing a peer.
type digestSource interface {
	shardCount() int
	shardDigest(shardIdx int) (*Message, error)
}

// peerStream carries replication events and shard digests to one peer over a
// connection of its own, so that heartbeats never wait behind data. The peer
// applies messages as it reads them; when it cannot keep up, TCP stops the
// worker here, the queue fills and send waits - writers slow down instead of
// events being dropped.
//
// Any gap (the peer was declared lagging, the connection broke, or the stream
// is new) is repaired by sending the state of every shard. Events and digests
// may overlap or arrive twice; every operation converges under that.
type peerStream struct {
	t    *Transport
	id   UUIDv7
	addr string

	mu     sync.Mutex
	queue  []streamItem
	bytes  int64
	closed bool
	conn   net.Conn // nil while disconnected
	// lagging means events are being skipped; the worker clears it when the
	// peer accepts data again and then resyncs every shard.
	lagging bool
	// resyncAll asks for every shard; pending holds the shards still to send.
	resyncAll    bool
	pending      []bool
	pendingCount int
	cursor       int
	sinceShard   int

	skipped uint64
	lagged  uint64
	resyncs uint64

	room chan struct{} // signals the waiting sender that the queue shrank
	wake chan struct{} // signals the worker that there is work
	stop chan struct{}
}

type streamItem struct {
	msg    *Message
	events int
	at     time.Time
}

// PeerReplicationStats describes replication towards one peer.
type PeerReplicationStats struct {
	NodeID         string `json:"node_id"`
	Address        string `json:"address"`
	Connected      bool   `json:"connected"`
	Lagging        bool   `json:"lagging"`
	QueuedMessages int    `json:"queued_messages"`
	QueuedBytes    int64  `json:"queued_bytes"`
	ShardsToResync int    `json:"shards_to_resync"`
	LaggedCount    uint64 `json:"lagged_count"`   // times the peer was declared lagging
	SkippedEvents  uint64 `json:"skipped_events"` // events replaced by a resync
	ResyncCount    uint64 `json:"resync_count"`   // full resyncs started
}

func newPeerStream(t *Transport, id UUIDv7, addr string) *peerStream {
	return &peerStream{
		t: t, id: id, addr: addr,
		room: make(chan struct{}, 1),
		wake: make(chan struct{}, 1),
		stop: make(chan struct{}),
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (ps *peerStream) fits(size int64) bool {
	return len(ps.queue) == 0 || (len(ps.queue) < streamMaxMessages && ps.bytes+size <= streamMaxBytes)
}

func (ps *peerStream) push(msg *Message, events int) {
	ps.queue = append(ps.queue, streamItem{msg: msg, events: events, at: time.Now()})
	ps.bytes += int64(len(msg.Payload))
	signal(ps.wake)
}

// send queues a batch of replication events, waiting for room. The wait is
// bounded: a peer that does not make room in time is declared lagging, and
// its events are skipped until it is resynced. Only the replication loop
// calls send.
func (ps *peerStream) send(msg *Message, events int) {
	var deadline <-chan time.Time
	expired := false
	for {
		ps.mu.Lock()
		switch {
		case ps.closed:
			ps.mu.Unlock()
			return
		case ps.lagging:
			ps.skipped += uint64(events)
			ps.mu.Unlock()
			return
		case ps.fits(int64(len(msg.Payload))):
			ps.push(msg, events)
			ps.mu.Unlock()
			return
		case expired || time.Since(ps.queue[0].at) > streamMaxAge:
			ps.lagging = true
			ps.lagged++
			ps.skipped += uint64(events)
			for _, it := range ps.queue {
				ps.skipped += uint64(it.events)
			}
			ps.queue, ps.bytes = nil, 0
			signal(ps.wake)
			ps.mu.Unlock()
			logger.Warning("Replication to %s (%s) is lagging: skipping events until it can be resynced", ps.id, ps.addr)
			return
		}
		ps.mu.Unlock()

		if deadline == nil {
			timer := time.NewTimer(streamMaxWait)
			defer timer.Stop()
			deadline = timer.C
		}
		select {
		case <-ps.room:
		case <-deadline:
			expired = true
		case <-ps.stop:
			return
		}
	}
}

// trySend queues a message that may be lost (an anti-entropy request).
func (ps *peerStream) trySend(msg *Message) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed || ps.lagging || ps.conn == nil || !ps.fits(int64(len(msg.Payload))) {
		return false
	}
	ps.push(msg, 0)
	return true
}

// requestShard marks one shard to be sent to the peer.
func (ps *peerStream) requestShard(idx int) {
	n := ps.t.digests.shardCount()
	if idx < 0 || idx >= n {
		return
	}
	ps.mu.Lock()
	ps.ensurePending(n)
	if !ps.pending[idx] {
		ps.pending[idx] = true
		ps.pendingCount++
	}
	ps.mu.Unlock()
	signal(ps.wake)
}

func (ps *peerStream) ensurePending(n int) {
	if len(ps.pending) != n {
		ps.pending, ps.pendingCount, ps.cursor = make([]bool, n), 0, 0
	}
}

// next returns the next thing to write: a queued message, or a shard index.
func (ps *peerStream) next() (msg *Message, shard int, ok bool) {
	n := ps.t.digests.shardCount()
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.lagging {
		// The last write went through, so the peer reads again. Stop skipping
		// before marking the shards: an event is then either queued or part
		// of a digest taken after this point.
		ps.lagging, ps.resyncAll = false, true
	}
	if ps.resyncAll && n > 0 {
		ps.resyncAll = false
		ps.resyncs++
		ps.ensurePending(n)
		for i := range ps.pending {
			ps.pending[i] = true
		}
		ps.pendingCount = n
	}
	if len(ps.queue) > 0 && (ps.pendingCount == 0 || ps.sinceShard < streamEventsPerShard) {
		it := ps.queue[0]
		ps.queue[0] = streamItem{}
		if ps.queue = ps.queue[1:]; len(ps.queue) == 0 {
			ps.queue = nil
		}
		ps.bytes -= int64(len(it.msg.Payload))
		ps.sinceShard++
		signal(ps.room)
		return it.msg, 0, true
	}
	if ps.pendingCount > 0 {
		for !ps.pending[ps.cursor] {
			ps.cursor = (ps.cursor + 1) % len(ps.pending)
		}
		ps.pending[ps.cursor] = false
		ps.pendingCount--
		ps.sinceShard = 0
		return nil, ps.cursor, true
	}
	return nil, 0, false
}

// run connects to the peer and writes to it until the stream is closed.
func (ps *peerStream) run() {
	defer ps.t.wg.Done()
	for {
		conn, err := ps.t.dial(ps.addr)
		if err != nil {
			logger.Debug("Data connection to %s (%s) failed: %v", ps.id, ps.addr, err)
			select {
			case <-ps.stop:
				return
			case <-time.After(transportRedialCooldown):
				continue
			}
		}
		ps.mu.Lock()
		if ps.closed {
			ps.mu.Unlock()
			conn.Close()
			return
		}
		ps.conn = conn
		ps.resyncAll = true // whatever the previous connection lost
		ps.mu.Unlock()

		err = ps.serve(conn)
		conn.Close()
		ps.mu.Lock()
		ps.conn = nil
		closed := ps.closed
		ps.mu.Unlock()
		if closed {
			return
		}
		logger.Warning("Data connection to %s (%s) broke, reconnecting: %v", ps.id, ps.addr, err)
		select {
		case <-ps.stop:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (ps *peerStream) serve(conn net.Conn) error {
	// The peer never writes here, so a read returns only when the connection
	// ends: this notices a break even when there is nothing to send.
	broken := make(chan error, 1)
	go func() {
		var b [1]byte
		_, err := conn.Read(b[:])
		broken <- err
	}()

	enc := gob.NewEncoder(&chunkWriter{conn: conn})
	for {
		select {
		case err := <-broken:
			return err
		default:
		}
		msg, shard, ok := ps.next()
		if !ok {
			select {
			case <-ps.wake:
				continue
			case <-ps.stop:
				return nil
			case err := <-broken:
				return err
			}
		}
		if msg == nil {
			var err error
			if msg, err = ps.t.digests.shardDigest(shard); err != nil {
				logger.Error("Failed to build the digest of shard %d: %v", shard, err)
				continue
			}
		}
		if err := enc.Encode(msg); err != nil {
			return err
		}
		ps.t.node.MessagesSent.Add(1)
		ps.t.node.BytesSent.Add(uint64(len(msg.Payload)))
	}
}

func (ps *peerStream) close() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.closed {
		return
	}
	ps.closed = true
	close(ps.stop)
	if ps.conn != nil {
		ps.conn.Close()
	}
}

func (ps *peerStream) stats() PeerReplicationStats {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return PeerReplicationStats{
		NodeID: ps.id.String(), Address: ps.addr,
		Connected: ps.conn != nil, Lagging: ps.lagging,
		QueuedMessages: len(ps.queue), QueuedBytes: ps.bytes,
		ShardsToResync: ps.pendingCount,
		LaggedCount:    ps.lagged, SkippedEvents: ps.skipped, ResyncCount: ps.resyncs,
	}
}

// chunkWriter writes in chunks with a deadline for each, so a large digest
// is not failed for taking long as long as it makes progress.
type chunkWriter struct{ conn net.Conn }

func (w *chunkWriter) Write(p []byte) (int, error) {
	written := 0
	for written < len(p) {
		end := written + streamWriteChunk
		if end > len(p) {
			end = len(p)
		}
		_ = w.conn.SetWriteDeadline(time.Now().Add(streamWriteTimeout))
		n, err := w.conn.Write(p[written:end])
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// noDigests is used until a cluster manager provides digests.
type noDigests struct{}

func (noDigests) shardCount() int                   { return 0 }
func (noDigests) shardDigest(int) (*Message, error) { return nil, nil }

// OpenStream starts the data stream to a peer whose address is known (see
// ConnectToNode). It does nothing if the stream exists.
func (t *Transport) OpenStream(nodeID UUIDv7) {
	t.connectionsMu.Lock()
	defer t.connectionsMu.Unlock()
	addr, known := t.addresses[nodeID]
	if !known || t.stopped || t.streams[nodeID] != nil {
		return
	}
	ps := newPeerStream(t, nodeID, addr)
	t.streams[nodeID] = ps
	t.wg.Add(1)
	go ps.run()
}

func (t *Transport) stream(nodeID UUIDv7) *peerStream {
	t.connectionsMu.RLock()
	defer t.connectionsMu.RUnlock()
	return t.streams[nodeID]
}

func (t *Transport) allStreams() []*peerStream {
	t.connectionsMu.RLock()
	defer t.connectionsMu.RUnlock()
	out := make([]*peerStream, 0, len(t.streams))
	for _, ps := range t.streams {
		out = append(out, ps)
	}
	return out
}

// BroadcastData queues a message of events events on every peer's stream,
// waiting for peers that are behind (see peerStream.send).
func (t *Transport) BroadcastData(msgType MessageType, payload interface{}, events int) error {
	streams := t.allStreams()
	if len(streams) == 0 {
		return nil
	}
	msg, err := t.newMessage(msgType, payload)
	if err != nil {
		return err
	}
	for _, ps := range streams {
		ps.send(msg, events)
	}
	return nil
}

// isDataMessage reports whether a message is applied in the goroutine of the
// connection it arrived on (see handleConnection).
func isDataMessage(t MessageType) bool {
	return t == MsgReplicationPush || t == MsgSyncRequest || t == MsgSyncResponse
}
