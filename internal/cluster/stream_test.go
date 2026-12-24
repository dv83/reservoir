package cluster

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

// fakeStore is a ReplicationHandler over a plain map, with a settable delay
// and a switch that blocks applying altogether.
type fakeStore struct {
	mu      sync.Mutex
	data    map[string]string
	applied int
	delay   time.Duration // per 20 applied events (sleeps are about 1ms at least)
	blocked chan struct{} // non-nil: ApplyReplication waits until it is closed
}

const fakeShards = 16

func newFakeStore() *fakeStore { return &fakeStore{data: map[string]string{}} }

func (f *fakeStore) shardOf(key string) int {
	h := 0
	for i := 0; i < len(key); i++ {
		h = h*31 + int(key[i])
	}
	return (h%fakeShards + fakeShards) % fakeShards
}

func (f *fakeStore) ApplyReplication(e ReplicationEvent) error {
	f.mu.Lock()
	delay, blocked := f.delay, f.blocked
	f.applied++
	if f.applied%20 != 0 {
		delay = 0
	}
	f.mu.Unlock()
	if blocked != nil {
		<-blocked
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	f.set(e.Key, string(e.Value))
	return nil
}

func (f *fakeStore) set(k, v string) {
	f.mu.Lock()
	f.data[k] = v
	f.mu.Unlock()
}

func (f *fakeStore) len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.data)
}

func (f *fakeStore) ShardCount() int { return fakeShards }

func (f *fakeStore) LocalDigest(idx int) []SyncEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []SyncEntry
	for k, v := range f.data {
		if f.shardOf(k) == idx {
			out = append(out, SyncEntry{Key: k, Value: []byte(v), HLCPhysical: 1})
		}
	}
	return out
}

type testNode struct {
	cm    *ClusterManager
	store *fakeStore
	port  int
}

func startNode(t *testing.T, id UUIDv7) *testNode {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	n := &testNode{cm: NewClusterManager("127.0.0.1", port, id), store: newFakeStore(), port: port}
	n.cm.SetReplicationHandler(n.store)
	if err := n.cm.Start(); err != nil {
		t.Fatal(err)
	}
	return n
}

func waitFor(t *testing.T, d time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (n *testNode) sees(other *testNode) bool {
	n.cm.nodesMu.RLock()
	defer n.cm.nodesMu.RUnlock()
	_, ok := n.cm.nodes[other.cm.localNode.NodeID]
	return ok
}

func (n *testNode) streamStats(other *testNode) PeerReplicationStats {
	if ps := n.cm.transport.stream(other.cm.localNode.NodeID); ps != nil {
		return ps.stats()
	}
	return PeerReplicationStats{}
}

// synced reports that n's stream to other is connected with nothing to send.
func (n *testNode) synced(other *testNode) bool {
	st := n.streamStats(other)
	return st.Connected && st.ResyncCount > 0 && st.ShardsToResync == 0 && st.QueuedMessages == 0
}

func joinPair(t *testing.T) (a, b *testNode) {
	t.Helper()
	id := NewUUIDv7()
	a, b = startNode(t, id), startNode(t, id)
	if err := b.cm.JoinCluster("127.0.0.1", a.port); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the pair to connect", func() bool {
		return a.sees(b) && b.sees(a) && a.synced(b) && b.synced(a)
	})
	return a, b
}

// TestSlowReceiverGetsEveryEvent: a burst larger than the event queue against
// a peer that applies slowly. The writer is slowed down, no event is skipped
// or replaced by a resync, and the busy peer keeps its place in the cluster.
func TestSlowReceiverGetsEveryEvent(t *testing.T) {
	defer func(n int) { streamMaxMessages = n }(streamMaxMessages)
	streamMaxMessages = 32
	a, b := joinPair(t)
	defer a.cm.Stop()
	defer b.cm.Stop()
	b.store.mu.Lock()
	b.store.delay = time.Millisecond // about 50us an event
	b.store.mu.Unlock()

	const n = 80000 // the event queue holds 50000
	start := time.Now()
	for i := 0; i < n; i++ {
		a.cm.QueueReplication("SET", fmt.Sprintf("k%06d", i), []byte("v"))
	}
	wrote := time.Since(start)
	for b.store.len() < n {
		if !a.sees(b) || !b.sees(a) {
			t.Fatal("a peer busy with replication was dropped from the membership")
		}
		if time.Since(start) > 60*time.Second {
			t.Fatalf("only %d of %d events arrived", b.store.len(), n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	st := a.streamStats(b)
	t.Logf("%d events queued in %v, applied in %v: %+v", n, wrote, time.Since(start), st)
	if st.SkippedEvents != 0 || st.LaggedCount != 0 || st.ResyncCount != 1 {
		t.Fatalf("a slow but working peer lost events: %+v", st)
	}
}

// TestHungReceiverDoesNotBlockWriters: a peer stops applying. Writers wait a
// bounded time, a healthy peer keeps receiving, and once the hung peer
// recovers it is brought up to date by a resync.
func TestHungReceiverDoesNotBlockWriters(t *testing.T) {
	defer func(n int, d time.Duration) { streamMaxMessages, streamMaxWait = n, d }(streamMaxMessages, streamMaxWait)
	streamMaxMessages, streamMaxWait = 32, 300*time.Millisecond
	a, b := joinPair(t)
	defer a.cm.Stop()
	defer b.cm.Stop()
	c := startNode(t, a.cm.localNode.ClusterID)
	defer c.cm.Stop()
	if err := c.cm.JoinCluster("127.0.0.1", a.port); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "the third node", func() bool { return a.synced(c) })

	unblock := make(chan struct{})
	b.store.mu.Lock()
	b.store.blocked = unblock
	b.store.mu.Unlock()

	const n = 100000
	value := make([]byte, 400) // enough to fill the socket buffers
	var longest time.Duration
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k%06d", i)
		a.store.set(k, string(value))
		t0 := time.Now()
		a.cm.QueueReplication("SET", k, value)
		if d := time.Since(t0); d > longest {
			longest = d
		}
	}
	waitFor(t, 30*time.Second, "the healthy peer to get everything", func() bool { return c.store.len() == n })
	st := a.streamStats(b)
	t.Logf("longest stall %v; hung peer: %+v", longest, st)
	if longest > 3*time.Second {
		t.Fatalf("a hung peer stalled a writer for %v", longest)
	}
	if !st.Lagging {
		t.Fatalf("the hung peer is not reported as lagging: %+v", st)
	}
	if !a.sees(b) {
		t.Fatal("the hung peer still sends heartbeats and must stay in the membership")
	}

	b.store.mu.Lock()
	b.store.blocked = nil
	b.store.mu.Unlock()
	close(unblock)
	waitFor(t, 30*time.Second, "the recovered peer to catch up", func() bool { return b.store.len() == n })
}

// TestBrokenDataConnectionIsRepaired: writes keep coming while the data
// connection is cut several times; what was in flight is recovered.
func TestBrokenDataConnectionIsRepaired(t *testing.T) {
	a, b := joinPair(t)
	defer a.cm.Stop()
	defer b.cm.Stop()
	const n = 50000
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k%06d", i)
		a.store.set(k, "v")
		a.cm.QueueReplication("SET", k, []byte("v"))
		if i%10000 == 5000 {
			ps := a.cm.transport.stream(b.cm.localNode.NodeID)
			ps.mu.Lock()
			if ps.conn != nil {
				ps.conn.Close()
			}
			ps.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitFor(t, 15*time.Second, "all events after the breaks", func() bool { return b.store.len() == n })
	if st := a.streamStats(b); st.ResyncCount < 2 {
		t.Fatalf("no resync after a broken connection: %+v", st)
	}
}

// TestJoiningNodeReceivesExistingData: a joining node is sent the data set at
// once, not one shard per anti-entropy round.
func TestJoiningNodeReceivesExistingData(t *testing.T) {
	id := NewUUIDv7()
	a := startNode(t, id)
	defer a.cm.Stop()
	for i := 0; i < 1000; i++ {
		a.store.set(fmt.Sprintf("k%d", i), "v")
	}
	b := startNode(t, id)
	defer b.cm.Stop()
	if err := b.cm.JoinCluster("127.0.0.1", a.port); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, "the joined node to hold the data", func() bool { return b.store.len() == 1000 })

	// The temporary id used to reach the seed is gone: one connection each.
	waitFor(t, 3*time.Second, "one id per address", func() bool {
		b.cm.transport.connectionsMu.RLock()
		defer b.cm.transport.connectionsMu.RUnlock()
		return len(b.cm.transport.addresses) == 1 && len(b.cm.transport.streams) == 1
	})
}

// TestSilentPeerReturns: a peer removed after the node timeout is listed
// again once its heartbeats resume, over a new connection if need be.
func TestSilentPeerReturns(t *testing.T) {
	a, b := joinPair(t)
	defer a.cm.Stop()
	defer b.cm.Stop()
	bID := b.cm.localNode.NodeID
	a.cm.nodesMu.RLock()
	node := a.cm.nodes[bID]
	a.cm.nodesMu.RUnlock()

	// Cut b's heartbeat connection and make a believe the timeout passed.
	b.cm.transport.connectionsMu.Lock()
	aID := a.cm.localNode.NodeID
	nc := b.cm.transport.connections[aID]
	delete(b.cm.transport.connections, aID)
	b.cm.transport.lastDial[aID] = time.Now() // reconnects after the cooldown
	b.cm.transport.connectionsMu.Unlock()
	nc.close()
	time.Sleep(200 * time.Millisecond) // heartbeats already received
	node.LastHeartbeat.Store(time.Now().Add(-2 * NodeTimeoutDuration))
	a.cm.checkNodeHealth()
	if a.sees(b) {
		t.Fatal("a silent peer is still listed")
	}
	waitFor(t, 6*time.Second, "the peer to return", func() bool { return a.sees(b) })
	if !node.IsHealthy(NodeTimeoutDuration) || node.GetState() == StateOffline {
		t.Fatalf("the returned peer is not healthy: state %v", node.GetState())
	}
}
