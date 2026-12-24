package server

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"reservoir/internal/cluster"
	"reservoir/internal/commands"
	"reservoir/internal/lsmengine"
	"reservoir/internal/protocol"
	"reservoir/internal/store"
)

// e2eNode bundles a real ClusterManager and its store, wired exactly as the
// server wires them, so writes flow through the live transport and apply path.
type e2eNode struct {
	cm    *cluster.ClusterManager
	store store.KVStore
	port  int
}

// freePort returns an available localhost TCP port.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func newE2ENode(t *testing.T, clusterID cluster.UUIDv7) *e2eNode {
	t.Helper()
	st := store.NewStore(&store.Limits{MaxKeySize: 1024, MaxValueSize: 1 << 20, MaxMemoryUsage: 1 << 30})
	return newE2ENodeWithStore(t, clusterID, st)
}

// newE2ENodeWithStore starts a cluster node around a prepared store.
func newE2ENodeWithStore(t *testing.T, clusterID cluster.UUIDv7, st *store.LockFreeStore) *e2eNode {
	t.Helper()
	port := freePort(t)
	cm := cluster.NewClusterManager("127.0.0.1", port, clusterID)
	cm.SetReplicationHandler(&StoreReplicationHandler{Store: st})
	st.SetLocalOrigin(cm.Origin())
	if err := cm.Start(); err != nil {
		t.Fatalf("cluster start: %v", err)
	}
	return &e2eNode{cm: cm, store: st, port: port}
}

func (n *e2eNode) stop() {
	n.cm.Stop()
	n.store.Stop()
}

// --- write helpers mirroring server/handler.go's replicationCallback ---

func (n *e2eNode) set(key, val string) {
	p, l, o := n.cm.NextStamp()
	_, _ = n.store.SetLWW(key, val, p, l, o)
	n.cm.QueueReplicationLWW("SET", key, []byte(val), p, l, o)
}

func (n *e2eNode) sadd(key string, members ...string) {
	p, l, o := n.cm.NextStamp()
	_, _ = n.store.SAddLWW(key, p, l, o, members...)
	payload := key
	for _, m := range members {
		payload += "\x00" + m
	}
	n.cm.QueueReplicationLWW("SADD", key, []byte(payload), p, l, o)
}

func (n *e2eNode) incr(key string, delta int64) {
	_, _ = n.store.IncrBy(key, delta)
	if st, ok := n.store.CounterState(key); ok {
		if enc, err := encodeCounterState(st); err == nil {
			n.cm.QueueReplication("COUNTER", key, enc)
		}
	}
}

func (n *e2eNode) hset(key string, fieldValues ...string) {
	p, l, o := n.cm.NextStamp()
	_, _ = n.store.HSetLWW(key, p, l, o, fieldValues...)
	payload := key
	for _, fv := range fieldValues {
		payload += "\x00" + fv
	}
	n.cm.QueueReplicationLWW("HSET", key, []byte(payload), p, l, o)
}

func (n *e2eNode) rpush(key string, elems ...string) {
	_, _ = n.store.RPush(key, elems...)
	if d, ok := n.store.DrainListDelta(key); ok {
		if enc, err := encodeListDelta(d); err == nil {
			n.cm.QueueReplication("LDELTA", key, enc)
		}
	}
}

// eventually polls fn until it returns true or the timeout elapses, returning
// the final (possibly false) result.
func eventually(timeout time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fn()
}

// TestClusterEndToEndConvergence stands up a real 3-node cluster over TCP,
// applies each data type's writes on different nodes (including concurrent
// counter increments from two nodes), and asserts every node converges — the
// full stack: store CRDT -> replication queue -> transport -> apply path.
func TestClusterEndToEndConvergence(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	clusterID := cluster.NewUUIDv7()
	n0 := newE2ENode(t, clusterID)
	n1 := newE2ENode(t, clusterID)
	n2 := newE2ENode(t, clusterID)
	nodes := []*e2eNode{n0, n1, n2}
	defer func() {
		for _, n := range nodes {
			n.stop()
		}
	}()

	// Join n1 and n2 to n0 (the seed).
	if err := n1.cm.JoinCluster("127.0.0.1", n0.port); err != nil {
		t.Fatalf("n1 join: %v", err)
	}
	if err := n2.cm.JoinCluster("127.0.0.1", n0.port); err != nil {
		t.Fatalf("n2 join: %v", err)
	}

	// Wait for the full mesh: every node sees all three.
	if !eventually(10*time.Second, func() bool {
		for _, n := range nodes {
			if len(n.cm.GetNodes()) != 3 {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("cluster mesh did not form: sizes = %d,%d,%d",
			len(n0.cm.GetNodes()), len(n1.cm.GetNodes()), len(n2.cm.GetNodes()))
	}

	// Writes spread across nodes, one per data type.
	n0.set("sk", "hello")                 // string on node 0
	n1.sadd("st", "a", "b", "c")          // set on node 1
	n0.hset("ht", "f1", "v1", "f2", "v2") // hash on node 0
	n1.rpush("lt", "x", "y")              // list on node 1
	n2.rpush("lt", "z")                   // concurrent list push on node 2

	// Concurrent counter increments from two different nodes must all survive.
	n2.incr("ct", 5)
	n0.incr("ct", 3)

	// Assert convergence on every node.
	converged := eventually(15*time.Second, func() bool {
		for _, n := range nodes {
			if v, ok := n.store.Get("sk"); !ok || v != "hello" {
				return false
			}
			m, _ := n.store.SMembers("st")
			sort.Strings(m)
			if fmt.Sprint(m) != fmt.Sprint([]string{"a", "b", "c"}) {
				return false
			}
			if v, ok, _ := n.store.HGet("ht", "f1"); !ok || v != "v1" {
				return false
			}
			if v, ok, _ := n.store.HGet("ht", "f2"); !ok || v != "v2" {
				return false
			}
			l, _ := n.store.LRange("lt", 0, -1)
			if len(l) != 3 {
				return false
			}
			if v, ok := n.store.Get("ct"); !ok || v != "8" {
				return false
			}
		}
		return true
	})

	if !converged {
		for i, n := range nodes {
			sk, _ := n.store.Get("sk")
			sm, _ := n.store.SMembers("st")
			sort.Strings(sm)
			lt, _ := n.store.LRange("lt", 0, -1)
			ct, _ := n.store.Get("ct")
			t.Logf("node %d: sk=%q st=%v lt=%v ct=%q", i, sk, sm, lt, ct)
		}
		t.Fatal("cluster did not converge across all data types")
	}

	// All nodes must agree on the exact same list order, not just the count.
	l0, _ := n0.store.LRange("lt", 0, -1)
	for i, n := range nodes[1:] {
		li, _ := n.store.LRange("lt", 0, -1)
		if fmt.Sprint(li) != fmt.Sprint(l0) {
			t.Fatalf("list order diverged: node0=%v node%d=%v", l0, i+1, li)
		}
	}

	// Anti-entropy observability: within a few background rounds the counters
	// must climb — nodes both initiate digest requests and serve them.
	aeActive := eventually(8*time.Second, func() bool {
		var rounds, served uint64
		for _, n := range nodes {
			ae := n.cm.GetAntiEntropyStats()
			rounds += ae.RoundsInitiated
			served += ae.DigestsServed
		}
		return rounds > 0 && served > 0
	})
	if !aeActive {
		t.Error("anti-entropy counters did not advance across the cluster")
	}
}

// newE2ECluster starts three joined nodes and waits for the full mesh.
func newE2ECluster(t *testing.T) []*e2eNode {
	t.Helper()
	clusterID := cluster.NewUUIDv7()
	return joinE2ECluster(t, []*e2eNode{newE2ENode(t, clusterID), newE2ENode(t, clusterID), newE2ENode(t, clusterID)})
}

// newTieredE2ECluster is newE2ECluster with tiered storage on every node and
// the given memory budget.
func newTieredE2ECluster(t *testing.T, budget int64) []*e2eNode {
	t.Helper()
	clusterID := cluster.NewUUIDv7()
	var nodes []*e2eNode
	for i := 0; i < 3; i++ {
		st := store.NewStore(&store.Limits{MaxKeySize: 1024, MaxValueSize: 1 << 20, MaxMemoryUsage: budget})
		if err := st.EnableTiering(t.TempDir(), 1<<20); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, newE2ENodeWithStore(t, clusterID, st))
	}
	return joinE2ECluster(t, nodes)
}

func joinE2ECluster(t *testing.T, nodes []*e2eNode) []*e2eNode {
	t.Helper()
	t.Cleanup(func() {
		for _, n := range nodes {
			n.stop()
		}
	})
	for _, n := range nodes[1:] {
		if err := n.cm.JoinCluster("127.0.0.1", nodes[0].port); err != nil {
			t.Fatalf("join: %v", err)
		}
	}
	if !eventually(10*time.Second, func() bool {
		for _, n := range nodes {
			if len(n.cm.GetNodes()) != len(nodes) {
				return false
			}
		}
		return true
	}) {
		t.Fatal("cluster mesh did not form")
	}
	return nodes
}

// TestClusterDeferredExecutesOnce is the regression test for deferred commands
// in cluster mode: a deferred INCR must count once cluster-wide. Previously the
// schedule was replicated and every node executed it into its own PN-counter
// slot, so anti-entropy merged them into N× the intended increment.
func TestClusterDeferredExecutesOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)

	// The origin node executes its due command through the server executor.
	origin := &Server{kvStore: nodes[0].store, clusterManager: nodes[0].cm}
	origin.executeDeferred("INCR", "dc", nil)
	origin.executeDeferred("INCRBY", "dc", []string{"4"})
	origin.executeDeferred("SET", "ds", []string{"once"})

	ok := eventually(10*time.Second, func() bool {
		for _, n := range nodes {
			if v, _ := n.store.Get("dc"); v != "5" {
				return false
			}
			if v, _ := n.store.Get("ds"); v != "once" {
				return false
			}
		}
		return true
	})
	if !ok {
		for i, n := range nodes {
			dc, _ := n.store.Get("dc")
			ds, _ := n.store.Get("ds")
			t.Logf("node %d: dc=%q ds=%q", i, dc, ds)
		}
		t.Fatal("deferred effects did not converge to exactly-once values")
	}

	// Force full anti-entropy between every pair (background anti-entropy only
	// visits one of 256 shards per 2s, so waiting would not cover this key). The
	// counter must stay at 5: under the old behavior each node had run the INCR
	// into its own PN slot, and this merge turned 1 increment into 3.
	fullReconcile(nodes)
	for i, n := range nodes {
		if v, _ := n.store.Get("dc"); v != "5" {
			t.Fatalf("node %d counter is %q after full reconciliation, want 5", i, v)
		}
	}
}

// fullReconcile pulls every shard's digest between every ordered pair of nodes,
// as background anti-entropy eventually would.
func fullReconcile(nodes []*e2eNode) {
	for _, a := range nodes {
		for _, b := range nodes {
			if a != b {
				reconcile(&StoreReplicationHandler{Store: a.store}, &StoreReplicationHandler{Store: b.store})
			}
		}
	}
}

// TestApplyReplicationIgnoresDefer verifies a follower does not schedule a
// replicated DEFER (it would execute once per node).
func TestApplyReplicationIgnoresDefer(t *testing.T) {
	st := store.NewStore(&store.Limits{MaxKeySize: 1024, MaxValueSize: 1 << 20, MaxMemoryUsage: 1 << 30})
	defer st.Stop()
	h := &StoreReplicationHandler{Store: st}

	if err := h.ApplyReplication(cluster.ReplicationEvent{
		Operation: "DEFER",
		Key:       "id-1",
		Value:     []byte("1:INCR:k"),
	}); err != nil {
		t.Fatalf("apply DEFER: %v", err)
	}
	if n := len(st.ListDeferredCommands()); n != 0 {
		t.Fatalf("follower scheduled %d deferred command(s), want 0", n)
	}
}

// runHandler executes a real command handler on a node, routing replication
// through the node's real cluster write path.
func runHandler(t *testing.T, srv *Server, h commands.ZeroCopyHandlerWithReplication, args ...string) {
	t.Helper()
	bargs := make([][]byte, len(args))
	for i, a := range args {
		bargs[i] = []byte(a)
	}
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	cmd := &protocol.ZeroCopyCommand{Command: []byte("TEST"), Args: bargs}
	if err := h(srv.kvStore, cmd, w, srv.replicateWrite); err != nil {
		t.Fatalf("handler: %v", err)
	}
	w.Flush()
}

// TestClusterSetEXKeepsTTL: "SET k v EX n" through the real handler and cluster
// write path keeps its TTL on the origin and on every peer. Previously the
// replicated SET (applied as a stamped LWW write) cleared the TTL on the origin
// itself, and peers never received it.
func TestClusterSetEXKeepsTTL(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)
	origin := &Server{kvStore: nodes[0].store, clusterManager: nodes[0].cm}
	runHandler(t, origin, commands.HandleZeroCopySetWithReplication, "tk", "v", "EX", "3600")

	ok := eventually(10*time.Second, func() bool {
		for _, n := range nodes {
			if v, _ := n.store.Get("tk"); v != "v" {
				return false
			}
			if ttl, has := n.store.GetTTL("tk"); !has || ttl < 3500*time.Second {
				return false
			}
		}
		return true
	})
	if !ok {
		for i, n := range nodes {
			v, _ := n.store.Get("tk")
			ttl, has := n.store.GetTTL("tk")
			t.Logf("node %d: v=%q ttl=%v has=%v", i, v, ttl, has)
		}
		t.Fatal("SET EX did not keep its TTL across the cluster")
	}
}

// TestClusterExpiredKeyNotResurrected: peers that missed an EXPIRE must still
// expire the key, instead of serving it forever and handing it back to the
// origin. Previously the anti-entropy digest carried no TTL, so the peers kept
// the value with no TTL at all. Now the TTL register travels in the digest and
// expires the key everywhere. (The reap tombstone that blocks re-sending an
// already-reaped value is covered at store level, where the reaper is callable.)
func TestClusterExpiredKeyNotResurrected(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)
	origin := &Server{kvStore: nodes[0].store, clusterManager: nodes[0].cm}

	// A stamped SET reaches every node.
	origin.replicateWrite("SET", "rk", []byte("v"))
	if !eventually(10*time.Second, func() bool {
		for _, n := range nodes {
			if v, _ := n.store.Get("rk"); v != "v" {
				return false
			}
		}
		return true
	}) {
		t.Fatal("SET did not replicate")
	}

	// The EXPIRE is applied on the origin only — peers miss it.
	p, l, o := nodes[0].cm.NextStamp()
	nodes[0].store.ExpireLWW("rk", time.Now().Add(200*time.Millisecond).UnixNano(), p, l, o)

	time.Sleep(300 * time.Millisecond) // let the deadline pass

	// Peers still serve the key: they never learned of the EXPIRE.
	if _, ok := nodes[1].store.Get("rk"); !ok {
		t.Fatal("precondition: peer should still hold the key before anti-entropy")
	}

	fullReconcile(nodes)

	for i, n := range nodes {
		if v, ok := n.store.Get("rk"); ok {
			ttl, has := n.store.GetTTL("rk")
			t.Fatalf("node %d still serves expired key: v=%q ttl=%v hasTTL=%v", i, v, ttl, has)
		}
	}
}

// TestClusterWriteAfterExpiryStartsFresh (fix-expired-key-access, task 2.3): an
// SADD on a set whose deadline has passed starts a new set with no TTL on the
// node that ran it, and every node converges on that new set — none keeps the
// expired members, and none reaps the new member together with the old set.
func TestClusterWriteAfterExpiryStartsFresh(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)
	origin := &Server{kvStore: nodes[0].store, clusterManager: nodes[0].cm}
	writer := &Server{kvStore: nodes[1].store, clusterManager: nodes[1].cm}

	runHandler(t, origin, commands.HandleZeroCopySAddWithReplication, "es", "a", "b")
	deadline := time.Now().Add(300 * time.Millisecond)
	origin.replicateWrite("EXPIRE", "es", []byte(strconv.FormatInt(deadline.UnixNano(), 10)))
	nodes[0].store.SetExpiry("es", deadline)
	if !eventually(10*time.Second, func() bool {
		for _, n := range nodes {
			if _, has := n.store.GetTTL("es"); !has {
				return false
			}
		}
		return true
	}) {
		t.Fatal("set and its TTL did not replicate")
	}
	time.Sleep(time.Until(deadline) + 100*time.Millisecond)

	// The reaper has not run (it runs every minute): the old set is still
	// stored everywhere, just expired.
	runHandler(t, writer, commands.HandleZeroCopySAddWithReplication, "es", "c")

	want := []string{"c"}
	converged := func() bool {
		for _, n := range nodes {
			m, _ := n.store.SMembers("es")
			sort.Strings(m)
			if !reflect.DeepEqual(m, want) {
				return false
			}
			if _, has := n.store.GetTTL("es"); has {
				return false
			}
		}
		return true
	}
	ok := eventually(10*time.Second, converged)
	if ok {
		fullReconcile(nodes)
		ok = converged()
	}
	if !ok {
		for i, n := range nodes {
			m, _ := n.store.SMembers("es")
			ttl, has := n.store.GetTTL("es")
			t.Logf("node %d: members=%v ttl=%v has=%v", i, m, ttl, has)
		}
		t.Fatalf("nodes did not converge on %v with no TTL", want)
	}
}

// seedEveryType writes a string, set, hash, counter and list on origin and waits
// until every node holds all of them.
func seedEveryType(t *testing.T, nodes []*e2eNode, origin *Server) []string {
	t.Helper()
	origin.replicateWrite("SET", "rs", []byte("v"))
	runHandler(t, origin, commands.HandleZeroCopySAddWithReplication, "rset", "a")
	runHandler(t, origin, commands.HandleZeroCopyHSetWithReplication, "rhash", "f", "v")
	runHandler(t, origin, commands.HandleZeroCopyIncrWithReplication, "rctr")
	runHandler(t, origin, commands.HandleZeroCopyRPushWithReplication, "rlist", "x")
	keys := []string{"rs", "rset", "rhash", "rctr", "rlist"}
	if !eventually(10*time.Second, func() bool {
		for _, n := range nodes {
			if n.store.Exists(keys...) != int64(len(keys)) {
				return false
			}
		}
		return true
	}) {
		t.Fatal("seed writes did not replicate")
	}
	return keys
}

// TestClusterDeleteNotUndoneByAntiEntropy (fix-key-reset-convergence, task 1.3):
// a DEL applied on one node only must win everywhere after anti-entropy, for
// every key type. Previously peers handed sets, hashes, counters and lists back
// to the deleting node, because container apply paths ignored the tombstone.
func TestClusterDeleteNotUndoneByAntiEntropy(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)
	origin := &Server{kvStore: nodes[0].store, clusterManager: nodes[0].cm}
	keys := seedEveryType(t, nodes, origin)

	// The DELs are applied on the origin only — peers miss them.
	for _, k := range keys {
		p, l, o := nodes[0].cm.NextStamp()
		nodes[0].store.DeleteLWW(k, p, l, o)
	}
	fullReconcile(nodes)
	fullReconcile(nodes)

	for i, n := range nodes {
		for _, k := range keys {
			if n.store.Exists(k) != 0 {
				t.Errorf("node %d: %s came back after DEL", i, k)
			}
		}
	}
}

// TestClusterFlushAllConverges (fix-key-reset-convergence, task 1.3): a
// FLUSHALL that a peer missed still empties every node through anti-entropy,
// and a write stamped after the FLUSHALL survives on every node.
func TestClusterFlushAllConverges(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)
	origin := &Server{kvStore: nodes[0].store, clusterManager: nodes[0].cm}
	keys := seedEveryType(t, nodes, origin)

	// FLUSHALL on the origin only — the peers miss the event.
	p, l, o := nodes[0].cm.NextStamp()
	nodes[0].store.FlushLWW(p, l, o)

	// A write after the FLUSHALL, on a peer that has not seen it yet.
	time.Sleep(time.Millisecond)
	peer := &Server{kvStore: nodes[1].store, clusterManager: nodes[1].cm}
	peer.replicateWrite("SET", "after", []byte("kept"))

	fullReconcile(nodes)
	fullReconcile(nodes)

	for i, n := range nodes {
		for _, k := range keys {
			if n.store.Exists(k) != 0 {
				t.Errorf("node %d: %s survived or came back after FLUSHALL", i, k)
			}
		}
		if v, _ := n.store.Get("after"); v != "kept" {
			t.Errorf("node %d: write after FLUSHALL = %q, want kept", i, v)
		}
	}
}

// TestClusterTieredDatasetLargerThanRAM (add-tiered-storage, task 3.8): three
// nodes with tiering, each with a 1MB memory budget, receive 3MB of values
// written on all of them, then overwrites and anti-entropy. Every node ends
// with every key readable and identical, stays near its budget, and keeps most
// values on disk — spilling never shows up as a write or a delete on peers.
func TestClusterTieredDatasetLargerThanRAM(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	const budget, n = 1 << 20, 3000
	nodes := newTieredE2ECluster(t, budget)
	value := func(i, gen int) string { return fmt.Sprintf("%06d-%d-", i, gen) + strings.Repeat("v", 1000) }

	for i := 0; i < n; i++ {
		nodes[i%3].set(fmt.Sprintf("big%d", i), value(i, 0))
	}
	// Overwrite a tenth of the keys from a different node than wrote them.
	for i := 0; i < n; i += 10 {
		nodes[(i+1)%3].set(fmt.Sprintf("big%d", i), value(i, 1))
	}
	want := func(i int) string {
		if i%10 == 0 {
			return value(i, 1)
		}
		return value(i, 0)
	}
	converged := func() bool {
		for _, nd := range nodes {
			for i := 0; i < n; i++ {
				v, ok, err := nd.store.GetString(fmt.Sprintf("big%d", i))
				if err != nil || !ok || v != want(i) {
					return false
				}
			}
		}
		return true
	}
	ok := eventually(30*time.Second, converged)
	fullReconcile(nodes)
	if !ok || !converged() {
		t.Fatal("nodes did not converge on the dataset")
	}
	for i, nd := range nodes {
		stats := nd.store.TierStats()
		t.Logf("node %d: memory %d/%d, cold keys %v, value bytes on disk %v", i,
			nd.store.GetMemoryUsage(), budget, stats["cold_keys"], stats["value_disk_bytes"])
		if stats["cold_keys"].(int64) < n/2 {
			t.Errorf("node %d keeps only %v keys cold", i, stats["cold_keys"])
		}
		if used := nd.store.GetMemoryUsage(); used > budget*11/10 {
			t.Errorf("node %d uses %d bytes, budget %d", i, used, budget)
		}
	}
}

// newLSME2ECluster is newE2ECluster with every node in LSM storage mode and a
// key cache of the given size.
func newLSME2ECluster(t *testing.T, cache int64) []*e2eNode {
	t.Helper()
	clusterID := cluster.NewUUIDv7()
	var nodes []*e2eNode
	for i := 0; i < 3; i++ {
		st := store.NewStore(&store.Limits{MaxKeySize: 1024, MaxValueSize: 1 << 20, MaxMemoryUsage: cache})
		if err := st.EnableLSM(t.TempDir(), lsmengine.Options{CacheBytes: 1 << 20}); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, newE2ENodeWithStore(t, clusterID, st))
	}
	return joinE2ECluster(t, nodes)
}

// TestClusterLSMConverges (add-lsm-storage, task 4.3): three LSM nodes whose
// key caches hold a small fraction of the data converge after writes on every
// node, overwrites, deletes a peer missed and anti-entropy — reads, digests
// and deletes all reach keys that live only on disk. Each node's cache, per-entry
// overhead included, stays within 1.1x its budget although anti-entropy
// re-sends every key.
func TestClusterLSMConverges(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	const n = 6000
	nodes := newLSME2ECluster(t, 256<<10)
	val := func(i, gen int) string { return fmt.Sprintf("%d-%d-%s", i, gen, strings.Repeat("v", 40)) }
	for i := 0; i < n; i++ {
		nodes[i%3].set(fmt.Sprintf("lk%d", i), val(i, 0))
	}
	for i := 0; i < n; i += 7 {
		nodes[(i+1)%3].set(fmt.Sprintf("lk%d", i), val(i, 1))
	}
	nodes[0].sadd("lset", "a", "b")
	// Deletes applied on one node only; anti-entropy must carry them.
	for i := 1; i < n; i += 50 {
		p, l, o := nodes[2].cm.NextStamp()
		nodes[2].store.DeleteLWW(fmt.Sprintf("lk%d", i), p, l, o)
	}
	want := func(i int) (string, bool) {
		if i%50 == 1 {
			return "", false
		}
		if i%7 == 0 {
			return val(i, 1), true
		}
		return val(i, 0), true
	}
	converged := func() bool {
		for _, nd := range nodes {
			for i := 0; i < n; i++ {
				v, ok := nd.store.Get(fmt.Sprintf("lk%d", i))
				wv, wok := want(i)
				if ok != wok || v != wv {
					return false
				}
			}
			if c, _ := nd.store.SCard("lset"); c != 2 {
				return false
			}
		}
		return true
	}
	// Replication carries the writes; the deletes made on one node only reach
	// the others through anti-entropy.
	eventually(3*time.Second, converged)
	fullReconcile(nodes)
	if !converged() {
		for i, nd := range nodes {
			t.Logf("node %d: %d keys", i, nd.store.GetKeyCount())
		}
		t.Fatal("LSM nodes did not converge")
	}
	for i, nd := range nodes {
		used := nd.store.GetMemoryUsage()
		entries, evictions, _ := nd.store.(*store.LockFreeStore).LSMCacheStats()
		t.Logf("node %d: %d keys, cache memory %d, cached entries %d, evictions %d", i, nd.store.GetKeyCount(), used, entries, evictions)
		if used > 256<<10*11/10 {
			t.Errorf("node %d cache %d over its 256KB budget", i, used)
		}
	}
}

// drainList queues key's pending list delta for replication, as the command
// handlers do after a list write.
func (n *e2eNode) drainList(key string) {
	if d, ok := n.store.DrainListDelta(key); ok {
		if enc, err := encodeListDelta(d); err == nil {
			n.cm.QueueReplication("LDELTA", key, enc)
		}
	}
}

// TestClusterLargeListConcurrentPushes (speed-up-cluster-lists): three nodes
// push to and pop from one large list at the same time. Every node ends with
// the same elements in the same order, and the work finishes quickly — each
// write used to re-sort the whole list.
func TestClusterLargeListConcurrentPushes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)
	const base, perNode = 60000, 3000
	batch := make([]string, 1000)
	for i := 0; i < base; i += len(batch) {
		for j := range batch {
			batch[j] = fmt.Sprintf("base-%06d", i+j)
		}
		nodes[0].rpush("q", batch...)
	}
	if !eventually(10*time.Second, func() bool {
		for _, nd := range nodes {
			if n, _ := nd.store.LLen("q"); n != base {
				return false
			}
		}
		return true
	}) {
		t.Fatal("the base list did not replicate")
	}

	start := time.Now()
	var wg sync.WaitGroup
	for ni, nd := range nodes {
		wg.Add(1)
		go func(ni int, nd *e2eNode) {
			defer wg.Done()
			for i := 0; i < perNode; i++ {
				nd.rpush("q", fmt.Sprintf("n%d-%05d", ni, i))
				if i%3 == 0 {
					_, _ = nd.store.LPush("q", fmt.Sprintf("h%d-%05d", ni, i))
					nd.drainList("q")
				}
				if i%5 == 0 {
					_, _ = nd.store.LPop("q", 1)
					nd.drainList("q")
				}
			}
		}(ni, nd)
	}
	wg.Wait()
	same := func() bool {
		want, _ := nodes[0].store.LRange("q", 0, -1)
		for _, nd := range nodes[1:] {
			got, _ := nd.store.LRange("q", 0, -1)
			if len(got) != len(want) {
				return false
			}
			for i := range got {
				if got[i] != want[i] {
					return false
				}
			}
		}
		return true
	}
	if !eventually(10*time.Second, same) {
		fullReconcile(nodes)
	}
	if !same() {
		for i, nd := range nodes {
			n, _ := nd.store.LLen("q")
			t.Logf("node %d: %d elements", i, n)
		}
		t.Fatal("nodes hold different lists")
	}
	n, _ := nodes[0].store.LLen("q")
	t.Logf("%d concurrent writes per node on a %d-element list converged in %v; final length %d", perNode*23/15, base, time.Since(start), n)
	// Every tail push survives (pops take from the head).
	got, _ := nodes[1].store.LRange("q", -3*perNode-10, -1)
	seen := 0
	for _, v := range got {
		if strings.HasPrefix(v, "n") {
			seen++
		}
	}
	if seen != 3*perNode {
		t.Fatalf("%d of %d tail pushes present", seen, 3*perNode)
	}
}

// TestClusterBurstConvergesWithoutAntiEntropy (reliable-replication): one node
// takes a burst far larger than its replication queue, on one hot list and
// across many keys. The other nodes hold all of it soon after; periodic
// anti-entropy, at one shard every two seconds, could not have repaired a
// loss in that time. A node that joins afterwards receives everything too.
func TestClusterBurstConvergesWithoutAntiEntropy(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cluster e2e test in -short mode")
	}
	nodes := newE2ECluster(t)
	const writers, perWriter = 8, 12000 // 96K list pushes and 96K sets
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				nodes[0].rpush("hot", fmt.Sprintf("w%d-%06d", w, i))
				nodes[0].set(fmt.Sprintf("k%d-%06d", w, i), "v")
			}
		}(w)
	}
	wg.Wait()
	holdsAll := func(nd *e2eNode) bool {
		n, _ := nd.store.LLen("hot")
		return n == writers*perWriter && nd.store.GetKeyCount() == writers*perWriter+1
	}
	start := time.Now()
	if !eventually(20*time.Second, func() bool { return holdsAll(nodes[1]) && holdsAll(nodes[2]) }) {
		for i, nd := range nodes {
			n, _ := nd.store.LLen("hot")
			t.Logf("node %d: list %d, keys %d", i, n, nd.store.GetKeyCount())
		}
		t.Fatalf("the burst did not reach every node: %+v", nodes[0].cm.GetReplicationStats())
	}
	t.Logf("converged %v after the last write", time.Since(start))
	want, _ := nodes[0].store.LRange("hot", 0, -1)

	joined := newE2ENode(t, nodes[0].cm.GetLocalNode().ClusterID)
	defer joined.stop()
	if err := joined.cm.JoinCluster("127.0.0.1", nodes[0].port); err != nil {
		t.Fatal(err)
	}
	if !eventually(20*time.Second, func() bool { return holdsAll(joined) }) {
		n, _ := joined.store.LLen("hot")
		t.Fatalf("the joined node holds a list of %d and %d keys", n, joined.store.GetKeyCount())
	}
	for i, nd := range append(nodes[1:], joined) {
		got, _ := nd.store.LRange("hot", 0, -1)
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("node %d: list differs at %d", i+1, j)
			}
		}
	}
}
