package cluster

import (
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"reservoir/pkg/logger"
	"reservoir/pkg/types"
)

const (
	// Timing constants (inspired by etcd/raft defaults)
	HeartbeatInterval   = 150 * time.Millisecond
	ElectionTimeoutMin  = 1000 * time.Millisecond
	ElectionTimeoutMax  = 2000 * time.Millisecond
	NodeTimeoutDuration = 5 * time.Second

	// Replication constants
	ReplicationBatchSize = 100
	ReplicationInterval  = 50 * time.Millisecond
)

// ClusterManager manages the cluster state and operations
type ClusterManager struct {
	localNode *Node
	transport *Transport

	// Node registry
	nodes map[UUIDv7]*Node
	// offline holds peers removed after the node timeout; a heartbeat from
	// one brings it back.
	offline map[UUIDv7]*Node
	nodesMu sync.RWMutex

	// Election state
	electionTimer    *time.Timer
	electionTimerMu  sync.Mutex // guards electionTimer reset/stop against concurrent resets
	electionTimeout  time.Duration
	lastElectionTime atomic.Value // time.Time
	votesReceived    atomic.Uint32
	electionTerm     atomic.Uint64
	votesNeeded      atomic.Uint32
	// voters tracks the distinct nodes that granted a vote in the current
	// election, so duplicate VoteResponses (retries, duplicate connections)
	// cannot be double-counted. electionWon ensures becomeLeader runs at most
	// once per election even if several responses cross the majority threshold.
	voters      map[UUIDv7]struct{}
	votersMu    sync.Mutex
	electionWon atomic.Bool
	// leaderTerm is the term for which the currently-recorded leader was
	// accepted, used to reject a second node claiming leadership in the same
	// term (which would otherwise flap LeaderID).
	leaderTerm atomic.Uint64
	// statePath is where currentTerm/votedFor are persisted so a restarted node
	// does not vote twice in a term. Empty disables persistence.
	statePath string
	stateMu   sync.Mutex

	// hlc stamps writes for multi-master last-write-wins conflict resolution;
	// origin is this node's id compressed to a uint64 to break exact-timestamp
	// ties deterministically across nodes.
	hlc    *types.HLC
	origin uint64

	// Replication queue (inspired by DragonflyDB's approach)
	replicationQueue   chan ReplicationEvent
	replicationHandler ReplicationHandler

	// Anti-entropy observability counters.
	aeRounds         atomic.Uint64 // digest requests this node initiated
	aeDigestsServed  atomic.Uint64 // digest responses this node served to peers
	aeEntriesApplied atomic.Uint64 // entries reconciled from peer digests

	// Callbacks
	onBecomeLeader   func()
	onBecomeFollower func()
	onNodeJoin       func(*Node)
	onNodeLeave      func(*Node)

	// Performance optimizations
	cachedTime *types.CachedTimestamp

	// Control
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// ReplicationEvent represents a data change to be replicated
type ReplicationEvent struct {
	Operation string    `json:"operation"`
	Key       string    `json:"key"`
	Value     []byte    `json:"value"`
	Timestamp time.Time `json:"timestamp"`
	NodeID    UUIDv7    `json:"node_id"`
	Clock     uint64    `json:"clock"`
	EventID   string    `json:"event_id"` // Unique identifier for deduplication

	// Hybrid logical clock stamp for last-write-wins conflict resolution.
	HLCPhysical int64  `json:"hlc_p"`
	HLCLogical  uint32 `json:"hlc_l"`
	HLCOrigin   uint64 `json:"hlc_o"`
}

// NextStamp returns a fresh last-write-wins stamp (HLC timestamp + this node's
// origin id) for a locally-originated write. The same stamp must be used for the
// local apply and the replicated event so every replica converges.
func (cm *ClusterManager) NextStamp() (physical int64, logical uint32, origin uint64) {
	ts := cm.hlc.Now()
	return ts.Physical, ts.Logical, cm.origin
}

// Origin returns this node's compressed id, used to key its slot in the
// PN-counter CRDT.
func (cm *ClusterManager) Origin() uint64 { return cm.origin }

// NewClusterManager creates a new cluster manager
func NewClusterManager(address string, port int, clusterID UUIDv7) *ClusterManager {
	localNode := NewNode(address, port, clusterID)
	transport := NewTransport(localNode)

	cm := &ClusterManager{
		localNode:        localNode,
		transport:        transport,
		nodes:            make(map[UUIDv7]*Node),
		offline:          make(map[UUIDv7]*Node),
		replicationQueue: make(chan ReplicationEvent, 50000), // 5x larger buffer
		cachedTime:       types.NewCachedTimestamp(),
		voters:           make(map[UUIDv7]struct{}),
		hlc:              types.NewHLC(),
		origin:           binary.BigEndian.Uint64(localNode.NodeID[:8]),
		stopCh:           make(chan struct{}),
	}

	// Don't add local node to nodes map - it's handled separately in GetNodes()

	// Register message handlers
	cm.registerHandlers()
	transport.digests = cm

	// Initialize election timeout
	cm.resetElectionTimer()

	return cm
}

// SetAuthKey enables HMAC authentication of inter-node traffic using the given
// shared secret. Must be called before Start. All nodes in a cluster must use
// the same secret; an empty secret leaves authentication disabled.
func (cm *ClusterManager) SetAuthKey(secret string) {
	cm.transport.SetAuthKey([]byte(secret))
}

// SetStatePath enables persistence of the Raft voting state (currentTerm and
// votedFor) to the given file. Must be called before Start. An empty path
// leaves state in memory only (state is then lost on restart).
func (cm *ClusterManager) SetStatePath(path string) {
	cm.statePath = path
}

// raftState is the on-disk persistent voting state.
type raftState struct {
	CurrentTerm uint64 `json:"current_term"`
	VotedFor    []byte `json:"voted_for,omitempty"` // 16 raw UUIDv7 bytes, empty if none
}

// loadState restores currentTerm/votedFor from disk (best-effort). Called before
// any election activity so a restarted node resumes at its last durable term.
func (cm *ClusterManager) loadState() {
	if cm.statePath == "" {
		return
	}
	data, err := os.ReadFile(cm.statePath)
	if err != nil {
		return // no prior state
	}
	var st raftState
	if err := json.Unmarshal(data, &st); err != nil {
		logger.Warning("Ignoring unreadable raft state file %s: %v", cm.statePath, err)
		return
	}
	cm.localNode.CurrentTerm.Store(st.CurrentTerm)
	if len(st.VotedFor) == 16 {
		var id UUIDv7
		copy(id[:], st.VotedFor)
		cm.localNode.SetVotedFor(id)
	}
	logger.Info("Restored persisted raft state: term=%d", st.CurrentTerm)
}

// persistState durably writes currentTerm/votedFor via a temp file + rename so a
// crash mid-write cannot corrupt it. Must be called after mutating term or vote
// and before acting on that decision (e.g. before replying to a vote request).
func (cm *ClusterManager) persistState() {
	if cm.statePath == "" {
		return
	}
	st := raftState{CurrentTerm: cm.localNode.CurrentTerm.Load()}
	if v := cm.localNode.VotedFor.Load(); v != nil {
		if id, ok := v.(*UUIDv7); ok && id != nil {
			st.VotedFor = id[:]
		}
	}
	data, err := json.Marshal(st)
	if err != nil {
		logger.Error("Failed to marshal raft state: %v", err)
		return
	}

	cm.stateMu.Lock()
	defer cm.stateMu.Unlock()
	tmp := cm.statePath + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		logger.Error("Failed to write raft state: %v", err)
		return
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		logger.Error("Failed to write raft state: %v", err)
		return
	}
	_ = f.Sync()
	_ = f.Close()
	if err := os.Rename(tmp, cm.statePath); err != nil {
		logger.Error("Failed to commit raft state: %v", err)
	}
}

// Start starts the cluster manager
func (cm *ClusterManager) Start() error {
	// Restore persisted voting state before any election activity so a restarted
	// node resumes at its last durable term and cannot vote twice in it.
	cm.loadState()

	// Start transport
	if err := cm.transport.Start(); err != nil {
		return fmt.Errorf("failed to start transport: %w", err)
	}

	// Start background goroutines
	cm.wg.Add(5) // heartbeat, election, health, replication, anti-entropy
	go cm.heartbeatLoop()
	go cm.electionLoop()
	go cm.healthCheckLoop()
	go cm.replicationLoop()
	go cm.antiEntropyLoop()

	logger.Info("Cluster manager started: NodeID=%s, ClusterID=%s",
		cm.localNode.NodeID, cm.localNode.ClusterID)

	return nil
}

// Stop stops the cluster manager
func (cm *ClusterManager) Stop() {
	close(cm.stopCh)
	cm.transport.Stop()

	// Stop performance optimization components
	if cm.cachedTime != nil {
		cm.cachedTime.Stop()
	}
	if cm.localNode.OptimizedVectorClock != nil {
		cm.localNode.OptimizedVectorClock.Stop()
	}

	cm.wg.Wait()
	logger.Info("Cluster manager stopped")
}

// registerHandlers registers all message handlers
func (cm *ClusterManager) registerHandlers() {
	cm.transport.RegisterHandler(MsgHeartbeat, cm.handleHeartbeat)
	cm.transport.RegisterHandler(MsgJoinRequest, cm.handleJoinRequest)
	cm.transport.RegisterHandler(MsgJoinResponse, cm.handleJoinResponse)
	cm.transport.RegisterHandler(MsgVoteRequest, cm.handleVoteRequest)
	cm.transport.RegisterHandler(MsgVoteResponse, cm.handleVoteResponse)
	cm.transport.RegisterHandler(MsgAppendEntries, cm.handleAppendEntries)
	cm.transport.RegisterHandler(MsgReplicationPush, cm.handleReplicationPush)
	cm.transport.RegisterHandler(MsgNodeUpdate, cm.handleNodeUpdate)
	cm.transport.RegisterHandler(MsgSyncRequest, cm.handleSyncRequest)
	cm.transport.RegisterHandler(MsgSyncResponse, cm.handleSyncResponse)
}

// JoinCluster attempts to join an existing cluster
func (cm *ClusterManager) JoinCluster(seedNode string, port int) error {
	// Create temporary connection to seed node
	tempNode := &Node{
		NodeID:  NewUUIDv7(), // Temporary ID for connection
		Address: seedNode,
		Port:    port,
	}

	if err := cm.transport.ConnectToNode(tempNode.NodeID, seedNode, port); err != nil {
		return fmt.Errorf("failed to connect to seed node: %w", err)
	}

	// Send join request
	joinReq := JoinRequest{
		NodeID:    cm.localNode.NodeID,
		ClusterID: cm.localNode.ClusterID,
		Address:   cm.localNode.Address,
		Port:      cm.localNode.Port,
	}

	if err := cm.transport.Send(tempNode.NodeID, MsgJoinRequest, joinReq); err != nil {
		return fmt.Errorf("failed to send join request: %w", err)
	}

	logger.Info("Sent join request to %s:%d", seedNode, port)
	return nil
}

// heartbeatLoop sends periodic heartbeats
// All nodes send heartbeats for health monitoring, but only leader heartbeats
// affect leadership (handled in handleHeartbeat)
func (cm *ClusterManager) heartbeatLoop() {
	defer cm.wg.Done()

	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-cm.stopCh:
			return
		case <-ticker.C:
			cm.sendHeartbeats()
		}
	}
}

// sendHeartbeats sends heartbeats to all nodes (optimized)
func (cm *ClusterManager) sendHeartbeats() {
	hb := Heartbeat{
		NodeID:      cm.localNode.NodeID,
		Term:        cm.localNode.CurrentTerm.Load(),
		State:       cm.localNode.GetState(),
		VectorClock: cm.localNode.GetVectorClock(), // Uses optimized vector clock
		Timestamp:   cm.cachedTime.Now(),           // OPTIMIZED: Use cached timestamp
	}

	if err := cm.transport.Broadcast(MsgHeartbeat, hb); err != nil {
		logger.Warning("Failed to broadcast heartbeat: %v", err)
	}
}

// electionLoop handles leader elections
func (cm *ClusterManager) electionLoop() {
	defer cm.wg.Done()

	for {
		select {
		case <-cm.stopCh:
			return
		case <-cm.electionTimer.C:
			if cm.localNode.GetState() != StateLeader {
				cm.startElection()
			}
		}
	}
}

// startElection starts a new leader election
func (cm *ClusterManager) startElection() {
	cm.localNode.SetState(StateCandidate)
	cm.localNode.CurrentTerm.Add(1)
	currentTerm := cm.localNode.CurrentTerm.Load()

	// Vote for self
	cm.localNode.SetVotedFor(cm.localNode.NodeID)
	cm.persistState()         // durably record the new term + self-vote before campaigning
	cm.votesReceived.Store(1) // Self vote
	cm.electionTerm.Store(currentTerm)
	cm.electionWon.Store(false)
	cm.votersMu.Lock()
	cm.voters = map[UUIDv7]struct{}{cm.localNode.NodeID: {}}
	cm.votersMu.Unlock()

	// Reset election timer
	cm.resetElectionTimer()

	logger.Info("Starting election for term %d", currentTerm)

	// Request votes from all nodes
	voteReq := VoteRequest{
		CandidateID: cm.localNode.NodeID,
		Term:        currentTerm,
		LastLogTerm: cm.getLastLogTerm(),
	}

	cm.nodesMu.RLock()
	totalNodes := len(cm.nodes) + 1 // Include local node in count
	cm.nodesMu.RUnlock()

	// Calculate votes needed for majority
	cm.votesNeeded.Store(uint32(totalNodes/2 + 1))

	if totalNodes == 1 {
		// Single node cluster, become leader immediately
		cm.becomeLeader()
		return
	}

	// Send vote requests
	if err := cm.transport.Broadcast(MsgVoteRequest, voteReq); err != nil {
		logger.Error("Failed to send vote requests: %v", err)
		cm.localNode.SetState(StateFollower)
		return
	}

	// Vote responses are handled in handleVoteResponse()
	// which will call becomeLeader() when majority is reached
}

// becomeLeader transitions to leader state. It is idempotent within a single
// election: the first caller wins the CAS and proceeds, any concurrent or later
// caller for the same election returns immediately.
func (cm *ClusterManager) becomeLeader() {
	if !cm.electionWon.CompareAndSwap(false, true) {
		return
	}
	cm.localNode.SetState(StateLeader)
	cm.localNode.LeaderID.Store(&cm.localNode.NodeID)
	cm.leaderTerm.Store(cm.localNode.CurrentTerm.Load())

	logger.Info("Became leader for term %d", cm.localNode.CurrentTerm.Load())

	// Send initial heartbeat immediately
	cm.sendHeartbeats()

	// Call callback if set
	if cm.onBecomeLeader != nil {
		cm.onBecomeLeader()
	}
}

// resetElectionTimer resets the election timer with a random timeout. The timer
// is created once (before the election loop starts) and reset in place
// thereafter, so the loop never observes the field being reassigned — the reset
// path only mutates the timer's state under electionTimerMu, which also
// serializes concurrent resets from the various message handlers.
func (cm *ClusterManager) resetElectionTimer() {
	timeout := ElectionTimeoutMin + time.Duration(rand.Int63n(int64(ElectionTimeoutMax-ElectionTimeoutMin)))

	cm.electionTimerMu.Lock()
	defer cm.electionTimerMu.Unlock()

	if cm.electionTimer == nil {
		cm.electionTimer = time.NewTimer(timeout)
	} else {
		// Stop and drain (non-blocking) before Reset, the safe reuse pattern.
		if !cm.electionTimer.Stop() {
			select {
			case <-cm.electionTimer.C:
			default:
			}
		}
		cm.electionTimer.Reset(timeout)
	}
	cm.electionTimeout = timeout
}

// healthCheckLoop monitors node health
func (cm *ClusterManager) healthCheckLoop() {
	defer cm.wg.Done()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-cm.stopCh:
			return
		case <-ticker.C:
			cm.checkNodeHealth()
		}
	}
}

// checkNodeHealth checks health of all nodes
func (cm *ClusterManager) checkNodeHealth() {
	cm.nodesMu.Lock()
	defer cm.nodesMu.Unlock()

	for nodeID, node := range cm.nodes {
		if !node.IsHealthy(NodeTimeoutDuration) {
			// Node is unhealthy
			if node.IsAlive.CompareAndSwap(true, false) {
				node.SetState(StateOffline)
				logger.Warning("Node %s marked as offline", nodeID)

				// Remove from active nodes
				delete(cm.nodes, nodeID)
				cm.offline[nodeID] = node

				// Call callback
				if cm.onNodeLeave != nil {
					cm.onNodeLeave(node)
				}
			}
		}
	}
}

// replicationLoop handles asynchronous replication
func (cm *ClusterManager) replicationLoop() {
	defer cm.wg.Done()

	batch := make([]ReplicationEvent, 0, ReplicationBatchSize)
	ticker := time.NewTicker(ReplicationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-cm.stopCh:
			return

		case event := <-cm.replicationQueue:
			batch = append(batch, event)

			// Send batch if full
			if len(batch) >= ReplicationBatchSize {
				cm.sendReplicationBatch(batch)
				batch = batch[:0]
			}

		case <-ticker.C:
			// Send partial batch on timeout
			if len(batch) > 0 {
				cm.sendReplicationBatch(batch)
				batch = batch[:0]
			}
		}
	}
}

// sendReplicationBatch hands a batch to every peer's stream, waiting for peers
// that are behind. While it waits the event queue fills and writers block in
// queueReplication, which is what matches the write rate to the peers.
func (cm *ClusterManager) sendReplicationBatch(batch []ReplicationEvent) {
	push := ReplicationPush{NodeID: cm.localNode.NodeID, Events: batch}
	if err := cm.transport.BroadcastData(MsgReplicationPush, push, len(batch)); err != nil {
		logger.Error("Failed to encode a replication batch: %v", err)
	}
}

// addPeer registers a peer that ConnectToNode has connected to and opens its
// data stream, which starts by sending it the state of every shard.
func (cm *ClusterManager) addPeer(node *Node) {
	retired := cm.transport.RetireAddress(node.NodeID)
	cm.nodesMu.Lock()
	for _, id := range retired {
		delete(cm.nodes, id)
		delete(cm.offline, id)
	}
	delete(cm.offline, node.NodeID)
	cm.nodes[node.NodeID] = node
	cm.nodesMu.Unlock()
	cm.transport.OpenStream(node.NodeID)
}

// QueueReplicationLWW queues a write carrying a pre-generated last-write-wins
// stamp (from NextStamp), so the replicated event and the sender's local apply
// share one stamp.
func (cm *ClusterManager) QueueReplicationLWW(op string, key string, value []byte, physical int64, logical uint32, origin uint64) {
	cm.queueReplication(op, key, value, physical, logical, origin)
}

// QueueReplication queues a replication event. It blocks while the queue is
// full, i.e. while peers are behind; the wait is bounded (see peerStream.send).
// Call it without holding store locks.
func (cm *ClusterManager) QueueReplication(op string, key string, value []byte) {
	cm.queueReplication(op, key, value, 0, 0, 0)
}

func (cm *ClusterManager) queueReplication(op string, key string, value []byte, hlcP int64, hlcL uint32, hlcO uint64) {
	// OPTIMIZED: Increment vector clock using lock-free atomic operation
	var clock uint64
	if cm.localNode.OptimizedVectorClock != nil {
		clock = cm.localNode.OptimizedVectorClock.IncrementLocal()
	} else {
		// Fallback to legacy vector clock if optimized is unavailable
		cm.localNode.vectorClockMu.Lock()
		cm.localNode.VectorClock[cm.localNode.NodeID]++
		clock = cm.localNode.VectorClock[cm.localNode.NodeID]
		cm.localNode.vectorClockMu.Unlock()
	}

	// OPTIMIZED: Use cached timestamp to avoid time.Now() system call
	timestamp := cm.cachedTime.Now()

	// Generate unique event ID for deduplication
	eventID := fmt.Sprintf("%s-%d-%d", cm.localNode.NodeID.String(), clock, timestamp.UnixNano())

	logger.Debug("Queueing replication: ID=%s, Op=%s, Key=%s, ValueSize=%d", eventID, op, key, len(value))
	event := ReplicationEvent{
		Operation:   op,
		Key:         key,
		Value:       value,
		Timestamp:   timestamp,
		NodeID:      cm.localNode.NodeID,
		Clock:       clock,
		EventID:     eventID,
		HLCPhysical: hlcP,
		HLCLogical:  hlcL,
		HLCOrigin:   hlcO,
	}

	select {
	case cm.replicationQueue <- event:
	case <-cm.stopCh:
	}
}

// GetNodes returns all known nodes including local node
func (cm *ClusterManager) GetNodes() []*Node {
	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	// Include local node first
	nodes := make([]*Node, 0, len(cm.nodes)+1)
	nodes = append(nodes, cm.localNode)

	// Include all remote nodes
	for _, node := range cm.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

// GetLeader returns the current leader node
func (cm *ClusterManager) GetLeader() *Node {
	leaderIDVal := cm.localNode.LeaderID.Load()
	if leaderIDVal == nil {
		return nil
	}

	leaderIDPtr, ok := leaderIDVal.(*UUIDv7)
	if !ok || leaderIDPtr == nil {
		return nil
	}
	leaderID := *leaderIDPtr

	// Check if leader is the local node
	if leaderID == cm.localNode.NodeID {
		return cm.localNode
	}

	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	return cm.nodes[leaderID]
}

// GetLocalNode returns the local node
func (cm *ClusterManager) GetLocalNode() *Node {
	return cm.localNode
}

// IsLeader returns true if local node is the leader
func (cm *ClusterManager) IsLeader() bool {
	return cm.localNode.GetState() == StateLeader
}

// getLastLogTerm returns the term of the last log entry (simplified)
func (cm *ClusterManager) getLastLogTerm() uint64 {
	// In real implementation, this would check the actual log
	return cm.localNode.CurrentTerm.Load()
}

// SetReplicationHandler sets the replication handler
func (cm *ClusterManager) SetReplicationHandler(handler ReplicationHandler) {
	cm.replicationHandler = handler
}

// GetReplicationStats returns statistics about replication health
func (cm *ClusterManager) GetReplicationStats() ReplicationStats {
	stats := ReplicationStats{
		QueueSize:     len(cm.replicationQueue),
		QueueCapacity: cap(cm.replicationQueue),
		Peers:         []PeerReplicationStats{},
	}
	if cm.localNode.OptimizedVectorClock != nil {
		stats.VectorClockDropped = cm.localNode.OptimizedVectorClock.GetDroppedCount()
	}
	for _, ps := range cm.transport.allStreams() {
		p := ps.stats()
		stats.DroppedEventCount += p.SkippedEvents
		stats.Peers = append(stats.Peers, p)
	}
	sort.Slice(stats.Peers, func(i, j int) bool { return stats.Peers[i].Address < stats.Peers[j].Address })
	return stats
}

// AntiEntropyStats reports background reconciliation activity: how many digest
// rounds this node has initiated and served, and how many entries it has
// reconciled from peers. A healthy cluster shows rounds and served climbing
// steadily; entries-applied climbing while live replication is idle indicates
// divergence that anti-entropy is repairing.
type AntiEntropyStats struct {
	RoundsInitiated uint64 `json:"rounds_initiated"`
	DigestsServed   uint64 `json:"digests_served"`
	EntriesApplied  uint64 `json:"entries_applied"`
}

// GetAntiEntropyStats returns the node's anti-entropy activity counters.
func (cm *ClusterManager) GetAntiEntropyStats() AntiEntropyStats {
	return AntiEntropyStats{
		RoundsInitiated: cm.aeRounds.Load(),
		DigestsServed:   cm.aeDigestsServed.Load(),
		EntriesApplied:  cm.aeEntriesApplied.Load(),
	}
}

// ReplicationStats contains statistics about replication health
type ReplicationStats struct {
	QueueSize     int `json:"queue_size"`
	QueueCapacity int `json:"queue_capacity"`
	// DroppedEventCount is how many events were not sent to a lagging peer,
	// summed over peers; a full resync replaces them.
	DroppedEventCount  uint64                 `json:"dropped_event_count"`
	VectorClockDropped uint64                 `json:"vector_clock_dropped"`
	Peers              []PeerReplicationStats `json:"peers"`
}

// Message structures
type Heartbeat struct {
	NodeID      UUIDv7            `json:"node_id"`
	Term        uint64            `json:"term"`
	State       NodeState         `json:"state"`
	VectorClock map[UUIDv7]uint64 `json:"vector_clock"`
	Timestamp   time.Time         `json:"timestamp"`
}

type JoinRequest struct {
	NodeID    UUIDv7 `json:"node_id"`
	ClusterID UUIDv7 `json:"cluster_id"`
	Address   string `json:"address"`
	Port      int    `json:"port"`
}

type JoinResponse struct {
	Accepted bool       `json:"accepted"`
	LeaderID UUIDv7     `json:"leader_id"`
	Nodes    []NodeInfo `json:"nodes"`
	Term     uint64     `json:"term"`
}

type VoteRequest struct {
	CandidateID UUIDv7 `json:"candidate_id"`
	Term        uint64 `json:"term"`
	LastLogTerm uint64 `json:"last_log_term"`
}

type VoteResponse struct {
	NodeID      UUIDv7 `json:"node_id"`
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

type ReplicationPush struct {
	NodeID UUIDv7             `json:"node_id"`
	Events []ReplicationEvent `json:"events"`
}

type NodeUpdate struct {
	Node   NodeInfo `json:"node"`
	Joined bool     `json:"joined"` // true = node joined, false = node left
	Term   uint64   `json:"term"`
}

// broadcastNodeUpdate broadcasts information about a new or removed node to all cluster members
func (cm *ClusterManager) broadcastNodeUpdate(node *Node, joined bool) {
	// Create node update message
	update := NodeUpdate{
		Node:   node.GetInfo(),
		Joined: joined,
		Term:   cm.localNode.CurrentTerm.Load(),
	}

	// Send to all known nodes except the one that just joined/left
	cm.nodesMu.RLock()
	nodeCount := len(cm.nodes)
	cm.nodesMu.RUnlock()

	logger.Info("Broadcasting node update about %s (joined=%v) to %d existing nodes",
		node.NodeID, joined, nodeCount)

	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()

	for _, n := range cm.nodes {
		if n.NodeID == node.NodeID {
			continue // Skip the node that triggered the update
		}

		if err := cm.transport.Send(n.NodeID, MsgNodeUpdate, update); err != nil {
			logger.Warning("Failed to send node update to %s: %v", n.NodeID, err)
		} else {
			logger.Info("Sent node update to %s about %s (joined=%v)", n.NodeID, node.NodeID, joined)
		}
	}
}

// Initialize gob encoding for custom types
func init() {
	gob.Register(Heartbeat{})
	gob.Register(JoinRequest{})
	gob.Register(JoinResponse{})
	gob.Register(VoteRequest{})
	gob.Register(VoteResponse{})
	gob.Register(ReplicationPush{})
	gob.Register(ReplicationEvent{})
	gob.Register(NodeUpdate{})
}
