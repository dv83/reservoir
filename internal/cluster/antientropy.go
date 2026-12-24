package cluster

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"time"

	"reservoir/pkg/logger"
)

// antiEntropyInterval is how often a node reconciles one shard with one random
// peer. Anti-entropy is a background safety net that heals divergence caused by
// dropped replication events; live replication handles the common case.
const antiEntropyInterval = 2 * time.Second

// antiEntropyLoop periodically asks a random peer for the LWW digest of the next
// shard (rotating), then reconciles via last-write-wins.
func (cm *ClusterManager) antiEntropyLoop() {
	defer cm.wg.Done()

	ticker := time.NewTicker(antiEntropyInterval)
	defer ticker.Stop()

	shardIdx := 0
	for {
		select {
		case <-cm.stopCh:
			return
		case <-ticker.C:
			if cm.replicationHandler == nil {
				continue
			}
			peer, ok := cm.randomPeer()
			if !ok {
				continue
			}
			n := cm.replicationHandler.ShardCount()
			if n == 0 {
				continue
			}
			req := SyncRequest{NodeID: cm.localNode.NodeID, ShardIdx: shardIdx % n}
			ps := cm.transport.stream(peer)
			msg, err := cm.transport.newMessage(MsgSyncRequest, req)
			if err != nil || ps == nil || !ps.trySend(msg) {
				logger.Debug("anti-entropy: could not request a digest from %s", peer)
			} else {
				cm.aeRounds.Add(1)
			}
			shardIdx = (shardIdx + 1) % n
		}
	}
}

// randomPeer returns a random known peer node id.
func (cm *ClusterManager) randomPeer() (UUIDv7, bool) {
	cm.nodesMu.RLock()
	defer cm.nodesMu.RUnlock()
	if len(cm.nodes) == 0 {
		return UUIDv7{}, false
	}
	idx := rand.Intn(len(cm.nodes))
	i := 0
	for id := range cm.nodes {
		if i == idx {
			return id, true
		}
		i++
	}
	return UUIDv7{}, false
}

// handleSyncRequest has the requester's stream send it the shard's digest. It
// only marks the shard: a handler that waited to send could deadlock with the
// peer doing the same.
func (cm *ClusterManager) handleSyncRequest(msg *Message) error {
	var req SyncRequest
	if err := gob.NewDecoder(bytes.NewReader(msg.Payload)).Decode(&req); err != nil {
		return fmt.Errorf("failed to decode sync request: %w", err)
	}
	if ps := cm.transport.stream(req.NodeID); ps != nil {
		ps.requestShard(req.ShardIdx)
	}
	return nil
}

// shardCount and shardDigest implement digestSource for the peer streams.
func (cm *ClusterManager) shardCount() int {
	if cm.replicationHandler == nil {
		return 0
	}
	return cm.replicationHandler.ShardCount()
}

func (cm *ClusterManager) shardDigest(shardIdx int) (*Message, error) {
	resp := SyncResponse{
		NodeID:   cm.localNode.NodeID,
		ShardIdx: shardIdx,
		Entries:  cm.replicationHandler.LocalDigest(shardIdx),
	}
	cm.aeDigestsServed.Add(1)
	return cm.transport.newMessage(MsgSyncResponse, resp)
}

// handleSyncResponse reconciles the peer's digest into the local store. Each
// entry is applied under last-write-wins (via the replication apply path), so
// only entries strictly newer than what we hold take effect.
func (cm *ClusterManager) handleSyncResponse(msg *Message) error {
	var resp SyncResponse
	if err := gob.NewDecoder(bytes.NewReader(msg.Payload)).Decode(&resp); err != nil {
		return fmt.Errorf("failed to decode sync response: %w", err)
	}
	if cm.replicationHandler == nil {
		return nil
	}

	for _, e := range resp.Entries {
		var op string
		value := e.Value
		if e.Flush {
			// Stamped FLUSHALL; reaches nodes that missed the event.
			op = "FLUSHALL"
		} else if e.Counter {
			// PN-counter state; apply path max-merges it.
			op = "COUNTER"
		} else if e.List {
			// RGA element set; apply path merges the delta.
			op = "LDELTA"
		} else if e.TTL {
			// TTL register: the key's newest EXPIRE/PERSIST at its stamp.
			if string(e.Value) == "0" {
				op, value = "PERSIST", nil
			} else {
				op = "EXPIRE"
			}
		} else if e.Hash {
			// Hash field: HSET if present, HDEL if tombstoned. The apply path
			// expects "key\x00field[\x00value]".
			if e.Deleted {
				op = "HDEL"
				value = []byte(e.Key + "\x00" + e.Member)
			} else {
				op = "HSET"
				value = []byte(e.Key + "\x00" + e.Member + "\x00" + string(e.Value))
			}
		} else if e.Member != "" {
			// Set element: SADD if present, SREM if tombstoned. The apply path
			// expects the null-separated "key\x00member" encoding.
			if e.Deleted {
				op = "SREM"
			} else {
				op = "SADD"
			}
			value = []byte(e.Key + "\x00" + e.Member)
		} else if e.Deleted {
			op = "DEL"
		} else {
			op = "SET"
		}
		event := ReplicationEvent{
			Operation:   op,
			Key:         e.Key,
			Value:       value,
			HLCPhysical: e.HLCPhysical,
			HLCLogical:  e.HLCLogical,
			HLCOrigin:   e.HLCOrigin,
		}
		if err := cm.replicationHandler.ApplyReplication(event); err != nil {
			logger.Debug("anti-entropy: apply failed for key %s: %v", e.Key, err)
		}
	}
	cm.aeEntriesApplied.Add(uint64(len(resp.Entries)))
	logger.Debug("anti-entropy: reconciled shard %d with %d entries from %s",
		resp.ShardIdx, len(resp.Entries), resp.NodeID)
	return nil
}
