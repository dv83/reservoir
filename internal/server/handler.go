package server

import (
	"bufio"
	"net"
	"strconv"
	"strings"
	"time"

	"reservoir/internal/commands"
	"reservoir/internal/protocol"
	"reservoir/internal/store"
	"reservoir/pkg/logger"
)

// replicatingHandler is a command handler that also emits replication events
// for cluster mode via the supplied callback.
type replicatingHandler func(store.KVStore, *protocol.ZeroCopyCommand, *bufio.Writer, commands.ReplicationCallback) error

// replicatingHandlers is the single source of truth for which commands are
// writes and how each one replicates. A command present here is a write and is
// dispatched through its replication-aware handler; everything else is treated
// as a read and dispatched through the plain registry handler.
//
// This replaces an earlier three-way scheme (a writeOperations bool map, a
// hand-written switch, and a "commands starting with G are reads" heuristic)
// whose structures had drifted out of sync — INCR/DECR/APPEND/SPOP/LSET/LREM/
// LTRIM/LPUSHX/RPUSHX/SDIFFSTORE were flagged as writes but had no switch case
// (so they silently fell back to the non-replicating handler), and the hash
// commands were the mirror image (switch cases with no map entry, so they were
// never reached). Keeping one table eliminates that whole class of bug.
var replicatingHandlers = map[string]replicatingHandler{
	// Strings
	"SET":     commands.HandleZeroCopySetWithReplication,
	"DEL":     commands.HandleZeroCopyDelWithReplication,
	"MSET":    commands.HandleZeroCopyMSetWithReplication,
	"APPEND":  commands.HandleZeroCopyAppendWithReplication,
	"GETSET":  commands.HandleZeroCopyGetSetWithReplication,
	"INCR":    commands.HandleZeroCopyIncrWithReplication,
	"DECR":    commands.HandleZeroCopyDecrWithReplication,
	"EXPIRE":  commands.HandleZeroCopyExpireWithReplication,
	"PERSIST": commands.HandleZeroCopyPersistWithReplication,
	"INCRBY":  commands.HandleZeroCopyIncrByWithReplication,
	"DECRBY":  commands.HandleZeroCopyDecrByWithReplication,
	// Sets
	"SADD":       commands.HandleZeroCopySAddWithReplication,
	"SREM":       commands.HandleZeroCopySRemWithReplication,
	"SPOP":       commands.HandleZeroCopySPopWithReplication,
	"SDIFFSTORE": commands.HandleZeroCopySDiffStoreWithReplication,
	// Lists
	"LPUSH":       commands.HandleZeroCopyLPushWithReplication,
	"RPUSH":       commands.HandleZeroCopyRPushWithReplication,
	"LPUSHX":      commands.HandleZeroCopyLPushXWithReplication,
	"RPUSHX":      commands.HandleZeroCopyRPushXWithReplication,
	"LPUSHUNIQUE": commands.HandleZeroCopyLPushUniqueWithReplication,
	"RPUSHUNIQUE": commands.HandleZeroCopyRPushUniqueWithReplication,
	"LPOP":        commands.HandleZeroCopyLPopWithReplication,
	"RPOP":        commands.HandleZeroCopyRPopWithReplication,
	"LSET":        commands.HandleZeroCopyLSetWithReplication,
	"LREM":        commands.HandleZeroCopyLRemWithReplication,
	"LTRIM":       commands.HandleZeroCopyLTrimWithReplication,
	// Hashes
	"HSET":         commands.HandleZeroCopyHSetWithReplication,
	"HMSET":        commands.HandleZeroCopyHMSetWithReplication,
	"HDEL":         commands.HandleZeroCopyHDelWithReplication,
	"HINCRBY":      commands.HandleZeroCopyHIncrByWithReplication,
	"HINCRBYFLOAT": commands.HandleZeroCopyHIncrByFloatWithReplication,
	// Deferred + admin
	"DEFER":        commands.HandleZeroCopyDeferWithReplication,
	"DEFER.CANCEL": commands.HandleZeroCopyDeferCancelWithReplication,
	"FLUSHALL":     commands.HandleZeroCopyFlushAllWithReplication,
	"FLUSHDB":      commands.HandleZeroCopyFlushDBWithReplication,
}

func (s *Server) handleConnection(conn net.Conn) {
	clientAddr := conn.RemoteAddr().String()

	// Extract IP address from client address (remove port)
	clientIP := clientAddr
	if host, _, err := net.SplitHostPort(clientAddr); err == nil {
		clientIP = host
	}

	// Simplified panic recovery (essential for connection stability)
	defer func() {
		_ = conn.Close()
		if r := recover(); r != nil {
			logger.Error("Connection handler panic for %s: %v", clientAddr, r)
		}
	}()

	// Add connection to manager
	s.connectionManager.AddConnection(clientIP)
	defer s.connectionManager.RemoveConnection(clientIP)

	// Set TCP options for optimal performance
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)                     // Lower latency - disable Nagle
		_ = tcpConn.SetKeepAlive(true)                   // Enable keep-alive
		_ = tcpConn.SetKeepAlivePeriod(30 * time.Second) // Keep-alive probe interval
		// Long timeouts to prevent dropping active connections during load
		_ = tcpConn.SetReadDeadline(time.Now().Add(5 * time.Minute))
		_ = tcpConn.SetWriteDeadline(time.Now().Add(5 * time.Minute))
	}

	// Adaptive buffer sizing for optimal performance
	// Small commands (GET/SET) use smaller buffers, large commands get bigger buffers
	reader := bufio.NewReaderSize(conn, 8192) // 8KB read buffer (sufficient for most commands)
	writer := bufio.NewWriterSize(conn, 4096) // 4KB write buffer (optimized for response sizes)
	defer func() { _ = writer.Flush() }()

	if s.cfg.Debug {
		logger.Debug("Client connected: %s", clientAddr)
	}

	// Create zero-copy parser for this connection
	parser := protocol.NewZeroCopyParser()
	defer parser.Release() // Return buffer to pool when done

	// Replication callback, created once per connection. In cluster mode every
	// write is routed through replicateWrite (see below).
	var replicationCallback commands.ReplicationCallback
	if s.clusterManager != nil {
		replicationCallback = s.replicateWrite
	}

	for {
		// Parse command using zero-copy parser
		cmd, err := parser.ParseCommand(reader)
		if err != nil {
			if s.cfg.Debug {
				logger.Debug("Client %s disconnected: %v", clientAddr, err)
			}
			return
		}

		// ULTRA HOT PATH - Minimize allocations and system calls
		// Get command using zero-copy byte slice comparison (no string allocation)
		cmdBytes := cmd.Command
		cmdLen := len(cmdBytes)

		// Fast path for most common commands using byte comparison (no string allocation)
		var handlerErr error

		// GET command (most common read operation) - ultra fast path
		if cmdLen == 3 &&
			(cmdBytes[0] == 'G' || cmdBytes[0] == 'g') &&
			(cmdBytes[1] == 'E' || cmdBytes[1] == 'e') &&
			(cmdBytes[2] == 'T' || cmdBytes[2] == 't') {
			// Direct GET handling - bypass all overhead
			handlerErr = commands.HandleZeroCopyGet(s.kvStore, cmd, writer)
			// SET command (most common write operation) - ultra fast path
		} else if cmdLen == 3 &&
			(cmdBytes[0] == 'S' || cmdBytes[0] == 's') &&
			(cmdBytes[1] == 'E' || cmdBytes[1] == 'e') &&
			(cmdBytes[2] == 'T' || cmdBytes[2] == 't') {
			// Direct SET with replication - bypass overhead
			handlerErr = commands.HandleZeroCopySetWithReplication(s.kvStore, cmd, writer, replicationCallback)
		} else {
			// Fallback to standard handler lookup for other commands
			commandName := cmd.String() // Only allocate string when needed
			upperCmd := strings.ToUpper(commandName)

			if rh, isWrite := replicatingHandlers[upperCmd]; isWrite {
				// Write command: dispatch through its replication-aware handler
				// so the mutation is propagated to the cluster.
				handlerErr = rh(s.kvStore, cmd, writer, replicationCallback)
			} else if handler, exists := s.commandRegistry.GetHandler(commandName); exists {
				// Read (or non-replicated) command.
				handlerErr = handler(s.kvStore, cmd, writer)
			} else {
				// Unknown command error
				if _, writeErr := writer.Write([]byte("-ERR unknown command '" + commandName + "'\r\n")); writeErr != nil {
					return // Connection broken
				}
				goto skipMonitoring // Skip expensive monitoring for error case
			}
		}

	skipMonitoring:

		// Release command buffer back to pool after processing is complete
		// This must be after skipMonitoring label to ensure cleanup on all paths
		cmd.Release()

		// Handle errors with minimal overhead
		if handlerErr != nil {
			writer.Write([]byte("-ERR internal server error\r\n"))
		}

		// Flush once the client's pipelined input is drained: a reply per
		// command costs a write syscall each, the dominant cost under pipelining.
		if reader.Buffered() > 0 {
			continue
		}
		if flushErr := writer.Flush(); flushErr != nil {
			if s.cfg.Debug {
				logger.Debug("Flush error for %s: %v", clientAddr, flushErr)
			}
			return // Connection broken
		}
	}
}

// replicateWrite is the cluster-mode replication callback: it applies the
// convergent (CRDT/LWW) form of a write locally where needed and queues the
// replication event. SET is resolved by last-write-wins, stamped with a single
// HLC used for both the local apply and the replicated event, so all replicas
// converge. It is a method (not a per-connection closure) so other write
// sources — e.g. deferred commands — replicate through exactly the same path.
func (s *Server) replicateWrite(operation, key string, value []byte) {
	switch operation {
	case "SET":
		p, l, o := s.clusterManager.NextStamp()
		_, _ = s.kvStore.SetLWW(key, string(value), p, l, o)
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "DEL":
		p, l, o := s.clusterManager.NextStamp()
		s.kvStore.DeleteLWW(key, p, l, o)
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "SADD":
		// Element-level CRDT: stamp each member so concurrent add/remove
		// across nodes converges. The handler already applied the plain
		// add (for the reply count); this records the element stamps.
		p, l, o := s.clusterManager.NextStamp()
		if members := membersFromReplData(value); len(members) > 0 {
			_, _ = s.kvStore.SAddLWW(key, p, l, o, members...)
		}
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "SREM":
		p, l, o := s.clusterManager.NextStamp()
		if members := membersFromReplData(value); len(members) > 0 {
			_, _ = s.kvStore.SRemLWW(key, p, l, o, members...)
		}
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "SPOP":
		// SPOP removes a specific element; value is that element. Record a
		// stamped tombstone so the removal converges like an SREM.
		p, l, o := s.clusterManager.NextStamp()
		_, _ = s.kvStore.SRemLWW(key, p, l, o, string(value))
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "INCR", "DECR", "INCRBY", "DECRBY":
		// IncrBy already applied the increment into the key's PN-counter.
		// Replicate the whole counter state so peers converge by max-merge
		// (never losing a concurrent increment), instead of the old
		// result-based path that overwrote and lost updates.
		if st, ok := s.kvStore.CounterState(key); ok {
			if enc, err := encodeCounterState(st); err == nil {
				s.clusterManager.QueueReplication("COUNTER", key, enc)
			} else {
				logger.Error("failed to encode counter state for %s: %v", key, err)
			}
		}
	case "HSET", "HMSET":
		// Per-field CRDT: stamp each field so concurrent field writes
		// across nodes converge. The handler already applied the plain
		// write (for the reply count); this records the field stamps.
		p, l, o := s.clusterManager.NextStamp()
		if fv := membersFromReplData(value); len(fv) >= 2 {
			_, _ = s.kvStore.HSetLWW(key, p, l, o, fv...)
		}
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "HDEL":
		p, l, o := s.clusterManager.NextStamp()
		if fields := membersFromReplData(value); len(fields) > 0 {
			_, _ = s.kvStore.HDelLWW(key, p, l, o, fields...)
		}
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "HINCRBY", "HINCRBYFLOAT":
		// value is "key\x00field\x00increment\x00result". Converge the
		// field's resulting value under per-field LWW (concurrent
		// increments on the same field are last-write-wins, not summed),
		// keeping the CRDT and materialized fields consistent.
		if field, result, ok := hincrResult(value); ok {
			p, l, o := s.clusterManager.NextStamp()
			_, _ = s.kvStore.HSetLWW(key, p, l, o, field, result)
			s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
		}
	case "LPUSH", "RPUSH", "LPUSHX", "RPUSHX", "LPUSHUNIQUE", "RPUSHUNIQUE",
		"LPOP", "RPOP", "LSET", "LREM", "LTRIM":
		// The list op already applied to the key's RGA, minting element
		// ids and/or tombstones. Replicate the resulting descriptors so
		// peers converge on the same sequence (ids cannot be re-derived
		// from values, so the raw values path would not converge).
		if d, ok := s.kvStore.DrainListDelta(key); ok {
			if enc, err := encodeListDelta(d); err == nil {
				s.clusterManager.QueueReplication("LDELTA", key, enc)
			} else {
				logger.Error("failed to encode list delta for %s: %v", key, err)
			}
		}
	case "EXPIRE", "PERSIST":
		// TTL changes are a per-key LWW register: stamp them so concurrent
		// EXPIRE/PERSIST, and their ordering against SETs, converge. value is the
		// absolute deadline in unix nanos for EXPIRE (nil for PERSIST).
		var deadline int64
		if operation == "EXPIRE" {
			d, err := strconv.ParseInt(string(value), 10, 64)
			if err != nil {
				logger.Warning("invalid EXPIRE deadline for %s: %q", key, value)
				return
			}
			deadline = d
		}
		p, l, o := s.clusterManager.NextStamp()
		s.kvStore.ExpireLWW(key, deadline, p, l, o)
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "FLUSHALL", "FLUSHDB":
		// A stamped reset: it removes everything written before it here and on
		// every peer, and travels in the anti-entropy digest (see FlushLWW).
		p, l, o := s.clusterManager.NextStamp()
		s.kvStore.FlushLWW(p, l, o)
		s.clusterManager.QueueReplicationLWW(operation, key, value, p, l, o)
	case "DEFER", "DEFER.CANCEL":
		// Deferred commands are owned by the node that accepted them: only that
		// node executes them, and executeDeferred replicates the effect through
		// this same path. Replicating the schedule made every node execute it —
		// e.g. a deferred INCR landed once per node in the PN-counter (N× total)
		// and __rand_int__ templates expanded differently on each node.
	default:
		s.clusterManager.QueueReplication(operation, key, value)
	}
}
