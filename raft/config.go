package raft

import (
	"errors"
	"fmt"
	"math/rand"
)

const defaultMaxEntriesPerMsg = 64

// Config holds the configuration for a Raft node.
type Config struct {
	// ID is this node's unique identifier (must be > 0).
	ID NodeID
	// Peers is the full set of node IDs in the cluster, including ID.
	Peers []NodeID
	// ElectionTick is the base election timeout in ticks. Actual timeouts are
	// chosen uniformly in [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the leader heartbeat interval in ticks.
	// Must be > 0 and < ElectionTick.
	HeartbeatTick int
	// MaxEntriesPerMsg caps the number of log entries per AppendEntries RPC.
	// Defaults to 64 if <= 0.
	MaxEntriesPerMsg int
	// PreVote enables the PreVote extension (Raft dissertation section 9.6) to
	// prevent partitioned nodes from disrupting an active leader.
	PreVote bool
	// Storage provides durable storage for persistent state and log entries.
	Storage Storage
	// Rand is an optional RNG used for randomized election timeouts. Passing a
	// seeded *rand.Rand makes elections completely deterministic.
	Rand *rand.Rand
}

func (c *Config) validate() error {
	if c.ID == 0 {
		return errors.New("raft: Config.ID must be non-zero")
	}
	if len(c.Peers) == 0 {
		return errors.New("raft: Config.Peers must not be empty")
	}
	seen := make(map[NodeID]struct{}, len(c.Peers))
	foundSelf := false
	for _, p := range c.Peers {
		if p == 0 {
			return errors.New("raft: peer ID must be non-zero")
		}
		if _, dup := seen[p]; dup {
			return fmt.Errorf("raft: duplicate peer ID %d", p)
		}
		seen[p] = struct{}{}
		if p == c.ID {
			foundSelf = true
		}
	}
	if !foundSelf {
		return fmt.Errorf("raft: Config.ID %d must appear in Config.Peers", c.ID)
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("raft: Config.HeartbeatTick must be > 0")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("raft: Config.ElectionTick must be > Config.HeartbeatTick")
	}
	if c.Storage == nil {
		return errors.New("raft: Config.Storage must not be nil")
	}
	return nil
}
