package raft

import (
	"errors"
	"fmt"
	"math/rand"
)

const (
	defaultMaxEntriesPerMsg = 64
	defaultMaxSizePerMsg    = 1 << 20 // 1 MiB
	defaultMaxInflightMsgs  = 256
	defaultMaxInflightBytes = 8 << 20 // 8 MiB
)

// Config holds the configuration for a Raft node.
type Config struct {
	// ID is this node's unique identifier (must be > 0).
	ID NodeID
	// Peers is the initial set of voting node IDs in the cluster, including ID
	// (may be empty when Join is true).
	Peers []NodeID
	// Learners optionally lists initial non-voting learner IDs.
	Learners []NodeID
	// PeerAddrs optionally records initial peer gRPC addresses persisted in ConfState.
	PeerAddrs map[NodeID]string
	// Join starts this node as a non-voting joining node when Storage has no snapshot/log.
	Join bool
	// ElectionTick is the base election timeout in ticks. Actual timeouts are
	// chosen uniformly in [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the leader heartbeat interval in ticks.
	// Must be > 0 and < ElectionTick.
	HeartbeatTick int
	// MaxEntriesPerMsg caps the number of log entries per AppendEntries RPC.
	// Defaults to 64 if <= 0.
	MaxEntriesPerMsg int
	// MaxSizePerMsg caps the approximate total payload bytes per AppendEntries RPC
	// (at least one entry is always sent). Defaults to 1 MiB if 0.
	MaxSizePerMsg uint64
	// MaxInflightMsgs caps the number of in-flight AppendEntries RPCs per follower
	// in StateReplicate. Defaults to 256 if <= 0.
	MaxInflightMsgs int
	// MaxInflightBytes caps the total in-flight entry bytes per follower in
	// StateReplicate. Defaults to 8 MiB if 0.
	MaxInflightBytes uint64
	// MaxUncommittedEntriesSize caps the aggregate payload bytes of uncommitted
	// entries on the leader. Proposals that would exceed this limit return
	// ErrProposalDropped, except that at least one entry is always permitted when
	// uncommitted size is 0 and ConfChange proposals are never dropped so
	// operators can recover an overloaded cluster. 0 disables the limit.
	MaxUncommittedEntriesSize uint64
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
	if !c.Join {
		if len(c.Peers) == 0 {
			return errors.New("raft: Config.Peers must not be empty")
		}
		seen := make(map[NodeID]struct{}, len(c.Peers)+len(c.Learners))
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
		for _, l := range c.Learners {
			if l == 0 {
				return errors.New("raft: learner ID must be non-zero")
			}
			if _, dup := seen[l]; dup {
				return fmt.Errorf("raft: duplicate member ID %d", l)
			}
			seen[l] = struct{}{}
			if l == c.ID {
				foundSelf = true
			}
		}
		if !foundSelf {
			return fmt.Errorf("raft: Config.ID %d must appear in Config.Peers or Config.Learners", c.ID)
		}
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
