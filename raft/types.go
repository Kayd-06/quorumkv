package raft

import (
	"errors"
	"fmt"
)

// NodeID uniquely identifies a node in a Raft cluster. Zero is reserved as "no node".
type NodeID uint64

// Role represents the current Raft role of a node.
type Role uint8

const (
	RoleFollower Role = iota
	RolePreCandidate
	RoleCandidate
	RoleLeader
)

// String returns a human-readable role name.
func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "Follower"
	case RolePreCandidate:
		return "PreCandidate"
	case RoleCandidate:
		return "Candidate"
	case RoleLeader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", r)
	}
}

// EntryType distinguishes normal client commands from internal Raft entries.
type EntryType uint8

const (
	// EntryNormal carries an opaque client command for the state machine.
	EntryNormal EntryType = iota
	// EntryNoop is appended by a newly elected leader (Raft section 8) so
	// previous-term entries can be committed promptly.
	EntryNoop
)

// Entry is a single replicated log entry.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// Clone returns a deep copy of the entry.
func (e Entry) Clone() Entry {
	cp := e
	if e.Data != nil {
		cp.Data = make([]byte, len(e.Data))
		copy(cp.Data, e.Data)
	}
	return cp
}

// ConfState records the cluster membership at the time a snapshot was taken.
type ConfState struct {
	Voters []NodeID
}

// Clone returns a deep copy of ConfState.
func (cs ConfState) Clone() ConfState {
	if cs.Voters == nil {
		return ConfState{}
	}
	cp := make([]NodeID, len(cs.Voters))
	copy(cp, cs.Voters)
	return ConfState{Voters: cp}
}

// SnapshotMetadata describes the log position and membership covered by a Snapshot.
type SnapshotMetadata struct {
	Index     uint64
	Term      uint64
	ConfState ConfState
}

// Snapshot captures a point-in-time state machine image along with its Raft
// metadata (last included index, term, and voter configuration).
//
// Note: InstallSnapshot RPCs transmit the full Snapshot in a single message;
// chunked streaming for multi-gigabyte snapshots is not implemented in PR #2.
type Snapshot struct {
	Metadata SnapshotMetadata
	Data     []byte
}

// IsEmpty reports whether the snapshot has no included log entries (Index == 0).
func (s Snapshot) IsEmpty() bool {
	return s.Metadata.Index == 0
}

// Clone returns a deep copy of the snapshot.
func (s Snapshot) Clone() Snapshot {
	cp := Snapshot{
		Metadata: SnapshotMetadata{
			Index:     s.Metadata.Index,
			Term:      s.Metadata.Term,
			ConfState: s.Metadata.ConfState.Clone(),
		},
	}
	if s.Data != nil {
		cp.Data = make([]byte, len(s.Data))
		copy(cp.Data, s.Data)
	}
	return cp
}

// PersistentState is kept as an alias/helper for callers that only set term and vote.
type PersistentState struct {
	Term uint64
	Vote NodeID
}

// HardState captures the durable Raft state (term, vote, and commit index).
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// IsEmpty reports whether all fields of HardState are zero.
func (hs HardState) IsEmpty() bool {
	return hs.Term == 0 && hs.Vote == 0 && hs.Commit == 0
}

// SoftState is volatile state useful for observability and leadership tracking.
type SoftState struct {
	Lead NodeID
	Role Role
}

// MessageType identifies a Raft RPC message.
type MessageType uint8

const (
	MsgPreVote MessageType = iota
	MsgPreVoteResp
	MsgRequestVote
	MsgRequestVoteResp
	MsgAppendEntries
	MsgAppendEntriesResp
	MsgInstallSnapshot
	MsgInstallSnapshotResp
)

// String returns a human-readable message type name.
func (m MessageType) String() string {
	switch m {
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResp:
		return "PreVoteResp"
	case MsgRequestVote:
		return "RequestVote"
	case MsgRequestVoteResp:
		return "RequestVoteResp"
	case MsgAppendEntries:
		return "AppendEntries"
	case MsgAppendEntriesResp:
		return "AppendEntriesResp"
	case MsgInstallSnapshot:
		return "InstallSnapshot"
	case MsgInstallSnapshotResp:
		return "InstallSnapshotResp"
	default:
		return fmt.Sprintf("MessageType(%d)", m)
	}
}

// Message is a Raft RPC exchanged between peers.
type Message struct {
	Type         MessageType
	From         NodeID
	To           NodeID
	Term         uint64
	LogTerm      uint64 // LastLogTerm for Vote/PreVote, PrevLogTerm for AppendEntries
	LogIndex     uint64 // LastLogIndex for Vote/PreVote, PrevLogIndex for AppendEntries
	LeaderCommit uint64
	Entries      []Entry
	Snapshot     *Snapshot // Non-nil for MsgInstallSnapshot

	// Response fields.
	Granted       bool
	Success       bool
	MatchIndex    uint64
	ConflictTerm  uint64 // Term of conflicting entry (0 if follower log is too short)
	ConflictIndex uint64 // First index of ConflictTerm, or follower's len(log)+1
	ReadReqID     uint64 // Non-zero when confirming leadership for a ReadIndex round
}

// Clone returns a deep copy of the message.
func (m Message) Clone() Message {
	cp := m
	if len(m.Entries) > 0 {
		cp.Entries = make([]Entry, len(m.Entries))
		for i, e := range m.Entries {
			cp.Entries[i] = e.Clone()
		}
	}
	if m.Snapshot != nil {
		s := m.Snapshot.Clone()
		cp.Snapshot = &s
	}
	return cp
}

// Ready bundles state updates, unstable log entries, an optional incoming
// snapshot, committed entries to apply, and outbound messages produced by the
// Raft state machine.
//
// Callers must process a Ready in the following order:
//  1. If !rd.Snapshot.IsEmpty(), persist it via Storage.ApplySnapshot(rd.Snapshot).
//  2. Persist HardState and Entries to Storage (e.g. Storage.Save) when MustSync is true.
//  3. Send Messages via Transport.
//  4. Apply Snapshot (if non-empty) and CommittedEntries to the state machine.
//  5. Call Advance(rd) to notify Raft that the Ready has been processed.
// ReadState confirms that leadership was verified by a quorum at Index and
// that a linearizable read for RequestCtx may be served once applied >= Index.
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

type Ready struct {
	SoftState        *SoftState
	HardState        HardState
	MustSync         bool
	Snapshot         Snapshot
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	ReadStates       []ReadState
}

// ApplyMsg is delivered on a Node's apply channel for each committed command
// or installed snapshot.
type ApplyMsg struct {
	Index        uint64
	Term         uint64
	Command      []byte
	CommandValid bool

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  uint64
	SnapshotIndex uint64
}

// Status is a point-in-time snapshot of a node's state for inspection and tests.
type Status struct {
	ID            NodeID
	Role          Role
	Term          uint64
	Vote          NodeID
	Lead          NodeID
	CommitIndex   uint64
	LastApplied   uint64
	FirstIndex    uint64
	LastIndex     uint64
	LastTerm      uint64
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

var (
	// ErrNotLeader is returned when Propose is called on a non-leader node.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrStopped is returned when an operation is attempted on a stopped node.
	ErrStopped = errors.New("raft: node stopped")
	// ErrCompacted is returned when requesting a log index that has been compacted.
	ErrCompacted = errors.New("raft: log entry compacted")
	// ErrOutOfBounds is returned when requesting a log index past the end of the log.
	ErrOutOfBounds = errors.New("raft: log index out of bounds")
	// ErrSnapOutOfDate is returned when attempting to apply or save a snapshot
	// older than the current compacted index.
	ErrSnapOutOfDate = errors.New("raft: snapshot out of date")
)
