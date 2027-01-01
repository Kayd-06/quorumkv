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

// PersistentState is the subset of Raft state that must be persisted to stable
// storage before responding to RPCs (Raft Figure 2).
type PersistentState struct {
	Term uint64
	Vote NodeID
}

// HardState captures the durable state along with the current commit index.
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

	// Response fields.
	Granted       bool
	Success       bool
	MatchIndex    uint64
	ConflictTerm  uint64 // Term of conflicting entry (0 if follower log is too short)
	ConflictIndex uint64 // First index of ConflictTerm, or follower's len(log)+1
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
	return cp
}

// Ready bundles state updates, unstable log entries, committed entries to apply,
// and outbound messages produced by the Raft state machine.
//
// Callers must process a Ready in the following order:
//  1. Persist HardState (Term, Vote) and Entries to Storage when MustSync is true.
//  2. Send Messages via Transport.
//  3. Apply CommittedEntries to the state machine.
//  4. Call Advance(rd) to notify Raft that the Ready has been processed.
type Ready struct {
	SoftState        *SoftState
	HardState        HardState
	MustSync         bool
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
}

// ApplyMsg is delivered on a Node's apply channel for each committed command.
type ApplyMsg struct {
	Index        uint64
	Term         uint64
	Command      []byte
	CommandValid bool
}

// Status is a point-in-time snapshot of a node's state for inspection and tests.
type Status struct {
	ID          NodeID
	Role        Role
	Term        uint64
	Vote        NodeID
	Lead        NodeID
	CommitIndex uint64
	LastApplied uint64
	LastIndex   uint64
	LastTerm    uint64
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
)
