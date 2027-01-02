package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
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
	// EntryConfChange carries an encoded single-server ConfChange (Raft dissertation section 4.1).
	EntryConfChange
)

// ConfChangeType identifies a single-server membership change operation.
type ConfChangeType uint8

const (
	// ConfChangeAddNode adds a voting member (or promotes an existing learner to voter).
	ConfChangeAddNode ConfChangeType = iota + 1
	// ConfChangeRemoveNode removes a voter or learner from the cluster.
	ConfChangeRemoveNode
	// ConfChangeAddLearner adds a non-voting learner that receives log replication
	// and snapshots without participating in elections or quorums.
	ConfChangeAddLearner
)

// String returns a human-readable configuration change type name.
func (c ConfChangeType) String() string {
	switch c {
	case ConfChangeAddNode:
		return "AddNode"
	case ConfChangeRemoveNode:
		return "RemoveNode"
	case ConfChangeAddLearner:
		return "AddLearner"
	default:
		return fmt.Sprintf("ConfChangeType(%d)", c)
	}
}

// ConfChange describes a single-server cluster membership change.
// When proposed by a leader, ResultingState is populated with the full resulting
// ConfState so joining nodes catching up via log replay (without a prior snapshot)
// and restarting nodes always recover the exact membership and peer addresses.
type ConfChange struct {
	Type           ConfChangeType
	NodeID         NodeID
	Context        []byte     // Optional opaque metadata (e.g., node gRPC address).
	ResultingState *ConfState // Populated by leader on proposeConfChange.
}

// Encode serializes ConfChange deterministically.
func (cc ConfChange) Encode() []byte {
	var voters, learners []NodeID
	type addrKV struct {
		id   NodeID
		addr string
	}
	var addrs []addrKV
	hasState := byte(0)
	if cc.ResultingState != nil {
		hasState = 1
		cs := cc.ResultingState.Clone()
		voters = cs.Voters
		learners = cs.Learners
		if len(cs.Addresses) > 0 {
			addrs = make([]addrKV, 0, len(cs.Addresses))
			for id, a := range cs.Addresses {
				addrs = append(addrs, addrKV{id: id, addr: a})
			}
			slices.SortFunc(addrs, func(a, b addrKV) int {
				if a.id < b.id {
					return -1
				}
				if a.id > b.id {
					return 1
				}
				return 0
			})
		}
	}
	addrBytes := 0
	for _, a := range addrs {
		addrBytes += 8 + 4 + len(a.addr)
	}
	size := 1 + 8 + 4 + len(cc.Context) + 1
	if hasState == 1 {
		size += 4 + len(voters)*8 + 4 + len(learners)*8 + 4 + addrBytes
	}
	buf := make([]byte, size)
	buf[0] = byte(cc.Type)
	binary.BigEndian.PutUint64(buf[1:9], uint64(cc.NodeID))
	binary.BigEndian.PutUint32(buf[9:13], uint32(len(cc.Context)))
	off := 13
	copy(buf[off:off+len(cc.Context)], cc.Context)
	off += len(cc.Context)
	buf[off] = hasState
	off++
	if hasState == 1 {
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(voters)))
		off += 4
		for _, v := range voters {
			binary.BigEndian.PutUint64(buf[off:off+8], uint64(v))
			off += 8
		}
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(learners)))
		off += 4
		for _, l := range learners {
			binary.BigEndian.PutUint64(buf[off:off+8], uint64(l))
			off += 8
		}
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(addrs)))
		off += 4
		for _, a := range addrs {
			binary.BigEndian.PutUint64(buf[off:off+8], uint64(a.id))
			off += 8
			binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(a.addr)))
			off += 4
			copy(buf[off:off+len(a.addr)], a.addr)
			off += len(a.addr)
		}
	}
	return buf
}

// DecodeConfChange deserializes a ConfChange produced by Encode.
func DecodeConfChange(data []byte) (ConfChange, error) {
	if len(data) < 14 {
		return ConfChange{}, fmt.Errorf("%w: conf change too short (%d bytes)", ErrInvalidConfChange, len(data))
	}
	cc := ConfChange{
		Type:   ConfChangeType(data[0]),
		NodeID: NodeID(binary.BigEndian.Uint64(data[1:9])),
	}
	ctxLen := int(binary.BigEndian.Uint32(data[9:13]))
	off := 13
	if off+ctxLen+1 > len(data) {
		return ConfChange{}, fmt.Errorf("%w: conf change context out of bounds", ErrInvalidConfChange)
	}
	if ctxLen > 0 {
		cc.Context = make([]byte, ctxLen)
		copy(cc.Context, data[off:off+ctxLen])
	}
	off += ctxLen
	hasState := data[off]
	off++
	if hasState == 1 {
		if off+4 > len(data) {
			return ConfChange{}, fmt.Errorf("%w: conf change truncated at voters", ErrInvalidConfChange)
		}
		numVoters := int(binary.BigEndian.Uint32(data[off : off+4]))
		off += 4
		if off+numVoters*8+4 > len(data) {
			return ConfChange{}, fmt.Errorf("%w: conf change voters out of bounds", ErrInvalidConfChange)
		}
		var voters []NodeID
		if numVoters > 0 {
			voters = make([]NodeID, numVoters)
			for i := range numVoters {
				voters[i] = NodeID(binary.BigEndian.Uint64(data[off : off+8]))
				off += 8
			}
		}
		numLearners := int(binary.BigEndian.Uint32(data[off : off+4]))
		off += 4
		if off+numLearners*8+4 > len(data) {
			return ConfChange{}, fmt.Errorf("%w: conf change learners out of bounds", ErrInvalidConfChange)
		}
		var learners []NodeID
		if numLearners > 0 {
			learners = make([]NodeID, numLearners)
			for i := range numLearners {
				learners[i] = NodeID(binary.BigEndian.Uint64(data[off : off+8]))
				off += 8
			}
		}
		numAddrs := int(binary.BigEndian.Uint32(data[off : off+4]))
		off += 4
		var addrs map[NodeID]string
		if numAddrs > 0 {
			addrs = make(map[NodeID]string, numAddrs)
			for range numAddrs {
				if off+12 > len(data) {
					return ConfChange{}, fmt.Errorf("%w: conf change addr truncated", ErrInvalidConfChange)
				}
				nid := NodeID(binary.BigEndian.Uint64(data[off : off+8]))
				off += 8
				alen := int(binary.BigEndian.Uint32(data[off : off+4]))
				off += 4
				if off+alen > len(data) {
					return ConfChange{}, fmt.Errorf("%w: conf change addr out of bounds", ErrInvalidConfChange)
				}
				addrs[nid] = string(data[off : off+alen])
				off += alen
			}
		}
		cc.ResultingState = &ConfState{
			Voters:    voters,
			Learners:  learners,
			Addresses: addrs,
		}
	}
	return cc, nil
}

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

// ConfState records the cluster membership (voters, learners, and optional
// transport addresses) at a point in the log or snapshot.
type ConfState struct {
	Voters    []NodeID
	Learners  []NodeID
	Addresses map[NodeID]string
}

// Clone returns a deep, canonically sorted copy of ConfState.
func (cs ConfState) Clone() ConfState {
	var out ConfState
	if len(cs.Voters) > 0 {
		out.Voters = make([]NodeID, len(cs.Voters))
		copy(out.Voters, cs.Voters)
		slices.Sort(out.Voters)
	}
	if len(cs.Learners) > 0 {
		out.Learners = make([]NodeID, len(cs.Learners))
		copy(out.Learners, cs.Learners)
		slices.Sort(out.Learners)
	}
	if len(cs.Addresses) > 0 {
		out.Addresses = make(map[NodeID]string, len(cs.Addresses))
		for k, v := range cs.Addresses {
			out.Addresses[k] = v
		}
	}
	return out
}

// SnapshotMetadata describes the log position and membership covered by a Snapshot.
type SnapshotMetadata struct {
	Index     uint64
	Term      uint64
	ConfState ConfState
}

// Snapshot captures a point-in-time state machine image along with its Raft
// metadata (last included index, term, and membership configuration).
//
// Note: InstallSnapshot RPCs transmit the full Snapshot in a single message;
// chunked streaming for multi-gigabyte snapshots is not implemented.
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
	MsgTimeoutNow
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
	case MsgTimeoutNow:
		return "TimeoutNow"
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

// ReadState records a confirmed linearizable read index returned by ReadIndex.
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

// Ready encapsulates state updates, outbound messages, snapshots, and committed
// entries produced by RawNode. Callers must persist HardState, Entries, and
// Snapshot (calling fsync when MustSync is true) before sending Messages or
// applying CommittedEntries, and then call RawNode.Advance(rd).
type Ready struct {
	SoftState        *SoftState
	HardState        HardState
	Snapshot         Snapshot
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	ReadStates       []ReadState
	MustSync         bool
	Removed          bool
}

// IsEmpty reports whether Ready carries no work.
func (rd Ready) IsEmpty() bool {
	return rd.SoftState == nil &&
		rd.HardState.IsEmpty() &&
		rd.Snapshot.IsEmpty() &&
		len(rd.Entries) == 0 &&
		len(rd.CommittedEntries) == 0 &&
		len(rd.Messages) == 0 &&
		len(rd.ReadStates) == 0 &&
		!rd.Removed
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

// Status is a point-in-time snapshot of a node's Raft state.
type Status struct {
	ID               NodeID
	Role             Role
	Term             uint64
	Vote             NodeID
	Lead             NodeID
	CommitIndex      uint64
	LastApplied      uint64
	FirstIndex       uint64
	LastIndex        uint64
	LastTerm         uint64
	SnapshotIndex    uint64
	SnapshotTerm     uint64
	ConfState        ConfState
	Removed          bool
	UncommittedBytes uint64
	Progress         map[NodeID]ProgressState
}

var (
	// ErrNotLeader is returned when a write or read-index is submitted to a non-leader.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrStopped is returned when an operation is attempted on a stopped Node.
	ErrStopped = errors.New("raft: node stopped")
	// ErrCompacted is returned when requested log entries have been compacted into a snapshot.
	ErrCompacted = errors.New("raft: requested index is compacted")
	// ErrOutOfBounds is returned when requesting a log index past the end of the log.
	ErrOutOfBounds = errors.New("raft: log index out of bounds")
	// ErrSnapOutOfDate is returned when attempting to apply or save a snapshot
	// older than the current compacted index.
	ErrSnapOutOfDate = errors.New("raft: snapshot out of date")
	// ErrConfChangePending is returned when a second membership change is proposed
	// before the previous one has committed (Raft dissertation section 4.1).
	ErrConfChangePending = errors.New("raft: previous configuration change is still uncommitted")
	// ErrNotCommittedInTerm is returned when a leader attempts a configuration change
	// before committing at least one entry in its current term (Raft dissertation section 4.1).
	ErrNotCommittedInTerm = errors.New("raft: leader has not committed an entry in its current term")
	// ErrCannotRemoveLastVoter is returned when attempting to remove the final voter.
	ErrCannotRemoveLastVoter = errors.New("raft: cannot remove the last remaining voter")
	// ErrInvalidConfChange is returned for malformed or no-op configuration changes.
	ErrInvalidConfChange = errors.New("raft: invalid configuration change")
	// ErrTransferInProgress is returned when a proposal arrives while leadership transfer is active.
	ErrTransferInProgress = errors.New("raft: leadership transfer in progress")
	// ErrInvalidTransferTarget is returned when transferring leadership to a non-voter or self.
	ErrInvalidTransferTarget = errors.New("raft: invalid leadership transfer target")
	// ErrProposalDropped is returned when a proposal is rejected by flow control
	// (e.g., uncommitted log bytes exceed MaxUncommittedEntriesSize or the
	// server proposal queue is full). Callers should retry with jittered backoff.
	ErrProposalDropped = errors.New("raft: proposal dropped")
)
