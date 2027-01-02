package raft

// RawNode is the deterministic, single-threaded Raft API driven by explicit
// Tick, Step, Propose, ProposeConfChange, TransferLeader, Ready, and Advance calls.
// It spawns no goroutines and reads no wall-clock time, making it directly testable
// under deterministic simulation.
type RawNode struct {
	raft          *raftCore
	prevSoftState SoftState
	prevHardState HardState
}

// NewRawNode creates a new RawNode from the given configuration.
func NewRawNode(cfg Config) (*RawNode, error) {
	r, err := newRaftCore(cfg)
	if err != nil {
		return nil, err
	}
	return &RawNode{
		raft:          r,
		prevSoftState: r.softState(),
		prevHardState: r.hardState(),
	}, nil
}

// ID returns this node's ID.
func (rn *RawNode) ID() NodeID {
	return rn.raft.id
}

// Peers returns a sorted copy of the current voting member IDs.
func (rn *RawNode) Peers() []NodeID {
	return rn.raft.sortedVoters()
}

// ConfState returns a canonical copy of the current active membership configuration.
func (rn *RawNode) ConfState() ConfState {
	return rn.raft.confState()
}

// ConfStateAt returns the membership in effect at log index idx. Use it when
// writing a local snapshot at idx so the snapshot records the configuration as
// of that index rather than later uncommitted configuration changes.
func (rn *RawNode) ConfStateAt(idx uint64) ConfState {
	return rn.raft.confStateAt(idx)
}

// Removed reports whether this node has committed a configuration excluding itself.
func (rn *RawNode) Removed() bool {
	return rn.raft.removed
}

// MatchIndex returns the leader's known matchIndex for the given peer (0 if not leader or unknown).
func (rn *RawNode) MatchIndex(id NodeID) uint64 {
	if rn.raft.role != RoleLeader {
		return 0
	}
	if id == rn.raft.id {
		return rn.raft.log.lastIndex()
	}
	if pr, ok := rn.raft.progress[id]; ok {
		return pr.Match
	}
	return 0
}

// Tick advances the node's logical clock by one tick.
func (rn *RawNode) Tick() {
	rn.raft.tick()
}

// Step processes a single incoming Raft RPC message.
func (rn *RawNode) Step(m Message) {
	rn.raft.step(m)
}

// Propose submits a client command to the Raft log. Returns ErrNotLeader if
// this node is not currently the leader.
func (rn *RawNode) Propose(data []byte) error {
	return rn.raft.propose(data)
}

// ProposeWithIndex submits a client command and returns the assigned (index, term).
func (rn *RawNode) ProposeWithIndex(data []byte) (uint64, uint64, error) {
	return rn.raft.proposeWithIndex(data)
}

// ProposeBatch appends a batch of client commands in a single Raft step and
// broadcasts one AppendEntries round, returning (firstIndex, term, err).
func (rn *RawNode) ProposeBatch(datas [][]byte) (uint64, uint64, error) {
	return rn.raft.proposeBatch(datas)
}

// ProposeConfChange submits a single-server membership change (Raft dissertation section 4.1).
func (rn *RawNode) ProposeConfChange(cc ConfChange) (uint64, uint64, error) {
	return rn.raft.proposeConfChange(cc)
}

// TransferLeader initiates a Raft section 3.10 leadership transfer to target
// (or the most caught-up remote voter if target == 0).
func (rn *RawNode) TransferLeader(target NodeID) error {
	return rn.raft.transferLeader(target)
}

// ReadIndex initiates a linearizable ReadIndex confirmation round.
func (rn *RawNode) ReadIndex(ctx []byte) error {
	return rn.raft.readIndex(ctx)
}

// CommittedInCurrentTerm reports whether the leader has committed at least one
// entry in its current term (prerequisite for linearizable reads and config changes).
func (rn *RawNode) CommittedInCurrentTerm() bool {
	return rn.raft.committedInCurrentTerm()
}

// Status returns a point-in-time snapshot of the node's state.
func (rn *RawNode) Status() Status {
	return rn.raft.status()
}

// HasReady reports whether there is pending state to persist, messages to send,
// a snapshot to install, or committed entries to apply.
func (rn *RawNode) HasReady() bool {
	r := rn.raft
	if r.softState() != rn.prevSoftState {
		return true
	}
	if r.hardState() != rn.prevHardState {
		return true
	}
	if r.log.pendingSnapshot != nil {
		return true
	}
	if len(r.log.unstable) > 0 {
		return true
	}
	if r.log.hasNextCommittedEntries() {
		return true
	}
	if len(r.msgs) > 0 || len(r.readStates) > 0 || r.removed {
		return true
	}
	return false
}

// Ready returns the current set of state updates, entries, snapshot, and
// messages for the caller to persist, transmit, and apply. Callers must invoke
// Advance(rd) once processing completes.
func (rn *RawNode) Ready() Ready {
	r := rn.raft
	rd := Ready{
		Entries:          r.log.unstableEntries(),
		CommittedEntries: r.log.nextCommittedEntries(),
		Removed:          r.removed,
	}

	if r.log.pendingSnapshot != nil {
		rd.Snapshot = r.log.pendingSnapshot.Clone()
	}

	if ss := r.softState(); ss != rn.prevSoftState {
		ssCopy := ss
		rd.SoftState = &ssCopy
	}

	hs := r.hardState()
	if hs != rn.prevHardState {
		rd.HardState = hs
	}

	// MustSync is true whenever durable state (Term, Vote, Commit, Entries, or Snapshot) changed.
	if hs != rn.prevHardState || len(rd.Entries) > 0 || !rd.Snapshot.IsEmpty() {
		rd.MustSync = true
	}

	if len(r.msgs) > 0 {
		rd.Messages = r.msgs
		r.msgs = nil
	}
	if len(r.readStates) > 0 {
		rd.ReadStates = r.readStates
		r.readStates = nil
	}

	return rd
}

// Advance notifies the RawNode that the caller has finished persisting,
// sending, and applying the given Ready.
func (rn *RawNode) Advance(rd Ready) {
	if rd.SoftState != nil {
		rn.prevSoftState = *rd.SoftState
	}
	if !rd.HardState.IsEmpty() {
		rn.prevHardState = rd.HardState
	}
	if !rd.Snapshot.IsEmpty() {
		rn.raft.log.stableSnapTo(rd.Snapshot.Metadata.Index)
		if rd.Snapshot.Metadata.Index > rn.raft.log.applied {
			rn.raft.log.appliedTo(rd.Snapshot.Metadata.Index)
		}
	}
	if n := len(rd.Entries); n > 0 {
		last := rd.Entries[n-1]
		rn.raft.log.stableTo(last.Index, last.Term)
	}
	if n := len(rd.CommittedEntries); n > 0 {
		rn.raft.log.appliedTo(rd.CommittedEntries[n-1].Index)
	}
}
