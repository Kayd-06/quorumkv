package raft

import (
	"math/rand"
	"slices"
)

type raftCore struct {
	id               NodeID
	voters           map[NodeID]bool
	learners         map[NodeID]bool
	addresses        map[NodeID]string
	initialConf      ConfState // Bootstrap config used when no snapshot exists; snapshot ConfState is read live otherwise.
	pendingConfIndex uint64
	removed          bool
	everMember       bool

	role Role
	term uint64
	vote NodeID
	lead NodeID

	log *raftLog

	// Volatile leader state.
	progress           map[NodeID]*Progress
	pendingRemoved     map[uint64]NodeID
	uncommittedSize    uint64
	maxUncommittedSize uint64
	leadTransferee     NodeID
	transferElapsed    int

	// Election state.
	votes            map[NodeID]bool
	preVotes         map[NodeID]bool
	preVote          bool
	electionTick     int
	heartbeatTck     int
	maxEntPerMsg     int
	maxSizePerMsg    uint64
	maxInflightMsgs  int
	maxInflightBytes uint64

	electionElapsed  int
	heartbeatElapsed int
	snapRetryElapsed int
	randElectionTmo  int
	rng              *rand.Rand

	// ReadIndex state (leader-only).
	readSeq      uint64
	pendingReads []*pendingRead
	readStates   []ReadState

	msgs []Message
}

type pendingRead struct {
	id      uint64
	index   uint64
	ctx     []byte
	acks    map[NodeID]bool
	matched bool
}

func newRaftCore(cfg Config) (*raftCore, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	hs, err := cfg.Storage.InitialState()
	if err != nil {
		return nil, err
	}
	rl, err := newRaftLog(cfg.Storage, hs)
	if err != nil {
		return nil, err
	}
	snap, err := cfg.Storage.Snapshot()
	if err != nil {
		return nil, err
	}

	rng := cfg.Rand
	if rng == nil {
		rng = rand.New(rand.NewSource(int64(cfg.ID)))
	}
	maxEnt := cfg.MaxEntriesPerMsg
	if maxEnt <= 0 {
		maxEnt = defaultMaxEntriesPerMsg
	}
	maxSize := cfg.MaxSizePerMsg
	if maxSize == 0 {
		maxSize = defaultMaxSizePerMsg
	}
	maxInflight := cfg.MaxInflightMsgs
	if maxInflight <= 0 {
		maxInflight = defaultMaxInflightMsgs
	}
	maxInflightBytes := cfg.MaxInflightBytes
	if maxInflightBytes == 0 {
		maxInflightBytes = defaultMaxInflightBytes
	}

	var baseConf ConfState
	if !snap.IsEmpty() && (len(snap.Metadata.ConfState.Voters) > 0 || len(snap.Metadata.ConfState.Learners) > 0) {
		baseConf = snap.Metadata.ConfState.Clone()
	} else if cfg.Join {
		baseConf = ConfState{
			Learners:  []NodeID{cfg.ID},
			Addresses: cloneAddrs(cfg.PeerAddrs),
		}
	} else {
		baseConf = ConfState{
			Voters:    slices.Clone(cfg.Peers),
			Learners:  slices.Clone(cfg.Learners),
			Addresses: cloneAddrs(cfg.PeerAddrs),
		}
	}

	r := &raftCore{
		id:                 cfg.ID,
		voters:             make(map[NodeID]bool),
		learners:           make(map[NodeID]bool),
		addresses:          make(map[NodeID]string),
		initialConf:        baseConf.Clone(),
		everMember:         !cfg.Join,
		role:               RoleFollower,
		term:               hs.Term,
		vote:               hs.Vote,
		log:                rl,
		preVote:            cfg.PreVote,
		electionTick:       cfg.ElectionTick,
		heartbeatTck:       cfg.HeartbeatTick,
		maxEntPerMsg:       maxEnt,
		maxSizePerMsg:      maxSize,
		maxInflightMsgs:    maxInflight,
		maxInflightBytes:   maxInflightBytes,
		maxUncommittedSize: cfg.MaxUncommittedEntriesSize,
		rng:                rng,
		progress:           make(map[NodeID]*Progress),
		pendingRemoved:     make(map[uint64]NodeID),
		votes:              make(map[NodeID]bool),
		preVotes:           make(map[NodeID]bool),
	}

	r.recomputeConfState()
	r.checkSelfRemovedOnCommit()
	r.resetRandomizedElectionTimeout()
	return r, nil
}

func cloneAddrs(m map[NodeID]string) map[NodeID]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[NodeID]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (r *raftCore) isVoter(id NodeID) bool   { return r.voters[id] }
func (r *raftCore) isLearner(id NodeID) bool { return r.learners[id] }
func (r *raftCore) isMember(id NodeID) bool  { return r.voters[id] || r.learners[id] }

func (r *raftCore) confState() ConfState {
	cs := ConfState{
		Voters:   make([]NodeID, 0, len(r.voters)),
		Learners: make([]NodeID, 0, len(r.learners)),
	}
	for id := range r.voters {
		cs.Voters = append(cs.Voters, id)
	}
	slices.Sort(cs.Voters)
	for id := range r.learners {
		cs.Learners = append(cs.Learners, id)
	}
	slices.Sort(cs.Learners)
	if len(r.addresses) > 0 {
		cs.Addresses = make(map[NodeID]string, len(r.addresses))
		for id, addr := range r.addresses {
			cs.Addresses[id] = addr
		}
	}
	return cs
}

func (r *raftCore) allRemoteMembers() []NodeID {
	out := make([]NodeID, 0, len(r.voters)+len(r.learners))
	for id := range r.voters {
		if id != r.id {
			out = append(out, id)
		}
	}
	for id := range r.learners {
		if id != r.id {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

func (r *raftCore) sortedVoters() []NodeID {
	out := make([]NodeID, 0, len(r.voters))
	for id := range r.voters {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (r *raftCore) applyConfChangeLocal(cc ConfChange, idx uint64) {
	if cc.ResultingState != nil {
		clear(r.voters)
		clear(r.learners)
		clear(r.addresses)
		for _, id := range cc.ResultingState.Voters {
			r.voters[id] = true
		}
		for _, id := range cc.ResultingState.Learners {
			if !r.voters[id] {
				r.learners[id] = true
			}
		}
		for id, addr := range cc.ResultingState.Addresses {
			r.addresses[id] = addr
		}
	} else {
		switch cc.Type {
		case ConfChangeAddLearner:
			if !r.voters[cc.NodeID] {
				r.learners[cc.NodeID] = true
			}
			if len(cc.Context) > 0 {
				r.addresses[cc.NodeID] = string(cc.Context)
			}
		case ConfChangeAddNode:
			delete(r.learners, cc.NodeID)
			r.voters[cc.NodeID] = true
			if len(cc.Context) > 0 {
				r.addresses[cc.NodeID] = string(cc.Context)
			}
		case ConfChangeRemoveNode:
			delete(r.voters, cc.NodeID)
			delete(r.learners, cc.NodeID)
			delete(r.addresses, cc.NodeID)
		}
	}
	if idx > r.pendingConfIndex {
		r.pendingConfIndex = idx
	}
	if r.role == RoleLeader {
		r.syncLeaderProgressMaps()
	}
}

func (r *raftCore) newPeerProgress(next uint64) *Progress {
	return NewProgress(next, r.maxInflightMsgs, r.maxInflightBytes)
}

func (r *raftCore) syncLeaderProgressMaps() {
	lastIdx := r.log.lastIndex()
	for id := range r.voters {
		if id == r.id {
			continue
		}
		if _, ok := r.progress[id]; !ok {
			r.progress[id] = r.newPeerProgress(lastIdx + 1)
		}
	}
	for id := range r.learners {
		if id == r.id {
			continue
		}
		if _, ok := r.progress[id]; !ok {
			r.progress[id] = r.newPeerProgress(lastIdx + 1)
		}
	}
	for id := range r.progress {
		if id == r.id {
			continue
		}
		if !r.isMember(id) {
			delete(r.progress, id)
		}
	}
}

// snapshotBaseConf returns the membership at the current snapshot boundary.
// The snapshot is read from storage on every call so that a *local* compaction
// (which writes a snapshot directly to Storage, outside the Raft core) is
// reflected immediately. Caching this value caused a real bug: after local
// compaction discarded committed ConfChange entries, a later log truncation
// recomputed membership from the bootstrap configuration.
func (r *raftCore) snapshotBaseConf() ConfState {
	snap, err := r.log.snapshot()
	if err == nil && !snap.IsEmpty() && (len(snap.Metadata.ConfState.Voters) > 0 || len(snap.Metadata.ConfState.Learners) > 0) {
		return snap.Metadata.ConfState.Clone()
	}
	return r.initialConf.Clone()
}

// recomputeConfState rebuilds active voters/learners/addresses deterministically
// from the snapshot-boundary configuration plus every EntryConfChange currently in the log.
func (r *raftCore) recomputeConfState() {
	clear(r.voters)
	clear(r.learners)
	clear(r.addresses)
	r.pendingConfIndex = 0

	base := r.snapshotBaseConf()
	for _, id := range base.Voters {
		r.voters[id] = true
	}
	for _, id := range base.Learners {
		if !r.voters[id] {
			r.learners[id] = true
		}
	}
	for id, addr := range base.Addresses {
		r.addresses[id] = addr
	}

	first := r.log.firstIndex()
	last := r.log.lastIndex()
	if last >= first {
		ents, err := r.log.slice(first, last+1)
		if err == nil {
			for _, e := range ents {
				if e.Type == EntryConfChange {
					if cc, err := DecodeConfChange(e.Data); err == nil {
						r.applyConfChangeLocal(cc, e.Index)
					}
				}
			}
		}
	}
}

// confStateAt returns the membership in effect at log index idx, i.e. the
// snapshot-boundary configuration plus ConfChange entries with index <= idx.
// Snapshots must record the configuration at their own index: configuration
// changes take effect on append, so the live configuration may already include
// a later, still-uncommitted change that could be truncated.
func (r *raftCore) confStateAt(idx uint64) ConfState {
	snap, _ := r.log.snapshot()
	if !snap.IsEmpty() && idx <= snap.Metadata.Index {
		return r.snapshotBaseConf()
	}
	base := r.snapshotBaseConf()
	voters := map[NodeID]bool{}
	learners := map[NodeID]bool{}
	addrs := map[NodeID]string{}
	for _, id := range base.Voters {
		voters[id] = true
	}
	for _, id := range base.Learners {
		if !voters[id] {
			learners[id] = true
		}
	}
	for id, a := range base.Addresses {
		addrs[id] = a
	}
	first := r.log.firstIndex()
	last := min(idx, r.log.lastIndex())
	if last >= first {
		ents, err := r.log.slice(first, last+1)
		if err == nil {
			for _, e := range ents {
				if e.Type != EntryConfChange {
					continue
				}
				cc, err := DecodeConfChange(e.Data)
				if err != nil {
					continue
				}
				if cc.ResultingState != nil {
					clear(voters)
					clear(learners)
					clear(addrs)
					for _, id := range cc.ResultingState.Voters {
						voters[id] = true
					}
					for _, id := range cc.ResultingState.Learners {
						if !voters[id] {
							learners[id] = true
						}
					}
					for id, a := range cc.ResultingState.Addresses {
						addrs[id] = a
					}
					continue
				}
				switch cc.Type {
				case ConfChangeAddLearner:
					if !voters[cc.NodeID] {
						learners[cc.NodeID] = true
					}
					if len(cc.Context) > 0 {
						addrs[cc.NodeID] = string(cc.Context)
					}
				case ConfChangeAddNode:
					delete(learners, cc.NodeID)
					voters[cc.NodeID] = true
					if len(cc.Context) > 0 {
						addrs[cc.NodeID] = string(cc.Context)
					}
				case ConfChangeRemoveNode:
					delete(voters, cc.NodeID)
					delete(learners, cc.NodeID)
					delete(addrs, cc.NodeID)
				}
			}
		}
	}
	out := ConfState{}
	for id := range voters {
		out.Voters = append(out.Voters, id)
	}
	for id := range learners {
		out.Learners = append(out.Learners, id)
	}
	if len(addrs) > 0 {
		out.Addresses = addrs
	}
	return out.Clone()
}

func (r *raftCore) checkSelfRemovedOnCommit() {
	if r.removed {
		return
	}
	if len(r.voters) == 0 && len(r.learners) == 0 {
		return
	}
	if r.isMember(r.id) {
		// Mark everMember once we belong to a real cluster configuration (non-empty voters).
		if len(r.voters) > 0 {
			r.everMember = true
		}
		return
	}
	// A joining node that installs an older snapshot (taken before its own AddLearner
	// entry) has everMember == false and must NOT shut down as removed.
	if !r.everMember {
		return
	}
	if r.pendingConfIndex == 0 || r.log.committed >= r.pendingConfIndex {
		if r.role == RoleLeader {
			r.bcastAppend()
			r.becomeFollower(r.term, 0)
		}
		r.removed = true
	}
}

func (r *raftCore) quorum() int {
	return len(r.voters)/2 + 1
}

func (r *raftCore) resetRandomizedElectionTimeout() {
	r.randElectionTmo = r.electionTick + r.rng.Intn(r.electionTick)
}

func (r *raftCore) send(m Message) {
	m.From = r.id
	r.msgs = append(r.msgs, m)
}

func (r *raftCore) hardState() HardState {
	return HardState{
		Term:   r.term,
		Vote:   r.vote,
		Commit: r.log.committed,
	}
}

func (r *raftCore) softState() SoftState {
	return SoftState{
		Lead: r.lead,
		Role: r.role,
	}
}

func (r *raftCore) status() Status {
	lastIdx := r.log.lastIndex()
	lastTerm := r.log.lastTerm()
	snap, _ := r.log.snapshot()
	var prog map[NodeID]ProgressState
	if r.role == RoleLeader && len(r.progress) > 0 {
		prog = make(map[NodeID]ProgressState, len(r.progress))
		for id, pr := range r.progress {
			if id == r.id {
				continue
			}
			prog[id] = pr.State
		}
	}
	return Status{
		ID:               r.id,
		Role:             r.role,
		Term:             r.term,
		Vote:             r.vote,
		Lead:             r.lead,
		CommitIndex:      r.log.committed,
		LastApplied:      r.log.applied,
		FirstIndex:       r.log.firstIndex(),
		LastIndex:        lastIdx,
		LastTerm:         lastTerm,
		SnapshotIndex:    snap.Metadata.Index,
		SnapshotTerm:     snap.Metadata.Term,
		ConfState:        r.confState(),
		Removed:          r.removed,
		UncommittedBytes: r.uncommittedSize,
		Progress:         prog,
	}
}

func (r *raftCore) tick() {
	if r.removed {
		return
	}
	switch r.role {
	case RoleFollower, RolePreCandidate, RoleCandidate:
		if !r.isVoter(r.id) {
			return
		}
		r.electionElapsed++
		if r.electionElapsed >= r.randElectionTmo {
			r.electionElapsed = 0
			r.startCampaign()
		}
	case RoleLeader:
		r.heartbeatElapsed++
		if r.leadTransferee != 0 {
			r.transferElapsed++
			if r.transferElapsed >= r.electionTick {
				r.leadTransferee = 0
				r.transferElapsed = 0
			}
		}
		hasSnap := false
		for id, pr := range r.progress {
			if id != r.id && pr.State == StateSnapshot {
				hasSnap = true
				break
			}
		}
		if hasSnap {
			r.snapRetryElapsed++
			if r.snapRetryElapsed >= r.electionTick {
				r.snapRetryElapsed = 0
				for id, pr := range r.progress {
					if id != r.id && pr.State == StateSnapshot {
						pr.BecomeProbe()
					}
				}
			}
		} else {
			r.snapRetryElapsed = 0
		}
		if r.heartbeatElapsed >= r.heartbeatTck {
			r.heartbeatElapsed = 0
			r.bcastHeartbeat()
		}
	}
}

func (r *raftCore) propose(data []byte) error {
	_, _, err := r.proposeWithIndex(data)
	return err
}

func (r *raftCore) proposeBatch(datas [][]byte) (uint64, uint64, error) {
	if r.role != RoleLeader {
		return 0, 0, ErrNotLeader
	}
	if r.leadTransferee != 0 {
		return 0, 0, ErrTransferInProgress
	}
	if len(datas) == 0 {
		return r.log.lastIndex(), r.term, nil
	}
	var batchBytes uint64
	for _, d := range datas {
		batchBytes += uint64(len(d))
	}
	if !r.increaseUncommittedSize(batchBytes) {
		return 0, 0, ErrProposalDropped
	}
	firstIdx := r.log.lastIndex() + 1
	ents := make([]Entry, len(datas))
	for i, d := range datas {
		cp := make([]byte, len(d))
		copy(cp, d)
		ents[i] = Entry{
			Term:  r.term,
			Index: firstIdx + uint64(i),
			Type:  EntryNormal,
			Data:  cp,
		}
	}
	r.log.appendEntries(ents...)
	lastIdx := firstIdx + uint64(len(datas)) - 1
	if r.isVoter(r.id) {
		r.updateSelfProgress(lastIdx)
	}
	r.maybeAdvanceCommit()
	r.bcastAppend()
	return firstIdx, r.term, nil
}

func (r *raftCore) proposeWithIndex(data []byte) (uint64, uint64, error) {
	if r.role != RoleLeader {
		return 0, 0, ErrNotLeader
	}
	if r.leadTransferee != 0 {
		return 0, 0, ErrTransferInProgress
	}
	if !r.increaseUncommittedSize(uint64(len(data))) {
		return 0, 0, ErrProposalDropped
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	idx := r.log.lastIndex() + 1
	r.log.appendEntries(Entry{
		Term:  r.term,
		Index: idx,
		Type:  EntryNormal,
		Data:  cp,
	})
	if r.isVoter(r.id) {
		r.updateSelfProgress(idx)
	}
	r.maybeAdvanceCommit()
	r.bcastAppend()
	return idx, r.term, nil
}

func (r *raftCore) proposeConfChange(cc ConfChange) (uint64, uint64, error) {
	if r.role != RoleLeader {
		return 0, 0, ErrNotLeader
	}
	if r.leadTransferee != 0 {
		return 0, 0, ErrTransferInProgress
	}
	if !r.committedInCurrentTerm() {
		return 0, 0, ErrNotCommittedInTerm
	}
	if r.pendingConfIndex > r.log.committed {
		return 0, 0, ErrConfChangePending
	}
	if cc.NodeID == 0 {
		return 0, 0, ErrInvalidConfChange
	}

	switch cc.Type {
	case ConfChangeAddLearner:
		if r.isVoter(cc.NodeID) || r.isLearner(cc.NodeID) {
			return 0, 0, ErrInvalidConfChange
		}
	case ConfChangeAddNode:
		if r.isVoter(cc.NodeID) {
			return 0, 0, ErrInvalidConfChange
		}
	case ConfChangeRemoveNode:
		if !r.isMember(cc.NodeID) {
			return 0, 0, ErrInvalidConfChange
		}
		if r.isVoter(cc.NodeID) && len(r.voters) <= 1 {
			return 0, 0, ErrCannotRemoveLastVoter
		}
	default:
		return 0, 0, ErrInvalidConfChange
	}

	idx := r.log.lastIndex() + 1
	// Configuration takes effect immediately on append (dissertation section 4.1).
	// Compute the resulting ConfState first and embed it inside the EntryConfChange
	// so joining nodes catching up via log replay (no snapshot) get the full config.
	if cc.Type == ConfChangeRemoveNode && cc.NodeID != r.id {
		r.pendingRemoved[idx] = cc.NodeID
	}
	cc.ResultingState = nil
	r.applyConfChangeLocal(cc, idx)
	cs := r.confState()
	cc.ResultingState = &cs
	r.log.appendEntries(Entry{
		Term:  r.term,
		Index: idx,
		Type:  EntryConfChange,
		Data:  cc.Encode(),
	})
	if r.isVoter(r.id) {
		r.updateSelfProgress(idx)
	}
	r.maybeAdvanceCommit()
	if r.role == RoleLeader {
		r.bcastAppend()
	}
	return idx, r.term, nil
}

func (r *raftCore) transferLeader(target NodeID) error {
	if r.role != RoleLeader {
		return ErrNotLeader
	}
	if target == 0 {
		var best NodeID
		var bestMatch uint64
		for _, id := range r.sortedVoters() {
			if id == r.id {
				continue
			}
			var m uint64
			if pr := r.progress[id]; pr != nil {
				m = pr.Match
			}
			if best == 0 || m > bestMatch {
				best = id
				bestMatch = m
			}
		}
		target = best
	}
	if target == 0 || target == r.id || !r.isVoter(target) {
		return ErrInvalidTransferTarget
	}
	r.leadTransferee = target
	r.transferElapsed = 0
	if pr := r.progress[target]; pr != nil && pr.Match == r.log.lastIndex() {
		r.sendTimeoutNow(target)
	} else {
		r.sendAppend(target)
	}
	return nil
}

func (r *raftCore) sendTimeoutNow(to NodeID) {
	r.send(Message{
		Type: MsgTimeoutNow,
		To:   to,
		Term: r.term,
	})
}

func (r *raftCore) committedInCurrentTerm() bool {
	if r.role != RoleLeader {
		return false
	}
	t, err := r.log.term(r.log.committed)
	return err == nil && t == r.term
}

func (r *raftCore) readIndex(ctx []byte) error {
	if r.role != RoleLeader {
		return ErrNotLeader
	}
	if !r.committedInCurrentTerm() {
		return ErrNotLeader
	}
	r.readSeq++
	reqID := r.readSeq
	cp := make([]byte, len(ctx))
	copy(cp, ctx)
	pr := &pendingRead{
		id:    reqID,
		index: r.log.committed,
		ctx:   cp,
		acks:  make(map[NodeID]bool),
	}
	if r.isVoter(r.id) {
		pr.acks[r.id] = true
	}
	if len(pr.acks) >= r.quorum() {
		r.readStates = append(r.readStates, ReadState{
			Index:      pr.index,
			RequestCtx: pr.ctx,
		})
		return nil
	}
	r.pendingReads = append(r.pendingReads, pr)
	r.bcastReadConfirm(reqID)
	return nil
}

func (r *raftCore) bcastReadConfirm(readReqID uint64) {
	for _, peer := range r.sortedVoters() {
		if peer == r.id {
			continue
		}
		r.sendAppendWithReadID(peer, readReqID)
	}
}

func (r *raftCore) ackReadIndex(from NodeID, readReqID uint64) {
	if readReqID == 0 || !r.isVoter(from) {
		return
	}
	for _, pr := range r.pendingReads {
		if pr.id <= readReqID {
			pr.acks[from] = true
			if len(pr.acks) >= r.quorum() {
				pr.matched = true
			}
		}
	}
	r.flushConfirmedReads()
}

func (r *raftCore) flushConfirmedReads() {
	if len(r.pendingReads) == 0 {
		return
	}
	remaining := r.pendingReads[:0]
	for _, pr := range r.pendingReads {
		if pr.matched {
			r.readStates = append(r.readStates, ReadState{
				Index:      pr.index,
				RequestCtx: pr.ctx,
			})
		} else {
			remaining = append(remaining, pr)
		}
	}
	r.pendingReads = remaining
}

func (r *raftCore) becomeFollower(term uint64, lead NodeID) {
	r.role = RoleFollower
	if term > r.term {
		r.term = term
		r.vote = 0
	}
	r.lead = lead
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.leadTransferee = 0
	r.transferElapsed = 0
	r.uncommittedSize = 0
	clear(r.votes)
	clear(r.preVotes)
	r.pendingReads = nil
	r.uncommittedSize = 0
	r.resetRandomizedElectionTimeout()
}

func (r *raftCore) startCampaign() {
	if !r.isVoter(r.id) || r.removed {
		return
	}
	if r.preVote {
		r.becomePreCandidate()
	} else {
		r.becomeCandidate()
	}
}

func (r *raftCore) becomePreCandidate() {
	r.role = RolePreCandidate
	r.lead = 0
	r.electionElapsed = 0
	r.resetRandomizedElectionTimeout()
	clear(r.preVotes)
	r.preVotes[r.id] = true

	if len(r.preVotes) >= r.quorum() {
		r.becomeCandidate()
		return
	}

	lastIdx := r.log.lastIndex()
	lastTerm := r.log.lastTerm()
	for _, peer := range r.sortedVoters() {
		if peer == r.id {
			continue
		}
		r.send(Message{
			Type:     MsgPreVote,
			To:       peer,
			Term:     r.term + 1,
			LogIndex: lastIdx,
			LogTerm:  lastTerm,
		})
	}
}

func (r *raftCore) becomeCandidate() {
	if !r.isVoter(r.id) || r.removed {
		return
	}
	r.role = RoleCandidate
	r.term++
	r.vote = r.id
	r.lead = 0
	r.electionElapsed = 0
	r.resetRandomizedElectionTimeout()
	clear(r.votes)
	r.votes[r.id] = true

	if len(r.votes) >= r.quorum() {
		r.becomeLeader()
		return
	}

	lastIdx := r.log.lastIndex()
	lastTerm := r.log.lastTerm()
	for _, peer := range r.sortedVoters() {
		if peer == r.id {
			continue
		}
		r.send(Message{
			Type:     MsgRequestVote,
			To:       peer,
			Term:     r.term,
			LogIndex: lastIdx,
			LogTerm:  lastTerm,
		})
	}
}

func (r *raftCore) becomeLeader() {
	r.role = RoleLeader
	r.lead = r.id
	r.heartbeatElapsed = 0
	r.electionElapsed = 0
	r.leadTransferee = 0
	r.transferElapsed = 0
	clear(r.votes)
	clear(r.preVotes)
	clear(r.progress)

	lastIdx := r.log.lastIndex()
	for _, peer := range r.allRemoteMembers() {
		r.progress[peer] = r.newPeerProgress(lastIdx + 1)
	}

	// Append leader no-op entry (Raft section 8 & 4.1).
	noopIdx := lastIdx + 1
	r.log.appendEntries(Entry{
		Term:  r.term,
		Index: noopIdx,
		Type:  EntryNoop,
	})
	if r.isVoter(r.id) {
		r.updateSelfProgress(noopIdx)
	}

	r.maybeAdvanceCommit()
	r.bcastAppend()
}

func (r *raftCore) step(m Message) {
	if r.removed {
		return
	}
	switch m.Type {
	case MsgPreVote:
		r.handlePreVote(m)
	case MsgPreVoteResp:
		r.handlePreVoteResp(m)
	case MsgRequestVote:
		r.handleRequestVote(m)
	case MsgRequestVoteResp:
		r.handleRequestVoteResp(m)
	case MsgAppendEntries:
		r.handleAppendEntries(m)
	case MsgAppendEntriesResp:
		r.handleAppendEntriesResp(m)
	case MsgInstallSnapshot:
		r.handleInstallSnapshot(m)
	case MsgInstallSnapshotResp:
		r.handleInstallSnapshotResp(m)
	case MsgTimeoutNow:
		r.handleTimeoutNow(m)
	}
}

func (r *raftCore) handleTimeoutNow(m Message) {
	if !r.isVoter(r.id) || r.removed {
		return
	}
	if m.Term < r.term {
		return
	}
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
	}
	r.becomeCandidate()
}

func (r *raftCore) handlePreVote(m Message) {
	if !r.isVoter(m.From) || !r.isVoter(r.id) {
		return
	}
	resp := Message{
		Type: MsgPreVoteResp,
		To:   m.From,
		Term: r.term,
	}

	if r.role == RoleLeader || (r.lead != 0 && r.electionElapsed < r.electionTick) {
		r.send(resp)
		return
	}

	if m.Term < r.term {
		r.send(resp)
		return
	}
	if m.Term == r.term && r.vote != 0 && r.vote != m.From {
		r.send(resp)
		return
	}

	if r.log.isUpToDate(m.LogTerm, m.LogIndex) {
		resp.Granted = true
		resp.Term = m.Term
	}
	r.send(resp)
}

func (r *raftCore) handlePreVoteResp(m Message) {
	if r.role != RolePreCandidate || !r.isVoter(m.From) {
		return
	}
	if m.Term > r.term && !m.Granted {
		r.becomeFollower(m.Term, 0)
		return
	}
	if m.Granted && m.Term == r.term+1 {
		r.preVotes[m.From] = true
		if r.countGrantedVoters(r.preVotes) >= r.quorum() {
			r.becomeCandidate()
		}
	}
}

func (r *raftCore) handleRequestVote(m Message) {
	// Ignore vote requests from non-voters (Raft dissertation section 4.2.3).
	if !r.isVoter(m.From) || !r.isVoter(r.id) {
		return
	}
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
	}

	resp := Message{
		Type: MsgRequestVoteResp,
		To:   m.From,
		Term: r.term,
	}
	if m.Term < r.term {
		r.send(resp)
		return
	}

	canVote := r.vote == 0 || r.vote == m.From
	if canVote && r.log.isUpToDate(m.LogTerm, m.LogIndex) {
		r.vote = m.From
		r.electionElapsed = 0
		resp.Granted = true
	}
	r.send(resp)
}

func (r *raftCore) handleRequestVoteResp(m Message) {
	if !r.isVoter(m.From) {
		return
	}
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
		return
	}
	if r.role != RoleCandidate || m.Term != r.term {
		return
	}
	if m.Granted {
		r.votes[m.From] = true
		if r.countGrantedVoters(r.votes) >= r.quorum() {
			r.becomeLeader()
		}
	}
}

func (r *raftCore) countGrantedVoters(votes map[NodeID]bool) int {
	n := 0
	for id, granted := range votes {
		if granted && r.isVoter(id) {
			n++
		}
	}
	return n
}

func (r *raftCore) increaseUncommittedSize(bytes uint64) bool {
	if r.maxUncommittedSize > 0 && r.uncommittedSize > 0 && r.uncommittedSize+bytes > r.maxUncommittedSize {
		return false
	}
	r.uncommittedSize += bytes
	return true
}

func (r *raftCore) reduceUncommittedSize(oldCommit, newCommit uint64) {
	if r.uncommittedSize == 0 || newCommit <= oldCommit {
		return
	}
	lo := oldCommit + 1
	if first := r.log.firstIndex(); lo < first {
		lo = first
	}
	if lo > newCommit {
		r.uncommittedSize = 0
		return
	}
	ents, err := r.log.slice(lo, newCommit+1)
	if err != nil {
		r.uncommittedSize = 0
		return
	}
	var freed uint64
	for _, e := range ents {
		if e.Type == EntryNormal {
			freed += uint64(len(e.Data))
		}
	}
	if freed >= r.uncommittedSize {
		r.uncommittedSize = 0
	} else {
		r.uncommittedSize -= freed
	}
}

func (r *raftCore) commitTo(idx uint64) {
	if idx > r.log.committed {
		oldCommit := r.log.committed
		r.log.committed = idx
		if r.role == RoleLeader {
			r.reduceUncommittedSize(oldCommit, idx)
		}
		if r.role == RoleLeader && len(r.pendingRemoved) > 0 {
			for remIdx, target := range r.pendingRemoved {
				if remIdx <= r.log.committed {
					delete(r.pendingRemoved, remIdx)
					r.notifyRemovedPeer(target, remIdx)
				}
			}
		}
		r.checkSelfRemovedOnCommit()
	}
}

func (r *raftCore) notifyRemovedPeer(to NodeID, remIdx uint64) {
	prevIdx := remIdx - 1
	prevTerm, err := r.log.term(prevIdx)
	if err != nil {
		return
	}
	ents, err := r.log.entriesFrom(remIdx, r.maxEntPerMsg)
	if err != nil {
		return
	}
	r.send(Message{
		Type:         MsgAppendEntries,
		To:           to,
		Term:         r.term,
		LogIndex:     prevIdx,
		LogTerm:      prevTerm,
		Entries:      ents,
		LeaderCommit: r.log.committed,
	})
}

func (r *raftCore) handleAppendEntries(m Message) {
	resp := Message{
		Type:      MsgAppendEntriesResp,
		To:        m.From,
		Term:      r.term,
		ReadReqID: m.ReadReqID,
	}

	if m.Term < r.term {
		r.send(resp)
		return
	}

	if m.Term > r.term || r.role != RoleFollower || r.lead != m.From {
		r.becomeFollower(m.Term, m.From)
	} else {
		r.electionElapsed = 0
	}
	resp.Term = r.term

	snap, _ := r.log.snapshot()
	snapIdx := snap.Metadata.Index

	// Case 1: PrevLogIndex lies strictly before our compacted snapshot boundary.
	if m.LogIndex < snapIdx {
		lastNew := m.LogIndex + uint64(len(m.Entries))
		if lastNew <= snapIdx {
			resp.Success = true
			resp.MatchIndex = snapIdx
			if m.LeaderCommit > r.log.committed {
				r.commitTo(min(m.LeaderCommit, r.log.lastIndex()))
			}
			r.send(resp)
			return
		}
		trim := snapIdx - m.LogIndex
		entries := m.Entries[trim:]
		if ci := r.log.findConflict(entries); ci != 0 {
			truncated := ci <= r.log.lastIndex()
			offset := ci - entries[0].Index
			r.log.appendEntries(entries[offset:]...)
			if truncated {
				r.recomputeConfState()
			} else {
				r.applyConfChangesInSlice(entries[offset:])
			}
		}
		if m.LeaderCommit > r.log.committed {
			r.commitTo(min(m.LeaderCommit, lastNew))
		}
		resp.Success = true
		resp.MatchIndex = lastNew
		r.send(resp)
		return
	}

	// Case 2: Normal PrevLogIndex check (>= snapIdx).
	if !r.log.matchTerm(m.LogIndex, m.LogTerm) {
		resp.LogIndex = m.LogIndex
		lastIdx := r.log.lastIndex()
		if m.LogIndex > lastIdx {
			resp.ConflictTerm = 0
			resp.ConflictIndex = lastIdx + 1
		} else {
			cTerm, _ := r.log.term(m.LogIndex)
			resp.ConflictTerm = cTerm
			resp.ConflictIndex = r.log.findFirstIndexOfTerm(m.LogIndex, cTerm)
		}
		r.send(resp)
		return
	}

	if len(m.Entries) > 0 {
		if ci := r.log.findConflict(m.Entries); ci != 0 {
			truncated := ci <= r.log.lastIndex()
			offset := ci - m.Entries[0].Index
			r.log.appendEntries(m.Entries[offset:]...)
			if truncated {
				r.recomputeConfState()
			} else {
				r.applyConfChangesInSlice(m.Entries[offset:])
			}
		}
	}

	lastNewIndex := m.LogIndex + uint64(len(m.Entries))
	if m.LeaderCommit > r.log.committed {
		r.commitTo(min(m.LeaderCommit, lastNewIndex))
	}

	resp.Success = true
	resp.MatchIndex = lastNewIndex
	r.send(resp)
}

func (r *raftCore) applyConfChangesInSlice(entries []Entry) {
	for _, e := range entries {
		if e.Type == EntryConfChange {
			if cc, err := DecodeConfChange(e.Data); err == nil {
				r.applyConfChangeLocal(cc, e.Index)
			}
		}
	}
}

func (r *raftCore) updateSelfProgress(idx uint64) {
	pr, ok := r.progress[r.id]
	if !ok {
		pr = r.newPeerProgress(idx + 1)
		r.progress[r.id] = pr
	}
	pr.Match = idx
	pr.Next = idx + 1
}

func (r *raftCore) handleAppendEntriesResp(m Message) {
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
		return
	}
	if r.role != RoleLeader || m.Term != r.term {
		return
	}
	if !r.isMember(m.From) {
		return
	}
	pr, ok := r.progress[m.From]
	if !ok {
		return
	}

	if m.Success {
		if m.ReadReqID != 0 {
			r.ackReadIndex(m.From, m.ReadReqID)
		}
		oldPaused := pr.IsPaused()
		updated := pr.MaybeUpdate(m.MatchIndex)
		switch pr.State {
		case StateProbe:
			if updated || m.MatchIndex >= pr.Match {
				pr.BecomeReplicate()
			}
		case StateReplicate:
			pr.Inflights.FreeLE(m.MatchIndex)
		case StateSnapshot:
			if pr.Match >= pr.PendingSnapshot {
				pr.BecomeProbe()
			}
		}

		committed := r.maybeAdvanceCommit()
		if r.role != RoleLeader {
			return
		}
		if committed {
			r.bcastAppend()
		} else if (oldPaused || updated || pr.Next <= r.log.lastIndex()) && pr.Next <= r.log.lastIndex() && !pr.IsPaused() {
			r.sendAppend(m.From)
		}
		if r.leadTransferee == m.From && pr.Match == r.log.lastIndex() {
			r.sendTimeoutNow(m.From)
		}
		return
	}

	// Fast conflict backoff (Raft section 5.3).
	var hint uint64
	if m.ConflictTerm != 0 {
		if lastOfTerm := r.log.findLastIndexOfTerm(m.ConflictTerm); lastOfTerm > 0 {
			hint = lastOfTerm + 1
		} else if m.ConflictIndex > 0 {
			hint = m.ConflictIndex
		} else {
			hint = 1
		}
	} else if m.ConflictIndex > 0 {
		hint = m.ConflictIndex
	} else if pr.Next > 1 {
		hint = pr.Next - 1
	} else {
		hint = 1
	}

	if !pr.MaybeDecrTo(m.LogIndex, hint) {
		return
	}
	r.sendAppend(m.From)
}

func (r *raftCore) handleInstallSnapshot(m Message) {
	resp := Message{
		Type: MsgInstallSnapshotResp,
		To:   m.From,
		Term: r.term,
	}
	if m.Term < r.term {
		r.send(resp)
		return
	}
	if m.Term > r.term || r.role != RoleFollower || r.lead != m.From {
		r.becomeFollower(m.Term, m.From)
	} else {
		r.electionElapsed = 0
	}
	resp.Term = r.term

	if m.Snapshot == nil || m.Snapshot.IsEmpty() {
		resp.Success = true
		resp.MatchIndex = r.log.committed
		r.send(resp)
		return
	}

	snap := m.Snapshot.Clone()
	snapIdx := snap.Metadata.Index
	snapTerm := snap.Metadata.Term

	if snapIdx <= r.log.committed {
		resp.Success = true
		resp.MatchIndex = r.log.committed
		r.send(resp)
		return
	}

	if r.log.matchTerm(snapIdx, snapTerm) {
		r.commitTo(snapIdx)
		resp.Success = true
		resp.MatchIndex = snapIdx
		r.send(resp)
		return
	}

	r.log.restore(snap)
	if len(snap.Metadata.ConfState.Voters) > 0 || len(snap.Metadata.ConfState.Learners) > 0 {
		r.recomputeConfState()
		r.checkSelfRemovedOnCommit()
	}
	resp.Success = true
	resp.MatchIndex = snapIdx
	r.send(resp)
}

func (r *raftCore) handleInstallSnapshotResp(m Message) {
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
		return
	}
	if r.role != RoleLeader || m.Term != r.term {
		return
	}
	if !r.isMember(m.From) {
		return
	}

	pr, ok := r.progress[m.From]
	if !ok {
		return
	}
	if m.Success {
		pr.MaybeUpdate(m.MatchIndex)
		pr.BecomeProbe()
		if r.maybeAdvanceCommit() && r.role == RoleLeader {
			r.bcastAppend()
		}
		if r.role == RoleLeader && r.leadTransferee == m.From && pr.Match == r.log.lastIndex() {
			r.sendTimeoutNow(m.From)
		}
	} else if pr.State == StateSnapshot {
		pr.BecomeProbe()
	}
	if r.role == RoleLeader && !pr.IsPaused() && pr.Next <= r.log.lastIndex() {
		r.sendAppend(m.From)
	}
}

func (r *raftCore) bcastAppend() {
	for _, peer := range r.allRemoteMembers() {
		r.sendAppend(peer)
	}
}

func (r *raftCore) bcastHeartbeat() {
	for _, peer := range r.allRemoteMembers() {
		pr, ok := r.progress[peer]
		if !ok {
			continue
		}
		switch pr.State {
		case StateSnapshot:
			continue
		case StateProbe:
			pr.ProbeSent = false
			r.sendAppend(peer)
		case StateReplicate:
			if pr.IsPaused() {
				r.sendHeartbeat(peer, 0)
			} else {
				r.sendAppend(peer)
			}
		}
	}
}

func (r *raftCore) sendHeartbeat(to NodeID, readReqID uint64) {
	pr, ok := r.progress[to]
	if !ok {
		return
	}
	prevIdx := pr.Match
	if readReqID == 0 && pr.Next > 1 {
		prevIdx = min(pr.Next-1, r.log.lastIndex())
	}
	firstIdx := r.log.firstIndex()
	if prevIdx+1 < firstIdx {
		if readReqID == 0 {
			r.sendSnapshot(to)
			return
		}
		prevIdx = firstIdx - 1
	}
	prevTerm, err := r.log.term(prevIdx)
	if err != nil {
		if readReqID == 0 {
			r.sendSnapshot(to)
		}
		return
	}
	r.send(Message{
		Type:         MsgAppendEntries,
		To:           to,
		Term:         r.term,
		LogIndex:     prevIdx,
		LogTerm:      prevTerm,
		LeaderCommit: r.log.committed,
		ReadReqID:    readReqID,
	})
}

func (r *raftCore) sendAppend(to NodeID) {
	r.sendAppendWithReadID(to, 0)
}

func (r *raftCore) sendAppendWithReadID(to NodeID, readReqID uint64) {
	pr, ok := r.progress[to]
	if !ok {
		return
	}
	if pr.IsPaused() {
		if readReqID != 0 {
			r.sendHeartbeat(to, readReqID)
		}
		return
	}

	sent := false
	for !pr.IsPaused() {
		next := pr.Next
		if next < 1 {
			next = 1
		}
		firstIdx := r.log.firstIndex()
		if next < firstIdx {
			r.sendSnapshot(to)
			if readReqID != 0 {
				r.sendHeartbeat(to, readReqID)
			}
			return
		}

		prevIdx := next - 1
		prevTerm, err := r.log.term(prevIdx)
		if err != nil {
			r.sendSnapshot(to)
			if readReqID != 0 {
				r.sendHeartbeat(to, readReqID)
			}
			return
		}

		entries, bytes, err := r.log.entriesFromLimited(next, r.maxEntPerMsg, r.maxSizePerMsg)
		if err != nil {
			r.sendSnapshot(to)
			if readReqID != 0 {
				r.sendHeartbeat(to, readReqID)
			}
			return
		}

		if len(entries) == 0 && sent {
			break
		}

		msgReadID := readReqID
		readReqID = 0
		r.send(Message{
			Type:         MsgAppendEntries,
			To:           to,
			Term:         r.term,
			LogIndex:     prevIdx,
			LogTerm:      prevTerm,
			Entries:      entries,
			LeaderCommit: r.log.committed,
			ReadReqID:    msgReadID,
		})
		sent = true

		if pr.State == StateReplicate {
			if len(entries) == 0 {
				break
			}
			last := entries[len(entries)-1].Index
			pr.OptimisticUpdate(last)
			pr.Inflights.Add(last, bytes)
			if pr.Next > r.log.lastIndex() {
				break
			}
		} else {
			pr.ProbeSent = true
			break
		}
	}
}

func (r *raftCore) sendSnapshot(to NodeID) {
	pr, ok := r.progress[to]
	if !ok {
		return
	}
	snap, err := r.log.snapshot()
	if err != nil || snap.IsEmpty() {
		return
	}
	snapCopy := snap.Clone()
	pr.BecomeSnapshot(snapCopy.Metadata.Index)
	r.send(Message{
		Type:     MsgInstallSnapshot,
		To:       to,
		Term:     r.term,
		Snapshot: &snapCopy,
	})
}

func (r *raftCore) maybeAdvanceCommit() bool {
	if len(r.voters) == 0 {
		return false
	}
	matches := make([]uint64, 0, len(r.voters))
	for id := range r.voters {
		if id == r.id {
			matches = append(matches, r.log.lastIndex())
		} else if pr := r.progress[id]; pr != nil {
			matches = append(matches, pr.Match)
		} else {
			matches = append(matches, 0)
		}
	}
	slices.Sort(matches)
	n := matches[len(matches)-r.quorum()]
	if n > r.log.committed {
		termAtN, err := r.log.term(n)
		// Raft section 5.4.2: only commit entries from the current term directly.
		if err == nil && termAtN == r.term {
			r.commitTo(n)
			return true
		}
	}
	return false
}
