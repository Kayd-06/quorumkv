package raft

import (
	"errors"
	"math/rand"
	"slices"
)

// raftCore implements the single-threaded, deterministic Raft consensus
// state machine (Ongaro & Ousterhout, 2014) with PreVote, fast log conflict
// backoff, and InstallSnapshot replication.
type raftCore struct {
	id    NodeID
	peers []NodeID

	term uint64
	vote NodeID
	role Role
	lead NodeID

	log *raftLog

	// Leader replication state.
	nextIndex  map[NodeID]uint64
	matchIndex map[NodeID]uint64

	// Election vote tracking (peer ID -> granted).
	votes map[NodeID]bool

	// Outbound messages queued for the next Ready.
	msgs []Message

	// ReadIndex linearizable read confirmation state.
	noopIndex    uint64
	nextReadID   uint64
	pendingReads []*pendingRead
	readStates   []ReadState

	// Timing (logical ticks).
	electionTick              int
	heartbeatTick             int
	electionElapsed           int
	heartbeatElapsed          int
	randomizedElectionTimeout int

	maxEntriesPerMsg int
	preVote          bool
	rng              *rand.Rand
}

type pendingRead struct {
	id    uint64
	index uint64
	ctx   []byte
	acks  map[NodeID]bool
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

	peers := make([]NodeID, len(cfg.Peers))
	copy(peers, cfg.Peers)
	slices.Sort(peers)

	maxEntries := cfg.MaxEntriesPerMsg
	if maxEntries <= 0 {
		maxEntries = defaultMaxEntriesPerMsg
	}

	rng := cfg.Rand
	if rng == nil {
		rng = rand.New(rand.NewSource(int64(cfg.ID)))
	}

	r := &raftCore{
		id:               cfg.ID,
		peers:            peers,
		term:             hs.Term,
		vote:             hs.Vote,
		role:             RoleFollower,
		lead:             0,
		log:              rl,
		nextIndex:        make(map[NodeID]uint64, len(peers)),
		matchIndex:       make(map[NodeID]uint64, len(peers)),
		votes:            make(map[NodeID]bool, len(peers)),
		electionTick:     cfg.ElectionTick,
		heartbeatTick:    cfg.HeartbeatTick,
		maxEntriesPerMsg: maxEntries,
		preVote:          cfg.PreVote,
		rng:              rng,
	}
	r.resetRandomizedElectionTimeout()
	return r, nil
}

func (r *raftCore) quorum() int {
	return len(r.peers)/2 + 1
}

func (r *raftCore) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTick + r.rng.Intn(r.electionTick)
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
	snap, _ := r.log.snapshot()
	return Status{
		ID:            r.id,
		Role:          r.role,
		Term:          r.term,
		Vote:          r.vote,
		Lead:          r.lead,
		CommitIndex:   r.log.committed,
		LastApplied:   r.log.applied,
		FirstIndex:    r.log.firstIndex(),
		LastIndex:     r.log.lastIndex(),
		LastTerm:      r.log.lastTerm(),
		SnapshotIndex: snap.Metadata.Index,
		SnapshotTerm:  snap.Metadata.Term,
	}
}

// tick advances the node's logical clock by one tick.
func (r *raftCore) tick() {
	switch r.role {
	case RoleFollower, RolePreCandidate, RoleCandidate:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			r.startCampaign()
		}
	case RoleLeader:
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTick {
			r.heartbeatElapsed = 0
			r.bcastAppend()
		}
	}
}

// propose appends a client command to the leader's log and triggers replication.
func (r *raftCore) propose(data []byte) error {
	_, _, err := r.proposeWithIndex(data)
	return err
}

func (r *raftCore) proposeWithIndex(data []byte) (uint64, uint64, error) {
	if r.role != RoleLeader {
		return 0, 0, ErrNotLeader
	}
	idx := r.log.lastIndex() + 1
	r.log.appendEntries(Entry{
		Term:  r.term,
		Index: idx,
		Type:  EntryNormal,
		Data:  data,
	})
	r.matchIndex[r.id] = idx
	r.nextIndex[r.id] = idx + 1

	if len(r.peers) == 1 {
		r.maybeAdvanceCommit()
		return idx, r.term, nil
	}
	r.bcastAppend()
	return idx, r.term, nil
}

func (r *raftCore) committedInCurrentTerm() bool {
	if r.log.committed == 0 {
		return false
	}
	t, err := r.log.term(r.log.committed)
	return err == nil && t == r.term
}

// readIndex initiates a linearizable ReadIndex confirmation (Raft section 6.4).
func (r *raftCore) readIndex(ctx []byte) error {
	if r.role != RoleLeader {
		return ErrNotLeader
	}
	ctxCopy := append([]byte(nil), ctx...)
	readIdx := r.log.committed
	if !r.committedInCurrentTerm() && r.noopIndex > readIdx {
		readIdx = r.noopIndex
	}
	if len(r.peers) == 1 {
		r.readStates = append(r.readStates, ReadState{
			Index:      readIdx,
			RequestCtx: ctxCopy,
		})
		return nil
	}
	r.nextReadID++
	reqID := r.nextReadID
	r.pendingReads = append(r.pendingReads, &pendingRead{
		id:    reqID,
		index: readIdx,
		ctx:   ctxCopy,
		acks:  map[NodeID]bool{r.id: true},
	})
	r.bcastReadConfirm(reqID)
	return nil
}

func (r *raftCore) bcastReadConfirm(readReqID uint64) {
	for _, peer := range r.peers {
		if peer == r.id {
			continue
		}
		r.sendAppendWithReadID(peer, readReqID)
	}
}

func (r *raftCore) ackReadIndex(from NodeID, readReqID uint64) {
	if readReqID == 0 || len(r.pendingReads) == 0 {
		return
	}
	for _, pr := range r.pendingReads {
		if pr.id <= readReqID {
			pr.acks[from] = true
		}
	}
	r.flushConfirmedReads()
}

func (r *raftCore) flushConfirmedReads() {
	if len(r.pendingReads) == 0 || !r.committedInCurrentTerm() {
		return
	}
	rem := r.pendingReads[:0]
	for _, pr := range r.pendingReads {
		if len(pr.acks) >= r.quorum() && r.log.committed >= pr.index {
			r.readStates = append(r.readStates, ReadState{
				Index:      pr.index,
				RequestCtx: pr.ctx,
			})
			continue
		}
		rem = append(rem, pr)
	}
	r.pendingReads = rem
}

func (r *raftCore) becomeFollower(term uint64, lead NodeID) {
	if term > r.term {
		r.term = term
		r.vote = 0
	}
	r.role = RoleFollower
	r.lead = lead
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = make(map[NodeID]bool, len(r.peers))
	r.pendingReads = nil
	r.noopIndex = 0
	r.resetRandomizedElectionTimeout()
}

func (r *raftCore) startCampaign() {
	if r.preVote && len(r.peers) > 1 {
		r.becomePreCandidate()
		return
	}
	r.becomeCandidate()
}

func (r *raftCore) becomePreCandidate() {
	r.role = RolePreCandidate
	r.lead = 0
	r.electionElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.votes = make(map[NodeID]bool, len(r.peers))
	r.votes[r.id] = true

	prospectiveTerm := r.term + 1
	lastIdx := r.log.lastIndex()
	lastTerm := r.log.lastTerm()
	for _, peer := range r.peers {
		if peer == r.id {
			continue
		}
		r.send(Message{
			Type:     MsgPreVote,
			To:       peer,
			Term:     prospectiveTerm,
			LogIndex: lastIdx,
			LogTerm:  lastTerm,
		})
	}
}

func (r *raftCore) becomeCandidate() {
	r.role = RoleCandidate
	r.term++
	r.vote = r.id
	r.lead = 0
	r.electionElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.votes = make(map[NodeID]bool, len(r.peers))
	r.votes[r.id] = true

	if r.quorum() == 1 {
		r.becomeLeader()
		return
	}

	lastIdx := r.log.lastIndex()
	lastTerm := r.log.lastTerm()
	for _, peer := range r.peers {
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

	lastIdx := r.log.lastIndex()
	for _, peer := range r.peers {
		r.nextIndex[peer] = lastIdx + 1
		r.matchIndex[peer] = 0
	}

	noopIdx := lastIdx + 1
	r.noopIndex = noopIdx
	r.pendingReads = nil
	r.log.appendEntries(Entry{
		Term:  r.term,
		Index: noopIdx,
		Type:  EntryNoop,
	})
	r.matchIndex[r.id] = noopIdx
	r.nextIndex[r.id] = noopIdx + 1

	if len(r.peers) == 1 {
		r.maybeAdvanceCommit()
		return
	}
	r.bcastAppend()
}

// step processes a single incoming Raft RPC message.
func (r *raftCore) step(m Message) {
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
	}
}

func (r *raftCore) handlePreVote(m Message) {
	if m.Term < r.term {
		r.send(Message{
			Type:    MsgPreVoteResp,
			To:      m.From,
			Term:    r.term,
			Granted: false,
		})
		return
	}

	if r.role == RoleLeader || (r.lead != 0 && r.electionElapsed < r.electionTick) {
		r.send(Message{
			Type:    MsgPreVoteResp,
			To:      m.From,
			Term:    r.term,
			Granted: false,
		})
		return
	}

	upToDate := r.log.isUpToDate(m.LogTerm, m.LogIndex)
	termOK := m.Term > r.term || (m.Term == r.term && (r.vote == 0 || r.vote == m.From))
	if upToDate && termOK {
		r.send(Message{
			Type:    MsgPreVoteResp,
			To:      m.From,
			Term:    m.Term,
			Granted: true,
		})
		return
	}

	r.send(Message{
		Type:    MsgPreVoteResp,
		To:      m.From,
		Term:    r.term,
		Granted: false,
	})
}

func (r *raftCore) handlePreVoteResp(m Message) {
	if r.role != RolePreCandidate {
		return
	}
	if !m.Granted {
		if m.Term > r.term {
			r.becomeFollower(m.Term, 0)
			return
		}
		r.votes[m.From] = false
		return
	}
	if m.Term != r.term+1 {
		return
	}
	r.votes[m.From] = true
	if r.countGrantedVotes() >= r.quorum() {
		r.becomeCandidate()
	}
}

func (r *raftCore) handleRequestVote(m Message) {
	if m.Term < r.term {
		r.send(Message{
			Type:    MsgRequestVoteResp,
			To:      m.From,
			Term:    r.term,
			Granted: false,
		})
		return
	}
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
	}

	canVote := (r.vote == 0 || r.vote == m.From) && r.log.isUpToDate(m.LogTerm, m.LogIndex)
	if canVote {
		r.vote = m.From
		r.electionElapsed = 0
		r.send(Message{
			Type:    MsgRequestVoteResp,
			To:      m.From,
			Term:    r.term,
			Granted: true,
		})
		return
	}

	r.send(Message{
		Type:    MsgRequestVoteResp,
		To:      m.From,
		Term:    r.term,
		Granted: false,
	})
}

func (r *raftCore) handleRequestVoteResp(m Message) {
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
		return
	}
	if r.role != RoleCandidate || m.Term < r.term {
		return
	}
	r.votes[m.From] = m.Granted
	if m.Granted && r.countGrantedVotes() >= r.quorum() {
		r.becomeLeader()
	}
}

func (r *raftCore) countGrantedVotes() int {
	granted := 0
	for _, ok := range r.votes {
		if ok {
			granted++
		}
	}
	return granted
}

func (r *raftCore) handleAppendEntries(m Message) {
	if m.Term < r.term {
		r.send(Message{
			Type:    MsgAppendEntriesResp,
			To:      m.From,
			Term:    r.term,
			Success: false,
		})
		return
	}

	if m.Term > r.term || r.role != RoleFollower {
		r.becomeFollower(m.Term, m.From)
	} else {
		r.lead = m.From
		r.electionElapsed = 0
	}

	// Consistency check on (PrevLogIndex, PrevLogTerm).
	lastIdx := r.log.lastIndex()
	if m.LogIndex > lastIdx {
		r.send(Message{
			Type:          MsgAppendEntriesResp,
			To:            m.From,
			Term:          r.term,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: lastIdx + 1,
			ReadReqID:     m.ReadReqID,
		})
		return
	}

	prevTerm, err := r.log.term(m.LogIndex)
	if errors.Is(err, ErrCompacted) {
		// Delayed/stale AppendEntries whose PrevLogIndex is already behind our
		// compacted snapshot. Tell the leader we already have everything up to
		// our committed watermark so it advances nextIndex.
		r.send(Message{
			Type:       MsgAppendEntriesResp,
			To:         m.From,
			Term:       r.term,
			Success:    true,
			MatchIndex: r.log.committed,
			ReadReqID:  m.ReadReqID,
		})
		return
	}
	if err != nil {
		r.send(Message{
			Type:          MsgAppendEntriesResp,
			To:            m.From,
			Term:          r.term,
			Success:       false,
			ConflictTerm:  0,
			ConflictIndex: lastIdx + 1,
		})
		return
	}

	if prevTerm != m.LogTerm {
		conflictIdx := r.log.findFirstIndexOfTerm(m.LogIndex, prevTerm)
		r.send(Message{
			Type:          MsgAppendEntriesResp,
			To:            m.From,
			Term:          r.term,
			Success:       false,
			ConflictTerm:  prevTerm,
			ConflictIndex: conflictIdx,
			ReadReqID:     m.ReadReqID,
		})
		return
	}

	if len(m.Entries) > 0 {
		if ci := r.log.findConflict(m.Entries); ci != 0 {
			offset := ci - m.Entries[0].Index
			r.log.appendEntries(m.Entries[offset:]...)
		}
	}

	lastNewIndex := m.LogIndex + uint64(len(m.Entries))
	if m.LeaderCommit > r.log.committed {
		newCommit := min(m.LeaderCommit, lastNewIndex)
		if newCommit > r.log.committed {
			r.log.committed = newCommit
		}
	}

	r.send(Message{
		Type:       MsgAppendEntriesResp,
		To:         m.From,
		Term:       r.term,
		Success:    true,
		MatchIndex: lastNewIndex,
		ReadReqID:  m.ReadReqID,
	})
}

func (r *raftCore) handleAppendEntriesResp(m Message) {
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
		return
	}
	if r.role != RoleLeader || m.Term < r.term {
		return
	}

	if m.ReadReqID != 0 {
		r.ackReadIndex(m.From, m.ReadReqID)
	}

	if m.Success {
		if m.MatchIndex > r.matchIndex[m.From] {
			r.matchIndex[m.From] = m.MatchIndex
		}
		if r.matchIndex[m.From]+1 > r.nextIndex[m.From] {
			r.nextIndex[m.From] = r.matchIndex[m.From] + 1
		}
		if r.maybeAdvanceCommit() {
			r.bcastAppend()
			return
		}
		if r.nextIndex[m.From] <= r.log.lastIndex() {
			r.sendAppend(m.From)
		}
		return
	}

	var newNext uint64
	if m.ConflictTerm != 0 {
		if lastOfTerm := r.log.findLastIndexOfTerm(m.ConflictTerm); lastOfTerm != 0 {
			newNext = lastOfTerm + 1
		} else {
			newNext = m.ConflictIndex
		}
	} else {
		newNext = m.ConflictIndex
	}

	if newNext < 1 {
		newNext = 1
	}
	minNext := r.matchIndex[m.From] + 1
	if newNext < minNext {
		newNext = minNext
	}

	if newNext < r.nextIndex[m.From] {
		r.nextIndex[m.From] = newNext
		r.sendAppend(m.From)
	} else if r.nextIndex[m.From] > minNext {
		r.nextIndex[m.From]--
		r.sendAppend(m.From)
	}
}

func (r *raftCore) handleInstallSnapshot(m Message) {
	if m.Term < r.term {
		r.send(Message{
			Type:    MsgInstallSnapshotResp,
			To:      m.From,
			Term:    r.term,
			Success: false,
		})
		return
	}

	if m.Term > r.term || r.role != RoleFollower {
		r.becomeFollower(m.Term, m.From)
	} else {
		r.lead = m.From
		r.electionElapsed = 0
	}

	if m.Snapshot == nil || m.Snapshot.IsEmpty() {
		r.send(Message{
			Type:    MsgInstallSnapshotResp,
			To:      m.From,
			Term:    r.term,
			Success: false,
		})
		return
	}

	snap := *m.Snapshot
	if snap.Metadata.Index <= r.log.committed {
		// Already committed at or past this snapshot; ignore without regressing.
		r.send(Message{
			Type:       MsgInstallSnapshotResp,
			To:         m.From,
			Term:       r.term,
			Success:    true,
			MatchIndex: r.log.committed,
		})
		return
	}

	if r.log.matchTerm(snap.Metadata.Index, snap.Metadata.Term) {
		// Fast-forward commitIndex if we already hold the exact entry.
		r.log.committed = snap.Metadata.Index
		r.send(Message{
			Type:       MsgInstallSnapshotResp,
			To:         m.From,
			Term:       r.term,
			Success:    true,
			MatchIndex: snap.Metadata.Index,
		})
		return
	}

	r.log.restore(snap)
	r.send(Message{
		Type:       MsgInstallSnapshotResp,
		To:         m.From,
		Term:       r.term,
		Success:    true,
		MatchIndex: snap.Metadata.Index,
	})
}

func (r *raftCore) handleInstallSnapshotResp(m Message) {
	if m.Term > r.term {
		r.becomeFollower(m.Term, 0)
		return
	}
	if r.role != RoleLeader || m.Term < r.term {
		return
	}

	if m.Success {
		if m.MatchIndex > r.matchIndex[m.From] {
			r.matchIndex[m.From] = m.MatchIndex
		}
		if r.matchIndex[m.From]+1 > r.nextIndex[m.From] {
			r.nextIndex[m.From] = r.matchIndex[m.From] + 1
		}
		if r.maybeAdvanceCommit() {
			r.bcastAppend()
			return
		}
		if r.nextIndex[m.From] <= r.log.lastIndex() {
			r.sendAppend(m.From)
		}
		return
	}

	// Retry on next heartbeat if the snapshot was rejected.
	r.nextIndex[m.From] = r.matchIndex[m.From] + 1
}

func (r *raftCore) bcastAppend() {
	for _, peer := range r.peers {
		if peer == r.id {
			continue
		}
		r.sendAppend(peer)
	}
}

func (r *raftCore) sendAppend(to NodeID) {
	r.sendAppendWithReadID(to, 0)
}

func (r *raftCore) sendAppendWithReadID(to NodeID, readReqID uint64) {
	next := r.nextIndex[to]
	if next < 1 {
		next = 1
	}
	first := r.log.firstIndex()
	if next < first {
		r.sendSnapshot(to)
		return
	}

	prevIdx := next - 1
	prevTerm, err := r.log.term(prevIdx)
	if errors.Is(err, ErrCompacted) {
		r.sendSnapshot(to)
		return
	}
	if err != nil {
		return
	}

	ents, err := r.log.entriesFrom(next, r.maxEntriesPerMsg)
	if errors.Is(err, ErrCompacted) {
		r.sendSnapshot(to)
		return
	}
	if err != nil {
		return
	}

	r.send(Message{
		Type:         MsgAppendEntries,
		To:           to,
		Term:         r.term,
		LogIndex:     prevIdx,
		LogTerm:      prevTerm,
		LeaderCommit: r.log.committed,
		Entries:      ents,
		ReadReqID:    readReqID,
	})
}

func (r *raftCore) sendSnapshot(to NodeID) {
	snap, err := r.log.snapshot()
	if err != nil || snap.IsEmpty() {
		return
	}
	cp := snap.Clone()
	r.send(Message{
		Type:     MsgInstallSnapshot,
		To:       to,
		Term:     r.term,
		Snapshot: &cp,
	})
	// Advance nextIndex past the snapshot so we do not spam snapshots on every
	// tick. If the snapshot is dropped, the follower will reject the next
	// AppendEntries with ConflictIndex < firstIndex, triggering a resend.
	r.nextIndex[to] = snap.Metadata.Index + 1
}

func (r *raftCore) maybeAdvanceCommit() bool {
	matches := make([]uint64, 0, len(r.peers))
	for _, peer := range r.peers {
		matches = append(matches, r.matchIndex[peer])
	}
	slices.Sort(matches)
	n := matches[len(matches)-r.quorum()]
	if n > r.log.committed {
		if t, err := r.log.term(n); err == nil && t == r.term {
			r.log.committed = n
			r.flushConfirmedReads()
			return true
		}
	}
	return false
}
