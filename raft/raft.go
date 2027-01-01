package raft

import (
	"math/rand"
	"slices"
)

// raftCore implements the single-threaded, deterministic Raft consensus
// state machine (Ongaro & Ousterhout, 2014) with PreVote and fast log
// conflict backoff.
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

	// Timing (logical ticks).
	electionTick             int
	heartbeatTick            int
	electionElapsed          int
	heartbeatElapsed         int
	randomizedElectionTimeout int

	maxEntriesPerMsg int
	preVote          bool
	rng              *rand.Rand
}

func newRaftCore(cfg Config) (*raftCore, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	st, err := cfg.Storage.InitialState()
	if err != nil {
		return nil, err
	}
	rl, err := newRaftLog(cfg.Storage)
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
		term:             st.Term,
		vote:             st.Vote,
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
	return Status{
		ID:          r.id,
		Role:        r.role,
		Term:        r.term,
		Vote:        r.vote,
		Lead:        r.lead,
		CommitIndex: r.log.committed,
		LastApplied: r.log.applied,
		LastIndex:   r.log.lastIndex(),
		LastTerm:    r.log.lastTerm(),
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
	if r.role != RoleLeader {
		return ErrNotLeader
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

	// Single-node cluster can commit immediately.
	if len(r.peers) == 1 {
		r.maybeAdvanceCommit()
		return nil
	}
	r.bcastAppend()
	return nil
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

	// Append a no-op entry in the new term (Raft section 8) so entries from
	// previous terms can be committed once this no-op is replicated to a quorum.
	noopIdx := lastIdx + 1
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
	}
}

func (r *raftCore) handlePreVote(m Message) {
	// PreVote must never modify this node's term, vote, or role.
	if m.Term < r.term {
		r.send(Message{
			Type:    MsgPreVoteResp,
			To:      m.From,
			Term:    r.term,
			Granted: false,
		})
		return
	}

	// Reject PreVote if we believe a healthy leader currently exists
	// (Raft dissertation section 9.6).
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
			// Peer is already at a higher term; step down and catch up.
			r.becomeFollower(m.Term, 0)
			return
		}
		r.votes[m.From] = false
		return
	}
	if m.Term != r.term+1 {
		// Stale PreVoteResp from an earlier pre-election.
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

	// Valid leader in current or higher term.
	// Note: becomeFollower only clears r.vote when m.Term > r.term.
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
		})
		return
	}

	prevTerm := r.log.mustTerm(m.LogIndex)
	if prevTerm != m.LogTerm {
		conflictIdx := r.log.findFirstIndexOfTerm(m.LogIndex, prevTerm)
		r.send(Message{
			Type:          MsgAppendEntriesResp,
			To:            m.From,
			Term:          r.term,
			Success:       false,
			ConflictTerm:  prevTerm,
			ConflictIndex: conflictIdx,
		})
		return
	}

	// Append any new or conflicting entries (Figure 2 rules 3 & 4).
	// If all incoming entries already match our log, do not truncate!
	if len(m.Entries) > 0 {
		if ci := r.log.findConflict(m.Entries); ci != 0 {
			offset := ci - m.Entries[0].Index
			r.log.appendEntries(m.Entries[offset:]...)
		}
	}

	// Update commitIndex (Figure 2 rule 5):
	// min(leaderCommit, index of last new entry).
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

	if m.Success {
		if m.MatchIndex > r.matchIndex[m.From] {
			r.matchIndex[m.From] = m.MatchIndex
		}
		if r.matchIndex[m.From]+1 > r.nextIndex[m.From] {
			r.nextIndex[m.From] = r.matchIndex[m.From] + 1
		}
		if r.maybeAdvanceCommit() {
			// Immediately notify followers of the newly committed index.
			r.bcastAppend()
			return
		}
		// If the follower still lags behind (e.g., due to MaxEntriesPerMsg),
		// send the next batch immediately.
		if r.nextIndex[m.From] <= r.log.lastIndex() {
			r.sendAppend(m.From)
		}
		return
	}

	// Fast conflict backoff (Raft section 5.3).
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

	// Guard against stale/reordered rejections pushing nextIndex backward past
	// confirmed matchIndex or forward past current nextIndex.
	if newNext < r.nextIndex[m.From] {
		r.nextIndex[m.From] = newNext
		r.sendAppend(m.From)
	} else if r.nextIndex[m.From] > minNext {
		r.nextIndex[m.From]--
		r.sendAppend(m.From)
	}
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
	next := r.nextIndex[to]
	if next < 1 {
		next = 1
	}
	prevIdx := next - 1
	prevTerm, err := r.log.term(prevIdx)
	if err != nil {
		return
	}
	ents, err := r.log.entriesFrom(next, r.maxEntriesPerMsg)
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
	})
}

// maybeAdvanceCommit checks whether a quorum has replicated an entry from the
// current term at an index greater than commitIndex (Raft section 5.4.2).
// Returns true if commitIndex increased.
func (r *raftCore) maybeAdvanceCommit() bool {
	matches := make([]uint64, 0, len(r.peers))
	for _, peer := range r.peers {
		matches = append(matches, r.matchIndex[peer])
	}
	slices.Sort(matches)
	// The (len(peers) - quorum)-th element in sorted ascending order is the
	// largest index replicated on at least quorum nodes.
	n := matches[len(matches)-r.quorum()]
	if n > r.log.committed && r.log.mustTerm(n) == r.term {
		r.log.committed = n
		return true
	}
	return false
}
