package raft

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"
)

func TestMaxUncommittedEntriesSizeDropsAndReclaims(t *testing.T) {
	r, err := newRaftCore(Config{
		ID:                        1,
		Peers:                     []NodeID{1, 2, 3},
		ElectionTick:              10,
		HeartbeatTick:             1,
		MaxUncommittedEntriesSize: 100,
		Storage:                   NewMemoryStorage(),
		Rand:                      rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	r.term = 1
	r.becomeLeader()
	// Commit noop at index 1.
	for _, peer := range []NodeID{2, 3} {
		r.step(Message{Type: MsgAppendEntriesResp, From: peer, To: 1, Term: 1, Success: true, MatchIndex: 1})
	}
	r.msgs = nil

	// First entry always succeeds even if larger than MaxUncommittedEntriesSize (when uncommitted == 0).
	big := bytes.Repeat([]byte("a"), 150)
	if err := r.propose(big); err != nil {
		t.Fatalf("first oversized proposal should succeed when uncommitted==0: %v", err)
	}
	if r.status().UncommittedBytes != 150 {
		t.Fatalf("UncommittedBytes = %d, want 150", r.status().UncommittedBytes)
	}

	// Second proposal exceeds limit and must be dropped with ErrProposalDropped.
	if err := r.propose([]byte("x")); !errors.Is(err, ErrProposalDropped) {
		t.Fatalf("second proposal = %v, want ErrProposalDropped", err)
	}

	// ConfChange must NEVER be dropped by MaxUncommittedEntriesSize.
	if _, _, err := r.proposeConfChange(ConfChange{Type: ConfChangeAddLearner, NodeID: 4}); err != nil {
		t.Fatalf("ConfChange should bypass MaxUncommittedEntriesSize, got %v", err)
	}

	// Committing reclaims uncommitted bytes so proposals resume.
	last := r.log.lastIndex()
	r.step(Message{Type: MsgAppendEntriesResp, From: 2, To: 1, Term: 1, Success: true, MatchIndex: last})
	if r.status().UncommittedBytes != 0 {
		t.Fatalf("after commit UncommittedBytes = %d, want 0", r.status().UncommittedBytes)
	}
	if err := r.propose(bytes.Repeat([]byte("b"), 60)); err != nil {
		t.Fatalf("proposal after commit reclaim failed: %v", err)
	}
	if err := r.propose(bytes.Repeat([]byte("c"), 40)); err != nil {
		t.Fatalf("proposal filling exact cap failed: %v", err)
	}
	if err := r.propose([]byte("d")); !errors.Is(err, ErrProposalDropped) {
		t.Fatalf("proposal over exact cap = %v, want ErrProposalDropped", err)
	}
}
