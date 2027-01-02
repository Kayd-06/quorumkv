package raft

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestInflightsCountAndWrap(t *testing.T) {
	in := NewInflights(4, 0)
	if in.Full() || in.Count() != 0 || in.Bytes() != 0 {
		t.Fatalf("new inflights not empty: count=%d bytes=%d full=%v", in.Count(), in.Bytes(), in.Full())
	}

	for i := uint64(1); i <= 4; i++ {
		in.Add(i, 100)
	}
	if !in.Full() || in.Count() != 4 || in.Bytes() != 400 {
		t.Fatalf("expected full(4, 400), got count=%d bytes=%d full=%v", in.Count(), in.Bytes(), in.Full())
	}

	// Freeing below lowest index is a no-op.
	in.FreeLE(0)
	if in.Count() != 4 {
		t.Fatalf("FreeLE(0) changed count to %d", in.Count())
	}

	// Partial free and wrap-around.
	in.FreeLE(2)
	if in.Full() || in.Count() != 2 || in.Bytes() != 200 {
		t.Fatalf("after FreeLE(2): count=%d bytes=%d full=%v", in.Count(), in.Bytes(), in.Full())
	}
	in.Add(5, 50)
	in.Add(6, 50)
	if !in.Full() || in.Count() != 4 || in.Bytes() != 300 {
		t.Fatalf("after wrap add: count=%d bytes=%d full=%v", in.Count(), in.Bytes(), in.Full())
	}

	in.FreeLE(6)
	if in.Count() != 0 || in.Bytes() != 0 || in.Full() {
		t.Fatalf("after FreeLE(6): count=%d bytes=%d full=%v", in.Count(), in.Bytes(), in.Full())
	}
}

func TestInflightsByteLimitAndOversizedSingle(t *testing.T) {
	in := NewInflights(16, 250)
	// Empty window is never full even if a single entry exceeds maxBytes.
	in.Add(1, 500)
	if !in.Full() || in.Count() != 1 || in.Bytes() != 500 {
		t.Fatalf("after oversized add: count=%d bytes=%d full=%v", in.Count(), in.Bytes(), in.Full())
	}
	in.FreeLE(1)
	if in.Full() || in.Count() != 0 || in.Bytes() != 0 {
		t.Fatalf("after FreeLE(1): count=%d bytes=%d full=%v", in.Count(), in.Bytes(), in.Full())
	}

	in.Add(2, 100)
	if in.Full() {
		t.Fatal("100 < 250 should not be full")
	}
	in.Add(3, 150)
	if !in.Full() {
		t.Fatal("250 >= 250 should be full")
	}
	in.Reset()
	if in.Full() || in.Count() != 0 || in.Bytes() != 0 {
		t.Fatal("Reset did not clear inflights")
	}
}

func TestProgressStateTransitionsAndRejections(t *testing.T) {
	pr := NewProgress(10, 4, 0)
	if pr.State != StateProbe || pr.Next != 10 || pr.Match != 0 || pr.IsPaused() {
		t.Fatalf("unexpected initial progress: %+v", pr)
	}

	// ProbeSent pauses further probes.
	pr.ProbeSent = true
	if !pr.IsPaused() {
		t.Fatal("StateProbe with ProbeSent should be paused")
	}

	// Stale rejection in StateProbe (rejected != Next-1) is ignored.
	if pr.MaybeDecrTo(5, 3) {
		t.Fatal("stale probe rejection should be ignored")
	}
	if pr.Next != 10 || !pr.ProbeSent {
		t.Fatalf("stale probe rejection mutated progress: %+v", pr)
	}

	// Matching probe rejection rewinds Next and unpauses probe.
	if !pr.MaybeDecrTo(9, 6) {
		t.Fatal("valid probe rejection should be accepted")
	}
	if pr.Next != 6 || pr.ProbeSent {
		t.Fatalf("unexpected progress after probe rejection: %+v", pr)
	}

	// Probe succeeds -> BecomeReplicate.
	if !pr.MaybeUpdate(6) {
		t.Fatal("MaybeUpdate(6) should advance Match")
	}
	pr.BecomeReplicate()
	if pr.State != StateReplicate || pr.Next != 7 || pr.Match != 6 || pr.IsPaused() {
		t.Fatalf("unexpected progress in StateReplicate: %+v", pr)
	}

	// Optimistic pipelining in StateReplicate.
	pr.OptimisticUpdate(10)
	pr.Inflights.Add(10, 100)
	pr.OptimisticUpdate(15)
	pr.Inflights.Add(15, 100)
	if pr.Next != 16 || pr.Inflights.Count() != 2 {
		t.Fatalf("unexpected optimistic state: Next=%d inflights=%d", pr.Next, pr.Inflights.Count())
	}

	// Stale rejection behind Match is ignored in StateReplicate.
	if pr.MaybeDecrTo(5, 4) {
		t.Fatal("stale rejection <= Match should be ignored in StateReplicate")
	}
	if pr.State != StateReplicate || pr.Next != 16 {
		t.Fatalf("stale rejection mutated StateReplicate: %+v", pr)
	}

	// Valid rejection in StateReplicate falls back to StateProbe and clears inflights.
	if !pr.MaybeDecrTo(10, 8) {
		t.Fatal("valid rejection should fall back to StateProbe")
	}
	if pr.State != StateProbe || pr.Next != 8 || pr.Inflights.Count() != 0 {
		t.Fatalf("unexpected state after replicate rejection: %+v count=%d", pr, pr.Inflights.Count())
	}

	// Snapshot state pauses appends and resumes at max(Match+1, PendingSnapshot+1).
	pr.BecomeSnapshot(20)
	if pr.State != StateSnapshot || !pr.IsPaused() || pr.PendingSnapshot != 20 {
		t.Fatalf("unexpected snapshot state: %+v", pr)
	}
	pr.BecomeProbe()
	if pr.State != StateProbe || pr.Next != 21 || pr.PendingSnapshot != 0 || pr.IsPaused() {
		t.Fatalf("unexpected post-snapshot probe state: %+v", pr)
	}
}

func makePipelinedTestLeader(t *testing.T, maxEnt int, maxSize uint64, maxInflight int, maxInflightBytes uint64) *raftCore {
	t.Helper()
	r, err := newRaftCore(Config{
		ID:               1,
		Peers:            []NodeID{1, 2, 3},
		ElectionTick:     10,
		HeartbeatTick:    1,
		MaxEntriesPerMsg: maxEnt,
		MaxSizePerMsg:    maxSize,
		MaxInflightMsgs:  maxInflight,
		MaxInflightBytes: maxInflightBytes,
		Storage:          NewMemoryStorage(),
		Rand:             rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	r.term = 1
	r.becomeLeader()
	r.msgs = nil // clear initial noop probes
	// Move peers 2 and 3 into StateReplicate at noop index 1.
	for _, peer := range []NodeID{2, 3} {
		r.step(Message{
			Type:       MsgAppendEntriesResp,
			From:       peer,
			To:         1,
			Term:       1,
			Success:    true,
			MatchIndex: 1,
		})
	}
	r.msgs = nil
	return r
}

func TestLeaderPipeliningMultipleInflightAndWindowCap(t *testing.T) {
	// MaxEntriesPerMsg=2, MaxInflightMsgs=3 -> leader can pipeline 3 messages
	// (6 entries) to each follower before pausing.
	r := makePipelinedTestLeader(t, 2, 1<<20, 3, 0)

	// Propose 8 entries one by one without delivering any responses yet.
	for i := 0; i < 8; i++ {
		if err := r.propose([]byte("payload")); err != nil {
			t.Fatal(err)
		}
	}

	var to2 []Message
	for _, m := range r.msgs {
		if m.To == 2 && m.Type == MsgAppendEntries && len(m.Entries) > 0 {
			to2 = append(to2, m)
		}
	}
	// First 3 proposals each emit a pipelined AppendEntries (window size 3);
	// remaining proposals wait because Inflights is full.
	if len(to2) != 3 {
		t.Fatalf("expected 3 pipelined AppendEntries to peer 2, got %d", len(to2))
	}
	if !r.progress[2].IsPaused() {
		t.Fatal("peer 2 should be paused with 3/3 inflight messages")
	}
	// Verify non-overlapping optimistic indices.
	for i := 1; i < len(to2); i++ {
		prevEnd := to2[i-1].Entries[len(to2[i-1].Entries)-1].Index
		if to2[i].LogIndex != prevEnd {
			t.Fatalf("pipelined msg %d LogIndex=%d, want %d", i, to2[i].LogIndex, prevEnd)
		}
	}

	// Acking the first pipelined batch frees a slot and triggers more appends.
	r.msgs = nil
	firstEnd := to2[0].Entries[len(to2[0].Entries)-1].Index
	r.step(Message{
		Type:       MsgAppendEntriesResp,
		From:       2,
		To:         1,
		Term:       1,
		Success:    true,
		MatchIndex: firstEnd,
	})
	sentAfterAck := 0
	for _, m := range r.msgs {
		if m.To == 2 && m.Type == MsgAppendEntries && len(m.Entries) > 0 {
			sentAfterAck++
		}
	}
	if sentAfterAck == 0 {
		t.Fatal("expected leader to send next pipelined batch after freeing inflight slot")
	}
}

func TestLeaderMaxSizePerMsgAndOversizedEntry(t *testing.T) {
	// MaxSizePerMsg=100 bytes; each entry is 60 bytes + 24 header = 84 bytes,
	// so at most 1 entry fits per AppendEntries.
	r := makePipelinedTestLeader(t, 64, 100, 16, 0)
	datas := [][]byte{
		bytes.Repeat([]byte("a"), 60),
		bytes.Repeat([]byte("b"), 60),
		bytes.Repeat([]byte("c"), 60),
		bytes.Repeat([]byte("d"), 200), // oversized > MaxSizePerMsg, must still send!
	}
	if _, _, err := r.proposeBatch(datas); err != nil {
		t.Fatal(err)
	}

	var to2 []Message
	for _, m := range r.msgs {
		if m.To == 2 && m.Type == MsgAppendEntries && len(m.Entries) > 0 {
			to2 = append(to2, m)
		}
	}
	if len(to2) != 4 {
		t.Fatalf("expected 4 size-bounded pipelined messages to peer 2, got %d", len(to2))
	}
	for i, m := range to2 {
		if len(m.Entries) != 1 {
			t.Fatalf("msg %d had %d entries, want 1", i, len(m.Entries))
		}
	}
}

func TestLeaderSnapshotPausesAppendsAndResumesOnRespOrTimeout(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.ApplySnapshot(Snapshot{
		Metadata: SnapshotMetadata{
			Index:     10,
			Term:      1,
			ConfState: ConfState{Voters: []NodeID{1, 2, 3}},
		},
		Data: []byte("snap"),
	})
	r, err := newRaftCore(Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  5,
		HeartbeatTick: 1,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	r.term = 1
	r.becomeLeader()
	r.msgs = nil

	// Force peer 2 behind snapshot boundary and unpause its probe.
	r.progress[2].Next = 5
	r.progress[2].ProbeSent = false
	r.sendAppend(2)
	if r.progress[2].State != StateSnapshot || !r.progress[2].IsPaused() {
		t.Fatalf("expected peer 2 in StateSnapshot, got %+v", r.progress[2])
	}

	// Further proposals must not send AppendEntries to peer 2 while in StateSnapshot.
	r.msgs = nil
	_ = r.propose([]byte("x"))
	for _, m := range r.msgs {
		if m.To == 2 {
			t.Fatalf("unexpected message %v to peer 2 while in StateSnapshot", m.Type)
		}
	}

	// Tick until snapshot timeout elapses -> peer 2 falls back to StateProbe.
	for i := 0; i < r.electionTick; i++ {
		r.tick()
	}
	if r.progress[2].State != StateProbe {
		t.Fatalf("expected peer 2 to return to StateProbe after snapshot timeout, got %v", r.progress[2].State)
	}
}

func TestLeaderReorderedAckAndDroppedFirstPipelinedAppend(t *testing.T) {
	r := makePipelinedTestLeader(t, 1, 1<<20, 8, 0)
	// Propose 3 entries -> 3 pipelined AppendEntries (indices 2, 3, 4).
	for _, v := range []string{"v2", "v3", "v4"} {
		if err := r.propose([]byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if r.progress[2].Next != 5 || r.progress[2].Inflights.Count() != 3 {
		t.Fatalf("unexpected pipelined state: Next=%d inflights=%d", r.progress[2].Next, r.progress[2].Inflights.Count())
	}

	// Simulate entry 2 dropped; follower rejects entry 3 (LogIndex=2, ConflictIndex=2).
	r.msgs = nil
	r.step(Message{
		Type:          MsgAppendEntriesResp,
		From:          2,
		To:            1,
		Term:          1,
		Success:       false,
		LogIndex:      2,
		ConflictIndex: 2,
	})
	if r.progress[2].State != StateProbe || r.progress[2].Next != 2 || r.progress[2].Inflights.Count() != 0 {
		t.Fatalf("expected fallback to StateProbe at Next=2, got %+v inflights=%d", r.progress[2], r.progress[2].Inflights.Count())
	}
	// A stale out-of-order rejection for LogIndex=3 arrives while probing Next=2 (LogIndex=1): must be ignored.
	r.msgs = nil
	r.step(Message{
		Type:          MsgAppendEntriesResp,
		From:          2,
		To:            1,
		Term:          1,
		Success:       false,
		LogIndex:      3,
		ConflictIndex: 2,
	})
	if len(r.msgs) != 0 {
		t.Fatalf("stale probe rejection triggered %d messages", len(r.msgs))
	}

	// Probe succeeds at index 2 -> returns to StateReplicate and pipelines 3 and 4.
	r.step(Message{
		Type:       MsgAppendEntriesResp,
		From:       2,
		To:         1,
		Term:       1,
		Success:    true,
		MatchIndex: 2,
	})
	if r.progress[2].State != StateReplicate || r.progress[2].Match != 2 || r.progress[2].Next != 5 {
		t.Fatalf("expected StateReplicate pipelined to 5, got %+v", r.progress[2])
	}
}
