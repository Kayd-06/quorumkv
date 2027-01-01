package raft

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"testing"
	"time"
)

func TestConfigValidation(t *testing.T) {
	st := NewMemoryStorage()
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name: "valid 3-node config",
			cfg: Config{
				ID:            1,
				Peers:         []NodeID{1, 2, 3},
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       st,
			},
			wantErr: false,
		},
		{
			name: "zero ID",
			cfg: Config{
				ID:            0,
				Peers:         []NodeID{1, 2, 3},
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       st,
			},
			wantErr: true,
		},
		{
			name: "empty peers",
			cfg: Config{
				ID:            1,
				Peers:         nil,
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       st,
			},
			wantErr: true,
		},
		{
			name: "ID not in peers",
			cfg: Config{
				ID:            4,
				Peers:         []NodeID{1, 2, 3},
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       st,
			},
			wantErr: true,
		},
		{
			name: "duplicate peer ID",
			cfg: Config{
				ID:            1,
				Peers:         []NodeID{1, 2, 2},
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       st,
			},
			wantErr: true,
		},
		{
			name: "heartbeat >= election",
			cfg: Config{
				ID:            1,
				Peers:         []NodeID{1, 2, 3},
				ElectionTick:  5,
				HeartbeatTick: 5,
				Storage:       st,
			},
			wantErr: true,
		},
		{
			name: "nil storage",
			cfg: Config{
				ID:            1,
				Peers:         []NodeID{1, 2, 3},
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       nil,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewRawNode(tc.cfg)
			if (err != nil) != tc.wantErr {
				t.Fatalf("NewRawNode() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestMemoryStorage(t *testing.T) {
	ms := NewMemoryStorage()
	if err := ms.SetPersistentState(PersistentState{Term: 3, Vote: 2}); err != nil {
		t.Fatalf("SetPersistentState: %v", err)
	}
	st, err := ms.InitialState()
	if err != nil || st.Term != 3 || st.Vote != 2 {
		t.Fatalf("InitialState = %+v, %v", st, err)
	}

	if err := ms.Append([]Entry{
		{Index: 1, Term: 1, Data: []byte("a")},
		{Index: 2, Term: 1, Data: []byte("b")},
		{Index: 3, Term: 2, Data: []byte("c")},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	last, _ := ms.LastIndex()
	if last != 3 {
		t.Fatalf("LastIndex = %d, want 3", last)
	}

	// Overwrite from index 2 onward (conflict truncation).
	if err := ms.Append([]Entry{
		{Index: 2, Term: 3, Data: []byte("b2")},
	}); err != nil {
		t.Fatalf("Append overwrite: %v", err)
	}
	last, _ = ms.LastIndex()
	if last != 2 {
		t.Fatalf("LastIndex after truncation = %d, want 2", last)
	}
	term2, err := ms.Term(2)
	if err != nil || term2 != 3 {
		t.Fatalf("Term(2) = %d, %v; want 3", term2, err)
	}
	if _, err := ms.Term(3); !errors.Is(err, ErrOutOfBounds) {
		t.Fatalf("Term(3) err = %v, want ErrOutOfBounds", err)
	}
}

func TestSingleNodeElectionAndPropose(t *testing.T) {
	st := NewMemoryStorage()
	rn, err := NewRawNode(Config{
		ID:            1,
		Peers:         []NodeID{1},
		ElectionTick:  5,
		HeartbeatTick: 1,
		PreVote:       true,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatalf("NewRawNode: %v", err)
	}

	for range 20 {
		rn.Tick()
		if rn.Status().Role == RoleLeader {
			break
		}
	}
	if rn.Status().Role != RoleLeader {
		t.Fatalf("single node did not become leader: %+v", rn.Status())
	}

	// Drain initial election Ready (includes leader no-op).
	rd := rn.Ready()
	if err := st.Append(rd.Entries); err != nil {
		t.Fatal(err)
	}
	rn.Advance(rd)

	if err := rn.Propose([]byte("set k=v")); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	rd = rn.Ready()
	if len(rd.CommittedEntries) != 1 || !bytes.Equal(rd.CommittedEntries[0].Data, []byte("set k=v")) {
		t.Fatalf("unexpected committed entries: %+v", rd.CommittedEntries)
	}
	rn.Advance(rd)
}

func TestRequestVoteLogUpToDate(t *testing.T) {
	tests := []struct {
		name        string
		voterLog    []Entry
		voterTerm   uint64
		voterVote   NodeID
		candTerm    uint64
		candLogTerm uint64
		candLogIdx  uint64
		wantGrant   bool
	}{
		{
			name:        "higher lastLogTerm wins despite shorter log",
			voterLog:    []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}},
			voterTerm:   2,
			candTerm:    2,
			candLogTerm: 2,
			candLogIdx:  1,
			wantGrant:   true,
		},
		{
			name:        "lower lastLogTerm rejected despite longer log",
			voterLog:    []Entry{{Index: 1, Term: 2}},
			voterTerm:   2,
			candTerm:    3,
			candLogTerm: 1,
			candLogIdx:  10,
			wantGrant:   false,
		},
		{
			name:        "equal lastLogTerm longer log wins",
			voterLog:    []Entry{{Index: 1, Term: 2}},
			voterTerm:   2,
			candTerm:    3,
			candLogTerm: 2,
			candLogIdx:  2,
			wantGrant:   true,
		},
		{
			name:        "equal lastLogTerm shorter log rejected",
			voterLog:    []Entry{{Index: 1, Term: 2}, {Index: 2, Term: 2}},
			voterTerm:   2,
			candTerm:    3,
			candLogTerm: 2,
			candLogIdx:  1,
			wantGrant:   false,
		},
		{
			name:        "already voted for different candidate in same term",
			voterLog:    []Entry{{Index: 1, Term: 1}},
			voterTerm:   2,
			voterVote:   3,
			candTerm:    2,
			candLogTerm: 2,
			candLogIdx:  5,
			wantGrant:   false,
		},
		{
			name:        "stale candidate term rejected",
			voterLog:    nil,
			voterTerm:   5,
			candTerm:    4,
			candLogTerm: 4,
			candLogIdx:  10,
			wantGrant:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewMemoryStorage()
			_ = st.SetPersistentState(PersistentState{Term: tc.voterTerm, Vote: tc.voterVote})
			_ = st.Append(tc.voterLog)
			rn, err := NewRawNode(Config{
				ID:            1,
				Peers:         []NodeID{1, 2, 3},
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       st,
				Rand:          rand.New(rand.NewSource(1)),
			})
			if err != nil {
				t.Fatal(err)
			}
			rn.Step(Message{
				Type:     MsgRequestVote,
				From:     2,
				To:       1,
				Term:     tc.candTerm,
				LogTerm:  tc.candLogTerm,
				LogIndex: tc.candLogIdx,
			})
			rd := rn.Ready()
			if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgRequestVoteResp {
				t.Fatalf("expected 1 RequestVoteResp, got %+v", rd.Messages)
			}
			if rd.Messages[0].Granted != tc.wantGrant {
				t.Fatalf("Granted = %v, want %v", rd.Messages[0].Granted, tc.wantGrant)
			}
		})
	}
}

func TestPreVotePreventsDisruption(t *testing.T) {
	// Node 1 is a follower with an active leader (Node 2) at term 5.
	st := NewMemoryStorage()
	_ = st.SetPersistentState(PersistentState{Term: 5, Vote: 2})
	rn, err := NewRawNode(Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 1,
		PreVote:       true,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Receive a heartbeat from leader 2 so node 1 knows a leader is alive.
	rn.Step(Message{Type: MsgAppendEntries, From: 2, To: 1, Term: 5})
	rn.Advance(rn.Ready())

	// Partitioned node 3 sends a PreVote with a higher prospective term (term 99).
	rn.Step(Message{
		Type:     MsgPreVote,
		From:     3,
		To:       1,
		Term:     99,
		LogTerm:  5,
		LogIndex: 10,
	})
	rd := rn.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgPreVoteResp {
		t.Fatalf("expected PreVoteResp, got %+v", rd.Messages)
	}
	if rd.Messages[0].Granted {
		t.Fatalf("PreVote should be rejected while active leader exists")
	}
	if rn.Status().Term != 5 {
		t.Fatalf("PreVote must not bump receiver term: got %d, want 5", rn.Status().Term)
	}
}

func TestFastConflictBackoff(t *testing.T) {
	tests := []struct {
		name              string
		followerLog       []Entry
		prevIdx           uint64
		prevTerm          uint64
		wantConflictTerm  uint64
		wantConflictIndex uint64
	}{
		{
			name:              "follower log too short",
			followerLog:       []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}},
			prevIdx:           5,
			prevTerm:          2,
			wantConflictTerm:  0,
			wantConflictIndex: 3,
		},
		{
			name: "conflicting term jumps to first index of that term",
			followerLog: []Entry{
				{Index: 1, Term: 1},
				{Index: 2, Term: 2},
				{Index: 3, Term: 2},
				{Index: 4, Term: 2},
			},
			prevIdx:           4,
			prevTerm:          3,
			wantConflictTerm:  2,
			wantConflictIndex: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewMemoryStorage()
			_ = st.Append(tc.followerLog)
			rn, err := NewRawNode(Config{
				ID:            1,
				Peers:         []NodeID{1, 2, 3},
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       st,
				Rand:          rand.New(rand.NewSource(1)),
			})
			if err != nil {
				t.Fatal(err)
			}
			rn.Step(Message{
				Type:     MsgAppendEntries,
				From:     2,
				To:       1,
				Term:     4,
				LogIndex: tc.prevIdx,
				LogTerm:  tc.prevTerm,
			})
			rd := rn.Ready()
			if len(rd.Messages) != 1 {
				t.Fatalf("expected 1 response, got %d", len(rd.Messages))
			}
			resp := rd.Messages[0]
			if resp.Success {
				t.Fatalf("expected Success=false")
			}
			if resp.ConflictTerm != tc.wantConflictTerm || resp.ConflictIndex != tc.wantConflictIndex {
				t.Fatalf("got (ConflictTerm=%d, ConflictIndex=%d), want (%d, %d)",
					resp.ConflictTerm, resp.ConflictIndex, tc.wantConflictTerm, tc.wantConflictIndex)
			}
		})
	}
}

func TestStaleAppendEntriesDoesNotTruncateMatchingLog(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.SetPersistentState(PersistentState{Term: 2})
	_ = st.Append([]Entry{
		{Index: 1, Term: 2, Data: []byte("one")},
		{Index: 2, Term: 2, Data: []byte("two")},
		{Index: 3, Term: 2, Data: []byte("three")},
	})
	rn, err := NewRawNode(Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 1,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Reordered AppendEntries carrying only entry 1.
	rn.Step(Message{
		Type:     MsgAppendEntries,
		From:     2,
		To:       1,
		Term:     2,
		LogIndex: 0,
		LogTerm:  0,
		Entries:  []Entry{{Index: 1, Term: 2, Data: []byte("one")}},
	})
	rn.Advance(rn.Ready())

	if rn.Status().LastIndex != 3 {
		t.Fatalf("stale AppendEntries truncated matching log: LastIndex = %d, want 3", rn.Status().LastIndex)
	}
}

func TestCommitRestrictedToCurrentTerm(t *testing.T) {
	// Raft Figure 8 / section 5.4.2: a leader in term 3 must NOT commit an
	// entry from term 2 solely because a majority holds it; it may only commit
	// once a term-3 entry is replicated to a majority.
	st := NewMemoryStorage()
	_ = st.SetPersistentState(PersistentState{Term: 3, Vote: 1})
	_ = st.Append([]Entry{
		{Index: 1, Term: 1, Data: []byte("a")},
		{Index: 2, Term: 2, Data: []byte("b")},
	})
	rn, err := NewRawNode(Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 1,
		PreVote:       false,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Force node 1 to become leader in term 4 (appends noop at index 3, term 4).
	rn.raft.becomeCandidate()
	rn.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: 4, Granted: true})
	if rn.Status().Role != RoleLeader {
		t.Fatalf("expected RoleLeader, got %v", rn.Status().Role)
	}
	rd := rn.Ready()
	if err := st.Append(rd.Entries); err != nil {
		t.Fatal(err)
	}
	rn.Advance(rd)

	// Follower 2 acknowledges only up to index 2 (which is from term 2, NOT term 4).
	rn.Step(Message{
		Type:       MsgAppendEntriesResp,
		From:       2,
		To:         1,
		Term:       4,
		Success:    true,
		MatchIndex: 2,
	})
	if rn.Status().CommitIndex != 0 {
		t.Fatalf("leader committed previous-term entry directly: CommitIndex = %d, want 0", rn.Status().CommitIndex)
	}

	// Once follower 2 acknowledges index 3 (current term 4), commitIndex advances to 3.
	rn.Step(Message{
		Type:       MsgAppendEntriesResp,
		From:       2,
		To:         1,
		Term:       4,
		Success:    true,
		MatchIndex: 3,
	})
	if rn.Status().CommitIndex != 3 {
		t.Fatalf("expected CommitIndex = 3 after current-term quorum, got %d", rn.Status().CommitIndex)
	}
}

type noopTransport struct{}

func (noopTransport) Send([]Message) {}

func TestNodeApplyChannel(t *testing.T) {
	st := NewMemoryStorage()
	n, err := StartNode(Config{
		ID:            1,
		Peers:         []NodeID{1},
		ElectionTick:  3,
		HeartbeatTick: 1,
		PreVote:       true,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(7)),
	}, noopTransport{})
	if err != nil {
		t.Fatalf("StartNode: %v", err)
	}
	defer n.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Drive ticks until leader.
	for range 30 {
		n.Tick()
		st, err := n.Status(ctx)
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if st.Role == RoleLeader {
			break
		}
		time.Sleep(time.Millisecond)
	}

	if err := n.Propose(ctx, []byte("hello-raft")); err != nil {
		t.Fatalf("Propose: %v", err)
	}

	select {
	case msg := <-n.ApplyCh():
		if !msg.CommandValid || !bytes.Equal(msg.Command, []byte("hello-raft")) {
			t.Fatalf("unexpected ApplyMsg: %+v", msg)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for ApplyCh")
	}
}

func TestLeaderSendsInstallSnapshotWhenCompacted(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.SetHardState(HardState{Term: 2, Vote: 1, Commit: 5})
	_ = st.Append([]Entry{
		{Index: 1, Term: 1, Data: []byte("a")},
		{Index: 2, Term: 1, Data: []byte("b")},
		{Index: 3, Term: 2, Data: []byte("c")},
		{Index: 4, Term: 2, Data: []byte("d")},
		{Index: 5, Term: 2, Data: []byte("e")},
	})
	snap := Snapshot{
		Metadata: SnapshotMetadata{
			Index:     4,
			Term:      2,
			ConfState: ConfState{Voters: []NodeID{1, 2, 3}},
		},
		Data: []byte("snap-at-4"),
	}
	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if err := st.Compact(4); err != nil {
		t.Fatal(err)
	}

	rn, err := NewRawNode(Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 1,
		PreVote:       false,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Make node 1 leader in term 3.
	rn.raft.becomeCandidate()
	rn.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: 3, Granted: true})
	rd := rn.Ready()
	if err := st.Save(rd.HardState, rd.Entries); err != nil {
		t.Fatal(err)
	}
	rn.Advance(rd)

	// Follower 3 has an empty log (ConflictIndex=1 < FirstIndex=5).
	rn.Step(Message{
		Type:          MsgAppendEntriesResp,
		From:          3,
		To:            1,
		Term:          3,
		Success:       false,
		ConflictTerm:  0,
		ConflictIndex: 1,
	})
	rd = rn.Ready()
	foundSnap := false
	for _, m := range rd.Messages {
		if m.To == 3 && m.Type == MsgInstallSnapshot {
			foundSnap = true
			if m.Snapshot == nil || m.Snapshot.Metadata.Index != 4 || !bytes.Equal(m.Snapshot.Data, []byte("snap-at-4")) {
				t.Fatalf("unexpected snapshot in MsgInstallSnapshot: %+v", m.Snapshot)
			}
		}
	}
	if !foundSnap {
		t.Fatalf("expected leader to send MsgInstallSnapshot to lagging follower 3, got %+v", rd.Messages)
	}
}

func TestFollowerHandlesInstallSnapshotAndStaleAppend(t *testing.T) {
	st := NewMemoryStorage()
	rn, err := NewRawNode(Config{
		ID:            2,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 1,
		Storage:       st,
		Rand:          rand.New(rand.NewSource(2)),
	})
	if err != nil {
		t.Fatal(err)
	}

	snap := Snapshot{
		Metadata: SnapshotMetadata{
			Index:     10,
			Term:      3,
			ConfState: ConfState{Voters: []NodeID{1, 2, 3}},
		},
		Data: []byte("state-10"),
	}
	rn.Step(Message{
		Type:     MsgInstallSnapshot,
		From:     1,
		To:       2,
		Term:     3,
		Snapshot: &snap,
	})

	rd := rn.Ready()
	if rd.Snapshot.IsEmpty() || rd.Snapshot.Metadata.Index != 10 {
		t.Fatalf("expected Ready.Snapshot at index 10, got %+v", rd.Snapshot)
	}
	if err := st.ApplySnapshot(rd.Snapshot); err != nil {
		t.Fatal(err)
	}
	if err := st.Save(rd.HardState, rd.Entries); err != nil {
		t.Fatal(err)
	}
	rn.Advance(rd)

	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgInstallSnapshotResp || !rd.Messages[0].Success || rd.Messages[0].MatchIndex != 10 {
		t.Fatalf("unexpected InstallSnapshotResp: %+v", rd.Messages)
	}

	// Now send a delayed/stale AppendEntries with PrevLogIndex=5 (< compacted index 10).
	rn.Step(Message{
		Type:         MsgAppendEntries,
		From:         1,
		To:           2,
		Term:         3,
		LogIndex:     5,
		LogTerm:      2,
		LeaderCommit: 10,
	})
	rd = rn.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgAppendEntriesResp || !rd.Messages[0].Success || rd.Messages[0].MatchIndex != 10 {
		t.Fatalf("expected stale AppendEntries after compaction to ack MatchIndex=10, got %+v", rd.Messages)
	}
	rn.Advance(rd)
}
