package raft

import (
	"sync/atomic"
	"testing"
)

type countingSnapStorage struct {
	*MemoryStorage
	fullSnapCalls atomic.Int64
	metaSnapCalls atomic.Int64
}

func (s *countingSnapStorage) Snapshot() (Snapshot, error) {
	s.fullSnapCalls.Add(1)
	return s.MemoryStorage.Snapshot()
}

func (s *countingSnapStorage) SnapshotMetadata() (SnapshotMetadata, error) {
	s.metaSnapCalls.Add(1)
	return s.MemoryStorage.SnapshotMetadata()
}

func TestHotPathsUseSnapshotMetadataWithoutCopyingPayload(t *testing.T) {
	st := &countingSnapStorage{MemoryStorage: NewMemoryStorage()}
	snap := Snapshot{
		Metadata: SnapshotMetadata{
			Index: 10,
			Term:  1,
			ConfState: ConfState{
				Voters: []NodeID{1, 2, 3},
			},
		},
		Data: make([]byte, 1<<20),
	}
	if err := st.ApplySnapshot(snap); err != nil {
		t.Fatal(err)
	}
	rn, err := NewRawNode(Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 1,
		Storage:       st,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Reset counters after initial startup.
	st.fullSnapCalls.Store(0)
	st.metaSnapCalls.Store(0)

	// Hot paths: Status() and handleAppendEntries() must not deep-copy Snapshot.Data.
	status := rn.Status()
	if status.SnapshotIndex != 10 || status.SnapshotTerm != 1 {
		t.Fatalf("unexpected status snapshot meta: idx=%d term=%d", status.SnapshotIndex, status.SnapshotTerm)
	}
	rn.Step(Message{
		Type:         MsgAppendEntries,
		From:         2,
		To:           1,
		Term:         1,
		LogIndex:     10,
		LogTerm:      1,
		LeaderCommit: 10,
	})
	if got := st.fullSnapCalls.Load(); got != 0 {
		t.Fatalf("expected 0 full Snapshot() payload copies on Status/AppendEntries, got %d", got)
	}
	if got := st.metaSnapCalls.Load(); got == 0 {
		t.Fatalf("expected SnapshotMetadata() to be called")
	}
}
