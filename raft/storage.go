package raft

import (
	"fmt"
	"sync"
)

// Storage is the pluggable persistence interface for Raft's durable state, log,
// and snapshots. Implementations must be safe to reload after a crash/restart.
type Storage interface {
	// InitialState returns the persisted HardState (Term, Vote, Commit).
	InitialState() (HardState, error)
	// SetHardState durably saves the current HardState.
	SetHardState(st HardState) error
	// Save durably persists HardState (if non-empty) and log entries in a single
	// batched write/sync operation.
	Save(st HardState, entries []Entry) error
	// Entries returns a slice of log entries in the half-open range [lo, hi).
	Entries(lo, hi uint64) ([]Entry, error)
	// Term returns the term of the entry at index i.
	Term(i uint64) (uint64, error)
	// FirstIndex returns the index of the first available entry (snapIndex + 1).
	FirstIndex() (uint64, error)
	// LastIndex returns the index of the last available entry (snapIndex if log is empty).
	LastIndex() (uint64, error)
	// Append persists entries to the log, truncating any conflicting suffix if
	// entries[0].Index <= LastIndex().
	Append(entries []Entry) error
	// Snapshot returns the most recently persisted Snapshot (empty if none).
	Snapshot() (Snapshot, error)
	// SaveSnapshot persists a local snapshot taken at an applied index without
	// discarding log entries after snap.Metadata.Index.
	SaveSnapshot(snap Snapshot) error
	// ApplySnapshot persists an incoming snapshot from a leader and resets the
	// log base to snap.Metadata.Index (discarding obsolete log entries).
	ApplySnapshot(snap Snapshot) error
	// Compact discards log entries strictly before compactIndex, keeping
	// compactIndex as the anchor entry for PrevLogTerm lookups.
	Compact(compactIndex uint64) error
}

// SnapshotMetaStorage is an optional interface that Storage implementations may
// implement to return snapshot metadata without copying the snapshot payload.
type SnapshotMetaStorage interface {
	SnapshotMetadata() (SnapshotMetadata, error)
}

// MemoryStorage is an in-memory Storage implementation suitable for unit tests
// and deterministic simulation. It is safe for concurrent use.
type MemoryStorage struct {
	mu       sync.RWMutex
	state    HardState
	snapshot Snapshot
	// ents[0] is a dummy anchor entry with Index == snapshot.Metadata.Index and
	// Term == snapshot.Metadata.Term.
	ents []Entry
}

// NewMemoryStorage creates an empty MemoryStorage initialized at index 0, term 0.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		ents: []Entry{{Index: 0, Term: 0}},
	}
}

// Clone returns a deep copy of MemoryStorage (useful for simulated-disk durability).
func (ms *MemoryStorage) Clone() *MemoryStorage {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	ents := make([]Entry, len(ms.ents))
	for i, e := range ms.ents {
		ents[i] = e.Clone()
	}
	return &MemoryStorage{
		state:    ms.state,
		snapshot: ms.snapshot.Clone(),
		ents:     ents,
	}
}

// InitialState implements Storage.
func (ms *MemoryStorage) InitialState() (HardState, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.state, nil
}

// SetHardState implements Storage.
func (ms *MemoryStorage) SetHardState(st HardState) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.state = st
	return nil
}

// SetPersistentState is a convenience helper setting Term and Vote while
// preserving Commit.
func (ms *MemoryStorage) SetPersistentState(st PersistentState) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.state.Term = st.Term
	ms.state.Vote = st.Vote
	return nil
}

// Save implements Storage.
func (ms *MemoryStorage) Save(st HardState, entries []Entry) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if !st.IsEmpty() {
		ms.state = st
	}
	return ms.appendLocked(entries)
}

// FirstIndex implements Storage.
func (ms *MemoryStorage) FirstIndex() (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.ents[0].Index + 1, nil
}

// LastIndex implements Storage.
func (ms *MemoryStorage) LastIndex() (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.ents[0].Index + uint64(len(ms.ents)) - 1, nil
}

// Term implements Storage.
func (ms *MemoryStorage) Term(i uint64) (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	offset := ms.ents[0].Index
	if i < offset {
		return 0, ErrCompacted
	}
	if i-offset >= uint64(len(ms.ents)) {
		return 0, ErrOutOfBounds
	}
	return ms.ents[i-offset].Term, nil
}

// Entries implements Storage.
func (ms *MemoryStorage) Entries(lo, hi uint64) ([]Entry, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	offset := ms.ents[0].Index
	if lo <= offset {
		return nil, ErrCompacted
	}
	last := offset + uint64(len(ms.ents)) - 1
	if hi > last+1 {
		return nil, ErrOutOfBounds
	}
	if lo >= hi {
		return nil, nil
	}
	n := hi - lo
	out := make([]Entry, n)
	for i := uint64(0); i < n; i++ {
		out[i] = ms.ents[lo-offset+i].Clone()
	}
	return out, nil
}

// Append implements Storage.
func (ms *MemoryStorage) Append(entries []Entry) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return ms.appendLocked(entries)
}

func (ms *MemoryStorage) appendLocked(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	first := ms.ents[0].Index + 1
	last := ms.ents[0].Index + uint64(len(ms.ents)) - 1
	inFirst := entries[0].Index
	inLast := entries[len(entries)-1].Index

	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("raft: non-contiguous entries at %d and %d", entries[i-1].Index, entries[i].Index)
		}
	}

	if inLast < first {
		return nil
	}
	if inFirst < first {
		entries = entries[first-inFirst:]
		inFirst = entries[0].Index
	}

	offset := inFirst - ms.ents[0].Index
	switch {
	case offset < uint64(len(ms.ents)):
		ms.ents = append([]Entry(nil), ms.ents[:offset]...)
		for _, e := range entries {
			ms.ents = append(ms.ents, e.Clone())
		}
	case offset == uint64(len(ms.ents)):
		for _, e := range entries {
			ms.ents = append(ms.ents, e.Clone())
		}
	default:
		return fmt.Errorf("raft: missing log entries [last: %d, append at: %d]", last, inFirst)
	}
	return nil
}

// Snapshot implements Storage.
func (ms *MemoryStorage) Snapshot() (Snapshot, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.snapshot.Clone(), nil
}

// SnapshotMetadata implements SnapshotMetaStorage without copying snapshot Data.
func (ms *MemoryStorage) SnapshotMetadata() (SnapshotMetadata, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return SnapshotMetadata{
		Index:     ms.snapshot.Metadata.Index,
		Term:      ms.snapshot.Metadata.Term,
		ConfState: ms.snapshot.Metadata.ConfState.Clone(),
	}, nil
}

// SaveSnapshot implements Storage.
func (ms *MemoryStorage) SaveSnapshot(snap Snapshot) error {
	if snap.IsEmpty() {
		return nil
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if snap.Metadata.Index <= ms.snapshot.Metadata.Index {
		return ErrSnapOutOfDate
	}
	ms.snapshot = snap.Clone()
	return nil
}

// ApplySnapshot implements Storage.
func (ms *MemoryStorage) ApplySnapshot(snap Snapshot) error {
	if snap.IsEmpty() {
		return nil
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if snap.Metadata.Index <= ms.ents[0].Index {
		return ErrSnapOutOfDate
	}
	ms.snapshot = snap.Clone()
	ms.ents = []Entry{{Index: snap.Metadata.Index, Term: snap.Metadata.Term}}
	if ms.state.Commit < snap.Metadata.Index {
		ms.state.Commit = snap.Metadata.Index
	}
	return nil
}

// Compact implements Storage.
func (ms *MemoryStorage) Compact(compactIndex uint64) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	offset := ms.ents[0].Index
	if compactIndex <= offset {
		return ErrCompacted
	}
	last := offset + uint64(len(ms.ents)) - 1
	if compactIndex > last {
		return fmt.Errorf("raft: compact %d is out of bound lastindex(%d)", compactIndex, last)
	}
	i := compactIndex - offset
	ents := make([]Entry, 1, uint64(len(ms.ents))-i)
	ents[0] = Entry{Index: ms.ents[i].Index, Term: ms.ents[i].Term}
	ents = append(ents, ms.ents[i+1:]...)
	ms.ents = ents
	return nil
}

// AllEntries returns a deep copy of all currently retained (non-compacted)
// entries starting from FirstIndex().
func (ms *MemoryStorage) AllEntries() []Entry {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	if len(ms.ents) <= 1 {
		return nil
	}
	out := make([]Entry, len(ms.ents)-1)
	for i := 1; i < len(ms.ents); i++ {
		out[i-1] = ms.ents[i].Clone()
	}
	return out
}
