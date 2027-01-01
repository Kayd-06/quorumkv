package raft

import (
	"fmt"
	"sync"
)

// Storage is the pluggable persistence interface for Raft's durable state and log.
// Implementations must be safe to read after a simulated crash/restart.
type Storage interface {
	// InitialState returns the persisted term and vote.
	InitialState() (PersistentState, error)
	// SetPersistentState durably saves the current term and vote.
	SetPersistentState(st PersistentState) error
	// Entries returns a slice of log entries in the half-open range [lo, hi).
	Entries(lo, hi uint64) ([]Entry, error)
	// Term returns the term of the entry at index i.
	Term(i uint64) (uint64, error)
	// FirstIndex returns the index of the first available entry (1 for an empty log).
	FirstIndex() (uint64, error)
	// LastIndex returns the index of the last available entry (0 for an empty log).
	LastIndex() (uint64, error)
	// Append persists entries to the log, truncating any conflicting suffix if
	// entries[0].Index <= LastIndex().
	Append(entries []Entry) error
}

// MemoryStorage is an in-memory Storage implementation suitable for testing
// and deterministic simulation. It is safe for concurrent use.
type MemoryStorage struct {
	mu    sync.RWMutex
	state PersistentState
	// ents[0] is a dummy entry with Index == offset (0 initially) and Term == 0.
	ents []Entry
}

// NewMemoryStorage creates an empty MemoryStorage initialized at index 0, term 0.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		ents: []Entry{{Index: 0, Term: 0}},
	}
}

// InitialState implements Storage.
func (ms *MemoryStorage) InitialState() (PersistentState, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.state, nil
}

// SetPersistentState implements Storage.
func (ms *MemoryStorage) SetPersistentState(st PersistentState) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.state = st
	return nil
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
	if len(entries) == 0 {
		return nil
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()

	first := ms.ents[0].Index + 1
	last := ms.ents[0].Index + uint64(len(ms.ents)) - 1
	inFirst := entries[0].Index
	inLast := entries[len(entries)-1].Index

	// Verify contiguity of incoming entries.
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
		// Truncate conflicting suffix and append.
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

// AllEntries returns a deep copy of all stored entries starting from index 1.
// Useful for invariant verification in tests and simulation.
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
