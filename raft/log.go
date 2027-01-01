package raft

import "fmt"

// raftLog manages the union of persisted Storage entries and in-memory
// unstable entries not yet flushed to Storage.
type raftLog struct {
	storage Storage

	// unstable holds entries starting at unstableOffset that have not yet been
	// persisted to storage (or that overwrite storage entries starting at
	// unstableOffset).
	unstableOffset uint64
	unstable       []Entry

	committed uint64
	applied   uint64
}

func newRaftLog(storage Storage) (*raftLog, error) {
	lastIdx, err := storage.LastIndex()
	if err != nil {
		return nil, err
	}
	return &raftLog{
		storage:        storage,
		unstableOffset: lastIdx + 1,
		committed:      0,
		applied:        0,
	}, nil
}

func (l *raftLog) lastIndex() uint64 {
	if len(l.unstable) > 0 {
		return l.unstableOffset + uint64(len(l.unstable)) - 1
	}
	if l.unstableOffset == 0 {
		return 0
	}
	return l.unstableOffset - 1
}

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error reading lastTerm at %d: %v", l.lastIndex(), err))
	}
	return t
}

func (l *raftLog) term(i uint64) (uint64, error) {
	if i == 0 {
		return 0, nil
	}
	if i > l.lastIndex() {
		return 0, ErrOutOfBounds
	}
	if i >= l.unstableOffset {
		return l.unstable[i-l.unstableOffset].Term, nil
	}
	return l.storage.Term(i)
}

func (l *raftLog) mustTerm(i uint64) uint64 {
	t, err := l.term(i)
	if err != nil {
		panic(fmt.Sprintf("raft: term(%d) failed: %v", i, err))
	}
	return t
}

// matchTerm reports whether the log has an entry at index i with term t.
func (l *raftLog) matchTerm(i, t uint64) bool {
	got, err := l.term(i)
	if err != nil {
		return false
	}
	return got == t
}

// isUpToDate reports whether a candidate's log (lastTerm, lastIndex) is at least
// as up-to-date as this log (Raft section 5.4.1).
func (l *raftLog) isUpToDate(lastTerm, lastIndex uint64) bool {
	myTerm := l.lastTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= l.lastIndex()
}

// appendEntries appends entries to the unstable buffer, truncating any
// conflicting suffix. Returns the new last index.
func (l *raftLog) appendEntries(entries ...Entry) uint64 {
	if len(entries) == 0 {
		return l.lastIndex()
	}
	after := entries[0].Index
	switch {
	case after == l.unstableOffset+uint64(len(l.unstable)):
		for _, e := range entries {
			l.unstable = append(l.unstable, e.Clone())
		}
	case after <= l.unstableOffset:
		// Overwrites previously persisted (or earlier unstable) entries.
		l.unstableOffset = after
		l.unstable = make([]Entry, len(entries))
		for i, e := range entries {
			l.unstable[i] = e.Clone()
		}
	default:
		// Truncate unstable suffix and append.
		keep := after - l.unstableOffset
		next := make([]Entry, keep+uint64(len(entries)))
		copy(next, l.unstable[:keep])
		for i, e := range entries {
			next[keep+uint64(i)] = e.Clone()
		}
		l.unstable = next
	}
	return l.lastIndex()
}

// findConflict returns the index of the first entry in entries that conflicts
// with or extends the existing log. Returns 0 if all entries already match.
func (l *raftLog) findConflict(entries []Entry) uint64 {
	for _, e := range entries {
		if !l.matchTerm(e.Index, e.Term) {
			return e.Index
		}
	}
	return 0
}

// slice returns entries in the half-open range [lo, hi).
func (l *raftLog) slice(lo, hi uint64) ([]Entry, error) {
	if lo >= hi {
		return nil, nil
	}
	if hi > l.lastIndex()+1 {
		return nil, ErrOutOfBounds
	}
	var out []Entry
	if lo < l.unstableOffset {
		storedHi := hi
		if storedHi > l.unstableOffset {
			storedHi = l.unstableOffset
		}
		stored, err := l.storage.Entries(lo, storedHi)
		if err != nil {
			return nil, err
		}
		out = append(out, stored...)
	}
	if hi > l.unstableOffset {
		uLo := lo
		if uLo < l.unstableOffset {
			uLo = l.unstableOffset
		}
		for i := uLo; i < hi; i++ {
			out = append(out, l.unstable[i-l.unstableOffset].Clone())
		}
	}
	return out, nil
}

// entriesFrom returns up to maxCount entries starting at index lo.
func (l *raftLog) entriesFrom(lo uint64, maxCount int) ([]Entry, error) {
	last := l.lastIndex()
	if lo > last {
		return nil, nil
	}
	hi := last + 1
	if maxCount > 0 && hi-lo > uint64(maxCount) {
		hi = lo + uint64(maxCount)
	}
	return l.slice(lo, hi)
}

// unstableEntries returns a deep copy of all entries not yet persisted.
func (l *raftLog) unstableEntries() []Entry {
	if len(l.unstable) == 0 {
		return nil
	}
	out := make([]Entry, len(l.unstable))
	for i, e := range l.unstable {
		out[i] = e.Clone()
	}
	return out
}

// stableTo marks entries up to (index, term) as persisted to Storage.
func (l *raftLog) stableTo(index, term uint64) {
	if len(l.unstable) == 0 {
		return
	}
	if index < l.unstableOffset {
		return
	}
	lastUnstable := l.unstableOffset + uint64(len(l.unstable)) - 1
	if index > lastUnstable {
		return
	}
	if l.unstable[index-l.unstableOffset].Term != term {
		return
	}
	drop := index - l.unstableOffset + 1
	l.unstableOffset = index + 1
	if drop >= uint64(len(l.unstable)) {
		l.unstable = nil
	} else {
		rest := make([]Entry, uint64(len(l.unstable))-drop)
		copy(rest, l.unstable[drop:])
		l.unstable = rest
	}
}

// nextCommittedEntries returns entries in (applied, committed] ready to apply.
func (l *raftLog) nextCommittedEntries() []Entry {
	if l.committed <= l.applied {
		return nil
	}
	ents, err := l.slice(l.applied+1, l.committed+1)
	if err != nil {
		panic(fmt.Sprintf("raft: failed to slice committed entries (%d, %d]: %v", l.applied, l.committed, err))
	}
	return ents
}

// hasNextCommittedEntries reports whether there are committed entries not yet applied.
func (l *raftLog) hasNextCommittedEntries() bool {
	return l.committed > l.applied
}

// appliedTo advances the applied watermark to index.
func (l *raftLog) appliedTo(index uint64) {
	if index == 0 {
		return
	}
	if index < l.applied || index > l.committed {
		panic(fmt.Sprintf("raft: applied(%d) out of range [applied=%d, committed=%d]", index, l.applied, l.committed))
	}
	l.applied = index
}

// findFirstIndexOfTerm returns the smallest index >= 1 whose entry has term t,
// searching backwards from startIdx (where log[startIdx].Term == t).
func (l *raftLog) findFirstIndexOfTerm(startIdx, t uint64) uint64 {
	idx := startIdx
	for idx > 1 {
		prevTerm, err := l.term(idx - 1)
		if err != nil || prevTerm != t {
			break
		}
		idx--
	}
	return idx
}

// findLastIndexOfTerm returns the largest index in the log with term t, or 0 if none.
func (l *raftLog) findLastIndexOfTerm(t uint64) uint64 {
	for idx := l.lastIndex(); idx >= 1; idx-- {
		et, err := l.term(idx)
		if err != nil {
			break
		}
		if et == t {
			return idx
		}
		if et < t {
			// Terms are monotonically non-decreasing in a valid Raft log.
			break
		}
	}
	return 0
}
