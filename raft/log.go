package raft

import (
	"errors"
	"fmt"
)

// raftLog manages the union of persisted Storage entries, an optional pending
// incoming snapshot, and in-memory unstable entries not yet flushed to Storage.
type raftLog struct {
	storage Storage

	pendingSnapshot *Snapshot

	// unstable holds entries starting at unstableOffset that have not yet been
	// persisted to storage (or that overwrite storage entries starting at
	// unstableOffset).
	unstableOffset uint64
	unstable       []Entry

	committed uint64
	applied   uint64
}

func newRaftLog(storage Storage, hs HardState) (*raftLog, error) {
	firstIdx, err := storage.FirstIndex()
	if err != nil {
		return nil, err
	}
	lastIdx, err := storage.LastIndex()
	if err != nil {
		return nil, err
	}
	baseIdx := firstIdx - 1
	committed := baseIdx
	if hs.Commit > committed {
		if hs.Commit <= lastIdx {
			committed = hs.Commit
		} else {
			committed = lastIdx
		}
	}
	return &raftLog{
		storage:        storage,
		unstableOffset: lastIdx + 1,
		committed:      committed,
		applied:        baseIdx,
	}, nil
}

func (l *raftLog) firstIndex() uint64 {
	if l.pendingSnapshot != nil {
		return l.pendingSnapshot.Metadata.Index + 1
	}
	idx, err := l.storage.FirstIndex()
	if err != nil {
		panic(fmt.Sprintf("raft: storage.FirstIndex() failed: %v", err))
	}
	return idx
}

func (l *raftLog) lastIndex() uint64 {
	if len(l.unstable) > 0 {
		return l.unstableOffset + uint64(len(l.unstable)) - 1
	}
	if l.pendingSnapshot != nil {
		return l.pendingSnapshot.Metadata.Index
	}
	idx, err := l.storage.LastIndex()
	if err != nil {
		panic(fmt.Sprintf("raft: storage.LastIndex() failed: %v", err))
	}
	return idx
}

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error reading lastTerm at %d: %v", l.lastIndex(), err))
	}
	return t
}

func (l *raftLog) term(i uint64) (uint64, error) {
	if i == 0 && l.pendingSnapshot == nil {
		first, err := l.storage.FirstIndex()
		if err == nil && first == 1 {
			return 0, nil
		}
	}
	if l.pendingSnapshot != nil {
		if i == l.pendingSnapshot.Metadata.Index {
			return l.pendingSnapshot.Metadata.Term, nil
		}
		if i < l.pendingSnapshot.Metadata.Index {
			return 0, ErrCompacted
		}
	}
	if i > l.lastIndex() {
		return 0, ErrOutOfBounds
	}
	if i >= l.unstableOffset {
		return l.unstable[i-l.unstableOffset].Term, nil
	}
	return l.storage.Term(i)
}

func (l *raftLog) snapshot() (Snapshot, error) {
	if l.pendingSnapshot != nil {
		return l.pendingSnapshot.Clone(), nil
	}
	return l.storage.Snapshot()
}

func (l *raftLog) snapshotMetadata() (SnapshotMetadata, error) {
	if l.pendingSnapshot != nil {
		return SnapshotMetadata{
			Index:     l.pendingSnapshot.Metadata.Index,
			Term:      l.pendingSnapshot.Metadata.Term,
			ConfState: l.pendingSnapshot.Metadata.ConfState.Clone(),
		}, nil
	}
	if ms, ok := l.storage.(SnapshotMetaStorage); ok {
		return ms.SnapshotMetadata()
	}
	snap, err := l.storage.Snapshot()
	if err != nil {
		return SnapshotMetadata{}, err
	}
	return snap.Metadata, nil
}

// restore stages an incoming snapshot from a leader, discarding unstable entries
// and advancing committed to the snapshot index.
func (l *raftLog) restore(snap Snapshot) {
	cp := snap.Clone()
	l.pendingSnapshot = &cp
	l.unstable = nil
	l.unstableOffset = snap.Metadata.Index + 1
	l.committed = snap.Metadata.Index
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
		l.unstableOffset = after
		l.unstable = make([]Entry, len(entries))
		for i, e := range entries {
			l.unstable[i] = e.Clone()
		}
	default:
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
	if lo < l.firstIndex() {
		return nil, ErrCompacted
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
	if lo < l.firstIndex() {
		return nil, ErrCompacted
	}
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

func entrySize(e Entry) uint64 {
	return uint64(len(e.Data)) + 24
}

// entriesFromLimited returns entries starting at lo bounded by both maxCount
// and maxBytes, always including at least one entry when lo <= lastIndex.
func (l *raftLog) entriesFromLimited(lo uint64, maxCount int, maxBytes uint64) ([]Entry, uint64, error) {
	entries, err := l.entriesFrom(lo, maxCount)
	if err != nil || len(entries) == 0 {
		return entries, 0, err
	}
	var total uint64
	limit := len(entries)
	for i, e := range entries {
		sz := entrySize(e)
		if i > 0 && maxBytes > 0 && total+sz > maxBytes {
			limit = i
			break
		}
		total += sz
	}
	return entries[:limit], total, nil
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

// stableSnapTo clears pendingSnapshot once persisted to Storage.
func (l *raftLog) stableSnapTo(index uint64) {
	if l.pendingSnapshot != nil && l.pendingSnapshot.Metadata.Index == index {
		l.pendingSnapshot = nil
	}
}

// nextCommittedEntries returns entries in (max(applied, snapIdx), committed] ready to apply.
func (l *raftLog) nextCommittedEntries() []Entry {
	start := l.applied + 1
	first := l.firstIndex()
	if start < first {
		start = first
	}
	if l.committed < start {
		return nil
	}
	ents, err := l.slice(start, l.committed+1)
	if err != nil {
		if errors.Is(err, ErrCompacted) {
			return nil
		}
		panic(fmt.Sprintf("raft: failed to slice committed entries [%d, %d]: %v", start, l.committed, err))
	}
	return ents
}

// hasNextCommittedEntries reports whether there are committed entries not yet applied.
func (l *raftLog) hasNextCommittedEntries() bool {
	start := l.applied + 1
	first := l.firstIndex()
	if start < first {
		start = first
	}
	return l.committed >= start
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

// findFirstIndexOfTerm returns the smallest retained index >= firstIndex whose
// entry has term t, searching backwards from startIdx.
func (l *raftLog) findFirstIndexOfTerm(startIdx, t uint64) uint64 {
	first := l.firstIndex()
	idx := startIdx
	for idx > first {
		prevTerm, err := l.term(idx - 1)
		if err != nil || prevTerm != t {
			break
		}
		idx--
	}
	return idx
}

// findLastIndexOfTerm returns the largest retained index in the log with term t, or 0 if none.
func (l *raftLog) findLastIndexOfTerm(t uint64) uint64 {
	first := l.firstIndex()
	for idx := l.lastIndex(); idx >= first; idx-- {
		et, err := l.term(idx)
		if err != nil {
			break
		}
		if et == t {
			return idx
		}
		if et < t {
			break
		}
		if idx == 0 {
			break
		}
	}
	return 0
}
