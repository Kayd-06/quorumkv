package raft

import "fmt"

// ProgressState represents the leader's replication mode for a follower or learner.
type ProgressState uint8

const (
	// StateProbe sends at most one AppendEntries RPC at a time until the
	// follower confirms its matching log index.
	StateProbe ProgressState = iota
	// StateReplicate optimistically pipelines AppendEntries RPCs up to the
	// bounded Inflights window (count and bytes).
	StateReplicate
	// StateSnapshot pauses AppendEntries while an InstallSnapshot RPC is in flight.
	StateSnapshot
)

// String returns a human-readable progress state name.
func (s ProgressState) String() string {
	switch s {
	case StateProbe:
		return "Probe"
	case StateReplicate:
		return "Replicate"
	case StateSnapshot:
		return "Snapshot"
	default:
		return fmt.Sprintf("ProgressState(%d)", s)
	}
}

type inflight struct {
	index uint64
	bytes uint64
}

// Inflights is a bounded ring buffer tracking in-flight AppendEntries batches
// per follower by both message count and total payload bytes.
type Inflights struct {
	start    int
	count    int
	bytes    uint64
	size     int
	maxBytes uint64
	buffer   []inflight
}

// NewInflights creates an Inflights window bounded by size messages and
// maxBytes total payload bytes (0 disables the byte limit).
func NewInflights(size int, maxBytes uint64) *Inflights {
	if size <= 0 {
		size = 1
	}
	return &Inflights{
		size:     size,
		maxBytes: maxBytes,
	}
}

// Add records an in-flight AppendEntries whose last entry has index and whose
// entries occupy bytes.
func (in *Inflights) Add(index, bytes uint64) {
	if in.Full() {
		panic("raft: cannot add into a full Inflights buffer")
	}
	next := in.start + in.count
	if next >= in.size {
		next -= in.size
	}
	if next >= len(in.buffer) {
		in.grow()
	}
	in.buffer[next] = inflight{index: index, bytes: bytes}
	in.count++
	in.bytes += bytes
}

func (in *Inflights) grow() {
	newSize := len(in.buffer) * 2
	if newSize == 0 {
		newSize = 1
	}
	if newSize > in.size {
		newSize = in.size
	}
	newBuf := make([]inflight, newSize)
	copy(newBuf, in.buffer)
	in.buffer = newBuf
}

// FreeLE frees all in-flight entries with index <= to.
func (in *Inflights) FreeLE(to uint64) {
	if in.count == 0 || to < in.buffer[in.start].index {
		return
	}
	idx := in.start
	var freed int
	var freedBytes uint64
	for freed = 0; freed < in.count; freed++ {
		if to < in.buffer[idx].index {
			break
		}
		freedBytes += in.buffer[idx].bytes
		idx++
		if idx >= in.size {
			idx -= in.size
		}
	}
	in.count -= freed
	if freedBytes >= in.bytes {
		in.bytes = 0
	} else {
		in.bytes -= freedBytes
	}
	in.start = idx
	if in.count == 0 {
		in.start = 0
		in.bytes = 0
	}
}

// Full reports whether the inflight window has reached its count or byte cap.
// An empty window is never full so a single oversized entry cannot stall progress.
func (in *Inflights) Full() bool {
	if in.count == 0 {
		return false
	}
	return in.count >= in.size || (in.maxBytes > 0 && in.bytes >= in.maxBytes)
}

// Count returns the number of currently in-flight AppendEntries messages.
func (in *Inflights) Count() int { return in.count }

// Bytes returns the total payload bytes currently in flight.
func (in *Inflights) Bytes() uint64 { return in.bytes }

// Reset clears all tracked in-flight messages.
func (in *Inflights) Reset() {
	in.start = 0
	in.count = 0
	in.bytes = 0
}

// Progress tracks a single follower's replication state from the leader's view.
type Progress struct {
	Match           uint64
	Next            uint64
	State           ProgressState
	PendingSnapshot uint64
	ProbeSent       bool
	Inflights       *Inflights
}

// NewProgress initializes a follower's progress in StateProbe starting at next.
func NewProgress(next uint64, maxInflightMsgs int, maxInflightBytes uint64) *Progress {
	if next < 1 {
		next = 1
	}
	return &Progress{
		Next:      next,
		State:     StateProbe,
		Inflights: NewInflights(maxInflightMsgs, maxInflightBytes),
	}
}

// BecomeProbe transitions to StateProbe and clears inflights.
func (p *Progress) BecomeProbe() {
	if p.State == StateSnapshot {
		pending := p.PendingSnapshot
		p.resetState(StateProbe)
		p.Next = max(p.Match+1, pending+1)
	} else {
		p.resetState(StateProbe)
		p.Next = p.Match + 1
	}
}

// BecomeReplicate transitions to StateReplicate starting at Match+1.
func (p *Progress) BecomeReplicate() {
	p.resetState(StateReplicate)
	p.Next = p.Match + 1
}

// BecomeSnapshot transitions to StateSnapshot and pauses appends until the
// snapshot at snapshoti completes or times out.
func (p *Progress) BecomeSnapshot(snapshoti uint64) {
	p.resetState(StateSnapshot)
	p.PendingSnapshot = snapshoti
}

func (p *Progress) resetState(state ProgressState) {
	p.ProbeSent = false
	p.PendingSnapshot = 0
	p.State = state
	p.Inflights.Reset()
}

// IsPaused reports whether sending further AppendEntries to this peer is
// currently throttled by probe mode, a full inflight window, or a snapshot.
func (p *Progress) IsPaused() bool {
	switch p.State {
	case StateProbe:
		return p.ProbeSent
	case StateReplicate:
		return p.Inflights.Full()
	case StateSnapshot:
		return true
	default:
		return true
	}
}

// OptimisticUpdate advances Next after sending entries up through n in StateReplicate.
func (p *Progress) OptimisticUpdate(n uint64) {
	if n+1 > p.Next {
		p.Next = n + 1
	}
}

// MaybeUpdate advances Match to n if n > Match and ensures Next >= n+1.
// Returns true if Match advanced.
func (p *Progress) MaybeUpdate(n uint64) bool {
	var updated bool
	if p.Match < n {
		p.Match = n
		updated = true
		p.ProbeSent = false
	}
	if p.Next < n+1 {
		p.Next = n + 1
	}
	return updated
}

// MaybeDecrTo handles a rejected AppendEntries response.
// rejected is the prevLogIndex of the rejected RPC (0 if unknown); matchHint is
// the conflict-derived next index suggested by the leader.
// Returns false if the rejection is stale and should be ignored.
func (p *Progress) MaybeDecrTo(rejected, matchHint uint64) bool {
	if p.State == StateReplicate {
		if rejected != 0 && rejected <= p.Match {
			return false
		}
		next := matchHint
		if rejected != 0 && (next == 0 || next > rejected) {
			next = rejected
		}
		if next <= p.Match {
			next = p.Match + 1
		}
		p.BecomeProbe()
		p.Next = next
		return true
	}

	// StateProbe (or StateSnapshot): ignore stale rejections that don't match
	// the outstanding probe index when rejected is provided.
	if rejected != 0 && p.Next-1 != rejected {
		return false
	}
	next := matchHint
	if next == 0 {
		if p.Next > 1 {
			next = p.Next - 1
		} else {
			next = 1
		}
	}
	if rejected != 0 && next > rejected {
		next = rejected
	}
	if next <= p.Match {
		next = p.Match + 1
	}
	if next < 1 {
		next = 1
	}
	p.Next = next
	p.ProbeSent = false
	return true
}
