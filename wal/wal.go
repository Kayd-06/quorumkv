package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/Kayd-06/quorumkv/raft"
)

const defaultSegmentSize = 64 * 1024 * 1024 // 64 MiB

// Options configures a WAL-backed Store.
//
// Durability semantics:
//   - Sync == true (default): Save, Append, SetHardState, SaveSnapshot,
//     ApplySnapshot, and Compact do not return until the underlying file (and
//     parent directory on rotation/rename) has been fsync'd to stable storage.
//     This satisfies Raft Figure 2 crash durability.
//   - GroupCommit == true (default when Sync == true): concurrent writers
//     arriving while an fsync is in flight are coalesced into the next single
//     write + fsync cycle. Every caller still waits until its own batch is
//     fsync'd before returning, so group commit improves throughput under
//     concurrency without relaxing durability.
//   - Sync == false: writes go to the OS page cache without fsync. Useful for
//     benchmarking or simulated-disk experiments; unsynced writes may be lost
//     on power loss or crash.
type Options struct {
	SegmentSize int64
	Sync        bool
	GroupCommit bool
}

// DefaultOptions returns production-safe durable WAL options.
func DefaultOptions() Options {
	return Options{
		SegmentSize: defaultSegmentSize,
		Sync:        true,
		GroupCommit: true,
	}
}

// Stats exposes runtime counters for observability and benchmarks.
type Stats struct {
	BytesWritten       int64
	FsyncCount         int64
	BatchesCommitted   int64
	Rotations          int64
	TruncatedTailBytes int64
	SegmentsDeleted    int64
}

type segmentMeta struct {
	seq      uint64
	path     string
	maxIndex uint64 // Largest log Entry.Index written to this segment (0 if none)
}

type commitReq struct {
	buf      []byte
	maxIndex uint64
	done     chan error
}

// Store implements raft.Storage on disk using segmented CRC32C-framed WAL
// files and atomic snapshot files. It is safe for concurrent use.
type Store struct {
	dir     string
	walDir  string
	snapDir string
	opts    Options

	// mu protects in-memory state, log slice, snapshot, and segment metadata.
	mu       sync.RWMutex
	closed   bool
	state    raft.HardState
	snapshot raft.Snapshot
	// ents[0] is the dummy anchor {Index: baseIdx, Term: baseTerm}.
	ents []raft.Entry

	// Disk state (written under diskMu or by the group-commit worker).
	diskMu    sync.Mutex
	segments  []segmentMeta
	active    *os.File
	activeSeq uint64
	activeLen int64
	stats     Stats

	// Group commit batching queue (used when opts.Sync && opts.GroupCommit).
	gcMu     sync.Mutex
	gcCond   *sync.Cond
	gcQueue  []*commitReq
	gcClosed bool
	gcDone   chan struct{}
}

// Open opens or initializes a durable WAL Store rooted at dir.
//
// On recovery:
//   - Any torn/partial tail record at the end of the final segment is
//     truncated back to the last valid record boundary and fsync'd.
//   - Any CRC32C mismatch, invalid framing, or truncation in a non-final
//     segment returns ErrCorrupted and refuses to start.
func Open(dir string, opts Options) (*Store, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = defaultSegmentSize
	}
	walDir := filepath.Join(dir, "wal")
	snapDir := filepath.Join(dir, "snap")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: mkdir wal: %w", err)
	}
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: mkdir snap: %w", err)
	}

	s := &Store{
		dir:     dir,
		walDir:  walDir,
		snapDir: snapDir,
		opts:    opts,
		ents:    []raft.Entry{{Index: 0, Term: 0}},
	}

	if err := s.recover(); err != nil {
		return nil, err
	}

	if opts.Sync && opts.GroupCommit {
		s.gcCond = sync.NewCond(&s.gcMu)
		s.gcDone = make(chan struct{})
		go s.groupCommitLoop()
	}

	return s, nil
}

// Close flushes pending group-commit batches and closes the active segment file.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	if s.gcDone != nil {
		s.gcMu.Lock()
		s.gcClosed = true
		s.gcCond.Signal()
		s.gcMu.Unlock()
		<-s.gcDone
	}

	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	if s.active != nil {
		err := s.active.Close()
		s.active = nil
		return err
	}
	return nil
}

// SegmentCount returns the number of WAL segment files currently on disk.
func (s *Store) SegmentCount() int {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	return len(s.segments)
}

// Stats returns a snapshot of WAL runtime statistics.
func (s *Store) Stats() Stats {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	return s.stats
}

func (s *Store) recover() error {
	// 1. Load latest snapshot first.
	snap, err := loadLatestSnapshot(s.snapDir)
	if err != nil {
		return err
	}
	if !snap.IsEmpty() {
		s.snapshot = snap
		s.ents = []raft.Entry{{Index: snap.Metadata.Index, Term: snap.Metadata.Term}}
		s.state.Commit = snap.Metadata.Index
	}

	// 2. Discover existing WAL segments in ascending sequence order.
	entries, err := os.ReadDir(s.walDir)
	if err != nil {
		return err
	}
	var segs []segmentMeta
	for _, de := range entries {
		name := de.Name()
		if !strings.HasSuffix(name, ".wal") {
			continue
		}
		var seq uint64
		if _, err := fmt.Sscanf(name, "%016d.wal", &seq); err != nil {
			return fmt.Errorf("%w: unexpected wal filename %q", ErrCorrupted, name)
		}
		segs = append(segs, segmentMeta{
			seq:  seq,
			path: filepath.Join(s.walDir, name),
		})
	}
	slices.SortFunc(segs, func(a, b segmentMeta) int {
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	})

	if len(segs) == 0 {
		return s.openNewSegmentLocked(1)
	}

	// 3. Replay every segment.
	for i := range segs {
		isLast := i == len(segs)-1
		validOff, maxIdx, truncBytes, err := s.replaySegment(segs[i].path, isLast)
		if err != nil {
			return err
		}
		segs[i].maxIndex = maxIdx
		s.stats.TruncatedTailBytes += truncBytes
		if isLast {
			f, err := os.OpenFile(segs[i].path, os.O_RDWR, 0o600)
			if err != nil {
				return err
			}
			if truncBytes > 0 {
				if err := f.Truncate(validOff); err != nil {
					_ = f.Close()
					return err
				}
				if s.opts.Sync {
					if err := f.Sync(); err != nil {
						_ = f.Close()
						return err
					}
				}
			}
			if _, err := f.Seek(validOff, io.SeekStart); err != nil {
				_ = f.Close()
				return err
			}
			s.active = f
			s.activeSeq = segs[i].seq
			s.activeLen = validOff
		}
	}
	s.segments = segs
	return nil
}

func (s *Store) replaySegment(path string, isLast bool) (validOff int64, maxIdx uint64, truncBytes int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, 0, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return 0, 0, 0, err
	}
	fileSize := info.Size()

	r := bufio.NewReaderSize(f, 64*1024)
	for {
		rec, n, rerr := ReadNextRecord(r)
		if rerr == io.EOF {
			return validOff, maxIdx, 0, nil
		}
		if errors.Is(rerr, ErrTruncated) {
			if isLast {
				return validOff, maxIdx, fileSize - validOff, nil
			}
			return 0, 0, 0, fmt.Errorf("%w: truncated non-final segment %s at offset %d", ErrCorrupted, filepath.Base(path), validOff)
		}
		if rerr != nil {
			return 0, 0, 0, fmt.Errorf("%w: segment %s at offset %d: %v", ErrCorrupted, filepath.Base(path), validOff, rerr)
		}

		validOff += int64(n)
		switch rec.Type {
		case RecHardState:
			s.state = rec.HardState
		case RecEntry:
			if rec.Entry.Index > maxIdx {
				maxIdx = rec.Entry.Index
			}
			s.applyReplayedEntry(rec.Entry)
		case RecCompact:
			if rec.CompactIndex > s.ents[0].Index {
				s.applyReplayedCompact(rec.CompactIndex, rec.CompactTerm)
			}
		}
	}
}

func (s *Store) applyReplayedEntry(e raft.Entry) {
	first := s.ents[0].Index + 1
	if e.Index < first {
		return
	}
	offset := e.Index - s.ents[0].Index
	switch {
	case offset < uint64(len(s.ents)):
		s.ents = append(s.ents[:offset], e)
	case offset == uint64(len(s.ents)):
		s.ents = append(s.ents, e)
	default:
		// Gap during replay can only happen if a snapshot was taken after an
		// entry was compacted; ignore entries beyond a gap only if corrupted.
		// Keep strict contiguity: normal WAL writes are always contiguous.
		return
	}
}

func (s *Store) applyReplayedCompact(compactIdx, compactTerm uint64) {
	offset := s.ents[0].Index
	if compactIdx <= offset {
		return
	}
	last := offset + uint64(len(s.ents)) - 1
	if compactIdx > last {
		s.ents = []raft.Entry{{Index: compactIdx, Term: compactTerm}}
		return
	}
	i := compactIdx - offset
	ents := make([]raft.Entry, 1, uint64(len(s.ents))-i)
	ents[0] = raft.Entry{Index: compactIdx, Term: compactTerm}
	ents = append(ents, s.ents[i+1:]...)
	s.ents = ents
}

func (s *Store) openNewSegmentLocked(seq uint64) error {
	path := filepath.Join(s.walDir, fmt.Sprintf("%016d.wal", seq))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("wal: create segment %s: %w", path, err)
	}
	if s.opts.Sync {
		if err := syncDir(s.walDir); err != nil {
			_ = f.Close()
			return fmt.Errorf("wal: sync wal dir: %w", err)
		}
	}
	s.active = f
	s.activeSeq = seq
	s.activeLen = 0
	s.segments = append(s.segments, segmentMeta{seq: seq, path: path})
	return nil
}

func (s *Store) writeBatch(buf []byte, maxIndex uint64) error {
	if len(buf) == 0 {
		return nil
	}
	if s.gcDone != nil {
		req := &commitReq{
			buf:      buf,
			maxIndex: maxIndex,
			done:     make(chan error, 1),
		}
		s.gcMu.Lock()
		if s.gcClosed {
			s.gcMu.Unlock()
			return errors.New("wal: store closed")
		}
		s.gcQueue = append(s.gcQueue, req)
		s.gcCond.Signal()
		s.gcMu.Unlock()
		return <-req.done
	}

	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	return s.flushBufLocked(buf, maxIndex)
}

func (s *Store) groupCommitLoop() {
	defer close(s.gcDone)
	for {
		s.gcMu.Lock()
		for len(s.gcQueue) == 0 && !s.gcClosed {
			s.gcCond.Wait()
		}
		if len(s.gcQueue) == 0 && s.gcClosed {
			s.gcMu.Unlock()
			return
		}
		batch := s.gcQueue
		s.gcQueue = nil
		s.gcMu.Unlock()

		// Coalesce all queued requests into a single contiguous write + single fsync.
		totalLen := 0
		var maxIdx uint64
		for _, req := range batch {
			totalLen += len(req.buf)
			if req.maxIndex > maxIdx {
				maxIdx = req.maxIndex
			}
		}
		combined := make([]byte, 0, totalLen)
		for _, req := range batch {
			combined = append(combined, req.buf...)
		}

		s.diskMu.Lock()
		err := s.flushBufLocked(combined, maxIdx)
		s.diskMu.Unlock()

		for _, req := range batch {
			req.done <- err
		}
	}
}

func (s *Store) flushBufLocked(buf []byte, maxIndex uint64) error {
	if s.active == nil {
		return errors.New("wal: store closed")
	}

	// Rotate segment if adding this batch would exceed SegmentSize (when non-empty).
	if s.activeLen > 0 && s.activeLen+int64(len(buf)) > s.opts.SegmentSize {
		if s.opts.Sync {
			if err := s.active.Sync(); err != nil {
				return fmt.Errorf("wal: sync before rotate: %w", err)
			}
			s.stats.FsyncCount++
		}
		if err := s.active.Close(); err != nil {
			return fmt.Errorf("wal: close before rotate: %w", err)
		}
		s.active = nil
		if err := s.openNewSegmentLocked(s.activeSeq + 1); err != nil {
			return err
		}
		s.stats.Rotations++
	}

	if _, err := s.active.Write(buf); err != nil {
		return fmt.Errorf("wal: write: %w", err)
	}
	if s.opts.Sync {
		if err := s.active.Sync(); err != nil {
			return fmt.Errorf("wal: fsync: %w", err)
		}
		s.stats.FsyncCount++
	}

	s.activeLen += int64(len(buf))
	s.stats.BytesWritten += int64(len(buf))
	s.stats.BatchesCommitted++
	if len(s.segments) > 0 && maxIndex > s.segments[len(s.segments)-1].maxIndex {
		s.segments[len(s.segments)-1].maxIndex = maxIndex
	}
	return nil
}

// InitialState implements raft.Storage.
func (s *Store) InitialState() (raft.HardState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state, nil
}

// SetHardState implements raft.Storage.
func (s *Store) SetHardState(st raft.HardState) error {
	return s.Save(st, nil)
}

// Append implements raft.Storage.
func (s *Store) Append(entries []raft.Entry) error {
	return s.Save(raft.HardState{}, entries)
}

// Save implements raft.Storage, persisting HardState and entries in one batch.
func (s *Store) Save(st raft.HardState, entries []raft.Entry) error {
	if st.IsEmpty() && len(entries) == 0 {
		return nil
	}

	// Validate contiguity before writing to disk.
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("wal: non-contiguous entries at %d and %d", entries[i-1].Index, entries[i].Index)
		}
	}

	var buf []byte
	var err error
	if !st.IsEmpty() {
		buf, err = EncodeRecord(buf, Record{Type: RecHardState, HardState: st})
		if err != nil {
			return err
		}
	}
	var maxIdx uint64
	for _, e := range entries {
		buf, err = EncodeRecord(buf, Record{Type: RecEntry, Entry: e})
		if err != nil {
			return err
		}
		if e.Index > maxIdx {
			maxIdx = e.Index
		}
	}

	if err := s.writeBatch(buf, maxIdx); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !st.IsEmpty() {
		s.state = st
	}
	if len(entries) > 0 {
		return s.appendMemLocked(entries)
	}
	return nil
}

func (s *Store) appendMemLocked(entries []raft.Entry) error {
	first := s.ents[0].Index + 1
	last := s.ents[0].Index + uint64(len(s.ents)) - 1
	inFirst := entries[0].Index
	inLast := entries[len(entries)-1].Index

	if inLast < first {
		return nil
	}
	if inFirst < first {
		entries = entries[first-inFirst:]
		inFirst = entries[0].Index
	}

	offset := inFirst - s.ents[0].Index
	switch {
	case offset < uint64(len(s.ents)):
		s.ents = append([]raft.Entry(nil), s.ents[:offset]...)
		for _, e := range entries {
			s.ents = append(s.ents, e.Clone())
		}
	case offset == uint64(len(s.ents)):
		for _, e := range entries {
			s.ents = append(s.ents, e.Clone())
		}
	default:
		return fmt.Errorf("wal: missing log entries [last: %d, append at: %d]", last, inFirst)
	}
	return nil
}

// FirstIndex implements raft.Storage.
func (s *Store) FirstIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ents[0].Index + 1, nil
}

// LastIndex implements raft.Storage.
func (s *Store) LastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ents[0].Index + uint64(len(s.ents)) - 1, nil
}

// Term implements raft.Storage.
func (s *Store) Term(i uint64) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	offset := s.ents[0].Index
	if i < offset {
		return 0, raft.ErrCompacted
	}
	if i-offset >= uint64(len(s.ents)) {
		return 0, raft.ErrOutOfBounds
	}
	return s.ents[i-offset].Term, nil
}

// Entries implements raft.Storage.
func (s *Store) Entries(lo, hi uint64) ([]raft.Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	offset := s.ents[0].Index
	if lo <= offset {
		return nil, raft.ErrCompacted
	}
	last := offset + uint64(len(s.ents)) - 1
	if hi > last+1 {
		return nil, raft.ErrOutOfBounds
	}
	if lo >= hi {
		return nil, nil
	}
	n := hi - lo
	out := make([]raft.Entry, n)
	for i := uint64(0); i < n; i++ {
		out[i] = s.ents[lo-offset+i].Clone()
	}
	return out, nil
}

// Snapshot implements raft.Storage.
func (s *Store) Snapshot() (raft.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot.Clone(), nil
}

// SnapshotMetadata implements raft.SnapshotMetaStorage without copying the
// snapshot payload bytes.
func (s *Store) SnapshotMetadata() (raft.SnapshotMetadata, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return raft.SnapshotMetadata{
		Index:     s.snapshot.Metadata.Index,
		Term:      s.snapshot.Metadata.Term,
		ConfState: s.snapshot.Metadata.ConfState.Clone(),
	}, nil
}

// SaveSnapshot implements raft.Storage, atomically persisting a local snapshot.
func (s *Store) SaveSnapshot(snap raft.Snapshot) error {
	if snap.IsEmpty() {
		return nil
	}
	s.mu.RLock()
	curIdx := s.snapshot.Metadata.Index
	s.mu.RUnlock()
	if snap.Metadata.Index <= curIdx {
		return raft.ErrSnapOutOfDate
	}
	if err := writeSnapshotAtomic(s.snapDir, snap, s.opts.Sync); err != nil {
		return err
	}
	s.mu.Lock()
	if snap.Metadata.Index > s.snapshot.Metadata.Index {
		s.snapshot = snap.Clone()
	}
	s.mu.Unlock()
	return nil
}

// ApplySnapshot implements raft.Storage, atomically persisting an incoming
// snapshot, advancing the compaction anchor, and deleting obsolete WAL segments.
func (s *Store) ApplySnapshot(snap raft.Snapshot) error {
	if snap.IsEmpty() {
		return nil
	}
	s.mu.RLock()
	curBase := s.ents[0].Index
	curState := s.state
	s.mu.RUnlock()

	if snap.Metadata.Index <= curBase {
		return raft.ErrSnapOutOfDate
	}

	if err := writeSnapshotAtomic(s.snapDir, snap, s.opts.Sync); err != nil {
		return err
	}

	if curState.Commit < snap.Metadata.Index {
		curState.Commit = snap.Metadata.Index
	}

	// Persist current HardState + Compact anchor in the active segment before
	// deleting any obsolete closed segments.
	var buf []byte
	var err error
	buf, err = EncodeRecord(buf, Record{Type: RecHardState, HardState: curState})
	if err != nil {
		return err
	}
	buf, err = EncodeRecord(buf, Record{
		Type:         RecCompact,
		CompactIndex: snap.Metadata.Index,
		CompactTerm:  snap.Metadata.Term,
	})
	if err != nil {
		return err
	}
	if err := s.writeBatch(buf, 0); err != nil {
		return err
	}

	s.mu.Lock()
	s.snapshot = snap.Clone()
	s.ents = []raft.Entry{{Index: snap.Metadata.Index, Term: snap.Metadata.Term}}
	if s.state.Commit < snap.Metadata.Index {
		s.state.Commit = snap.Metadata.Index
	}
	s.mu.Unlock()

	return s.deleteObsoleteSegments(snap.Metadata.Index)
}

// Compact implements raft.Storage, discarding log entries before compactIndex
// and deleting obsolete closed WAL segments whose entries are all <= compactIndex.
func (s *Store) Compact(compactIndex uint64) error {
	s.mu.RLock()
	offset := s.ents[0].Index
	if compactIndex <= offset {
		s.mu.RUnlock()
		return raft.ErrCompacted
	}
	last := offset + uint64(len(s.ents)) - 1
	if compactIndex > last {
		s.mu.RUnlock()
		return fmt.Errorf("wal: compact %d is out of bound lastindex(%d)", compactIndex, last)
	}
	compactTerm := s.ents[compactIndex-offset].Term
	curState := s.state
	s.mu.RUnlock()

	// Write current HardState + RecCompact to the active segment BEFORE deleting
	// any closed segments so recovery never loses HardState or compaction anchor.
	var buf []byte
	var err error
	if !curState.IsEmpty() {
		buf, err = EncodeRecord(buf, Record{Type: RecHardState, HardState: curState})
		if err != nil {
			return err
		}
	}
	buf, err = EncodeRecord(buf, Record{
		Type:         RecCompact,
		CompactIndex: compactIndex,
		CompactTerm:  compactTerm,
	})
	if err != nil {
		return err
	}
	if err := s.writeBatch(buf, 0); err != nil {
		return err
	}

	s.mu.Lock()
	offset = s.ents[0].Index
	if compactIndex > offset {
		i := compactIndex - offset
		ents := make([]raft.Entry, 1, uint64(len(s.ents))-i)
		ents[0] = raft.Entry{Index: compactIndex, Term: compactTerm}
		ents = append(ents, s.ents[i+1:]...)
		s.ents = ents
	}
	s.mu.Unlock()

	return s.deleteObsoleteSegments(compactIndex)
}

// deleteObsoleteSegments removes all non-active (closed) WAL segments whose
// maximum entry index is <= compactIndex.
func (s *Store) deleteObsoleteSegments(compactIndex uint64) error {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()

	if len(s.segments) <= 1 {
		return nil
	}

	kept := make([]segmentMeta, 0, len(s.segments))
	deleted := false
	for i, seg := range s.segments {
		isActive := i == len(s.segments)-1
		if !isActive && seg.maxIndex <= compactIndex {
			if err := os.Remove(seg.path); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("wal: remove obsolete segment %s: %w", seg.path, err)
			}
			s.stats.SegmentsDeleted++
			deleted = true
			continue
		}
		kept = append(kept, seg)
	}
	s.segments = kept

	if deleted && s.opts.Sync {
		if err := syncDir(s.walDir); err != nil {
			return fmt.Errorf("wal: sync dir after segment delete: %w", err)
		}
	}
	return nil
}
