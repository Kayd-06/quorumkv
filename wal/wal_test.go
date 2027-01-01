package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Kayd-06/quorumkv/raft"
)

func TestRecordEncodeDecode(t *testing.T) {
	tests := []struct {
		name string
		rec  Record
	}{
		{
			name: "HardState",
			rec: Record{
				Type:      RecHardState,
				HardState: raft.HardState{Term: 7, Vote: 3, Commit: 42},
			},
		},
		{
			name: "Entry with data",
			rec: Record{
				Type:  RecEntry,
				Entry: raft.Entry{Term: 4, Index: 19, Type: raft.EntryNormal, Data: []byte("set foo=bar")},
			},
		},
		{
			name: "Entry noop empty data",
			rec: Record{
				Type:  RecEntry,
				Entry: raft.Entry{Term: 5, Index: 20, Type: raft.EntryNoop, Data: nil},
			},
		},
		{
			name: "Compact anchor",
			rec: Record{
				Type:         RecCompact,
				CompactIndex: 100,
				CompactTerm:  9,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			buf, err := EncodeRecord(nil, tc.rec)
			if err != nil {
				t.Fatalf("EncodeRecord: %v", err)
			}
			got, n, err := DecodeRecord(buf)
			if err != nil {
				t.Fatalf("DecodeRecord: %v", err)
			}
			if n != len(buf) {
				t.Fatalf("consumed %d bytes, want %d", n, len(buf))
			}
			if got.Type != tc.rec.Type {
				t.Fatalf("Type = %d, want %d", got.Type, tc.rec.Type)
			}
			switch tc.rec.Type {
			case RecHardState:
				if got.HardState != tc.rec.HardState {
					t.Fatalf("HardState = %+v, want %+v", got.HardState, tc.rec.HardState)
				}
			case RecEntry:
				if got.Entry.Term != tc.rec.Entry.Term ||
					got.Entry.Index != tc.rec.Entry.Index ||
					got.Entry.Type != tc.rec.Entry.Type ||
					!bytes.Equal(got.Entry.Data, tc.rec.Entry.Data) {
					t.Fatalf("Entry = %+v, want %+v", got.Entry, tc.rec.Entry)
				}
			case RecCompact:
				if got.CompactIndex != tc.rec.CompactIndex || got.CompactTerm != tc.rec.CompactTerm {
					t.Fatalf("Compact = (%d,%d), want (%d,%d)",
						got.CompactIndex, got.CompactTerm, tc.rec.CompactIndex, tc.rec.CompactTerm)
				}
			}
		})
	}
}

func TestTornWriteRecoveryEveryByteOffset(t *testing.T) {
	// Write 3 valid entries, record the file size after entry 2, then truncate
	// the file at EVERY single byte offset inside entry 3 and verify Open()
	// cleanly truncates the torn tail while preserving entries 1 and 2.
	baseDir := t.TempDir()
	opts := DefaultOptions()
	opts.Sync = false
	opts.GroupCommit = false

	s, err := Open(baseDir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(raft.HardState{Term: 2, Vote: 1, Commit: 2}, []raft.Entry{
		{Index: 1, Term: 1, Data: []byte("first")},
		{Index: 2, Term: 2, Data: []byte("second")},
	}); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(baseDir, "wal", "0000000000000001.wal")
	infoBefore, err := os.Stat(segPath)
	if err != nil {
		t.Fatal(err)
	}
	prefixSize := infoBefore.Size()

	if err := s.Append([]raft.Entry{
		{Index: 3, Term: 2, Data: []byte("third-record-with-payload")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	fullRaw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}

	// Test truncating at every byte offset strictly inside the last record.
	for cut := prefixSize + 1; cut < int64(len(fullRaw)); cut++ {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "wal"), 0o755); err != nil {
			t.Fatal(err)
		}
		dst := filepath.Join(dir, "wal", "0000000000000001.wal")
		if err := os.WriteFile(dst, fullRaw[:cut], 0o600); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(dir, opts)
		if err != nil {
			t.Fatalf("cut=%d (prefix=%d, full=%d): Open failed: %v", cut, prefixSize, len(fullRaw), err)
		}
		lastIdx, _ := reopened.LastIndex()
		if lastIdx != 2 {
			t.Fatalf("cut=%d: LastIndex = %d, want 2", cut, lastIdx)
		}
		hs, _ := reopened.InitialState()
		if hs.Term != 2 || hs.Vote != 1 || hs.Commit != 2 {
			t.Fatalf("cut=%d: HardState = %+v, want {2 1 2}", cut, hs)
		}
		if reopened.Stats().TruncatedTailBytes != cut-prefixSize {
			t.Fatalf("cut=%d: TruncatedTailBytes = %d, want %d", cut, reopened.Stats().TruncatedTailBytes, cut-prefixSize)
		}
		_ = reopened.Close()

		// Confirm the file itself was truncated back to prefixSize on disk.
		stAfter, err := os.Stat(dst)
		if err != nil {
			t.Fatal(err)
		}
		if stAfter.Size() != prefixSize {
			t.Fatalf("cut=%d: file size after recovery = %d, want %d", cut, stAfter.Size(), prefixSize)
		}
	}
}

func TestCRCCorruptionRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.SegmentSize = 256 // Force multiple segments
	opts.Sync = false
	opts.GroupCommit = false

	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 20; i++ {
		if err := s.Append([]raft.Entry{
			{Index: i, Term: 1, Data: []byte(fmt.Sprintf("payload-%03d-padding-data", i))},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. Flip a byte in the middle of segment 1 (non-final segment).
	seg1 := filepath.Join(dir, "wal", "0000000000000001.wal")
	raw1, err := os.ReadFile(seg1)
	if err != nil {
		t.Fatal(err)
	}
	raw1[len(raw1)/2] ^= 0xFF
	if err := os.WriteFile(seg1, raw1, 0o600); err != nil {
		t.Fatal(err)
	}

	_, err = Open(dir, opts)
	if !errors.Is(err, ErrCorrupted) {
		t.Fatalf("expected ErrCorrupted on mid-log CRC flip, got %v", err)
	}
}

func TestMidLogTruncationRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.SegmentSize = 128
	opts.Sync = false
	opts.GroupCommit = false

	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 15; i++ {
		if err := s.Append([]raft.Entry{
			{Index: i, Term: 1, Data: []byte(fmt.Sprintf("entry-%03d-padding", i))},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if s.SegmentCount() < 2 {
		t.Fatalf("expected >= 2 segments, got %d", s.SegmentCount())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Truncate non-final segment 1 by 5 bytes -> must refuse to start.
	seg1 := filepath.Join(dir, "wal", "0000000000000001.wal")
	info, err := os.Stat(seg1)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(seg1, info.Size()-5); err != nil {
		t.Fatal(err)
	}

	_, err = Open(dir, opts)
	if !errors.Is(err, ErrCorrupted) {
		t.Fatalf("expected ErrCorrupted on truncated non-final segment, got %v", err)
	}
}

func TestSegmentRotationSnapshotAndCompaction(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.SegmentSize = 256
	opts.Sync = true
	opts.GroupCommit = false

	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 30; i++ {
		if err := s.Save(
			raft.HardState{Term: 2, Vote: 1, Commit: i},
			[]raft.Entry{{Index: i, Term: 2, Data: []byte(fmt.Sprintf("val-%03d-xxxxxxxx", i))}},
		); err != nil {
			t.Fatal(err)
		}
	}
	segsBefore := s.SegmentCount()
	if segsBefore < 4 {
		t.Fatalf("expected >= 4 rotated segments, got %d", segsBefore)
	}

	// Save a snapshot at index 20 and compact the log.
	snap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{
			Index:     20,
			Term:      2,
			ConfState: raft.ConfState{Voters: []raft.NodeID{1, 2, 3}},
		},
		Data: []byte("state-at-20"),
	}
	if err := s.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := s.Compact(20); err != nil {
		t.Fatalf("Compact(20): %v", err)
	}

	if s.SegmentCount() >= segsBefore {
		t.Fatalf("expected obsolete segments deleted: before=%d after=%d", segsBefore, s.SegmentCount())
	}
	if s.Stats().SegmentsDeleted == 0 {
		t.Fatalf("expected SegmentsDeleted > 0")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify snapshot, compacted base, HardState, and remaining entries [21..30].
	s2, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen after compaction: %v", err)
	}
	defer func() { _ = s2.Close() }()

	gotSnap, err := s2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if gotSnap.Metadata.Index != 20 || gotSnap.Metadata.Term != 2 || !bytes.Equal(gotSnap.Data, []byte("state-at-20")) {
		t.Fatalf("reopened snapshot mismatch: %+v", gotSnap)
	}
	first, _ := s2.FirstIndex()
	last, _ := s2.LastIndex()
	if first != 21 || last != 30 {
		t.Fatalf("reopened range = [%d, %d], want [21, 30]", first, last)
	}
	if _, err := s2.Term(19); !errors.Is(err, raft.ErrCompacted) {
		t.Fatalf("Term(19) err = %v, want ErrCompacted", err)
	}
	if term20, err := s2.Term(20); err != nil || term20 != 2 {
		t.Fatalf("Term(20) = %d, %v; want 2", term20, err)
	}
	ents, err := s2.Entries(21, 31)
	if err != nil || len(ents) != 10 {
		t.Fatalf("Entries(21, 31) len=%d err=%v", len(ents), err)
	}
	hs, _ := s2.InitialState()
	if hs.Term != 2 || hs.Vote != 1 || hs.Commit != 30 {
		t.Fatalf("reopened HardState = %+v, want {2 1 30}", hs)
	}
}

func TestAtomicSnapshotCorruptAndTmpCleanup(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.Sync = false
	opts.GroupCommit = false

	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	// Plant a stray .tmp file to simulate a crash mid-snapshot-write.
	tmpFile := filepath.Join(dir, "snap", "0000000000000003-0000000000000050.snap.tmp")
	if err := os.WriteFile(tmpFile, []byte("partial-garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplySnapshot(raft.Snapshot{
		Metadata: raft.SnapshotMetadata{Index: 10, Term: 2, ConfState: raft.ConfState{Voters: []raft.NodeID{1, 2, 3}}},
		Data:     []byte("snap-10"),
	}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	// Reopen should clean up .tmp and load snap-10.
	s2, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open with stray .tmp: %v", err)
	}
	if _, err := os.Stat(tmpFile); !os.IsNotExist(err) {
		t.Fatalf("expected stray .tmp file to be cleaned up")
	}
	_ = s2.Close()

	// Corrupt the real .snap file -> Open must return ErrCorrupted.
	snapFile := filepath.Join(dir, "snap", "0000000000000002-0000000000000010.snap")
	raw, err := os.ReadFile(snapFile)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(snapFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, opts); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("expected ErrCorrupted on corrupted snapshot, got %v", err)
	}
}

func TestGroupCommitConcurrentSaves(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.Sync = true
	opts.GroupCommit = true

	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			errs <- s.SetHardState(raft.HardState{Term: uint64(n + 1), Vote: 1, Commit: 0})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent SetHardState: %v", err)
		}
	}

	st := s.Stats()
	t.Logf("group commit: %d concurrent SetHardState calls completed in %d fsyncs (%d batches)",
		workers, st.FsyncCount, st.BatchesCommitted)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen cleanly.
	s2, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen after group commit: %v", err)
	}
	_ = s2.Close()
}

func FuzzDecodeRecord(f *testing.F) {
	// Seed corpus with valid encoded records and edge-case byte slices.
	for _, rec := range []Record{
		{Type: RecHardState, HardState: raft.HardState{Term: 1, Vote: 2, Commit: 3}},
		{Type: RecEntry, Entry: raft.Entry{Term: 2, Index: 10, Type: raft.EntryNormal, Data: []byte("abc")}},
		{Type: RecCompact, CompactIndex: 5, CompactTerm: 1},
	} {
		if buf, err := EncodeRecord(nil, rec); err == nil {
			f.Add(buf)
		}
	}
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 1})
	f.Add([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		rec, n, err := DecodeRecord(data)
		if err != nil {
			// Verify ReadNextRecord also never panics on the same input.
			_, _, _ = ReadNextRecord(bytes.NewReader(data))
			return
		}
		if n <= 0 || n > len(data) {
			t.Fatalf("invalid consumed length %d for len=%d", n, len(data))
		}
		// Valid decoded record must re-encode and decode identically.
		re, err := EncodeRecord(nil, rec)
		if err != nil {
			t.Fatalf("re-encode failed: %v", err)
		}
		rec2, _, err := DecodeRecord(re)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if rec2.Type != rec.Type {
			t.Fatalf("round-trip type mismatch: %d vs %d", rec2.Type, rec.Type)
		}
	})
}

func BenchmarkWALAppendFsync(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions()
	opts.Sync = true
	opts.GroupCommit = false
	s, err := Open(dir, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	payload := bytes.Repeat([]byte("a"), 128)
	b.ResetTimer()
	for i := 1; i <= b.N; i++ {
		if err := s.Save(
			raft.HardState{Term: 1, Vote: 1, Commit: uint64(i)},
			[]raft.Entry{{Index: uint64(i), Term: 1, Data: payload}},
		); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWALAppendNoSync(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions()
	opts.Sync = false
	opts.GroupCommit = false
	s, err := Open(dir, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	payload := bytes.Repeat([]byte("a"), 128)
	b.ResetTimer()
	for i := 1; i <= b.N; i++ {
		if err := s.Save(
			raft.HardState{Term: 1, Vote: 1, Commit: uint64(i)},
			[]raft.Entry{{Index: uint64(i), Term: 1, Data: payload}},
		); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWALRecovery10k(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions()
	opts.Sync = false
	opts.GroupCommit = false
	s, err := Open(dir, opts)
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("k"), 128)
	for i := uint64(1); i <= 10000; i++ {
		if err := s.Append([]raft.Entry{{Index: i, Term: 1, Data: payload}}); err != nil {
			b.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for range b.N {
		r, err := Open(dir, opts)
		if err != nil {
			b.Fatal(err)
		}
		if err := r.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSnapshotInstall(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions()
	opts.Sync = true
	opts.GroupCommit = false
	s, err := Open(dir, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	data := bytes.Repeat([]byte("s"), 64*1024) // 64 KiB snapshot image
	b.ResetTimer()
	for i := 1; i <= b.N; i++ {
		err := s.ApplySnapshot(raft.Snapshot{
			Metadata: raft.SnapshotMetadata{
				Index:     uint64(i * 10),
				Term:      1,
				ConfState: raft.ConfState{Voters: []raft.NodeID{1, 2, 3}},
			},
			Data: data,
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
