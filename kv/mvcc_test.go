package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

func TestMVCCRevisionsAndGenerations(t *testing.T) {
	s := NewStore()
	if s.Revision() != 0 || s.CompactedRevision() != 0 || s.Len() != 0 {
		t.Fatalf("initial state unexpected: rev=%d compact=%d len=%d", s.Revision(), s.CompactedRevision(), s.Len())
	}

	// Rev 1: create k1 = v1
	r1 := s.Apply(Command{Op: OpPut, Key: "k1", Value: []byte("v1")})
	if r1.Revision != 1 || s.Revision() != 1 || s.Len() != 1 {
		t.Fatalf("after rev 1: res=%+v rev=%d len=%d", r1, s.Revision(), s.Len())
	}

	// Rev 2: update k1 = v2 (same generation: CreateRev=1, ModRev=2, Version=2)
	r2 := s.Apply(Command{Op: OpPut, Key: "k1", Value: []byte("v2")})
	if r2.Revision != 2 {
		t.Fatalf("want rev 2, got %d", r2.Revision)
	}

	// No-op: delete missing key does not bump revision
	rNoopDel := s.Apply(Command{Op: OpDelete, Key: "missing"})
	if rNoopDel.Deleted || rNoopDel.Revision != 2 || s.Revision() != 2 {
		t.Fatalf("noop delete bumped rev: %+v", rNoopDel)
	}

	// No-op: failed CAS does not bump revision
	rNoopCAS := s.Apply(Command{
		Op: OpCAS, Key: "k1", ExpectedExists: true,
		ExpectedValue: []byte("wrong"), Value: []byte("v3"),
	})
	if rNoopCAS.Swapped || rNoopCAS.Revision != 2 || s.Revision() != 2 {
		t.Fatalf("failed CAS bumped rev: %+v", rNoopCAS)
	}

	// Rev 3: successful CAS k1 = v3
	r3 := s.Apply(Command{
		Op: OpCAS, Key: "k1", ExpectedExists: true,
		ExpectedValue: []byte("v2"), Value: []byte("v3"),
	})
	if !r3.Swapped || r3.Revision != 3 {
		t.Fatalf("CAS hit unexpected: %+v", r3)
	}

	// Rev 4: delete k1
	r4 := s.Apply(Command{Op: OpDelete, Key: "k1"})
	if !r4.Deleted || r4.Revision != 4 || s.Len() != 0 {
		t.Fatalf("delete k1 unexpected: res=%+v len=%d", r4, s.Len())
	}

	// No-op: deleting already-deleted k1 does not bump revision
	r4Dup := s.Apply(Command{Op: OpDelete, Key: "k1"})
	if r4Dup.Deleted || r4Dup.Revision != 4 || s.Revision() != 4 {
		t.Fatalf("second delete bumped rev: %+v", r4Dup)
	}

	// Rev 5: re-create k1 = v4 (new generation: CreateRev=5, ModRev=5, Version=1)
	r5 := s.Apply(Command{Op: OpPut, Key: "k1", Value: []byte("v4")})
	if r5.Revision != 5 || s.Len() != 1 {
		t.Fatalf("re-create unexpected: res=%+v len=%d", r5, s.Len())
	}

	// Verify historical reads across every revision 1..5.
	type want struct {
		rev    uint64
		exists bool
		val    string
		cRev   uint64
		mRev   uint64
		ver    uint64
	}
	wants := []want{
		{rev: 1, exists: true, val: "v1", cRev: 1, mRev: 1, ver: 1},
		{rev: 2, exists: true, val: "v2", cRev: 1, mRev: 2, ver: 2},
		{rev: 3, exists: true, val: "v3", cRev: 1, mRev: 3, ver: 3},
		{rev: 4, exists: false},
		{rev: 5, exists: true, val: "v4", cRev: 5, mRev: 5, ver: 1},
		{rev: 0, exists: true, val: "v4", cRev: 5, mRev: 5, ver: 1}, // 0 = latest
	}
	for _, w := range wants {
		got, ok, err := s.GetAt("k1", w.rev)
		if err != nil {
			t.Fatalf("GetAt(k1, %d) err: %v", w.rev, err)
		}
		if ok != w.exists {
			t.Fatalf("GetAt(k1, %d) ok=%v, want %v", w.rev, ok, w.exists)
		}
		if ok {
			if string(got.Value) != w.val || got.CreateRev != w.cRev || got.ModRev != w.mRev || got.Version != w.ver {
				t.Fatalf("GetAt(k1, %d) = %+v, want %+v", w.rev, got, w)
			}
		}
	}

	// Future revision returns ErrFutureRevision.
	if _, _, err := s.GetAt("k1", 6); !errors.Is(err, ErrFutureRevision) {
		t.Fatalf("GetAt future rev: got %v, want ErrFutureRevision", err)
	}
}

func TestMVCCScanAtHistorical(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "a:1", Value: []byte("1a")}) // rev 1
	s.Apply(Command{Op: OpPut, Key: "a:2", Value: []byte("2a")}) // rev 2
	s.Apply(Command{Op: OpPut, Key: "b:1", Value: []byte("b1")}) // rev 3
	s.Apply(Command{Op: OpPut, Key: "a:1", Value: []byte("1b")}) // rev 4
	s.Apply(Command{Op: OpDelete, Key: "a:2"})                   // rev 5

	items, rev, err := s.ScanAt("a:", "", "", 0, 2)
	if err != nil || rev != 2 || len(items) != 2 {
		t.Fatalf("ScanAt rev 2: items=%+v rev=%d err=%v", items, rev, err)
	}
	if items[0].Key != "a:1" || string(items[0].Value) != "1a" || items[1].Key != "a:2" || string(items[1].Value) != "2a" {
		t.Fatalf("ScanAt rev 2 values wrong: %+v", items)
	}

	items, rev, err = s.ScanAt("a:", "", "", 0, 5)
	if err != nil || rev != 5 || len(items) != 1 || items[0].Key != "a:1" || string(items[0].Value) != "1b" || items[0].Version != 2 {
		t.Fatalf("ScanAt rev 5 unexpected: items=%+v rev=%d err=%v", items, rev, err)
	}

	// Future revision returns ErrFutureRevision.
	if _, _, err := s.ScanAt("", "", "", 0, 99); !errors.Is(err, ErrFutureRevision) {
		t.Fatalf("ScanAt future rev: got %v, want ErrFutureRevision", err)
	}
}

func TestMVCCCompactionSemanticsAndOpCompact(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "keep", Value: []byte("v1")})  // rev 1
	s.Apply(Command{Op: OpPut, Key: "keep", Value: []byte("v2")})  // rev 2
	s.Apply(Command{Op: OpPut, Key: "gone", Value: []byte("g1")})  // rev 3
	s.Apply(Command{Op: OpDelete, Key: "gone"})                    // rev 4
	s.Apply(Command{Op: OpPut, Key: "keep", Value: []byte("v3")})  // rev 5
	s.Apply(Command{Op: OpPut, Key: "later", Value: []byte("l1")}) // rev 6

	// Compact to future revision fails.
	if err := s.Compact(7); !errors.Is(err, ErrFutureRevision) {
		t.Fatalf("Compact(7) = %v, want ErrFutureRevision", err)
	}

	// Replicated OpCompact via EncodeCommand/ApplyBytes to rev 4.
	raw := EncodeCommand(Command{Op: OpCompact, ClientID: 10, SeqNum: 1, CompactRev: 4})
	res, err := s.ApplyBytes(raw)
	if err != nil || !res.Compacted || res.CompactedRev != 4 || res.Revision != 6 {
		t.Fatalf("ApplyBytes(OpCompact) = (%+v, %v)", res, err)
	}
	// Duplicate OpCompact returns cached result.
	dupRes, err := s.ApplyBytes(raw)
	if err != nil || !dupRes.Duplicate || !dupRes.Compacted || dupRes.CompactedRev != 4 {
		t.Fatalf("duplicate OpCompact unexpected: (%+v, %v)", dupRes, err)
	}

	// Reads below compactedRev return ErrCompacted.
	for _, r := range []uint64{1, 2, 3} {
		if _, _, err := s.GetAt("keep", r); !errors.Is(err, ErrCompacted) {
			t.Fatalf("GetAt(keep, %d) = %v, want ErrCompacted", r, err)
		}
		if _, _, err := s.ScanAt("", "", "", 0, r); !errors.Is(err, ErrCompacted) {
			t.Fatalf("ScanAt(%d) = %v, want ErrCompacted", r, err)
		}
	}

	// Reads at compactedRev (4) still see keep=v2, gone absent, later absent.
	kv4, ok, err := s.GetAt("keep", 4)
	if err != nil || !ok || string(kv4.Value) != "v2" || kv4.ModRev != 2 {
		t.Fatalf("GetAt(keep, 4) = (%+v, %v, %v)", kv4, ok, err)
	}
	if _, ok, err := s.GetAt("gone", 4); err != nil || ok {
		t.Fatalf("GetAt(gone, 4) should be absent, got (%v, %v)", ok, err)
	}
	// Key "gone" tombstone at rev 4 should have been completely pruned from history.
	if _, present := s.history["gone"]; present {
		t.Fatalf("expected deleted key 'gone' to be pruned from history map after compaction at rev 4")
	}

	// Compacting to an earlier rev returns ErrCompacted; same rev is idempotent.
	if err := s.Compact(3); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Compact(3) = %v, want ErrCompacted", err)
	}
	if err := s.Compact(4); err != nil {
		t.Fatalf("idempotent Compact(4) err: %v", err)
	}

	// Live count unaffected by compaction.
	if s.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", s.Len())
	}
}

func TestMVCCSnapshotV2AndV1Migration(t *testing.T) {
	// 1. QKV2 round-trip preserves full history, compactedRev, and session revisions.
	s1 := NewStore()
	r1 := s1.Apply(Command{Op: OpPut, ClientID: 5, SeqNum: 1, Key: "k", Value: []byte("v1")})
	r2 := s1.Apply(Command{Op: OpPut, ClientID: 5, SeqNum: 2, Key: "k", Value: []byte("v2")})
	s1.Apply(Command{Op: OpDelete, Key: "k"})
	s1.Apply(Command{Op: OpPut, Key: "k", Value: []byte("v3")})
	if err := s1.Compact(2); err != nil {
		t.Fatal(err)
	}

	snap1, err := s1.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(snap1[:4], snapMagicV3[:]) {
		t.Fatalf("expected QKV3 magic, got %q", snap1[:4])
	}

	s2 := NewStore()
	if err := s2.Restore(snap1); err != nil {
		t.Fatalf("Restore V2 failed: %v", err)
	}
	snap2, err := s2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(snap1, snap2) {
		t.Fatalf("Snapshot() is not deterministic across restore")
	}
	if s2.Revision() != 4 || s2.CompactedRevision() != 2 || s2.Len() != 1 {
		t.Fatalf("restored metadata mismatch: rev=%d compact=%d len=%d", s2.Revision(), s2.CompactedRevision(), s2.Len())
	}
	if kv2, ok, err := s2.GetAt("k", 2); err != nil || !ok || string(kv2.Value) != "v2" {
		t.Fatalf("restored GetAt(k, 2) = (%+v, %v, %v)", kv2, ok, err)
	}
	if _, ok, err := s2.GetAt("k", 3); err != nil || ok {
		t.Fatalf("restored GetAt(k, 3) should be tombstoned, got (%v, %v)", ok, err)
	}
	// Session dedup preserved including cached Revision.
	dup := s2.Apply(Command{Op: OpPut, ClientID: 5, SeqNum: 2, Key: "k", Value: []byte("v2")})
	if !dup.Duplicate || dup.Revision != r2.Revision || r1.Revision != 1 {
		t.Fatalf("restored session dedup mismatch: %+v", dup)
	}

	// 2. Legacy QKV1 snapshot migration.
	v1Snap := buildLegacyV1Snapshot(map[string][]byte{
		"alpha": []byte("one"),
		"beta":  []byte("two"),
	}, map[uint64]sessionEntry{
		42: {LastSeq: 7, Result: Result{Swapped: true, CurrentExists: true, CurrentValue: []byte("one")}},
	})
	s3 := NewStore()
	if err := s3.Restore(v1Snap); err != nil {
		t.Fatalf("Restore V1 failed: %v", err)
	}
	if s3.Revision() != 1 || s3.CompactedRevision() != 0 || s3.Len() != 2 {
		t.Fatalf("migrated V1 metadata unexpected: rev=%d compact=%d len=%d", s3.Revision(), s3.CompactedRevision(), s3.Len())
	}
	if kv, ok, err := s3.GetAt("alpha", 1); err != nil || !ok || string(kv.Value) != "one" || kv.CreateRev != 1 || kv.Version != 1 {
		t.Fatalf("migrated V1 GetAt(alpha, 1) = (%+v, %v, %v)", kv, ok, err)
	}
	// Subsequent write advances to rev 2 while rev 1 remains readable.
	s3.Apply(Command{Op: OpPut, Key: "alpha", Value: []byte("updated")})
	if kv1, ok, _ := s3.GetAt("alpha", 1); !ok || string(kv1.Value) != "one" {
		t.Fatalf("post-migration historical read failed: %+v", kv1)
	}
	if kv2, ok, _ := s3.GetAt("alpha", 2); !ok || string(kv2.Value) != "updated" || kv2.Version != 2 {
		t.Fatalf("post-migration latest read failed: %+v", kv2)
	}
	// Legacy session dedup preserved.
	dupV1 := s3.Apply(Command{Op: OpCAS, ClientID: 42, SeqNum: 7, Key: "alpha"})
	if !dupV1.Duplicate || !dupV1.Swapped {
		t.Fatalf("migrated V1 session dedup failed: %+v", dupV1)
	}

	// Empty QKV1 snapshot restores at revision 0.
	emptyV1 := buildLegacyV1Snapshot(nil, nil)
	s4 := NewStore()
	if err := s4.Restore(emptyV1); err != nil {
		t.Fatalf("Restore empty V1 failed: %v", err)
	}
	if s4.Revision() != 0 || s4.Len() != 0 {
		t.Fatalf("empty V1 should restore at rev 0, len 0; got rev=%d len=%d", s4.Revision(), s4.Len())
	}
}

func buildLegacyV1Snapshot(data map[string][]byte, sessions map[uint64]sessionEntry) []byte {
	var buf []byte
	buf = append(buf, snapMagicV1[:]...)
	var u32 [4]byte
	var u64 [8]byte

	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	binary.BigEndian.PutUint32(u32[:], uint32(len(keys)))
	buf = append(buf, u32[:]...)
	for _, k := range keys {
		v := data[k]
		binary.BigEndian.PutUint32(u32[:], uint32(len(k)))
		buf = append(buf, u32[:]...)
		buf = append(buf, k...)
		binary.BigEndian.PutUint32(u32[:], uint32(len(v)))
		buf = append(buf, u32[:]...)
		buf = append(buf, v...)
	}

	cids := make([]uint64, 0, len(sessions))
	for cid := range sessions {
		cids = append(cids, cid)
	}
	slices.Sort(cids)
	binary.BigEndian.PutUint32(u32[:], uint32(len(cids)))
	buf = append(buf, u32[:]...)
	for _, cid := range cids {
		se := sessions[cid]
		binary.BigEndian.PutUint64(u64[:], cid)
		buf = append(buf, u64[:]...)
		binary.BigEndian.PutUint64(u64[:], se.LastSeq)
		buf = append(buf, u64[:]...)
		var flags byte
		if se.Result.Swapped {
			flags |= 1 << 0
		}
		if se.Result.Deleted {
			flags |= 1 << 1
		}
		if se.Result.CurrentExists {
			flags |= 1 << 2
		}
		buf = append(buf, flags)
		binary.BigEndian.PutUint32(u32[:], uint32(len(se.Result.CurrentValue)))
		buf = append(buf, u32[:]...)
		buf = append(buf, se.Result.CurrentValue...)
	}
	return buf
}

// mvccOracle is a simple brute-force reference model that stores a complete
// copy of the keyspace at every single revision 0..rev.
type mvccOracle struct {
	rev          uint64
	compactedRev uint64
	snaps        []map[string]KeyVersion // snaps[r] is the full live keyspace at revision r
}

func newMVCCOracle() *mvccOracle {
	return &mvccOracle{
		snaps: []map[string]KeyVersion{{}},
	}
}

func (o *mvccOracle) cloneLatest() map[string]KeyVersion {
	cur := o.snaps[len(o.snaps)-1]
	cp := make(map[string]KeyVersion, len(cur))
	for k, v := range cur {
		cp[k] = v.Clone()
	}
	return cp
}

func (o *mvccOracle) apply(cmd Command) {
	switch cmd.Op {
	case OpPut:
		o.rev++
		next := o.cloneLatest()
		prev, exists := next[cmd.Key]
		val := append([]byte(nil), cmd.Value...)
		if val == nil {
			val = []byte{}
		}
		if exists {
			next[cmd.Key] = KeyVersion{
				CreateRev: prev.CreateRev,
				ModRev:    o.rev,
				Version:   prev.Version + 1,
				Value:     val,
			}
		} else {
			next[cmd.Key] = KeyVersion{
				CreateRev: o.rev,
				ModRev:    o.rev,
				Version:   1,
				Value:     val,
			}
		}
		o.snaps = append(o.snaps, next)

	case OpDelete:
		cur := o.snaps[o.rev]
		if _, exists := cur[cmd.Key]; !exists {
			return
		}
		o.rev++
		next := o.cloneLatest()
		delete(next, cmd.Key)
		o.snaps = append(o.snaps, next)

	case OpCAS:
		cur := o.snaps[o.rev]
		prev, exists := cur[cmd.Key]
		matched := exists == cmd.ExpectedExists && (!exists || bytes.Equal(prev.Value, cmd.ExpectedValue))
		if !matched {
			return
		}
		o.rev++
		next := o.cloneLatest()
		val := append([]byte(nil), cmd.Value...)
		if val == nil {
			val = []byte{}
		}
		if exists {
			next[cmd.Key] = KeyVersion{
				CreateRev: prev.CreateRev,
				ModRev:    o.rev,
				Version:   prev.Version + 1,
				Value:     val,
			}
		} else {
			next[cmd.Key] = KeyVersion{
				CreateRev: o.rev,
				ModRev:    o.rev,
				Version:   1,
				Value:     val,
			}
		}
		o.snaps = append(o.snaps, next)

	case OpCompact:
		if cmd.CompactRev <= o.rev && cmd.CompactRev >= o.compactedRev {
			o.compactedRev = cmd.CompactRev
		}
	}
}

func assertStoreMatchesOracle(t *testing.T, s *Store, o *mvccOracle, keys []string) {
	t.Helper()
	if s.Revision() != o.rev {
		t.Fatalf("Revision()=%d, oracle=%d", s.Revision(), o.rev)
	}
	if s.CompactedRevision() != o.compactedRev {
		t.Fatalf("CompactedRevision()=%d, oracle=%d", s.CompactedRevision(), o.compactedRev)
	}
	if s.Len() != len(o.snaps[o.rev]) {
		t.Fatalf("Len()=%d, oracle=%d", s.Len(), len(o.snaps[o.rev]))
	}

	// Below compactedRev must return ErrCompacted.
	if o.compactedRev > 1 {
		if _, _, err := s.GetAt(keys[0], o.compactedRev-1); !errors.Is(err, ErrCompacted) {
			t.Fatalf("expected ErrCompacted at rev %d, got %v", o.compactedRev-1, err)
		}
	}
	// Above rev must return ErrFutureRevision.
	if _, _, err := s.GetAt(keys[0], o.rev+1); !errors.Is(err, ErrFutureRevision) {
		t.Fatalf("expected ErrFutureRevision at rev %d, got %v", o.rev+1, err)
	}

	// Check every valid revision [compactedRev..rev].
	startRev := o.compactedRev
	if startRev == 0 {
		startRev = 1
	}
	for r := startRev; r <= o.rev; r++ {
		wantMap := o.snaps[r]
		for _, k := range keys {
			got, ok, err := s.GetAt(k, r)
			if err != nil {
				t.Fatalf("GetAt(%q, %d) err: %v", k, r, err)
			}
			want, wOk := wantMap[k]
			if ok != wOk {
				t.Fatalf("rev %d key %q: ok=%v, want %v", r, k, ok, wOk)
			}
			if ok {
				if !bytes.Equal(got.Value, want.Value) || got.CreateRev != want.CreateRev || got.ModRev != want.ModRev || got.Version != want.Version {
					t.Fatalf("rev %d key %q: got %+v, want %+v", r, k, got, want)
				}
			}
		}
		items, gotRev, err := s.ScanAt("", "", "", 0, r)
		if err != nil || gotRev != r {
			t.Fatalf("ScanAt(%d) err=%v gotRev=%d", r, err, gotRev)
		}
		if len(items) != len(wantMap) {
			t.Fatalf("ScanAt(%d) len=%d, want %d", r, len(items), len(wantMap))
		}
		for i, it := range items {
			if i > 0 && strings.Compare(items[i-1].Key, it.Key) >= 0 {
				t.Fatalf("ScanAt(%d) not sorted: %q >= %q", r, items[i-1].Key, it.Key)
			}
			want := wantMap[it.Key]
			if !bytes.Equal(it.Value, want.Value) || it.CreateRev != want.CreateRev || it.ModRev != want.ModRev || it.Version != want.Version {
				t.Fatalf("ScanAt(%d) item %q mismatch: got %+v, want %+v", r, it.Key, it, want)
			}
		}
	}
}

func TestMVCCPropertyAgainstOracle(t *testing.T) {
	keys := []string{"k0", "k1", "k2", "k3", "k4", "k5"}
	vals := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("")}

	for seed := int64(1); seed <= 50; seed++ {
		rng := rand.New(rand.NewSource(seed * 9973))
		s := NewStore()
		o := newMVCCOracle()

		for step := 0; step < 120; step++ {
			var cmd Command
			switch rng.Intn(10) {
			case 0, 1, 2, 3:
				cmd = Command{Op: OpPut, Key: keys[rng.Intn(len(keys))], Value: vals[rng.Intn(len(vals))]}
			case 4, 5:
				cmd = Command{Op: OpDelete, Key: keys[rng.Intn(len(keys))]}
			case 6, 7:
				cmd = Command{
					Op:             OpCAS,
					Key:            keys[rng.Intn(len(keys))],
					ExpectedExists: rng.Intn(2) == 0,
					ExpectedValue:  vals[rng.Intn(len(vals))],
					Value:          vals[rng.Intn(len(vals))],
				}
			case 8:
				// Compact to a random revision in [compactedRev, rev+1] (includes future rev edge case).
				span := int(o.rev-o.compactedRev) + 2
				target := o.compactedRev + uint64(rng.Intn(span))
				cmd = Command{Op: OpCompact, CompactRev: target}
			case 9:
				// Interleave Raft snapshot + restore on a fresh Store.
				snap, err := s.Snapshot()
				if err != nil {
					t.Fatalf("seed %d step %d Snapshot: %v", seed, step, err)
				}
				restored := NewStore()
				if err := restored.Restore(snap); err != nil {
					t.Fatalf("seed %d step %d Restore: %v", seed, step, err)
				}
				s = restored
				continue
			}

			raw := EncodeCommand(cmd)
			if _, err := s.ApplyBytes(raw); err != nil {
				t.Fatalf("seed %d step %d ApplyBytes: %v", seed, step, err)
			}
			o.apply(cmd)
			if step%10 == 9 {
				assertStoreMatchesOracle(t, s, o, keys)
			}
		}
		assertStoreMatchesOracle(t, s, o, keys)
	}
}

func FuzzMVCCCommands(f *testing.F) {
	f.Add([]byte{0, 1, 0, 2, 1, 0, 3, 2, 4, 0, 5, 1})
	f.Add([]byte{1, 0, 2, 1, 0, 0, 3, 1, 2, 2, 4, 2})

	keys := []string{"a", "b", "c", "d"}
	vals := [][]byte{[]byte("x"), []byte("y"), []byte("")}

	f.Fuzz(func(t *testing.T, data []byte) {
		s := NewStore()
		o := newMVCCOracle()
		for i := 0; i+1 < len(data); i += 2 {
			opSel := data[i] % 6
			arg := data[i+1]
			k := keys[int(arg)%len(keys)]
			v := vals[int(arg>>2)%len(vals)]

			var cmd Command
			switch opSel {
			case 0, 1:
				cmd = Command{Op: OpPut, Key: k, Value: v}
			case 2:
				cmd = Command{Op: OpDelete, Key: k}
			case 3:
				cmd = Command{
					Op:             OpCAS,
					Key:            k,
					ExpectedExists: (arg & 1) == 1,
					ExpectedValue:  vals[int(arg>>4)%len(vals)],
					Value:          v,
				}
			case 4:
				var target uint64
				if o.rev > o.compactedRev {
					target = o.compactedRev + uint64(arg)%((o.rev-o.compactedRev)+2)
				}
				cmd = Command{Op: OpCompact, CompactRev: target}
			case 5:
				snap, err := s.Snapshot()
				if err != nil {
					t.Fatalf("Snapshot err: %v", err)
				}
				s2 := NewStore()
				if err := s2.Restore(snap); err != nil {
					t.Fatalf("Restore err: %v", err)
				}
				s = s2
				continue
			}

			raw := EncodeCommand(cmd)
			dec, err := DecodeCommand(raw)
			if err != nil || dec.Op != cmd.Op || dec.Key != cmd.Key || dec.CompactRev != cmd.CompactRev {
				t.Fatalf("Encode/Decode mismatch: %+v vs %+v (err=%v)", cmd, dec, err)
			}
			s.Apply(dec)
			o.apply(cmd)
		}
		assertStoreMatchesOracle(t, s, o, keys)
	})
}

func FuzzSnapshotRestore(f *testing.F) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "k1", Value: []byte("v1")})
	s.Apply(Command{Op: OpDelete, Key: "k1"})
	v2, _ := s.Snapshot()
	v1 := buildLegacyV1Snapshot(map[string][]byte{"a": []byte("b")}, nil)
	f.Add(v2)
	f.Add(v1)
	f.Add([]byte{'Q', 'K', 'V', '2', 0, 0})
	f.Add([]byte("QKV1"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, raw []byte) {
		st := NewStore()
		if err := st.Restore(raw); err == nil {
			// Any successfully restored snapshot must re-serialize cleanly.
			if _, err := st.Snapshot(); err != nil {
				t.Fatalf("Snapshot after Restore failed: %v", err)
			}
			if st.CompactedRevision() > st.Revision() {
				t.Fatalf("invalid restored invariant: compacted %d > rev %d", st.CompactedRevision(), st.Revision())
			}
		}
	})
}

func TestMVCCSafeAlongsideRaftSnapshotCompaction(t *testing.T) {
	// Simulates a leader taking a Raft snapshot at index 4 (capturing MVCC rev 4),
	// truncating its Raft WAL, then replicating OpCompact(3) and more writes,
	// while a lagging follower installs the Raft snapshot and replays the tail.
	leader := NewStore()
	var logEntries [][]byte
	appendApply := func(cmd Command) {
		raw := EncodeCommand(cmd)
		logEntries = append(logEntries, raw)
		if _, err := leader.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
	}

	appendApply(Command{Op: OpPut, Key: "k", Value: []byte("v1")})   // log 1, rev 1
	appendApply(Command{Op: OpPut, Key: "k", Value: []byte("v2")})   // log 2, rev 2
	appendApply(Command{Op: OpPut, Key: "k", Value: []byte("v3")})   // log 3, rev 3
	appendApply(Command{Op: OpPut, Key: "k", Value: []byte("v4")})   // log 4, rev 4

	// Raft log compaction at log index 4: snapshot state machine.
	raftSnapAt4, err := leader.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	// Continue replicating after Raft log compaction: MVCC compact at rev 3 + more writes.
	appendApply(Command{Op: OpCompact, CompactRev: 3})              // log 5
	appendApply(Command{Op: OpPut, Key: "k", Value: []byte("v5")})  // log 6, rev 5

	// Follower installs Raft snapshot from index 4 and replays entries 5..6.
	follower := NewStore()
	if err := follower.Restore(raftSnapAt4); err != nil {
		t.Fatal(err)
	}
	// Before replaying OpCompact(3), follower has full MVCC history 1..4 even though Raft log 1..4 was compacted!
	for r := uint64(1); r <= 4; r++ {
		kv, ok, err := follower.GetAt("k", r)
		if err != nil || !ok || string(kv.Value) != fmt.Sprintf("v%d", r) {
			t.Fatalf("follower after Raft snapshot missing rev %d: (%+v, %v, %v)", r, kv, ok, err)
		}
	}
	for _, raw := range logEntries[4:] {
		if _, err := follower.ApplyBytes(raw); err != nil {
			t.Fatal(err)
		}
	}

	// Leader and follower must now have identical MVCC snapshots.
	ls, _ := leader.Snapshot()
	fs, _ := follower.Snapshot()
	if !bytes.Equal(ls, fs) {
		t.Fatalf("leader and follower MVCC snapshots diverged after Raft compaction + OpCompact")
	}
}
