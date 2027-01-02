package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"testing"
)

func TestTxnComparePredicates(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "k1", Value: []byte("beta")})  // rev 1: cRev=1, mRev=1, ver=1
	s.Apply(Command{Op: OpPut, Key: "k1", Value: []byte("gamma")}) // rev 2: cRev=1, mRev=2, ver=2

	cases := []struct {
		name string
		cmp  Compare
		want bool
	}{
		{"version eq hit", Compare{Key: "k1", Target: CompareVersion, Op: CompareEqual, IntValue: 2}, true},
		{"version eq miss", Compare{Key: "k1", Target: CompareVersion, Op: CompareEqual, IntValue: 1}, false},
		{"version gt hit", Compare{Key: "k1", Target: CompareVersion, Op: CompareGreater, IntValue: 1}, true},
		{"version lt miss", Compare{Key: "k1", Target: CompareVersion, Op: CompareLess, IntValue: 2}, false},
		{"absent version eq 0", Compare{Key: "absent", Target: CompareVersion, Op: CompareEqual, IntValue: 0}, true},
		{"createRev eq 1", Compare{Key: "k1", Target: CompareCreateRev, Op: CompareEqual, IntValue: 1}, true},
		{"modRev eq 2", Compare{Key: "k1", Target: CompareModRev, Op: CompareEqual, IntValue: 2}, true},
		{"modRev ne 1", Compare{Key: "k1", Target: CompareModRev, Op: CompareNotEqual, IntValue: 1}, true},
		{"value eq hit", Compare{Key: "k1", Target: CompareValue, Op: CompareEqual, BytesValue: []byte("gamma")}, true},
		{"value gt hit", Compare{Key: "k1", Target: CompareValue, Op: CompareGreater, BytesValue: []byte("beta")}, true},
		{"value lt hit", Compare{Key: "k1", Target: CompareValue, Op: CompareLess, BytesValue: []byte("zeta")}, true},
		{"absent value eq false", Compare{Key: "absent", Target: CompareValue, Op: CompareEqual, BytesValue: []byte("")}, false},
		{"absent value ne true", Compare{Key: "absent", Target: CompareValue, Op: CompareNotEqual, BytesValue: []byte("")}, true},
		{"exists true hit", Compare{Key: "k1", Target: CompareExists, Op: CompareEqual, Exists: true}, true},
		{"exists false on absent", Compare{Key: "absent", Target: CompareExists, Op: CompareEqual, Exists: false}, true},
		{"exists ne false on live", Compare{Key: "k1", Target: CompareExists, Op: CompareNotEqual, Exists: false}, true},
	}

	for _, tc := range cases {
		res := s.Apply(Command{
			Op: OpTxn,
			Txn: &Txn{
				Compare: []Compare{tc.cmp},
				Then:    []TxnOp{{Type: TxnOpGet, Key: "k1"}},
			},
		})
		if res.Txn == nil || res.Txn.Succeeded != tc.want {
			t.Fatalf("%s: Succeeded=%v, want %v", tc.name, res.Txn != nil && res.Txn.Succeeded, tc.want)
		}
		// Read-only txn must NOT bump revision.
		if s.Revision() != 2 || res.Revision != 2 {
			t.Fatalf("%s: read-only txn bumped rev to %d", tc.name, s.Revision())
		}
	}
}

func TestTxnAtomicityAndSingleRevBump(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "acct:a", Value: []byte("100")}) // rev 1
	s.Apply(Command{Op: OpPut, Key: "acct:b", Value: []byte("50")})  // rev 2

	// Atomic transfer: debit a by 30, credit b by 30, read both back in one Txn.
	res := s.Apply(Command{
		Op: OpTxn,
		Txn: &Txn{
			Compare: []Compare{
				{Key: "acct:a", Target: CompareValue, Op: CompareEqual, BytesValue: []byte("100")},
				{Key: "acct:b", Target: CompareValue, Op: CompareEqual, BytesValue: []byte("50")},
			},
			Then: []TxnOp{
				{Type: TxnOpPut, Key: "acct:a", Value: []byte("70")},
				{Type: TxnOpPut, Key: "acct:b", Value: []byte("80")},
				{Type: TxnOpGet, Key: "acct:a"},
				{Type: TxnOpRange, Prefix: "acct:"},
			},
			Else: []TxnOp{
				{Type: TxnOpGet, Key: "acct:a"},
			},
		},
	})
	if res.Txn == nil || !res.Txn.Succeeded || res.Revision != 3 || s.Revision() != 3 {
		t.Fatalf("transfer txn unexpected: res=%+v storeRev=%d", res, s.Revision())
	}
	if len(res.Txn.Responses) != 4 {
		t.Fatalf("expected 4 responses, got %d", len(res.Txn.Responses))
	}
	// Both keys must share the single ModRev = 3.
	kva, oka, _ := s.GetAt("acct:a", 3)
	kvb, okb, _ := s.GetAt("acct:b", 3)
	if !oka || !okb || kva.ModRev != 3 || kvb.ModRev != 3 || string(kva.Value) != "70" || string(kvb.Value) != "80" {
		t.Fatalf("transfer modRevs wrong: a=%+v b=%+v", kva, kvb)
	}
	// Read-your-writes inside the same Txn.
	if !res.Txn.Responses[2].Found || string(res.Txn.Responses[2].Version.Value) != "70" {
		t.Fatalf("in-txn Get did not see write: %+v", res.Txn.Responses[2])
	}
	if len(res.Txn.Responses[3].Items) != 2 || string(res.Txn.Responses[3].Items[1].Value) != "80" {
		t.Fatalf("in-txn Range did not see writes: %+v", res.Txn.Responses[3])
	}

	// Failed Compare runs Else branch; read-only Else does not bump rev.
	resFail := s.Apply(Command{
		Op: OpTxn,
		Txn: &Txn{
			Compare: []Compare{
				{Key: "acct:a", Target: CompareValue, Op: CompareEqual, BytesValue: []byte("999")},
			},
			Then: []TxnOp{{Type: TxnOpPut, Key: "acct:a", Value: []byte("0")}},
			Else: []TxnOp{{Type: TxnOpGet, Key: "acct:a"}},
		},
	})
	if resFail.Txn.Succeeded || resFail.Revision != 3 || s.Revision() != 3 {
		t.Fatalf("failed compare unexpected: %+v", resFail)
	}
	if !resFail.Txn.Responses[0].Found || string(resFail.Txn.Responses[0].Version.Value) != "70" {
		t.Fatalf("else Get unexpected: %+v", resFail.Txn.Responses[0])
	}

	// Same-key repeated mutations inside one Txn keep strictly ascending ModRev.
	resMulti := s.Apply(Command{
		Op: OpTxn,
		Txn: &Txn{
			Then: []TxnOp{
				{Type: TxnOpPut, Key: "temp", Value: []byte("1")},
				{Type: TxnOpPut, Key: "temp", Value: []byte("2")},
				{Type: TxnOpGet, Key: "temp"},
				{Type: TxnOpDelete, Key: "temp"},
				{Type: TxnOpGet, Key: "temp"},
			},
		},
	})
	if !resMulti.Txn.Succeeded || resMulti.Revision != 4 || s.Revision() != 4 {
		t.Fatalf("same-key multi-op txn failed: %+v", resMulti)
	}
	if !resMulti.Txn.Responses[2].Found || string(resMulti.Txn.Responses[2].Version.Value) != "2" {
		t.Fatalf("mid-txn Get expected 2: %+v", resMulti.Txn.Responses[2])
	}
	if !resMulti.Txn.Responses[3].Deleted || resMulti.Txn.Responses[4].Found {
		t.Fatalf("post-delete Get should be absent: %+v %+v", resMulti.Txn.Responses[3], resMulti.Txn.Responses[4])
	}
	if _, ok := s.Get("temp"); ok || s.Len() != 2 {
		t.Fatalf("temp should be deleted, len=2; got ok=%v len=%d", ok, s.Len())
	}
}

func TestTxnSessionDedupAndSnapshotV3(t *testing.T) {
	s1 := NewStore()
	s1.Apply(Command{Op: OpPut, Key: "k", Value: []byte("init")})

	cmd := Command{
		Op:       OpTxn,
		ClientID: 88,
		SeqNum:   1,
		Txn: &Txn{
			Compare: []Compare{{Key: "k", Target: CompareValue, Op: CompareEqual, BytesValue: []byte("init")}},
			Then: []TxnOp{
				{Type: TxnOpPut, Key: "k", Value: []byte("done")},
				{Type: TxnOpGet, Key: "k"},
				{Type: TxnOpRange, Prefix: "k"},
			},
		},
	}
	raw := EncodeCommand(cmd)
	r1, err := s1.ApplyBytes(raw)
	if err != nil || r1.Duplicate || r1.Txn == nil || !r1.Txn.Succeeded || r1.Revision != 2 {
		t.Fatalf("first txn apply failed: (%+v, %v)", r1, err)
	}

	// Snapshot in QKV3 format and restore into s2.
	snap, err := s1.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(snap[:4], snapMagicV3[:]) {
		t.Fatalf("expected QKV3 magic, got %q", snap[:4])
	}

	s2 := NewStore()
	if err := s2.Restore(snap); err != nil {
		t.Fatalf("Restore QKV3 failed: %v", err)
	}
	snap2, err := s2.Snapshot()
	if err != nil || !bytes.Equal(snap, snap2) {
		t.Fatalf("QKV3 snapshot not deterministic across restore (err=%v)", err)
	}

	// Retrying the exact same (ClientID, SeqNum) on s2 returns the cached
	// Succeeded=true TxnResult (even though k is now "done", not "init"!).
	rDup, err := s2.ApplyBytes(raw)
	if err != nil || !rDup.Duplicate || rDup.Txn == nil || !rDup.Txn.Succeeded || rDup.Revision != 2 {
		t.Fatalf("dedup retry after restore unexpected: (%+v, %v)", rDup, err)
	}
	if len(rDup.Txn.Responses) != 3 || !rDup.Txn.Responses[1].Found || string(rDup.Txn.Responses[1].Version.Value) != "done" || len(rDup.Txn.Responses[2].Items) != 1 {
		t.Fatalf("cached TxnResult responses corrupted: %+v", rDup.Txn.Responses)
	}

	// Also verify QKV2 backward-compatible restore.
	v2Snap := buildLegacyV2Snapshot(s1)
	s3 := NewStore()
	if err := s3.Restore(v2Snap); err != nil {
		t.Fatalf("Restore QKV2 failed: %v", err)
	}
	if s3.Revision() != s1.Revision() || s3.Len() != s1.Len() {
		t.Fatalf("QKV2 restore state mismatch: rev=%d len=%d", s3.Revision(), s3.Len())
	}
}

func buildLegacyV2Snapshot(s *Store) []byte {
	// Produce a valid QKV2 snapshot (same as QKV3 without TxnResult in sessions).
	s.mu.RLock()
	defer s.mu.RUnlock()
	var buf []byte
	buf = append(buf, snapMagicV2[:]...)
	buf = appendU64(buf, s.rev)
	buf = appendU64(buf, s.compactedRev)
	buf = appendU32(buf, uint32(len(s.history)))
	for k, h := range s.history {
		buf = appendString(buf, k)
		buf = appendU32(buf, uint32(len(h.versions)))
		for _, v := range h.versions {
			buf = appendU64(buf, v.CreateRev)
			buf = appendU64(buf, v.ModRev)
			buf = appendU64(buf, v.Version)
			var vf byte
			if v.Tombstone {
				vf = 1
			}
			buf = append(buf, vf)
			buf = appendBytes(buf, v.Value)
		}
	}
	buf = appendU32(buf, 0) // 0 sessions
	return buf
}

func TestReadTxnAndBeginReadSnapshotIsolation(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "acct:a", Value: []byte("500")})
	s.Apply(Command{Op: OpPut, Key: "acct:b", Value: []byte("500")})

	// Reject write ops in ReadTxn.
	if _, err := s.ReadTxn(0, []TxnOp{{Type: TxnOpPut, Key: "x", Value: []byte("1")}}); !errors.Is(err, ErrReadOnlyTxn) {
		t.Fatalf("expected ErrReadOnlyTxn, got %v", err)
	}

	// Pin a BeginRead handle at rev 2 before concurrent transfers run.
	pinned, err := s.BeginRead(0)
	if err != nil || pinned.Rev() != 2 {
		t.Fatalf("BeginRead(0) = (%v, %v)", pinned, err)
	}

	// Concurrent writer performs 200 atomic transfers between acct:a and acct:b
	// while reader executes ReadTxn and asserts acct:a + acct:b == 1000 always.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		a, b := 500, 500
		for i := 0; i < 200; i++ {
			delta := 1
			if i%2 == 1 {
				delta = -1
			}
			a -= delta
			b += delta
			s.Apply(Command{
				Op: OpTxn,
				Txn: &Txn{
					Then: []TxnOp{
						{Type: TxnOpPut, Key: "acct:a", Value: []byte(strconv.Itoa(a))},
						{Type: TxnOpPut, Key: "acct:b", Value: []byte(strconv.Itoa(b))},
					},
				},
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 400; i++ {
			tr, err := s.ReadTxn(0, []TxnOp{
				{Type: TxnOpGet, Key: "acct:a"},
				{Type: TxnOpGet, Key: "acct:b"},
			})
			if err != nil {
				t.Errorf("ReadTxn err: %v", err)
				return
			}
			va, _ := strconv.Atoi(string(tr.Responses[0].Version.Value))
			vb, _ := strconv.Atoi(string(tr.Responses[1].Version.Value))
			if va+vb != 1000 {
				t.Errorf("snapshot isolation violated at rev %d: a=%d b=%d sum=%d", tr.Revision, va, vb, va+vb)
				return
			}
		}
	}()
	wg.Wait()

	// Pinned ReadTx at rev 2 still sees original (500, 500).
	kva, oka, err := pinned.Get("acct:a")
	if err != nil || !oka || string(kva.Value) != "500" {
		t.Fatalf("pinned ReadTx lost isolation: (%+v, %v, %v)", kva, oka, err)
	}
	items, err := pinned.Scan("acct:", "", "", 0)
	if err != nil || len(items) != 2 || string(items[0].Value) != "500" || string(items[1].Value) != "500" {
		t.Fatalf("pinned ReadTx.Scan unexpected: (%+v, %v)", items, err)
	}

	// After compacting past rev 2, pinned ReadTx returns ErrCompacted.
	if err := s.Compact(10); err != nil {
		t.Fatal(err)
	}
	if _, _, err := pinned.Get("acct:a"); !errors.Is(err, ErrCompacted) {
		t.Fatalf("expected ErrCompacted on pinned ReadTx after compaction, got %v", err)
	}
}

func (o *mvccOracle) evalCompare(c Compare) bool {
	cur := o.snaps[o.rev]
	v, exists := cur[c.Key]
	switch c.Target {
	case CompareVersion:
		var x uint64
		if exists {
			x = v.Version
		}
		return evalCompareU64(x, c.IntValue, c.Op)
	case CompareCreateRev:
		var x uint64
		if exists {
			x = v.CreateRev
		}
		return evalCompareU64(x, c.IntValue, c.Op)
	case CompareModRev:
		var x uint64
		if exists {
			x = v.ModRev
		}
		return evalCompareU64(x, c.IntValue, c.Op)
	case CompareExists:
		if c.Op == CompareEqual {
			return exists == c.Exists
		}
		if c.Op == CompareNotEqual {
			return exists != c.Exists
		}
		return false
	case CompareValue:
		if !exists {
			return c.Op == CompareNotEqual
		}
		cmp := bytes.Compare(v.Value, c.BytesValue)
		switch c.Op {
		case CompareEqual:
			return cmp == 0
		case CompareNotEqual:
			return cmp != 0
		case CompareLess:
			return cmp < 0
		case CompareGreater:
			return cmp > 0
		}
	}
	return false
}

func (o *mvccOracle) applyTxn(txn *Txn) {
	if txn == nil {
		return
	}
	ok := true
	for _, c := range txn.Compare {
		if !o.evalCompare(c) {
			ok = false
			break
		}
	}
	ops := txn.Then
	if !ok {
		ops = txn.Else
	}

	bumped := false
	next := o.cloneLatest()
	ensureBump := func() uint64 {
		if !bumped {
			o.rev++
			bumped = true
		}
		return o.rev
	}

	for _, op := range ops {
		switch op.Type {
		case TxnOpPut:
			r := ensureBump()
			val := append([]byte(nil), op.Value...)
			if val == nil {
				val = []byte{}
			}
			if prev, exists := next[op.Key]; exists {
				next[op.Key] = KeyVersion{
					CreateRev: prev.CreateRev,
					ModRev:    r,
					Version:   prev.Version + 1,
					Value:     val,
				}
			} else {
				next[op.Key] = KeyVersion{
					CreateRev: r,
					ModRev:    r,
					Version:   1,
					Value:     val,
				}
			}
		case TxnOpDelete:
			if _, exists := next[op.Key]; exists {
				ensureBump()
				delete(next, op.Key)
			}
		}
	}
	if bumped {
		o.snaps = append(o.snaps, next)
	}
}

func randomTxn(rng *rand.Rand, keys []string, vals [][]byte, maxRev uint64) *Txn {
	numCmp := rng.Intn(3)
	cmps := make([]Compare, numCmp)
	for i := range numCmp {
		target := CompareTarget(rng.Intn(5) + 1)
		op := CompareOp(rng.Intn(4) + 1)
		if target == CompareExists {
			op = CompareOp(rng.Intn(2) + 1)
		}
		cmps[i] = Compare{
			Key:        keys[rng.Intn(len(keys))],
			Target:     target,
			Op:         op,
			IntValue:   uint64(rng.Intn(int(maxRev) + 2)),
			BytesValue: vals[rng.Intn(len(vals))],
			Exists:     rng.Intn(2) == 0,
		}
	}
	mkOps := func() []TxnOp {
		n := rng.Intn(4) + 1
		ops := make([]TxnOp, n)
		for i := range n {
			typ := TxnOpType(rng.Intn(4) + 1)
			ops[i] = TxnOp{
				Type:   typ,
				Key:    keys[rng.Intn(len(keys))],
				Value:  vals[rng.Intn(len(vals))],
				Prefix: "k",
			}
		}
		return ops
	}
	return &Txn{Compare: cmps, Then: mkOps(), Else: mkOps()}
}

func TestTxnPropertyAgainstOracle(t *testing.T) {
	keys := []string{"k0", "k1", "k2", "k3", "k4"}
	vals := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("")}

	for seed := int64(1); seed <= 50; seed++ {
		rng := rand.New(rand.NewSource(seed * 13337))
		s := NewStore()
		o := newMVCCOracle()

		for step := 0; step < 120; step++ {
			var cmd Command
			switch rng.Intn(10) {
			case 0, 1:
				cmd = Command{Op: OpPut, Key: keys[rng.Intn(len(keys))], Value: vals[rng.Intn(len(vals))]}
			case 2:
				cmd = Command{Op: OpDelete, Key: keys[rng.Intn(len(keys))]}
			case 3:
				cmd = Command{
					Op:             OpCAS,
					Key:            keys[rng.Intn(len(keys))],
					ExpectedExists: rng.Intn(2) == 0,
					ExpectedValue:  vals[rng.Intn(len(vals))],
					Value:          vals[rng.Intn(len(vals))],
				}
			case 4, 5, 6, 7:
				cmd = Command{
					Op:       OpTxn,
					ClientID: uint64(rng.Intn(4)),
					SeqNum:   uint64(step + 1),
					Txn:      randomTxn(rng, keys, vals, o.rev),
				}
			case 8:
				span := int(o.rev-o.compactedRev) + 2
				cmd = Command{Op: OpCompact, CompactRev: o.compactedRev + uint64(rng.Intn(span))}
			case 9:
				snap, err := s.Snapshot()
				if err != nil {
					t.Fatalf("seed %d step %d Snapshot: %v", seed, step, err)
				}
				s2 := NewStore()
				if err := s2.Restore(snap); err != nil {
					t.Fatalf("seed %d step %d Restore: %v", seed, step, err)
				}
				s = s2
				continue
			}

			raw := EncodeCommand(cmd)
			if _, err := s.ApplyBytes(raw); err != nil {
				t.Fatalf("seed %d step %d ApplyBytes: %v", seed, step, err)
			}
			if cmd.Op == OpTxn {
				o.applyTxn(cmd.Txn)
			} else {
				o.apply(cmd)
			}
			if step%12 == 11 {
				assertStoreMatchesOracle(t, s, o, keys)
			}
		}
		assertStoreMatchesOracle(t, s, o, keys)
	}
}

func FuzzMVCCTxn(f *testing.F) {
	f.Add([]byte{4, 1, 0, 2, 4, 3, 1, 0, 5, 2, 4, 0, 2, 1})
	f.Add([]byte{0, 1, 4, 2, 4, 5, 3, 1, 4, 7, 5, 0})

	keys := []string{"k0", "k1", "k2", "k3"}
	vals := [][]byte{[]byte("v0"), []byte("v1"), []byte("")}

	f.Fuzz(func(t *testing.T, data []byte) {
		s := NewStore()
		o := newMVCCOracle()
		var seed uint64
		if len(data) >= 8 {
			seed = binary.BigEndian.Uint64(data[:8])
		}
		rng := rand.New(rand.NewSource(int64(seed)))

		for i := 0; i+1 < len(data); i += 2 {
			sel := data[i] % 6
			arg := data[i+1]
			k := keys[int(arg)%len(keys)]
			v := vals[int(arg>>2)%len(vals)]

			var cmd Command
			switch sel {
			case 0:
				cmd = Command{Op: OpPut, Key: k, Value: v}
			case 1:
				cmd = Command{Op: OpDelete, Key: k}
			case 2, 3:
				cmd = Command{Op: OpTxn, Txn: randomTxn(rng, keys, vals, o.rev)}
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
			if err != nil {
				t.Fatalf("DecodeCommand err: %v", err)
			}
			s.Apply(dec)
			if cmd.Op == OpTxn {
				o.applyTxn(cmd.Txn)
			} else {
				o.apply(cmd)
			}
		}
		assertStoreMatchesOracle(t, s, o, keys)
		_ = fmt.Sprintf("rev=%d", o.rev)
	})
}
