package kv

import (
	"bytes"
	"testing"
)

func TestStoreCRUDAndCAS(t *testing.T) {
	s := NewStore()

	// Put & Get.
	s.Apply(Command{Op: OpPut, Key: "alpha", Value: []byte("1")})
	if v, ok := s.Get("alpha"); !ok || !bytes.Equal(v, []byte("1")) {
		t.Fatalf("Get(alpha) = (%q, %v), want (1, true)", v, ok)
	}

	// CAS miss (wrong expected value).
	res := s.Apply(Command{
		Op: OpCAS, Key: "alpha", ExpectedExists: true,
		ExpectedValue: []byte("wrong"), Value: []byte("2"),
	})
	if res.Swapped || !res.CurrentExists || !bytes.Equal(res.CurrentValue, []byte("1")) {
		t.Fatalf("CAS miss unexpected result: %+v", res)
	}

	// CAS hit.
	res = s.Apply(Command{
		Op: OpCAS, Key: "alpha", ExpectedExists: true,
		ExpectedValue: []byte("1"), Value: []byte("2"),
	})
	if !res.Swapped || !bytes.Equal(res.CurrentValue, []byte("2")) {
		t.Fatalf("CAS hit unexpected result: %+v", res)
	}

	// CAS create-if-absent.
	res = s.Apply(Command{
		Op: OpCAS, Key: "beta", ExpectedExists: false, Value: []byte("created"),
	})
	if !res.Swapped {
		t.Fatalf("CAS create-if-absent failed: %+v", res)
	}

	// Delete existing and missing key.
	res = s.Apply(Command{Op: OpDelete, Key: "alpha"})
	if !res.Deleted {
		t.Fatalf("Delete existing key should return Deleted=true")
	}
	res = s.Apply(Command{Op: OpDelete, Key: "alpha"})
	if res.Deleted {
		t.Fatalf("Delete missing key should return Deleted=false")
	}
	if _, ok := s.Get("alpha"); ok {
		t.Fatalf("alpha should be deleted")
	}
}

func TestStoreScanPrefixRangeLimit(t *testing.T) {
	s := NewStore()
	for _, k := range []string{"user:3", "user:1", "user:2", "order:1", "user:4"} {
		s.Apply(Command{Op: OpPut, Key: k, Value: []byte("v-" + k)})
	}

	got := s.Scan("user:", "", "", 0)
	if len(got) != 4 || got[0].Key != "user:1" || got[3].Key != "user:4" {
		t.Fatalf("prefix scan unexpected: %+v", got)
	}

	got = s.Scan("", "user:2", "user:4", 0)
	if len(got) != 2 || got[0].Key != "user:2" || got[1].Key != "user:3" {
		t.Fatalf("range scan unexpected: %+v", got)
	}

	got = s.Scan("user:", "", "", 2)
	if len(got) != 2 || got[0].Key != "user:1" || got[1].Key != "user:2" {
		t.Fatalf("limit scan unexpected: %+v", got)
	}
}

func TestSessionDedupExactlyOnce(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "counter", Value: []byte("0")})

	// Client 42 performs CAS 0 -> 1 with SeqNum 1.
	cmd1 := Command{
		Op: OpCAS, ClientID: 42, SeqNum: 1, Key: "counter",
		ExpectedExists: true, ExpectedValue: []byte("0"), Value: []byte("1"),
	}
	r1 := s.Apply(cmd1)
	if !r1.Swapped || r1.Duplicate {
		t.Fatalf("first CAS failed: %+v", r1)
	}

	// Retry of SeqNum 1 after leader failover must return cached Swapped=true
	// (even though counter is now "1"!) and mark Duplicate=true.
	r1Dup := s.Apply(cmd1)
	if !r1Dup.Swapped || !r1Dup.Duplicate || r1Dup.Stale {
		t.Fatalf("duplicate CAS retry unexpected: %+v", r1Dup)
	}

	// Client 42 advances to SeqNum 2 (Put counter=2).
	r2 := s.Apply(Command{Op: OpPut, ClientID: 42, SeqNum: 2, Key: "counter", Value: []byte("2")})
	if r2.Duplicate {
		t.Fatalf("seq 2 should not be duplicate")
	}

	// Out-of-order stale SeqNum 1 must NOT mutate counter back to 1.
	rStale := s.Apply(Command{Op: OpPut, ClientID: 42, SeqNum: 1, Key: "counter", Value: []byte("stale-overwrite")})
	if !rStale.Duplicate || !rStale.Stale {
		t.Fatalf("stale seq expected Duplicate=true,Stale=true, got %+v", rStale)
	}
	if v, _ := s.Get("counter"); !bytes.Equal(v, []byte("2")) {
		t.Fatalf("stale seq mutated value to %q, want 2", v)
	}
}

func TestSnapshotRestorePreservesDataAndDedup(t *testing.T) {
	s1 := NewStore()
	s1.Apply(Command{Op: OpPut, ClientID: 7, SeqNum: 1, Key: "k1", Value: []byte("v1")})
	s1.Apply(Command{Op: OpCAS, ClientID: 7, SeqNum: 2, Key: "k1", ExpectedExists: true, ExpectedValue: []byte("v1"), Value: []byte("v2")})
	s1.Apply(Command{Op: OpPut, ClientID: 9, SeqNum: 5, Key: "k2", Value: []byte("v9")})

	raw, err := s1.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	s2 := NewStore()
	if err := s2.Restore(raw); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	if v, ok := s2.Get("k1"); !ok || !bytes.Equal(v, []byte("v2")) {
		t.Fatalf("restored k1 = (%q, %v), want (v2, true)", v, ok)
	}
	if v, ok := s2.Get("k2"); !ok || !bytes.Equal(v, []byte("v9")) {
		t.Fatalf("restored k2 = (%q, %v), want (v9, true)", v, ok)
	}

	// Replaying Client 7 SeqNum 2 after snapshot restore must still be deduped!
	dup := s2.Apply(Command{
		Op: OpCAS, ClientID: 7, SeqNum: 2, Key: "k1",
		ExpectedExists: true, ExpectedValue: []byte("v1"), Value: []byte("v2"),
	})
	if !dup.Duplicate || !dup.Swapped {
		t.Fatalf("dedup table not preserved across snapshot restore: %+v", dup)
	}

	// Deterministic encoding check: s2.Snapshot() must be byte-for-byte identical.
	raw2, err := s2.Snapshot()
	if err != nil {
		t.Fatalf("second Snapshot: %v", err)
	}
	if !bytes.Equal(raw, raw2) {
		t.Fatalf("snapshot encoding is not deterministic")
	}
}

func TestCommandEncodeDecodeRoundTrip(t *testing.T) {
	cmds := []Command{
		{Op: OpPut, ClientID: 1, SeqNum: 2, Key: "k", Value: []byte("v")},
		{Op: OpDelete, ClientID: 3, SeqNum: 4, Key: "k"},
		{Op: OpCAS, ClientID: 5, SeqNum: 6, Key: "k", ExpectedExists: true, ExpectedValue: []byte("old"), Value: []byte("new")},
	}
	for _, want := range cmds {
		enc := EncodeCommand(want)
		got, err := DecodeCommand(enc)
		if err != nil {
			t.Fatalf("DecodeCommand: %v", err)
		}
		if got.Op != want.Op || got.ClientID != want.ClientID || got.SeqNum != want.SeqNum ||
			got.Key != want.Key || got.ExpectedExists != want.ExpectedExists ||
			!bytes.Equal(got.Value, want.Value) || !bytes.Equal(got.ExpectedValue, want.ExpectedValue) {
			t.Fatalf("round-trip mismatch: got %+v, want %+v", got, want)
		}
	}
}
