package kv

import (
	"fmt"
	"runtime"
	"testing"
)

func BenchmarkStorePut(b *testing.B) {
	s := NewStore()
	val := []byte("benchmark-value-payload-0123456789")
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%04d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Apply(Command{Op: OpPut, Key: keys[i&1023], Value: val})
	}
}

func BenchmarkStorePutWithPeriodicCompact(b *testing.B) {
	s := NewStore()
	val := []byte("benchmark-value-payload-0123456789")
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%04d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Apply(Command{Op: OpPut, Key: keys[i&1023], Value: val})
		if i > 0 && i&4095 == 0 {
			_ = s.Compact(s.Revision())
		}
	}
}

func BenchmarkStoreGet(b *testing.B) {
	s := NewStore()
	val := []byte("benchmark-value-payload-0123456789")
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%04d", i)
		s.Apply(Command{Op: OpPut, Key: keys[i], Value: val})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := s.Get(keys[i&1023]); !ok {
			b.Fatal("missing key")
		}
	}
}

func BenchmarkStoreGetAtHistorical100(b *testing.B) {
	s := NewStore()
	val := []byte("benchmark-value-payload-0123456789")
	for v := 0; v < 100; v++ {
		s.Apply(Command{Op: OpPut, Key: "hot-key", Value: val})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rev := uint64(i%100) + 1
		if _, ok, err := s.GetAt("hot-key", rev); err != nil || !ok {
			b.Fatalf("GetAt(%d) failed: %v", rev, err)
		}
	}
}

func BenchmarkStoreScan100(b *testing.B) {
	s := NewStore()
	val := []byte("benchmark-value-payload-0123456789")
	for i := 0; i < 1000; i++ {
		s.Apply(Command{Op: OpPut, Key: fmt.Sprintf("item:%04d", i), Value: val})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		items := s.Scan("item:", "item:0200", "item:0300", 0)
		if len(items) != 100 {
			b.Fatalf("got %d items", len(items))
		}
	}
}

func BenchmarkStoreMemory10kKeys(b *testing.B) {
	val := []byte("benchmark-value-payload-0123456789")
	keys := make([]string, 10000)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%06d", i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
		var m1, m2 runtime.MemStats
		runtime.ReadMemStats(&m1)
		s := NewStore()
		for _, k := range keys {
			s.Apply(Command{Op: OpPut, Key: k, Value: val})
		}
		runtime.GC()
		runtime.ReadMemStats(&m2)
		var heapDelta float64
		if m2.HeapAlloc > m1.HeapAlloc {
			heapDelta = float64(m2.HeapAlloc - m1.HeapAlloc)
		}
		b.ReportMetric(heapDelta/1024.0, "KiB_heap/10k_keys")
		runtime.KeepAlive(s)
	}
}

func BenchmarkStoreTxnOps(b *testing.B) {
	val := []byte("benchmark-value-payload-0123456789")
	for _, nOps := range []int{1, 2, 4, 8, 16, 32} {
		b.Run(fmt.Sprintf("ops=%d", nOps), func(b *testing.B) {
			s := NewStore()
			keys := make([]string, nOps)
			ops := make([]TxnOp, nOps)
			for i := range nOps {
				keys[i] = fmt.Sprintf("txn-key-%03d", i)
				s.Apply(Command{Op: OpPut, Key: keys[i], Value: val})
				ops[i] = TxnOp{Type: TxnOpPut, Key: keys[i], Value: val}
			}
			txn := &Txn{
				Compare: []Compare{{Key: keys[0], Target: CompareValue, Op: CompareEqual, BytesValue: val}},
				Then:    ops,
			}
			cmd := Command{Op: OpTxn, Txn: txn}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.Apply(cmd)
				if i > 0 && i&1023 == 0 {
					_ = s.Compact(s.Revision())
				}
			}
		})
	}
}

func BenchmarkStoreReadTxnOps(b *testing.B) {
	val := []byte("benchmark-value-payload-0123456789")
	for _, nOps := range []int{1, 4, 16, 32} {
		b.Run(fmt.Sprintf("ops=%d", nOps), func(b *testing.B) {
			s := NewStore()
			ops := make([]TxnOp, nOps)
			for i := range nOps {
				k := fmt.Sprintf("rtxn-key-%03d", i)
				s.Apply(Command{Op: OpPut, Key: k, Value: val})
				ops[i] = TxnOp{Type: TxnOpGet, Key: k}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := s.ReadTxn(0, ops); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
