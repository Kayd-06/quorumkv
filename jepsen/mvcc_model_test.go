package jepsen

import (
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func mvccOp(client int, call, ret int64, in MVCCInput, out MVCCOutput) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Call: call, Return: ret, Input: in, Output: out}
}

func TestMVCCModelAcceptsAtomicTransfer(t *testing.T) {
	hist := []porcupine.Operation{
		mvccOp(0, 1, 2, MVCCInput{Op: OpTxn, Then: []TxnStep{{Type: "put", Key: "a", Value: "1"}, {Type: "put", Key: "b", Value: "1"}}}, MVCCOutput{Succeeded: true, Revision: 1}),
		mvccOp(1, 3, 4, MVCCInput{Op: OpReadTxn, Keys: []string{"a", "b"}}, MVCCOutput{Revision: 1, Reads: []MVCCRead{{Key: "a", Found: true, Value: "1"}, {Key: "b", Found: true, Value: "1"}}}),
		mvccOp(0, 5, 6, MVCCInput{Op: OpGetRev, Key: "a", Rev: 1}, MVCCOutput{Found: true, Value: "1", Revision: 1}),
	}
	res, err := CheckHistory("", MVCCModel(), hist, 5*time.Second, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != porcupine.Ok {
		t.Fatalf("atomic history rejected: %v", res.Result)
	}
}

func TestMVCCModelRejectsNonAtomicTxn(t *testing.T) {
	// A deliberately torn transaction: the recorded txn claims to write a and b
	// together, but a concurrent snapshot observes a without b.
	hist := []porcupine.Operation{
		mvccOp(0, 1, 10, MVCCInput{Op: OpTxn, Then: []TxnStep{{Type: "put", Key: "a", Value: "1"}, {Type: "put", Key: "b", Value: "1"}}}, MVCCOutput{Succeeded: true, Revision: 1}),
		mvccOp(1, 2, 9, MVCCInput{Op: OpReadTxn, Keys: []string{"a", "b"}}, MVCCOutput{Revision: 1, Reads: []MVCCRead{{Key: "a", Found: true, Value: "1"}, {Key: "b", Found: false}}}),
	}
	res, err := CheckHistory("", MVCCModel(), hist, 5*time.Second, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Result == porcupine.Ok {
		t.Fatal("checker accepted a non-atomic transaction history")
	}
	t.Logf("negative test: non-atomic txn rejected with result=%v", res.Result)
}

func TestMVCCModelHistoricalReadAndCompaction(t *testing.T) {
	hist := []porcupine.Operation{
		mvccOp(0, 1, 2, MVCCInput{Op: OpPutRev, Key: "a", Value: "v1"}, MVCCOutput{Revision: 1}),
		mvccOp(0, 3, 4, MVCCInput{Op: OpPutRev, Key: "a", Value: "v2"}, MVCCOutput{Revision: 2}),
		mvccOp(1, 5, 6, MVCCInput{Op: OpGetRev, Key: "a", Rev: 1}, MVCCOutput{Found: true, Value: "v1", Revision: 1}),
		mvccOp(0, 7, 8, MVCCInput{Op: OpCompact, Rev: 2}, MVCCOutput{Compacted: 2}),
		mvccOp(1, 9, 10, MVCCInput{Op: OpGetRev, Key: "a", Rev: 1}, MVCCOutput{ErrKind: "compacted"}),
		mvccOp(1, 11, 12, MVCCInput{Op: OpGetRev, Key: "a", Rev: 2}, MVCCOutput{Found: true, Value: "v2", Revision: 2}),
	}
	res, err := CheckHistory("", MVCCModel(), hist, 5*time.Second, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != porcupine.Ok {
		t.Fatalf("historical/compaction history rejected: %v", res.Result)
	}

	bad := append([]porcupine.Operation{}, hist[:3]...)
	bad = append(bad,
		mvccOp(0, 7, 8, MVCCInput{Op: OpCompact, Rev: 2}, MVCCOutput{Compacted: 2}),
		mvccOp(1, 9, 10, MVCCInput{Op: OpGetRev, Key: "a", Rev: 1}, MVCCOutput{Found: true, Value: "v1", Revision: 1}),
	)
	res, err = CheckHistory("", MVCCModel(), bad, 5*time.Second, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Result == porcupine.Ok {
		t.Fatal("checker accepted a historical read below the compaction floor")
	}
}
