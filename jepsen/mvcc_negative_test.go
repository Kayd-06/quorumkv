package jepsen

import (
	"testing"
	"time"

	"github.com/Kayd-06/quorumkv/kv"
	"github.com/anishathalye/porcupine"
)

// TestMVCCCheckerCatchesHalfAppliedTxn applies only the first write of a
// two-key transaction branch, then records the operation as if the whole
// branch had committed atomically. A concurrent snapshot observes the torn
// state. The checker must reject that history.
func TestMVCCCheckerCatchesHalfAppliedTxn(t *testing.T) {
	st := kv.NewStore()
	// Test-only fault: apply half of the branch as an ordinary put.
	st.Apply(kv.Command{Op: kv.OpPut, Key: "pair:L", Value: []byte("torn")})
	left, leftOK := st.Get("pair:L")
	right, rightOK := st.Get("pair:R")
	rev := st.Revision()

	hist := []porcupine.Operation{
		mvccOp(0, 1, 10, MVCCInput{Op: OpTxn, Then: []TxnStep{
			{Type: "put", Key: "pair:L", Value: "torn"},
			{Type: "put", Key: "pair:R", Value: "torn"},
		}}, MVCCOutput{Succeeded: true, Revision: rev}),
		mvccOp(1, 2, 9, MVCCInput{Op: OpReadTxn, Keys: []string{"pair:L", "pair:R"}}, MVCCOutput{
			Revision: rev,
			Reads: []MVCCRead{
				{Key: "pair:L", Found: leftOK, Value: string(left)},
				{Key: "pair:R", Found: rightOK, Value: string(right)},
			},
		}),
	}
	if !leftOK || rightOK {
		t.Fatalf("expected torn state, left=%v/%q right=%v/%q", leftOK, left, rightOK, right)
	}
	res, err := CheckHistory("", MVCCModel(), hist, 5*time.Second, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Result == porcupine.Ok {
		t.Fatal("checker accepted a half-applied transaction")
	}
	t.Logf("negative test: half-applied txn rejected with result=%v (left found=%v right found=%v rev=%d)", res.Result, leftOK, rightOK, rev)
}
