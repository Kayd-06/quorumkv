package jepsen

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestJepsenMVCCTxnFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process Jepsen test in -short mode")
	}
	tmpDir := t.TempDir()
	binPath, err := BuildBinary(repoRoot(t), tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	cluster, err := StartCluster(binPath, tmpDir, 5, false)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Stop()

	dur := runDuration(8)
	if dur > 12*time.Second {
		dur = 12 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()

	var nemesisRep *NemesisReport
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		nemesisRep = RunNemesis(ctx, cluster, 7, 1800*time.Millisecond)
	}()

	ops, err := RunMVCCWorkload(ctx, cluster, 3, 2027)
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	if _, err := cluster.WaitLeader(10 * time.Second); err != nil {
		t.Fatalf("cluster failed to elect leader after healing: %v", err)
	}

	cr, err := CheckHistory("mvcc_txn_faults", MVCCModel(), ops, 60*time.Second, artifactDir(t))
	if err != nil {
		t.Fatalf("CheckHistory error: %v", err)
	}
	var txns, reads, histReads, compacts int
	for _, op := range ops {
		switch op.Input.(MVCCInput).Op {
		case OpTxn:
			txns++
		case OpReadTxn:
			if op.Input.(MVCCInput).Rev == 0 {
				reads++
			} else {
				histReads++
			}
		case OpCompact:
			compacts++
		}
	}
	t.Logf("MVCC Jepsen: result=%v ops=%d (completed=%d unknown=%d) txn=%d latest_readtxn=%d historical_readtxn=%d compact=%d faults=%d (sigkill=%d sigstop=%d part=%d membership=%d) check=%v",
		cr.Result, cr.TotalOps, cr.CompletedOps, cr.UnknownOps, txns, reads, histReads, compacts,
		nemesisRep.TotalFaults(), nemesisRep.SIGKILLs, nemesisRep.SIGSTOPs, nemesisRep.Partitions, nemesisRep.MembershipChanges, cr.CheckTime)
	if cr.Result != porcupine.Ok {
		t.Fatalf("LINEARIZABILITY VIOLATION in MVCC txn workload (result=%v, html=%s, json=%s)", cr.Result, cr.HTMLPath, cr.JSONPath)
	}
	if cr.CompletedOps < 20 {
		t.Fatalf("too few completed operations (%d)", cr.CompletedOps)
	}
}
