package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Kayd-06/quorumkv/client"
)

func runMVCCBench(clusterSize int, workload string, conc, opsPerWorker, opsPerTxn int, syncWAL bool) (Result, error) {
	srvs, cl, tmp, err := startCluster(clusterSize, false, syncWAL)
	if err != nil {
		return Result{}, err
	}
	defer stopCluster(srvs, cl, tmp)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Seed keys and remember a revision for historical reads.
	var histRev uint64
	for i := 0; i < 8; i++ {
		key := fmt.Sprintf("hist-%d", i)
		if err := cl.Put(ctx, key, []byte("seed-value")); err != nil {
			return Result{}, err
		}
	}
	got, err := cl.GetWithRevision(ctx, "hist-0")
	if err != nil {
		return Result{}, err
	}
	histRev = got.Revision

	if workload == "hist_after_compact" {
		if _, err := cl.Compact(ctx, histRev); err != nil {
			return Result{}, err
		}
	}
	if workload == "put_after_compact" || workload == "txn_after_compact" {
		cur, err := cl.GetWithRevision(ctx, "hist-0")
		if err != nil {
			return Result{}, err
		}
		if _, err := cl.Compact(ctx, cur.Revision); err != nil {
			return Result{}, err
		}
	}

	totalOps := conc * opsPerWorker
	lats := make([]time.Duration, totalOps)
	var (
		wg       sync.WaitGroup
		firstErr error
		errMu    sync.Mutex
	)
	start := time.Now()
	for w := range conc {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			base := worker * opsPerWorker
			for i := range opsPerWorker {
				opStart := time.Now()
				opCtx, opCancel := context.WithTimeout(context.Background(), 10*time.Second)
				var opErr error
				switch workload {
				case "put", "put_after_compact":
					opErr = cl.Put(opCtx, fmt.Sprintf("k-%d-%d", worker, i), []byte("value-payload"))
				case "txn", "txn_after_compact":
					ops := make([]client.Op, opsPerTxn)
					for k := 0; k < opsPerTxn; k++ {
						ops[k] = client.OpPut(fmt.Sprintf("txn-%d-%d-%d", worker, i, k), "value-payload")
					}
					_, opErr = cl.Txn(opCtx).Then(ops...).Commit()
				case "hist_read", "hist_after_compact":
					_, opErr = cl.GetWithRevision(opCtx, fmt.Sprintf("hist-%d", i%8), client.WithRevision(histRev))
				case "latest_read":
					_, opErr = cl.GetWithRevision(opCtx, fmt.Sprintf("hist-%d", i%8))
				}
				opCancel()
				lats[base+i] = time.Since(opStart)
				if opErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("%s: %w", workload, opErr)
					}
					errMu.Unlock()
					return
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if firstErr != nil {
		return Result{}, firstErr
	}
	slices.Sort(lats)
	name := workload
	if opsPerTxn > 0 && (workload == "txn" || workload == "txn_after_compact") {
		name = fmt.Sprintf("%s_%dops", workload, opsPerTxn)
	}
	return Result{
		ClusterSize: clusterSize,
		Workload:    name,
		Concurrency: conc,
		Ops:         totalOps,
		Elapsed:     elapsed,
		Throughput:  float64(totalOps) / elapsed.Seconds(),
		P50:         lats[len(lats)/2],
		P99:         lats[int(float64(len(lats)-1)*0.99)],
	}, nil
}
