package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"time"
)

func runMVCCMain(csvOut string, syncWAL bool) {
	type tc struct {
		workload  string
		conc      int
		perWorker int
		opsPerTxn int
	}
	cases := []tc{
		{"put", 1, 200, 0},
		{"put", 8, 80, 0},
		{"put", 32, 40, 0},
		{"txn", 1, 200, 2},
		{"txn", 8, 80, 2},
		{"txn", 32, 40, 2},
		{"txn", 8, 80, 4},
		{"txn", 8, 80, 8},
		{"latest_read", 8, 80, 0},
		{"hist_read", 8, 80, 0},
		{"hist_after_compact", 8, 40, 0},
		{"put_after_compact", 8, 80, 0},
		{"txn_after_compact", 8, 80, 2},
	}
	var results []Result
	for _, n := range []int{3, 5} {
		for _, c := range cases {
			r, err := runMVCCBench(n, c.workload, c.conc, c.perWorker, c.opsPerTxn, syncWAL)
			if err != nil {
				fmt.Fprintf(os.Stderr, "bench error (%d-node %s conc=%d): %v\n", n, c.workload, c.conc, err)
				os.Exit(1)
			}
			results = append(results, r)
			fmt.Printf("%d-node %-22s conc=%2d ops=%4d | %8.0f ops/sec | p50=%8v p99=%8v\n",
				r.ClusterSize, r.Workload, r.Concurrency, r.Ops, r.Throughput, r.P50.Round(time.Microsecond), r.P99.Round(time.Microsecond))
		}
	}
	if csvOut != "" {
		f, err := os.Create(csvOut)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create csv: %v\n", err)
			os.Exit(1)
		}
		w := csv.NewWriter(f)
		_ = w.Write([]string{"cluster_nodes", "workload", "concurrency", "ops", "throughput_ops_sec", "p50_ms", "p99_ms"})
		for _, r := range results {
			_ = w.Write([]string{
				strconv.Itoa(r.ClusterSize),
				r.Workload,
				strconv.Itoa(r.Concurrency),
				strconv.Itoa(r.Ops),
				fmt.Sprintf("%.1f", r.Throughput),
				fmt.Sprintf("%.3f", float64(r.P50.Microseconds())/1000.0),
				fmt.Sprintf("%.3f", float64(r.P99.Microseconds())/1000.0),
			})
		}
		w.Flush()
		_ = f.Close()
	}
}
