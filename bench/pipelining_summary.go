//go:build ignore

// pipelining_summary.go aggregates bench/results_pipelining_raw.csv into median
// and min-max spreads per configuration, plus ON/OFF ratios.
//
//	go run ./bench/pipelining_summary.go <raw.csv> <summary.csv> <summary.md>
package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"sort"
	"strconv"
)

type run struct {
	thr, p50, p99 float64
	errs          int
}

type key struct {
	scenario, workload string
	nodes, clients     int
}

func median(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func minmax(v []float64) (float64, float64) {
	lo, hi := v[0], v[0]
	for _, x := range v {
		if x < lo {
			lo = x
		}
		if x > hi {
			hi = x
		}
	}
	return lo, hi
}

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: pipelining_summary <raw.csv> <summary.csv> <summary.md>")
		os.Exit(2)
	}
	f, err := os.Open(os.Args[1])
	if err != nil {
		panic(err)
	}
	recs, err := csv.NewReader(f).ReadAll()
	f.Close()
	if err != nil {
		panic(err)
	}
	data := map[key]map[string][]run{}
	var order []key
	totalErrs := 0
	for _, r := range recs[1:] {
		nodes, _ := strconv.Atoi(r[1])
		clients, _ := strconv.Atoi(r[3])
		errs, _ := strconv.Atoi(r[7])
		thr, _ := strconv.ParseFloat(r[9], 64)
		p50, _ := strconv.ParseFloat(r[10], 64)
		p99, _ := strconv.ParseFloat(r[11], 64)
		k := key{r[0], r[2], nodes, clients}
		if _, ok := data[k]; !ok {
			data[k] = map[string][]run{}
			order = append(order, k)
		}
		data[k][r[4]] = append(data[k][r[4]], run{thr, p50, p99, errs})
		totalErrs += errs
	}

	col := func(rs []run, get func(run) float64) []float64 {
		out := make([]float64, len(rs))
		for i, r := range rs {
			out[i] = get(r)
		}
		return out
	}
	thr := func(r run) float64 { return r.thr }
	p50 := func(r run) float64 { return r.p50 }
	p99 := func(r run) float64 { return r.p99 }

	cf, err := os.Create(os.Args[2])
	if err != nil {
		panic(err)
	}
	cw := csv.NewWriter(cf)
	_ = cw.Write([]string{"scenario", "nodes", "workload", "clients", "runs_per_mode",
		"off_thr_median", "off_thr_min", "off_thr_max", "on_thr_median", "on_thr_min", "on_thr_max", "thr_ratio_on_off",
		"off_p50_median_ms", "off_p50_min_ms", "off_p50_max_ms", "on_p50_median_ms", "on_p50_min_ms", "on_p50_max_ms",
		"off_p99_median_ms", "off_p99_min_ms", "off_p99_max_ms", "on_p99_median_ms", "on_p99_min_ms", "on_p99_max_ms", "errors"})

	md, err := os.Create(os.Args[3])
	if err != nil {
		panic(err)
	}
	scenarios := []string{}
	seen := map[string]bool{}
	for _, k := range order {
		if !seen[k.scenario] {
			seen[k.scenario] = true
			scenarios = append(scenarios, k.scenario)
		}
	}
	ff := func(x float64) string { return strconv.FormatFloat(x, 'f', -1, 64) }
	spread := func(v []float64, dec int) string {
		lo, hi := minmax(v)
		return fmt.Sprintf("%.*f [%.*f-%.*f]", dec, median(v), dec, lo, dec, hi)
	}
	for _, sc := range scenarios {
		fmt.Fprintf(md, "#### Scenario: %s\n\n", sc)
		fmt.Fprintln(md, "| Nodes | Workload | Clients | OFF ops/s median [min-max] | ON ops/s median [min-max] | ON/OFF | OFF p50 ms | ON p50 ms | OFF p99 ms | ON p99 ms |")
		fmt.Fprintln(md, "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
		for _, k := range order {
			if k.scenario != sc {
				continue
			}
			off, on := data[k]["off"], data[k]["on"]
			ot, nt := col(off, thr), col(on, thr)
			o50, n50 := col(off, p50), col(on, p50)
			o99, n99 := col(off, p99), col(on, p99)
			errs := 0
			for _, r := range append(append([]run{}, off...), on...) {
				errs += r.errs
			}
			ratio := median(nt) / median(ot)
			olo, ohi := minmax(ot)
			nlo, nhi := minmax(nt)
			o50lo, o50hi := minmax(o50)
			n50lo, n50hi := minmax(n50)
			o99lo, o99hi := minmax(o99)
			n99lo, n99hi := minmax(n99)
			_ = cw.Write([]string{k.scenario, strconv.Itoa(k.nodes), k.workload, strconv.Itoa(k.clients), strconv.Itoa(len(off)),
				ff(median(ot)), ff(olo), ff(ohi), ff(median(nt)), ff(nlo), ff(nhi), fmt.Sprintf("%.2f", ratio),
				ff(median(o50)), ff(o50lo), ff(o50hi), ff(median(n50)), ff(n50lo), ff(n50hi),
				ff(median(o99)), ff(o99lo), ff(o99hi), ff(median(n99)), ff(n99lo), ff(n99hi), strconv.Itoa(errs)})
			fmt.Fprintf(md, "| %d | %s | %d | %s | %s | %.2fx | %s | %s | %s | %s |\n",
				k.nodes, k.workload, k.clients, spread(ot, 0), spread(nt, 0), ratio,
				spread(o50, 2), spread(n50, 2), spread(o99, 2), spread(n99, 2))
		}
		fmt.Fprintln(md)
	}
	cw.Flush()
	cf.Close()
	md.Close()
	fmt.Printf("summary written: %s, %s (total operation errors across all runs: %d)\n", os.Args[2], os.Args[3], totalErrs)
}
