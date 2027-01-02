#!/usr/bin/env bash
# Reproduce the replication pipelining benchmark (OFF vs ON) and write raw + summary CSVs.
#
# Usage: bench/run_pipelining.sh [repeats] [ops-per-client]
#   repeats         runs per configuration (default 3)
#   ops-per-client  operations per client in each run (default 100)
#
# Outputs:
#   bench/results_pipelining_raw.csv      one row per run
#   bench/results_pipelining.csv          median and min-max spread per configuration, with ON/OFF ratios
#   bench/results_pipelining.md           markdown tables (same data as the summary CSV)
set -euo pipefail
cd "$(dirname "$0")/.."

REPEATS="${1:-3}"
OPS="${2:-100}"

go run ./bench -pipelining -repeats "$REPEATS" -ops-per-client "$OPS" -csv bench/results_pipelining_raw.csv
go run ./bench/pipelining_summary.go bench/results_pipelining_raw.csv bench/results_pipelining.csv bench/results_pipelining.md
