package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Kayd-06/quorumkv/client"
)

func usage() {
	fmt.Fprintf(os.Stderr, `Usage: qkvctl [--endpoints host1:port1,host2:port2] [--timeout 5s] <command> [args]

Commands:
  put <key> <value>
  get [--stale] <key>
  del <key>
  cas <key> <expected_value|__absent__> <new_value>
  scan [--prefix P] [--start S] [--end E] [--limit N] [--stale]
  status
`)
}

func main() {
	endpointsRaw := flag.String("endpoints", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "comma-separated gRPC endpoints")
	timeout := flag.Duration("timeout", 5*time.Second, "command timeout")
	flag.Usage = usage
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	var endpoints []string
	for _, ep := range strings.Split(*endpointsRaw, ",") {
		ep = strings.TrimSpace(ep)
		if ep != "" {
			endpoints = append(endpoints, ep)
		}
	}

	cl, err := client.New(endpoints)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = cl.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	cmd := args[0]
	subArgs := args[1:]

	switch cmd {
	case "put":
		if len(subArgs) != 2 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl put <key> <value>")
			os.Exit(2)
		}
		if err := cl.Put(ctx, subArgs[0], []byte(subArgs[1])); err != nil {
			fmt.Fprintf(os.Stderr, "put failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")

	case "get":
		fs := flag.NewFlagSet("get", flag.ExitOnError)
		stale := fs.Bool("stale", false, "allow stale/serializable local read")
		_ = fs.Parse(subArgs)
		if fs.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl get [--stale] <key>")
			os.Exit(2)
		}
		var opts []client.GetOption
		if *stale {
			opts = append(opts, client.WithStale())
		}
		val, found, err := cl.Get(ctx, fs.Arg(0), opts...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get failed: %v\n", err)
			os.Exit(1)
		}
		if !found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(string(val))

	case "del":
		if len(subArgs) != 1 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl del <key>")
			os.Exit(2)
		}
		deleted, err := cl.Delete(ctx, subArgs[0])
		if err != nil {
			fmt.Fprintf(os.Stderr, "del failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("deleted=%v\n", deleted)

	case "cas":
		if len(subArgs) != 3 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl cas <key> <expected_value|__absent__> <new_value>")
			os.Exit(2)
		}
		expExists := subArgs[1] != "__absent__"
		var expVal []byte
		if expExists {
			expVal = []byte(subArgs[1])
		}
		res, err := cl.CompareAndSwap(ctx, subArgs[0], expExists, expVal, []byte(subArgs[2]))
		if err != nil {
			fmt.Fprintf(os.Stderr, "cas failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("swapped=%v current_exists=%v current_value=%q\n", res.Swapped, res.CurrentExists, string(res.CurrentValue))

	case "scan":
		fs := flag.NewFlagSet("scan", flag.ExitOnError)
		prefix := fs.String("prefix", "", "key prefix filter")
		startKey := fs.String("start", "", "start key (inclusive)")
		endKey := fs.String("end", "", "end key (exclusive)")
		limit := fs.Int("limit", 0, "max items (0 = unlimited)")
		stale := fs.Bool("stale", false, "allow stale/serializable local scan")
		_ = fs.Parse(subArgs)
		var opts []client.GetOption
		if *stale {
			opts = append(opts, client.WithStale())
		}
		items, err := cl.Scan(ctx, *prefix, *startKey, *endKey, *limit, opts...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "scan failed: %v\n", err)
			os.Exit(1)
		}
		for _, it := range items {
			fmt.Printf("%s=%s\n", it.Key, string(it.Value))
		}

	case "status":
		for _, ep := range endpoints {
			st, err := cl.Status(ctx, ep)
			if err != nil {
				fmt.Printf("%s: ERROR (%v)\n", ep, err)
				continue
			}
			fmt.Printf("%s: node=%d role=%s term=%d leader=%d(%s) commit=%d applied=%d snap=%d\n",
				ep, st.NodeId, st.Role, st.Term, st.LeaderId, st.LeaderAddr, st.CommitIndex, st.LastApplied, st.SnapshotIndex)
		}

	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", cmd)
		usage()
		os.Exit(2)
	}
}
