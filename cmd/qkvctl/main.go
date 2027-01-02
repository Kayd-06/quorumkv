package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Kayd-06/quorumkv/client"
)

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: qkvctl [--endpoints host1:port1,host2:port2] [--timeout 10s] <command> [args]")
	fmt.Fprintln(os.Stderr, "")
	fmt.Fprintln(os.Stderr, "Commands:")
	fmt.Fprintln(os.Stderr, "  put <key> <value>")
	fmt.Fprintln(os.Stderr, "  get [--stale] [--rev N] <key>")
	fmt.Fprintln(os.Stderr, "  del <key>")
	fmt.Fprintln(os.Stderr, "  cas <key> <expected_value|__absent__> <new_value>")
	fmt.Fprintln(os.Stderr, "  scan [--prefix P] [--start S] [--end E] [--limit N] [--stale] [--rev N]")
	fmt.Fprintln(os.Stderr, "  compact <revision>")
	fmt.Fprintln(os.Stderr, "  txn            read a transaction from stdin")
	fmt.Fprintln(os.Stderr, "  status")
	fmt.Fprintln(os.Stderr, "  member add [--learner] <id> <grpc_addr>")
	fmt.Fprintln(os.Stderr, "  member promote <id>")
	fmt.Fprintln(os.Stderr, "  member remove <id>")
	fmt.Fprintln(os.Stderr, "  member list")
	fmt.Fprintln(os.Stderr, "  leader transfer [target_id]")
}

func main() {
	endpointsRaw := flag.String("endpoints", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "comma-separated gRPC endpoints")
	timeout := flag.Duration("timeout", 10*time.Second, "command timeout")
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
		rev := fs.Uint64("rev", 0, "read the key as of this MVCC revision (0 = latest)")
		_ = fs.Parse(subArgs)
		if fs.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl get [--stale] [--rev N] <key>")
			os.Exit(2)
		}
		var opts []client.GetOption
		if *stale {
			opts = append(opts, client.WithStale())
		}
		if *rev != 0 {
			opts = append(opts, client.WithRevision(*rev))
		}
		res, err := cl.GetWithRevision(ctx, fs.Arg(0), opts...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get failed: %v\n", err)
			os.Exit(1)
		}
		if *rev != 0 {
			fmt.Printf("revision: %d\n", res.Revision)
		}
		if !res.Found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		if *rev != 0 {
			fmt.Printf("create_revision: %d\nmod_revision: %d\nversion: %d\n", res.KV.CreateRevision, res.KV.ModRevision, res.KV.Version)
		}
		fmt.Println(string(res.KV.Value))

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
		rev := fs.Uint64("rev", 0, "scan as of this MVCC revision (0 = latest)")
		_ = fs.Parse(subArgs)
		var opts []client.GetOption
		if *stale {
			opts = append(opts, client.WithStale())
		}
		if *rev != 0 {
			opts = append(opts, client.WithRevision(*rev))
		}
		res, err := cl.ScanWithRevision(ctx, *prefix, *startKey, *endKey, *limit, opts...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "scan failed: %v\n", err)
			os.Exit(1)
		}
		if *rev != 0 {
			fmt.Printf("revision: %d\n", res.Revision)
		}
		for _, it := range res.Items {
			if *rev != 0 {
				fmt.Printf("%s=%s create_revision=%d mod_revision=%d version=%d\n", it.Key, string(it.Value), it.CreateRevision, it.ModRevision, it.Version)
			} else {
				fmt.Printf("%s=%s\n", it.Key, string(it.Value))
			}
		}

	case "compact":
		if len(subArgs) != 1 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl compact <revision>")
			os.Exit(2)
		}
		rev, err := strconv.ParseUint(subArgs[0], 10, 64)
		if err != nil || rev == 0 {
			fmt.Fprintln(os.Stderr, "compact: revision must be a positive integer")
			os.Exit(2)
		}
		res, err := cl.Compact(ctx, rev)
		if err != nil {
			fmt.Fprintf(os.Stderr, "compact failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("compacted_revision=%d revision=%d duplicate=%v\n", res.CompactedRevision, res.Revision, res.Duplicate)

	case "txn":
		if err := runTxn(ctx, cl, subArgs); err != nil {
			fmt.Fprintf(os.Stderr, "txn failed: %v\n", err)
			os.Exit(1)
		}

	case "status":
		for _, ep := range endpoints {
			st, err := cl.Status(ctx, ep)
			if err != nil {
				fmt.Printf("%s: ERROR (%v)\n", ep, err)
				continue
			}
			fmt.Printf("%s: node=%d role=%s term=%d leader=%d(%s) commit=%d applied=%d snap=%d voters=%d learners=%d\n",
				ep, st.NodeId, st.Role, st.Term, st.LeaderId, st.LeaderAddr, st.CommitIndex, st.LastApplied, st.SnapshotIndex, len(st.Peers), len(st.Learners))
		}

	case "member":
		if len(subArgs) == 0 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl member <add|promote|remove|list> ...")
			os.Exit(2)
		}
		switch subArgs[0] {
		case "add":
			fs := flag.NewFlagSet("member add", flag.ExitOnError)
			learner := fs.Bool("learner", false, "add as non-voting learner without auto-promotion")
			_ = fs.Parse(subArgs[1:])
			if fs.NArg() != 2 {
				fmt.Fprintln(os.Stderr, "usage: qkvctl member add [--learner] <id> <grpc_addr>")
				os.Exit(2)
			}
			id, err := strconv.ParseUint(fs.Arg(0), 10, 64)
			if err != nil || id == 0 {
				fmt.Fprintf(os.Stderr, "invalid node id %q\n", fs.Arg(0))
				os.Exit(2)
			}
			if err := cl.AddMember(ctx, id, fs.Arg(1), *learner); err != nil {
				fmt.Fprintf(os.Stderr, "member add failed: %v\n", err)
				os.Exit(1)
			}
			if *learner {
				fmt.Printf("added learner %d (%s)\n", id, fs.Arg(1))
			} else {
				fmt.Printf("added and promoted voter %d (%s)\n", id, fs.Arg(1))
			}

		case "promote":
			if len(subArgs) != 2 {
				fmt.Fprintln(os.Stderr, "usage: qkvctl member promote <id>")
				os.Exit(2)
			}
			id, err := strconv.ParseUint(subArgs[1], 10, 64)
			if err != nil || id == 0 {
				fmt.Fprintf(os.Stderr, "invalid node id %q\n", subArgs[1])
				os.Exit(2)
			}
			if err := cl.PromoteMember(ctx, id); err != nil {
				fmt.Fprintf(os.Stderr, "member promote failed: %v\n", err)
				os.Exit(1)
			}
			fmt.Printf("promoted %d to voter\n", id)

		case "remove":
			if len(subArgs) != 2 {
				fmt.Fprintln(os.Stderr, "usage: qkvctl member remove <id>")
				os.Exit(2)
			}
			id, err := strconv.ParseUint(subArgs[1], 10, 64)
			if err != nil || id == 0 {
				fmt.Fprintf(os.Stderr, "invalid node id %q\n", subArgs[1])
				os.Exit(2)
			}
			if err := cl.RemoveMember(ctx, id); err != nil {
				fmt.Fprintf(os.Stderr, "member remove failed: %v\n", err)
				os.Exit(1)
			}
			fmt.Printf("removed member %d\n", id)

		case "list":
			resp, err := cl.ListMembers(ctx)
			if err != nil {
				fmt.Fprintf(os.Stderr, "member list failed: %v\n", err)
				os.Exit(1)
			}
			for _, m := range resp.Members {
				role := "voter"
				if m.IsLearner {
					role = "learner"
				}
				leadMark := ""
				if m.IsLeader {
					leadMark = " [leader]"
				}
				fmt.Printf("id=%d addr=%s role=%s match=%d%s\n", m.Id, m.Addr, role, m.MatchIndex, leadMark)
			}

		default:
			fmt.Fprintf(os.Stderr, "unknown member subcommand %q\n", subArgs[0])
			os.Exit(2)
		}

	case "leader":
		if len(subArgs) == 0 || subArgs[0] != "transfer" {
			fmt.Fprintln(os.Stderr, "usage: qkvctl leader transfer [target_id]")
			os.Exit(2)
		}
		var targetID uint64
		if len(subArgs) == 2 {
			id, err := strconv.ParseUint(subArgs[1], 10, 64)
			if err != nil {
				fmt.Fprintf(os.Stderr, "invalid target id %q\n", subArgs[1])
				os.Exit(2)
			}
			targetID = id
		} else if len(subArgs) > 2 {
			fmt.Fprintln(os.Stderr, "usage: qkvctl leader transfer [target_id]")
			os.Exit(2)
		}
		if err := cl.TransferLeader(ctx, targetID); err != nil {
			fmt.Fprintf(os.Stderr, "leader transfer failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")

	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", cmd)
		usage()
		os.Exit(2)
	}
}
