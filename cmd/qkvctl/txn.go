package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/Kayd-06/quorumkv/client"
)

// runTxn reads an etcdctl-style transaction from stdin and commits it.
//
//	compares:
//	value("acct:a") = "100"
//
//	success requests:
//	put acct:a 70
//	put acct:b 80
//
//	failure requests:
//	get acct:a
func runTxn(ctx context.Context, cl *client.Client, args []string) error {
	if len(args) != 0 {
		return fmt.Errorf("usage: qkvctl txn   (transaction is read from stdin)")
	}
	cmps, thenOps, elseOps, err := parseTxn(os.Stdin)
	if err != nil {
		return err
	}
	res, err := cl.Txn(ctx).If(cmps...).Then(thenOps...).Else(elseOps...).Commit()
	if err != nil {
		return err
	}
	if res.Succeeded {
		fmt.Println("SUCCESS")
	} else {
		fmt.Println("FAILURE")
	}
	fmt.Printf("revision: %d\n", res.Revision)
	printTxnResults(res.Responses)
	return nil
}

func printTxnResults(rs []client.TxnOpResult) {
	for _, r := range rs {
		switch r.Type {
		case "get":
			if !r.Found {
				fmt.Printf("%s: (not found)\n", r.Key)
				continue
			}
			fmt.Println(r.KV.Key)
			fmt.Println(string(r.KV.Value))
		case "range":
			for _, it := range r.Items {
				fmt.Println(it.Key)
				fmt.Println(string(it.Value))
			}
		case "put":
			fmt.Printf("put %s\n", r.Key)
		case "delete":
			fmt.Printf("deleted=%v %s\n", r.Deleted, r.Key)
		}
	}
}

func parseTxn(r io.Reader) ([]client.Cmp, []client.Op, []client.Op, error) {
	sc := bufio.NewScanner(r)
	section := ""
	var cmps []client.Cmp
	var thenOps, elseOps []client.Op
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		switch strings.ToLower(line) {
		case "compares:":
			section = "compares"
			continue
		case "success requests:", "then:":
			section = "then"
			continue
		case "failure requests:", "else:":
			section = "else"
			continue
		}
		switch section {
		case "compares":
			c, err := parseCompareLine(line)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("line %d: %w", lineNo, err)
			}
			cmps = append(cmps, c)
		case "then", "else":
			op, err := parseOpLine(line)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("line %d: %w", lineNo, err)
			}
			if section == "then" {
				thenOps = append(thenOps, op)
			} else {
				elseOps = append(elseOps, op)
			}
		default:
			return nil, nil, nil, fmt.Errorf("line %d: expected a compares, success requests, or failure requests header", lineNo)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, nil, nil, err
	}
	return cmps, thenOps, elseOps, nil
}

func findClosingParen(s string, open int) int {
	inQuote := false
	escaped := false
	for i := open + 1; i < len(s); i++ {
		ch := s[i]
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuote = false
			}
			continue
		}
		if ch == '"' {
			inQuote = true
			continue
		}
		if ch == ')' {
			return i
		}
	}
	return -1
}

func parseCompareLine(line string) (client.Cmp, error) {
	open := strings.IndexByte(line, '(')
	close := -1
	if open > 0 {
		close = findClosingParen(line, open)
	}
	if open <= 0 || close < open {
		return client.Cmp{}, fmt.Errorf("compare must look like target(\"key\") op value")
	}
	target := strings.ToLower(strings.TrimSpace(line[:open]))
	key, err := unquoteToken(strings.TrimSpace(line[open+1 : close]))
	if err != nil {
		return client.Cmp{}, err
	}
	rest := strings.TrimSpace(line[close+1:])
	op, val, err := splitCompare(rest)
	if err != nil {
		return client.Cmp{}, err
	}
	switch target {
	case "value", "val":
		v, err := unquoteToken(val)
		if err != nil {
			return client.Cmp{}, err
		}
		return client.Value(key, op, v), nil
	case "version", "ver":
		n, err := strconv.ParseUint(strings.Trim(val, "\""), 10, 64)
		if err != nil {
			return client.Cmp{}, fmt.Errorf("version compare needs an integer: %w", err)
		}
		return client.Version(key, op, n), nil
	case "create", "createrevision", "create_revision":
		n, err := strconv.ParseUint(strings.Trim(val, "\""), 10, 64)
		if err != nil {
			return client.Cmp{}, fmt.Errorf("create revision compare needs an integer: %w", err)
		}
		return client.CreateRevision(key, op, n), nil
	case "mod", "modrevision", "mod_revision":
		n, err := strconv.ParseUint(strings.Trim(val, "\""), 10, 64)
		if err != nil {
			return client.Cmp{}, fmt.Errorf("mod revision compare needs an integer: %w", err)
		}
		return client.ModRevision(key, op, n), nil
	case "exists":
		b, err := strconv.ParseBool(strings.Trim(val, "\""))
		if err != nil {
			return client.Cmp{}, fmt.Errorf("exists compare needs true or false: %w", err)
		}
		if op != "=" && op != "!=" {
			return client.Cmp{}, fmt.Errorf("exists compare supports = or !=")
		}
		return client.Exists(key, op, b), nil
	default:
		return client.Cmp{}, fmt.Errorf("unknown compare target %q", target)
	}
}

func splitCompare(rest string) (string, string, error) {
	for _, op := range []string{"!=", "==", "=", "<", ">"} {
		if strings.HasPrefix(rest, op) {
			norm := op
			if op == "==" {
				norm = "="
			}
			return norm, strings.TrimSpace(rest[len(op):]), nil
		}
	}
	return "", "", fmt.Errorf("expected comparison operator =, !=, <, or >")
}

func parseOpLine(line string) (client.Op, error) {
	fields, err := splitFields(line)
	if err != nil {
		return client.Op{}, err
	}
	if len(fields) == 0 {
		return client.Op{}, fmt.Errorf("empty operation")
	}
	switch strings.ToLower(fields[0]) {
	case "put":
		if len(fields) < 3 {
			return client.Op{}, fmt.Errorf("put needs a key and a value")
		}
		return client.OpPut(fields[1], strings.Join(fields[2:], " ")), nil
	case "del", "delete":
		if len(fields) != 2 {
			return client.Op{}, fmt.Errorf("delete needs a key")
		}
		return client.OpDelete(fields[1]), nil
	case "get":
		if len(fields) != 2 {
			return client.Op{}, fmt.Errorf("get needs a key")
		}
		return client.OpGet(fields[1]), nil
	case "range", "scan":
		switch len(fields) {
		case 1:
			return client.OpRange(""), nil
		case 2:
			return client.OpRange(fields[1]), nil
		case 3:
			return client.OpRangeBounds(fields[1], fields[2], 0), nil
		case 4:
			n, err := strconv.Atoi(fields[3])
			if err != nil || n < 0 {
				return client.Op{}, fmt.Errorf("range limit must be a non-negative integer: %q", fields[3])
			}
			return client.OpRangeBounds(fields[1], fields[2], n), nil
		default:
			return client.Op{}, fmt.Errorf("range accepts a prefix, or start end [limit]")
		}
	default:
		return client.Op{}, fmt.Errorf("unknown operation %q", fields[0])
	}
}

func splitFields(line string) ([]string, error) {
	var out []string
	var cur strings.Builder
	inQuote := false
	escaped := false
	quoted := false
	flush := func() {
		if quoted || cur.Len() > 0 {
			out = append(out, cur.String())
		}
		cur.Reset()
		quoted = false
	}
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if inQuote {
			if escaped {
				cur.WriteByte(ch)
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuote = false
				continue
			}
			cur.WriteByte(ch)
			continue
		}
		if ch == '"' {
			inQuote = true
			quoted = true
			continue
		}
		if ch == ' ' || ch == '\t' {
			flush()
			continue
		}
		cur.WriteByte(ch)
	}
	if inQuote {
		return nil, fmt.Errorf("unterminated quote")
	}
	flush()
	return out, nil
}

func unquoteToken(s string) (string, error) {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '"' {
		return strconv.Unquote(s)
	}
	return s, nil
}
