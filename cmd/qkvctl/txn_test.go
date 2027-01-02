package main

import (
	"strings"
	"testing"
)

func TestParseTxn(t *testing.T) {
	in := `compares:
value("acct:a") = "100"
version("acct:b") > 0

success requests:
put acct:a 70
put "acct:b" "8 0"

failure requests:
get acct:a
del acct:b
`
	cmps, thenOps, elseOps, err := parseTxn(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(cmps) != 2 || len(thenOps) != 2 || len(elseOps) != 2 {
		t.Fatalf("parsed compares=%d then=%d else=%d", len(cmps), len(thenOps), len(elseOps))
	}
}

func TestParseTxnRejectsUnknownSection(t *testing.T) {
	if _, _, _, err := parseTxn(strings.NewReader("put a b\n")); err == nil {
		t.Fatal("expected error for operation before a section header")
	}
}

func TestParseTxnQuotedParenAndNegativeLimit(t *testing.T) {
	src := `
compares:
value("acct)a") = "100"

success requests:
put "acct)a" 70
`
	cmps, thenOps, _, err := parseTxn(strings.NewReader(src))
	if err != nil {
		t.Fatalf("parseTxn with paren in key: %v", err)
	}
	if len(cmps) != 1 || len(thenOps) != 1 {
		t.Fatalf("unexpected counts: %d %d", len(cmps), len(thenOps))
	}

	bad := `
success requests:
range a z -5
`
	if _, _, _, err := parseTxn(strings.NewReader(bad)); err == nil {
		t.Fatalf("expected error for negative range limit")
	}
}
