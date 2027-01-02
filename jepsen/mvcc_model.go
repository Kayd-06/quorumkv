package jepsen

import (
	"fmt"
	"sort"

	"github.com/anishathalye/porcupine"
)

// MVCC operation kinds recorded in a transaction history.
const (
	OpTxn       OpKind = "txn"
	OpReadTxn   OpKind = "readtxn"
	OpGetRev    OpKind = "getrev"
	OpCompact   OpKind = "compact"
	OpPutRev    OpKind = "putrev"
	OpDeleteRev OpKind = "deleterev"
)

// TxnCompare is one predicate in a recorded transaction.
type TxnCompare struct {
	Key    string `json:"key"`
	Target string `json:"target"` // value, version, create, mod, exists
	Op     string `json:"op"`     // =, !=, <, >
	Value  string `json:"value,omitempty"`
	Int    uint64 `json:"int,omitempty"`
	Exists bool   `json:"exists,omitempty"`
}

// TxnStep is one operation inside a transaction branch.
type TxnStep struct {
	Type  string `json:"type"` // get, put, delete
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// MVCCInput is a recorded MVCC request.
type MVCCInput struct {
	Op      OpKind       `json:"op"`
	Key     string       `json:"key,omitempty"`
	Value   string       `json:"value,omitempty"`
	Rev     uint64       `json:"rev,omitempty"`
	Compare []TxnCompare `json:"compare,omitempty"`
	Then    []TxnStep    `json:"then,omitempty"`
	Else    []TxnStep    `json:"else,omitempty"`
	Keys    []string     `json:"keys,omitempty"`
}

// MVCCRead is one observed key at a revision.
type MVCCRead struct {
	Key   string `json:"key"`
	Found bool   `json:"found"`
	Value string `json:"value,omitempty"`
}

// MVCCOutput is a recorded MVCC response.
type MVCCOutput struct {
	Unknown   bool       `json:"unknown,omitempty"`
	Succeeded bool       `json:"succeeded,omitempty"`
	Revision  uint64     `json:"revision,omitempty"`
	Found     bool       `json:"found,omitempty"`
	Value     string     `json:"value,omitempty"`
	Reads     []MVCCRead `json:"reads,omitempty"`
	Compacted uint64     `json:"compacted,omitempty"`
	ErrKind   string     `json:"err_kind,omitempty"` // "", "compacted", "future"
}

type mvccVer struct {
	Rev     uint64
	Exists  bool
	Value   string
	Create  uint64
	Mod     uint64
	Version uint64
}

type mvccState struct {
	Rev       uint64
	Compacted uint64
	Hist      map[string][]mvccVer
}

func cloneMVCC(st mvccState) mvccState {
	out := mvccState{Rev: st.Rev, Compacted: st.Compacted, Hist: make(map[string][]mvccVer, len(st.Hist))}
	for k, vs := range st.Hist {
		cp := make([]mvccVer, len(vs))
		copy(cp, vs)
		out.Hist[k] = cp
	}
	return out
}

func (st mvccState) at(key string, rev uint64) (mvccVer, bool) {
	vs := st.Hist[key]
	var cur mvccVer
	found := false
	for _, v := range vs {
		if v.Rev <= rev {
			cur = v
			found = true
		}
	}
	if !found || !cur.Exists {
		return mvccVer{}, false
	}
	return cur, true
}

func (st *mvccState) put(key, value string, rev uint64) {
	prev, live := st.latest(key)
	nv := mvccVer{Rev: rev, Exists: true, Value: value, Create: rev, Mod: rev, Version: 1}
	if live {
		nv.Create = prev.Create
		nv.Version = prev.Version + 1
	}
	st.Hist[key] = append(st.Hist[key], nv)
}

func (st mvccState) latest(key string) (mvccVer, bool) {
	vs := st.Hist[key]
	if len(vs) == 0 {
		return mvccVer{}, false
	}
	last := vs[len(vs)-1]
	if !last.Exists {
		return last, false
	}
	return last, true
}

func (st *mvccState) del(key string, rev uint64) bool {
	_, live := st.latest(key)
	if !live {
		return false
	}
	st.Hist[key] = append(st.Hist[key], mvccVer{Rev: rev, Exists: false, Mod: rev})
	return true
}

func cmpOK(op string, cmp int) bool {
	switch op {
	case "", "=":
		return cmp == 0
	case "!=":
		return cmp != 0
	case "<":
		return cmp < 0
	case ">":
		return cmp > 0
	}
	return false
}

func evalCompare(st mvccState, c TxnCompare) bool {
	kv, found := st.at(c.Key, st.Rev)
	switch c.Target {
	case "exists":
		eq := found == c.Exists
		if c.Op == "!=" {
			return !eq
		}
		return eq
	case "version":
		var actual uint64
		if found {
			actual = kv.Version
		}
		return cmpU64(actual, c.Int, c.Op)
	case "create":
		var actual uint64
		if found {
			actual = kv.Create
		}
		return cmpU64(actual, c.Int, c.Op)
	case "mod":
		var actual uint64
		if found {
			actual = kv.Mod
		}
		return cmpU64(actual, c.Int, c.Op)
	default: // value
		if !found {
			return c.Op == "!="
		}
		return cmpOK(c.Op, compareString(kv.Value, c.Value))
	}
}

func cmpU64(a, b uint64, op string) bool {
	cmp := 0
	if a < b {
		cmp = -1
	} else if a > b {
		cmp = 1
	}
	return cmpOK(op, cmp)
}

func compareString(a, b string) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func applyBranch(st mvccState, ops []TxnStep) (mvccState, []MVCCRead) {
	next := cloneMVCC(st)
	bumped := false
	txnRev := next.Rev
	ensure := func() uint64 {
		if !bumped {
			next.Rev++
			txnRev = next.Rev
			bumped = true
		}
		return txnRev
	}
	var reads []MVCCRead
	for _, op := range ops {
		switch op.Type {
		case "put":
			r := ensure()
			next.put(op.Key, op.Value, r)
		case "delete":
			if _, live := next.latest(op.Key); live {
				r := ensure()
				next.del(op.Key, r)
			}
		case "get":
			kv, found := next.at(op.Key, txnRev)
			reads = append(reads, MVCCRead{Key: op.Key, Found: found, Value: kv.Value})
		}
	}
	return next, reads
}

func readsMatch(got, want []MVCCRead) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i].Key != want[i].Key || got[i].Found != want[i].Found {
			return false
		}
		if got[i].Found && got[i].Value != want[i].Value {
			return false
		}
	}
	return true
}

func checkRev(st mvccState, rev uint64) string {
	if rev == 0 {
		return ""
	}
	if rev > st.Rev {
		return "future"
	}
	if rev < st.Compacted {
		return "compacted"
	}
	return ""
}

// MVCCModel checks atomic multi-key transactions, historical reads at a
// revision, plain writes, and compaction as one linearizable history.
// Histories are not partitioned by key, because a transaction spans keys.
func MVCCModel() porcupine.Model {
	return porcupine.Model{
		Init: func() any {
			return mvccState{Hist: map[string][]mvccVer{}}
		},
		Step: func(state any, input any, output any) (bool, any) {
			st := state.(mvccState)
			in := input.(MVCCInput)
			out := output.(MVCCOutput)

			switch in.Op {
			case OpPut, OpPutRev:
				next := cloneMVCC(st)
				next.Rev++
				next.put(in.Key, in.Value, next.Rev)
				if out.Unknown {
					return true, next
				}
				if out.Revision != 0 && out.Revision != next.Rev {
					return false, st
				}
				return true, next

			case OpDelete, OpDeleteRev:
				next := cloneMVCC(st)
				if _, live := next.latest(in.Key); live {
					next.Rev++
					next.del(in.Key, next.Rev)
				}
				return true, next

			case OpGet, OpGetRev:
				if out.Unknown {
					return true, st
				}
				if kind := checkRev(st, in.Rev); kind != "" {
					return out.ErrKind == kind, st
				}
				if out.ErrKind != "" {
					return false, st
				}
				target := in.Rev
				if target == 0 {
					target = st.Rev
				}
				if out.Revision != 0 && out.Revision != target {
					return false, st
				}
				kv, found := st.at(in.Key, target)
				if found != out.Found {
					return false, st
				}
				if found && kv.Value != out.Value {
					return false, st
				}
				return true, st

			case OpTxn:
				succeeded := true
				for _, c := range in.Compare {
					if !evalCompare(st, c) {
						succeeded = false
						break
					}
				}
				ops := in.Then
				if !succeeded {
					ops = in.Else
				}
				next, reads := applyBranch(st, ops)
				if out.Unknown {
					return true, next
				}
				if out.Succeeded != succeeded {
					return false, st
				}
				if out.Revision != next.Rev {
					return false, st
				}
				if len(out.Reads) > 0 && !readsMatch(out.Reads, reads) {
					return false, st
				}
				return true, next

			case OpReadTxn:
				if out.Unknown {
					return true, st
				}
				if kind := checkRev(st, in.Rev); kind != "" {
					return out.ErrKind == kind, st
				}
				if out.ErrKind != "" {
					return false, st
				}
				target := in.Rev
				if target == 0 {
					target = st.Rev
				}
				if out.Revision != target {
					return false, st
				}
				var reads []MVCCRead
				for _, key := range in.Keys {
					kv, found := st.at(key, target)
					reads = append(reads, MVCCRead{Key: key, Found: found, Value: kv.Value})
				}
				return readsMatch(out.Reads, reads), st

			case OpCompact:
				if out.Unknown {
					next := cloneMVCC(st)
					if in.Rev > 0 && in.Rev <= st.Rev && in.Rev >= st.Compacted {
						next.Compacted = in.Rev
					}
					return true, next
				}
				if in.Rev == 0 || in.Rev > st.Rev {
					return out.ErrKind == "future" || out.ErrKind == "invalid", st
				}
				if in.Rev < st.Compacted {
					return out.ErrKind == "compacted", st
				}
				if out.ErrKind != "" {
					return false, st
				}
				next := cloneMVCC(st)
				next.Compacted = in.Rev
				return true, next
			default:
				return false, st
			}
		},
		Equal: func(a, b any) bool {
			s1 := a.(mvccState)
			s2 := b.(mvccState)
			if s1.Rev != s2.Rev || s1.Compacted != s2.Compacted || len(s1.Hist) != len(s2.Hist) {
				return false
			}
			for k, vs := range s1.Hist {
				other, ok := s2.Hist[k]
				if !ok || len(vs) != len(other) {
					return false
				}
				for i := range vs {
					if vs[i] != other[i] {
						return false
					}
				}
			}
			return true
		},
		DescribeOperation: func(input, output any) string {
			in := input.(MVCCInput)
			out := output.(MVCCOutput)
			return fmt.Sprintf("%s key=%s rev=%d -> succeeded=%v rev=%d err=%s unknown=%v", in.Op, in.Key, in.Rev, out.Succeeded, out.Revision, out.ErrKind, out.Unknown)
		},
		DescribeState: func(state any) string {
			st := state.(mvccState)
			keys := make([]string, 0, len(st.Hist))
			for k := range st.Hist {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			return fmt.Sprintf("rev=%d compacted=%d keys=%v", st.Rev, st.Compacted, keys)
		},
	}
}
