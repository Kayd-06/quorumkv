package jepsen

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"
)

// OpKind identifies a key-value or register operation in a recorded history.
type OpKind string

const (
	OpGet    OpKind = "get"
	OpPut    OpKind = "put"
	OpDelete OpKind = "delete"
	OpCAS    OpKind = "cas"
)

// KVInput is the client request recorded in a Porcupine operation.
type KVInput struct {
	Op       OpKind `json:"op"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	Expected string `json:"expected,omitempty"`
}

// KVOutput is the client response recorded in a Porcupine operation.
// Unknown=true marks operations that timed out or errored with an indeterminate
// outcome; they are kept in the history as pending-forever rather than dropped.
type KVOutput struct {
	Found   bool   `json:"found,omitempty"`
	Value   string `json:"value,omitempty"`
	Swapped bool   `json:"swapped,omitempty"`
	Unknown bool   `json:"unknown,omitempty"`
	Err     string `json:"err,omitempty"`
}

type kvState struct {
	Exists bool
	Value  string
}

// KVModel returns a Porcupine model covering Put, Get, Delete, and CAS,
// partitioned by key so multi-key histories check in milliseconds.
func KVModel() porcupine.Model {
	return porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := make(map[string][]porcupine.Operation)
			for _, op := range history {
				in := op.Input.(KVInput)
				byKey[in.Key] = append(byKey[in.Key], op)
			}
			keys := make([]string, 0, len(byKey))
			for k := range byKey {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			parts := make([][]porcupine.Operation, 0, len(keys))
			for _, k := range keys {
				parts = append(parts, byKey[k])
			}
			return parts
		},
		Init: func() any {
			return kvState{}
		},
		Step: func(state any, input any, output any) (bool, any) {
			st := state.(kvState)
			in := input.(KVInput)
			out := output.(KVOutput)

			switch in.Op {
			case OpGet:
				if out.Unknown {
					return true, st
				}
				if !st.Exists {
					return !out.Found, st
				}
				return out.Found && out.Value == st.Value, st

			case OpPut:
				// For both acknowledged and unknown (pending-forever) puts,
				// transitioning to {true, Value} is sound because unknown ops
				// have Return = maxReturn + 1: if the put never took effect,
				// Porcupine can linearize it after all completed operations.
				return true, kvState{Exists: true, Value: in.Value}

			case OpDelete:
				return true, kvState{Exists: false, Value: ""}

			case OpCAS:
				matches := (in.Expected == "" && !st.Exists) || (st.Exists && st.Value == in.Expected)
				if out.Unknown {
					if matches {
						return true, kvState{Exists: true, Value: in.Value}
					}
					return true, st
				}
				if out.Swapped {
					if !matches {
						return false, st
					}
					return true, kvState{Exists: true, Value: in.Value}
				}
				if matches {
					return false, st
				}
				return true, st

			default:
				return false, st
			}
		},
		Equal: func(s1, s2 any) bool {
			return s1.(kvState) == s2.(kvState)
		},
		DescribeOperation: func(input, output any) string {
			in := input.(KVInput)
			out := output.(KVOutput)
			switch in.Op {
			case OpGet:
				if out.Unknown {
					return fmt.Sprintf("get(%q) -> ?(unknown)", in.Key)
				}
				if !out.Found {
					return fmt.Sprintf("get(%q) -> <nil>", in.Key)
				}
				return fmt.Sprintf("get(%q) -> %q", in.Key, out.Value)
			case OpPut:
				if out.Unknown {
					return fmt.Sprintf("put(%q, %q) -> ?(unknown)", in.Key, in.Value)
				}
				return fmt.Sprintf("put(%q, %q) -> ok", in.Key, in.Value)
			case OpDelete:
				if out.Unknown {
					return fmt.Sprintf("del(%q) -> ?(unknown)", in.Key)
				}
				return fmt.Sprintf("del(%q) -> ok", in.Key)
			case OpCAS:
				if out.Unknown {
					return fmt.Sprintf("cas(%q, %q->%q) -> ?(unknown)", in.Key, in.Expected, in.Value)
				}
				return fmt.Sprintf("cas(%q, %q->%q) -> %v", in.Key, in.Expected, in.Value, out.Swapped)
			default:
				return fmt.Sprintf("%s(%q)", in.Op, in.Key)
			}
		},
		DescribeState: func(state any) string {
			st := state.(kvState)
			if !st.Exists {
				return "<nil>"
			}
			return fmt.Sprintf("%q", st.Value)
		},
	}
}

// RegisterModel returns a Porcupine model for single-key linearizable register
// stress testing (Get, Put, CAS on a single register).
func RegisterModel() porcupine.Model {
	m := KVModel()
	m.Partition = nil
	return m
}

// FinalizeHistory normalizes timestamps and ensures every Unknown operation
// stays in the history as pending-forever (Return = maxReturn + 1) rather than
// being dropped.
func FinalizeHistory(ops []porcupine.Operation) []porcupine.Operation {
	if len(ops) == 0 {
		return nil
	}
	out := make([]porcupine.Operation, len(ops))
	copy(out, ops)

	minCall := out[0].Call
	maxReturn := out[0].Return
	for _, op := range out {
		if op.Call < minCall {
			minCall = op.Call
		}
		if op.Return > maxReturn {
			maxReturn = op.Return
		}
	}
	pendingReturn := maxReturn - minCall + 1
	for i := range out {
		out[i].Call -= minCall
		isUnknown := false
		switch o := out[i].Output.(type) {
		case KVOutput:
			isUnknown = o.Unknown
		case MVCCOutput:
			isUnknown = o.Unknown
		}
		if isUnknown {
			out[i].Return = pendingReturn
		} else {
			out[i].Return -= minCall
			if out[i].Return < out[i].Call {
				out[i].Return = out[i].Call
			}
		}
	}
	return out
}

// CheckResult summarizes a Porcupine verification run and its saved artifacts.
type CheckResult struct {
	Result       porcupine.CheckResult
	TotalOps     int
	CompletedOps int
	UnknownOps   int
	CheckTime    time.Duration
	HTMLPath     string
	JSONPath     string
}

// CheckHistory verifies ops against model with Porcupine and writes the HTML
// visualization and JSON history to artifactDir (when non-empty).
func CheckHistory(name string, model porcupine.Model, rawOps []porcupine.Operation, timeout time.Duration, artifactDir string) (*CheckResult, error) {
	ops := FinalizeHistory(rawOps)
	completed, unknown := 0, 0
	for _, op := range ops {
		isUnknown := false
		switch o := op.Output.(type) {
		case KVOutput:
			isUnknown = o.Unknown
		case MVCCOutput:
			isUnknown = o.Unknown
		}
		if isUnknown {
			unknown++
		} else {
			completed++
		}
	}

	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(model, ops, timeout)
	elapsed := time.Since(start)

	cr := &CheckResult{
		Result:       res,
		TotalOps:     len(ops),
		CompletedOps: completed,
		UnknownOps:   unknown,
		CheckTime:    elapsed,
	}

	if artifactDir != "" {
		if err := os.MkdirAll(artifactDir, 0o755); err != nil {
			return cr, fmt.Errorf("mkdir artifact dir: %w", err)
		}
		htmlPath := filepath.Join(artifactDir, name+".html")
		if err := porcupine.VisualizePath(model, info, htmlPath); err != nil {
			return cr, fmt.Errorf("write porcupine html: %w", err)
		}
		cr.HTMLPath = htmlPath

		jsonPath := filepath.Join(artifactDir, name+".json")
		raw, err := json.MarshalIndent(ops, "", "  ")
		if err != nil {
			return cr, fmt.Errorf("marshal history json: %w", err)
		}
		if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
			return cr, fmt.Errorf("write history json: %w", err)
		}
		cr.JSONPath = jsonPath
	}

	return cr, nil
}
