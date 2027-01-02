package ui

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"
	"time"

	"github.com/Kayd-06/quorumkv/server"
)

//go:embed static/*
var staticFS embed.FS

// ClusterSnapshot is the JSON payload returned by GET /api/cluster.
type ClusterSnapshot struct {
	DemoFaults bool           `json:"demo_faults"`
	Nodes      []NodeSnapshot `json:"nodes"`
	CutLinks   []LinkPair     `json:"cut_links"`
	Keys       []KVEntry      `json:"keys"`
	Throughput float64        `json:"throughput_ops_sec"`
	Timestamp  int64          `json:"timestamp_ms"`
}

// NodeSnapshot combines a node's liveness with its latest Raft state view.
type NodeSnapshot struct {
	ID            uint64                `json:"id"`
	Alive         bool                  `json:"alive"`
	Role          string                `json:"role"`
	Term          uint64                `json:"term"`
	LeaderID      uint64                `json:"leader_id"`
	CommitIndex   uint64                `json:"commit_index"`
	AppliedIndex  uint64                `json:"applied_index"`
	LastIndex     uint64                `json:"last_index"`
	Voters        []uint64              `json:"voters"`
	Learners      []uint64              `json:"learners"`
	OpsTotal      int64                 `json:"ops_total"`
	LogEntries    []server.LogEntryView `json:"log_entries"`
	SnapshotIndex uint64                `json:"snapshot_index"`
	FirstIndex    uint64                `json:"first_index"`
}

// LinkPair identifies an undirected link between two node IDs.
type LinkPair struct {
	A uint64 `json:"a"`
	B uint64 `json:"b"`
}

// KVEntry is a key-value pair displayed in the UI's live KV table.
type KVEntry struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Backend supplies live cluster state, SSE events, and optional demo fault
// controls to the embedded web UI.
type Backend interface {
	Snapshot() ClusterSnapshot
	Subscribe() (<-chan server.RaftEvent, func())
	DemoFaultsEnabled() bool
	KillNode(id uint64) error
	RestartNode(id uint64) error
	SetLinkCut(a, b uint64, cut bool) error
	HealAll() error
	PartitionMajority() error
	IsolateLeader() error
	PutKey(key, value string) error
	DeleteKey(key string) error
	TransferLeader(targetID uint64) error
	AddMember(id uint64) error
	RemoveMember(id uint64) error
}

// NewHandler returns an http.Handler serving the embedded 3D cluster visualizer
// and its real-time SSE + control APIs.
func NewHandler(b Backend) http.Handler {
	mux := http.NewServeMux()
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		panic(err)
	}
	fileServer := http.FileServer(http.FS(sub))

	mux.HandleFunc("/api/cluster", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, b.Snapshot())
	})

	mux.HandleFunc("/api/events", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		ch, unsub := b.Subscribe()
		defer unsub()

		// Flush headers and an initial SSE comment immediately so EventSource.onopen
		// fires right away even on a quiet node with no events yet.
		_, _ = w.Write([]byte(": connected\n\n"))
		flusher.Flush()

		keepalive := time.NewTicker(10 * time.Second)
		defer keepalive.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-keepalive.C:
				_, _ = w.Write([]byte(": ping\n\n"))
				flusher.Flush()
			case ev := <-ch:
				if raw, err := json.Marshal(ev); err == nil {
					_, _ = w.Write([]byte("data: "))
					_, _ = w.Write(raw)
					_, _ = w.Write([]byte("\n\n"))
					flusher.Flush()
				}
			}
		}
	})

	requireFaults := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return false
		}
		if !b.DemoFaultsEnabled() {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "demo fault controls are disabled (start with --demo-faults or qkvdemo)"})
			return false
		}
		return true
	}

	mux.HandleFunc("/api/control/kill", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		var req struct {
			NodeID uint64 `json:"node_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := b.KillNode(req.NodeID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/restart", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		var req struct {
			NodeID uint64 `json:"node_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := b.RestartNode(req.NodeID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/partition", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		var req struct {
			A   uint64 `json:"a"`
			B   uint64 `json:"b"`
			Cut bool   `json:"cut"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := b.SetLinkCut(req.A, req.B, req.Cut); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/heal-all", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		if err := b.HealAll(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/majority-split", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		if err := b.PartitionMajority(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/isolate-leader", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		if err := b.IsolateLeader(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/put", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		var req struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Key == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key required"})
			return
		}
		if err := b.PutKey(req.Key, req.Value); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		var req struct {
			Key string `json:"key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Key == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key required"})
			return
		}
		if err := b.DeleteKey(req.Key); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/transfer-leader", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		var req struct {
			TargetID uint64 `json:"target_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := b.TransferLeader(req.TargetID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/add-member", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		var req struct {
			NodeID uint64 `json:"node_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := b.AddMember(req.NodeID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/control/remove-member", func(w http.ResponseWriter, r *http.Request) {
		if !requireFaults(w, r) {
			return
		}
		var req struct {
			NodeID uint64 `json:"node_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := b.RemoveMember(req.NodeID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.Handle("/", fileServer)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
