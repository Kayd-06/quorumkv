package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/Kayd-06/quorumkv/kv"
	"github.com/Kayd-06/quorumkv/raft"
)

// RaftEvent is a real-time observability event emitted directly from the Raft
// Ready loop for the embedded cluster visualizer and SSE subscribers.
type RaftEvent struct {
	TimeMs       int64  `json:"time_ms"`
	Kind         string `json:"kind"`
	From         uint64 `json:"from,omitempty"`
	To           uint64 `json:"to,omitempty"`
	Term         uint64 `json:"term"`
	CommitIndex  uint64 `json:"commit_index,omitempty"`
	AppliedIndex uint64 `json:"applied_index,omitempty"`
	Entries      int    `json:"entries,omitempty"`
	Role         string `json:"role,omitempty"`
	LeaderID     uint64 `json:"leader_id,omitempty"`
	Detail       string `json:"detail,omitempty"`
}

// LogEntryView represents one entry in a node's replicated Raft log.
type LogEntryView struct {
	Index     uint64 `json:"index"`
	Term      uint64 `json:"term"`
	Type      string `json:"type"`
	Committed bool   `json:"committed"`
	Summary   string `json:"summary"`
}

// NodeStateView is the live snapshot served by GET /debug/raft-state.
type NodeStateView struct {
	NodeID       uint64         `json:"node_id"`
	Role         string         `json:"role"`
	Term         uint64         `json:"term"`
	LeaderID     uint64         `json:"leader_id"`
	CommitIndex  uint64         `json:"commit_index"`
	AppliedIndex uint64         `json:"applied_index"`
	LastIndex    uint64         `json:"last_index"`
	Voters       []uint64       `json:"voters"`
	Learners     []uint64       `json:"learners"`
	OpsTotal     int64          `json:"ops_total"`
	LogEntries   []LogEntryView `json:"log_entries"`
	// SnapshotIndex is the last index compacted into a snapshot (0 if none).
	SnapshotIndex uint64 `json:"snapshot_index"`
	// FirstIndex is the first log index still present in the log (SnapshotIndex + 1).
	FirstIndex uint64 `json:"first_index"`
}

type eventBroker struct {
	mu   sync.RWMutex
	subs map[chan RaftEvent]struct{}
}

func newEventBroker() *eventBroker {
	return &eventBroker{subs: make(map[chan RaftEvent]struct{})}
}

func (b *eventBroker) subscribe() (chan RaftEvent, func()) {
	ch := make(chan RaftEvent, 128)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.subs, ch)
		b.mu.Unlock()
	}
}

func (b *eventBroker) publish(ev RaftEvent) {
	b.mu.RLock()
	for ch := range b.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	b.mu.RUnlock()
}

func summarizeEntry(e raft.Entry) (string, string) {
	switch e.Type {
	case raft.EntryConfChange:
		return "conf", "conf_change"
	default:
		if len(e.Data) == 0 {
			return "noop", "leader_noop"
		}
		if cmd, err := kv.DecodeCommand(e.Data); err == nil {
			switch cmd.Op {
			case kv.OpPut:
				val := string(cmd.Value)
				if len(val) > 96 {
					val = val[:96] + "…"
				}
				return "normal", fmt.Sprintf("PUT %s=%s", cmd.Key, val)
			case kv.OpDelete:
				return "normal", fmt.Sprintf("DEL %s", cmd.Key)
			case kv.OpCAS:
				return "normal", fmt.Sprintf("CAS %s", cmd.Key)
			case kv.OpTxn:
				if cmd.Txn != nil {
					return "normal", fmt.Sprintf("TXN if=%d then=%d else=%d", len(cmd.Txn.Compare), len(cmd.Txn.Then), len(cmd.Txn.Else))
				}
				return "normal", "TXN"
			case kv.OpCompact:
				return "normal", fmt.Sprintf("COMPACT rev=%d", cmd.CompactRev)
			}
		}
		return "normal", fmt.Sprintf("cmd(%dB)", len(e.Data))
	}
}

func (s *Server) emitMessages(msgs []raft.Message) {
	if s.events == nil {
		return
	}
	now := time.Now().UnixMilli()
	for _, m := range msgs {
		var kind string
		switch m.Type {
		case raft.MsgAppendEntries:
			kind = "append_entries"
		case raft.MsgRequestVote:
			kind = "request_vote"
		case raft.MsgPreVote:
			kind = "pre_vote"
		case raft.MsgInstallSnapshot:
			kind = "install_snapshot"
		case raft.MsgTimeoutNow:
			kind = "timeout_now"
		default:
			continue
		}
		s.events.publish(RaftEvent{
			TimeMs:      now,
			Kind:        kind,
			From:        uint64(m.From),
			To:          uint64(m.To),
			Term:        m.Term,
			CommitIndex: m.LeaderCommit,
			Entries:     len(m.Entries),
		})
	}
}

func (s *Server) recordLogCache(entries []raft.Entry, commitIdx uint64) {
	s.logCacheMu.Lock()
	defer s.logCacheMu.Unlock()
	for _, e := range entries {
		// Truncate any conflicting suffix at or after e.Index.
		cut := len(s.logCache)
		for i, existing := range s.logCache {
			if existing.Index >= e.Index {
				cut = i
				break
			}
		}
		s.logCache = s.logCache[:cut]
		typ, summary := summarizeEntry(e)
		s.logCache = append(s.logCache, LogEntryView{
			Index:     e.Index,
			Term:      e.Term,
			Type:      typ,
			Committed: e.Index <= commitIdx,
			Summary:   summary,
		})
	}
	if len(s.logCache) > 36 {
		s.logCache = append([]LogEntryView(nil), s.logCache[len(s.logCache)-36:]...)
	}
	for i := range s.logCache {
		s.logCache[i].Committed = s.logCache[i].Index <= commitIdx
	}
}

// NodeState returns a live snapshot of Raft state and recent log entries.
func (s *Server) NodeState() NodeStateView {
	s.cachedStatusMu.RLock()
	st := s.cachedStatus
	s.cachedStatusMu.RUnlock()

	voters := make([]uint64, len(st.ConfState.Voters))
	for i, id := range st.ConfState.Voters {
		voters[i] = uint64(id)
	}
	learners := make([]uint64, len(st.ConfState.Learners))
	for i, id := range st.ConfState.Learners {
		learners[i] = uint64(id)
	}

	entries, snapIdx, firstIdx := s.recentLogViews(st.CommitIndex)

	opsTotal := s.reqPutTotal.Load() + s.reqGetTotal.Load() + s.reqDelTotal.Load() + s.reqCASTotal.Load() + s.reqScanTotal.Load() + s.reqTxnTotal.Load() + s.reqReadTxnTotal.Load() + s.reqCompactTotal.Load()
	return NodeStateView{
		NodeID:        uint64(s.cfg.ID),
		Role:          st.Role.String(),
		Term:          st.Term,
		LeaderID:      uint64(st.Lead),
		CommitIndex:   st.CommitIndex,
		AppliedIndex:  st.LastApplied,
		LastIndex:     st.LastIndex,
		Voters:        voters,
		Learners:      learners,
		OpsTotal:      opsTotal,
		LogEntries:    entries,
		SnapshotIndex: snapIdx,
		FirstIndex:    firstIdx,
	}
}

// recentLogViews reads the node's persisted Raft log directly from storage so
// the view is correct after a process restart (when nothing has been appended
// since boot) and after log compaction. It returns up to the most recent 36
// entries still present in the log, the snapshot index, and the first index
// still available in the log.
func (s *Server) recentLogViews(commitIdx uint64) ([]LogEntryView, uint64, uint64) {
	if s.walStore == nil {
		return []LogEntryView{}, 0, 0
	}
	var snapIdx uint64
	if meta, err := s.walStore.SnapshotMetadata(); err == nil {
		snapIdx = meta.Index
	}
	first, err1 := s.walStore.FirstIndex()
	last, err2 := s.walStore.LastIndex()
	if err1 != nil || err2 != nil {
		return []LogEntryView{}, snapIdx, snapIdx + 1
	}
	lo := first
	if last >= 36 && last-35 > lo {
		lo = last - 35
	}
	out := []LogEntryView{}
	if last < lo {
		return out, snapIdx, first
	}
	raw, err := s.walStore.Entries(lo, last+1)
	if err != nil {
		return out, snapIdx, first
	}
	for _, e := range raw {
		if e.Index == 0 {
			continue
		}
		typ, summary := summarizeEntry(e)
		out = append(out, LogEntryView{
			Index:     e.Index,
			Term:      e.Term,
			Type:      typ,
			Committed: e.Index <= commitIdx,
			Summary:   summary,
		})
	}
	return out, snapIdx, first
}

// LocalKeys returns up to limit live key-value pairs from this node's local
// state machine for observability UIs (such as --ui-addr).
func (s *Server) LocalKeys(limit int) []kv.Item {
	if s.kvStore == nil {
		return nil
	}
	return s.kvStore.Scan("", "", "", limit)
}

// SubscribeEvents subscribes to real-time Raft events from this server.
func (s *Server) SubscribeEvents() (<-chan RaftEvent, func()) {
	return s.events.subscribe()
}

func (s *Server) handleDebugRaftState(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	writeJSON(w, http.StatusOK, s.NodeState())
}

func (s *Server) handleDebugRaftEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	ch, unsub := s.events.subscribe()
	defer unsub()

	// Send initial state snapshot immediately.
	st := s.NodeState()
	initEv := RaftEvent{
		TimeMs:       time.Now().UnixMilli(),
		Kind:         "state",
		From:         st.NodeID,
		Term:         st.Term,
		CommitIndex:  st.CommitIndex,
		AppliedIndex: st.AppliedIndex,
		Role:         st.Role,
		LeaderID:     st.LeaderID,
	}
	if b, err := json.Marshal(initEv); err == nil {
		fmt.Fprintf(w, "data: %s\n\n", b)
		flusher.Flush()
	}

	keepalive := time.NewTicker(10 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.sseStopCh:
			return
		case <-s.stopCh:
			return
		case <-keepalive.C:
			fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		case ev := <-ch:
			if b, err := json.Marshal(ev); err == nil {
				fmt.Fprintf(w, "data: %s\n\n", b)
				flusher.Flush()
			}
		}
	}
}
