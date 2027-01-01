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
				if len(val) > 14 {
					val = val[:14] + "..."
				}
				return "normal", fmt.Sprintf("PUT %s=%s", cmd.Key, val)
			case kv.OpDelete:
				return "normal", fmt.Sprintf("DEL %s", cmd.Key)
			case kv.OpCAS:
				return "normal", fmt.Sprintf("CAS %s", cmd.Key)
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

	s.logCacheMu.Lock()
	entries := make([]LogEntryView, len(s.logCache))
	copy(entries, s.logCache)
	s.logCacheMu.Unlock()

	opsTotal := s.reqPutTotal.Load() + s.reqGetTotal.Load() + s.reqDelTotal.Load() + s.reqCASTotal.Load() + s.reqScanTotal.Load()
	return NodeStateView{
		NodeID:       uint64(s.cfg.ID),
		Role:         st.Role.String(),
		Term:         st.Term,
		LeaderID:     uint64(st.Lead),
		CommitIndex:  st.CommitIndex,
		AppliedIndex: st.CommitIndex,
		LastIndex:    st.LastIndex,
		Voters:       voters,
		Learners:     learners,
		OpsTotal:     opsTotal,
		LogEntries:   entries,
	}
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