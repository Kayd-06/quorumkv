package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	pb "github.com/Kayd-06/quorumkv/proto"
	"github.com/Kayd-06/quorumkv/raft"
)

func (s *Server) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/v1/status", s.handleHTTPStatus)
	mux.HandleFunc("/v1/members", s.handleHTTPMembers)
	mux.HandleFunc("/v1/members/", s.handleHTTPMemberByID)
	mux.HandleFunc("/v1/leader/transfer", s.handleHTTPLeaderTransfer)
	mux.HandleFunc("/v1/scan", s.handleHTTPScan)
	mux.HandleFunc("/v1/cas/", s.handleHTTPCAS)
	mux.HandleFunc("/v1/kv/", s.handleHTTPKV)
	mux.HandleFunc("/debug/raft-state", s.handleDebugRaftState)
	mux.HandleFunc("/debug/raft-events", s.handleDebugRaftEvents)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	s.cachedStatusMu.RLock()
	st := s.cachedStatus
	s.cachedStatusMu.RUnlock()
	if st.Lead == 0 {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("no leader\n"))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready\n"))
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	s.cachedStatusMu.RLock()
	st := s.cachedStatus
	s.cachedStatusMu.RUnlock()
	ws := s.walStore.Stats()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var b strings.Builder
	fmt.Fprintf(&b, "# HELP quorumkv_raft_term Current Raft term.\n# TYPE quorumkv_raft_term gauge\nquorumkv_raft_term %d\n", st.Term)
	isLeader := 0
	if st.Role == raft.RoleLeader {
		isLeader = 1
	}
	fmt.Fprintf(&b, "# HELP quorumkv_raft_is_leader 1 if this node is the current Raft leader.\n# TYPE quorumkv_raft_is_leader gauge\nquorumkv_raft_is_leader %d\n", isLeader)
	fmt.Fprintf(&b, "# HELP quorumkv_raft_commit_index Highest committed Raft log index.\n# TYPE quorumkv_raft_commit_index gauge\nquorumkv_raft_commit_index %d\n", st.CommitIndex)
	fmt.Fprintf(&b, "# HELP quorumkv_raft_applied_index Highest applied Raft log index.\n# TYPE quorumkv_raft_applied_index gauge\nquorumkv_raft_applied_index %d\n", st.LastApplied)
	fmt.Fprintf(&b, "# HELP quorumkv_raft_snapshot_index Last compacted snapshot index.\n# TYPE quorumkv_raft_snapshot_index gauge\nquorumkv_raft_snapshot_index %d\n", st.SnapshotIndex)
	fmt.Fprintf(&b, "# HELP quorumkv_kv_keys Number of keys in the KV state machine.\n# TYPE quorumkv_kv_keys gauge\nquorumkv_kv_keys %d\n", s.kvStore.Len())
	fmt.Fprintf(&b, "# HELP quorumkv_kv_requests_total Total KV RPC requests by operation.\n# TYPE quorumkv_kv_requests_total counter\n")
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"put\"} %d\n", s.reqPutTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"get\"} %d\n", s.reqGetTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"delete\"} %d\n", s.reqDelTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"cas\"} %d\n", s.reqCASTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"scan\"} %d\n", s.reqScanTotal.Load())
	fmt.Fprintf(&b, "# HELP quorumkv_kv_reads_total Total reads by consistency mode.\n# TYPE quorumkv_kv_reads_total counter\n")
	fmt.Fprintf(&b, "quorumkv_kv_reads_total{mode=\"read_index\"} %d\n", s.reqReadIdx.Load())
	fmt.Fprintf(&b, "quorumkv_kv_reads_total{mode=\"leader_lease\"} %d\n", s.reqLeaseRead.Load())
	fmt.Fprintf(&b, "quorumkv_kv_reads_total{mode=\"stale\"} %d\n", s.reqStaleRead.Load())
	fmt.Fprintf(&b, "# HELP quorumkv_kv_not_leader_total Total requests rejected due to not being leader.\n# TYPE quorumkv_kv_not_leader_total counter\nquorumkv_kv_not_leader_total %d\n", s.reqNotLeader.Load())
	fmt.Fprintf(&b, "# HELP quorumkv_wal_fsyncs_total Total WAL fsync syscalls.\n# TYPE quorumkv_wal_fsyncs_total counter\nquorumkv_wal_fsyncs_total %d\n", ws.FsyncCount)
	fmt.Fprintf(&b, "# HELP quorumkv_wal_bytes_written_total Total WAL bytes written.\n# TYPE quorumkv_wal_bytes_written_total counter\nquorumkv_wal_bytes_written_total %d\n", ws.BytesWritten)
	_, _ = io.WriteString(w, b.String())
}

func (s *Server) handleHTTPStatus(w http.ResponseWriter, r *http.Request) {
	resp, err := s.Status(r.Context(), &pb.StatusRequest{})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHTTPKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key required"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		stale := r.URL.Query().Get("stale") == "true"
		req := &pb.GetRequest{Key: key, Stale: stale}
		resp, err := s.Get(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.Get(r.Context(), req)
			}
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
			return
		}
		if !resp.Found {
			writeJSON(w, http.StatusNotFound, map[string]any{"found": false, "key": key})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"found": true, "key": key, "value": string(resp.Value)})

	case http.MethodPut:
		body, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var payload struct {
			Value    string `json:"value"`
			ClientID uint64 `json:"client_id"`
			SeqNum   uint64 `json:"seq_num"`
		}
		valBytes := body
		if err := json.Unmarshal(body, &payload); err == nil && (payload.Value != "" || payload.ClientID != 0 || strings.Contains(string(body), "\"value\"")) {
			valBytes = []byte(payload.Value)
		}
		req := &pb.PutRequest{Key: key, Value: valBytes, ClientId: payload.ClientID, SeqNum: payload.SeqNum}
		resp, err := s.Put(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.Put(r.Context(), req)
			}
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": key, "duplicate": resp.Duplicate})

	case http.MethodDelete:
		req := &pb.DeleteRequest{Key: key}
		resp, err := s.Delete(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.Delete(r.Context(), req)
			}
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": resp.Deleted, "key": key})

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleHTTPCAS(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/v1/cas/")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key required"})
		return
	}
	var payload struct {
		ExpectedExists bool   `json:"expected_exists"`
		ExpectedValue  string `json:"expected_value"`
		NewValue       string `json:"new_value"`
		ClientID       uint64 `json:"client_id"`
		SeqNum         uint64 `json:"seq_num"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req := &pb.CASRequest{
		Key:            key,
		ExpectedExists: payload.ExpectedExists,
		ExpectedValue:  []byte(payload.ExpectedValue),
		NewValue:       []byte(payload.NewValue),
		ClientId:       payload.ClientID,
		SeqNum:         payload.SeqNum,
	}
	resp, err := s.CompareAndSwap(r.Context(), req)
	if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
		if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
			resp, err = fc.CompareAndSwap(r.Context(), req)
		}
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if resp.NotLeader {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"swapped":        resp.Swapped,
		"current_exists": resp.CurrentExists,
		"current_value":  string(resp.CurrentValue),
		"duplicate":      resp.Duplicate,
	})
}

func (s *Server) handleHTTPScan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	req := &pb.ScanRequest{
		Prefix:   q.Get("prefix"),
		StartKey: q.Get("start"),
		EndKey:   q.Get("end"),
		Limit:    uint32(max(0, limit)),
		Stale:    q.Get("stale") == "true",
	}
	resp, err := s.Scan(r.Context(), req)
	if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
		if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
			resp, err = fc.Scan(r.Context(), req)
		}
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if resp.NotLeader {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
		return
	}
	type jsonItem struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	out := make([]jsonItem, len(resp.Items))
	for i, it := range resp.Items {
		out[i] = jsonItem{Key: it.Key, Value: string(it.Value)}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}


func (s *Server) handleHTTPMembers(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		resp, err := s.ListMembers(r.Context(), &pb.ListMembersRequest{})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, resp)

	case http.MethodPost:
		var body struct {
			ID      uint64 `json:"id"`
			Addr    string `json:"addr"`
			Learner bool   `json:"learner"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		req := &pb.AddMemberRequest{NodeId: body.ID, Addr: body.Addr, Learner: body.Learner}
		resp, err := s.AddMember(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.AddMember(r.Context(), req)
			}
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no leader"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": body.ID, "learner": body.Learner})

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleHTTPMemberByID(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/members/")
	if strings.HasSuffix(rest, "/promote") && r.Method == http.MethodPost {
		idStr := strings.TrimSuffix(rest, "/promote")
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || id == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid member id"})
			return
		}
		req := &pb.PromoteMemberRequest{NodeId: id}
		resp, err := s.PromoteMember(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.PromoteMember(r.Context(), req)
			}
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no leader"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "promoted": id})
		return
	}

	if r.Method == http.MethodDelete {
		id, err := strconv.ParseUint(rest, 10, 64)
		if err != nil || id == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid member id"})
			return
		}
		req := &pb.RemoveMemberRequest{NodeId: id}
		resp, err := s.RemoveMember(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.RemoveMember(r.Context(), req)
			}
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no leader"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": id})
		return
	}

	w.WriteHeader(http.StatusMethodNotAllowed)
}

func (s *Server) handleHTTPLeaderTransfer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		TargetID uint64 `json:"target_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	req := &pb.TransferLeaderRequest{TargetId: body.TargetID}
	resp, err := s.TransferLeader(r.Context(), req)
	if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
		if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
			resp, err = fc.TransferLeader(r.Context(), req)
		}
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if resp.NotLeader {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no leader"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "target_id": body.TargetID})
}
