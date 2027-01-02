package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	mux.HandleFunc("/v1/txn", s.handleHTTPTxn)
	mux.HandleFunc("/v1/readtxn", s.handleHTTPReadTxn)
	mux.HandleFunc("/v1/compact", s.handleHTTPCompact)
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
	fmt.Fprintf(&b, "# HELP quorumkv_raft_proposals_dropped_total Total proposals dropped by flow control.\n# TYPE quorumkv_raft_proposals_dropped_total counter\nquorumkv_raft_proposals_dropped_total %d\n", s.reqProposalDropped.Load())
	fmt.Fprintf(&b, "# HELP quorumkv_raft_uncommitted_bytes Aggregate payload bytes of uncommitted entries on the leader.\n# TYPE quorumkv_raft_uncommitted_bytes gauge\nquorumkv_raft_uncommitted_bytes %d\n", st.UncommittedBytes)
	if len(st.Progress) > 0 {
		fmt.Fprintf(&b, "# HELP quorumkv_raft_follower_progress_state Per-follower replication state (0=Probe, 1=Replicate, 2=Snapshot).\n# TYPE quorumkv_raft_follower_progress_state gauge\n")
		peerIDs := make([]raft.NodeID, 0, len(st.Progress))
		for id := range st.Progress {
			peerIDs = append(peerIDs, id)
		}
		slices.Sort(peerIDs)
		for _, id := range peerIDs {
			fmt.Fprintf(&b, "quorumkv_raft_follower_progress_state{peer=\"%d\"} %d\n", id, st.Progress[id])
		}
	}
	fmt.Fprintf(&b, "# HELP quorumkv_kv_keys Number of keys in the KV state machine.\n# TYPE quorumkv_kv_keys gauge\nquorumkv_kv_keys %d\n", s.kvStore.Len())
	fmt.Fprintf(&b, "# HELP quorumkv_kv_requests_total Total KV RPC requests by operation.\n# TYPE quorumkv_kv_requests_total counter\n")
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"put\"} %d\n", s.reqPutTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"get\"} %d\n", s.reqGetTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"delete\"} %d\n", s.reqDelTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"cas\"} %d\n", s.reqCASTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"scan\"} %d\n", s.reqScanTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"txn\"} %d\n", s.reqTxnTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"read_txn\"} %d\n", s.reqReadTxnTotal.Load())
	fmt.Fprintf(&b, "quorumkv_kv_requests_total{op=\"compact\"} %d\n", s.reqCompactTotal.Load())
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
		rev, ok := parseRevQuery(w, r)
		if !ok {
			return
		}
		req := &pb.GetRequest{Key: key, Stale: stale, Revision: rev}
		resp, err := s.Get(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.Get(r.Context(), req)
			}
		}
		if err != nil {
			writeRPCError(w, err)
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
			return
		}
		if !resp.Found {
			writeJSON(w, http.StatusNotFound, map[string]any{"found": false, "key": key, "revision": resp.Revision})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"found": true, "key": key, "value": string(resp.Value),
			"revision": resp.Revision, "create_revision": resp.CreateRevision,
			"mod_revision": resp.ModRevision, "version": resp.Version,
		})

	case http.MethodPut:
		const maxHTTPBody = 4 * 1024 * 1024
		body, err := io.ReadAll(io.LimitReader(r.Body, maxHTTPBody+1))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if len(body) > maxHTTPBody {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body exceeds 4 MiB limit"})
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
			writeRPCError(w, err)
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "key": key, "duplicate": resp.Duplicate, "revision": resp.Revision})

	case http.MethodDelete:
		req := &pb.DeleteRequest{Key: key}
		resp, err := s.Delete(r.Context(), req)
		if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
			if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
				resp, err = fc.Delete(r.Context(), req)
			}
		}
		if err != nil {
			writeRPCError(w, err)
			return
		}
		if resp.NotLeader {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": resp.Deleted, "key": key, "revision": resp.Revision})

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
		writeRPCError(w, err)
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
		"revision":       resp.Revision,
	})
}

func (s *Server) handleHTTPScan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	var limit uint32
	if rawLimit := q.Get("limit"); rawLimit != "" {
		parsed, err := strconv.ParseUint(rawLimit, 10, 32)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit"})
			return
		}
		limit = uint32(parsed)
	}
	req := &pb.ScanRequest{
		Prefix:   q.Get("prefix"),
		StartKey: q.Get("start"),
		EndKey:   q.Get("end"),
		Limit:    limit,
		Stale:    q.Get("stale") == "true",
	}
	rev, ok := parseRevQuery(w, r)
	if !ok {
		return
	}
	req.Revision = rev
	resp, err := s.Scan(r.Context(), req)
	if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
		if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
			resp, err = fc.Scan(r.Context(), req)
		}
	}
	if err != nil {
		writeRPCError(w, err)
		return
	}
	if resp.NotLeader {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
		return
	}
	out := make([]jsonKV, len(resp.Items))
	for i, it := range resp.Items {
		out[i] = kvToJSON(it)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out, "revision": resp.Revision})
}

func (s *Server) handleHTTPMembers(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		resp, err := s.ListMembers(r.Context(), &pb.ListMembersRequest{})
		if err != nil {
			writeRPCError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, resp)

	case http.MethodPost:
		var body struct {
			ID      uint64 `json:"id"`
			Addr    string `json:"addr"`
			Learner bool   `json:"learner"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&body); err != nil {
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
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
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

func parseRevQuery(w http.ResponseWriter, r *http.Request) (uint64, bool) {
	raw := r.URL.Query().Get("rev")
	if raw == "" {
		return 0, true
	}
	rev, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid rev"})
		return 0, false
	}
	return rev, true
}

// writeRPCError maps gRPC status codes from local handlers or forwarded calls
// to HTTP status codes.
func writeRPCError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.OutOfRange:
			code = http.StatusGone
		case codes.InvalidArgument:
			code = http.StatusBadRequest
		case codes.ResourceExhausted:
			w.Header().Set("Retry-After", "1")
			code = http.StatusTooManyRequests
		}
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

type jsonKV struct {
	Key            string `json:"key"`
	Value          string `json:"value"`
	CreateRevision uint64 `json:"create_revision,omitempty"`
	ModRevision    uint64 `json:"mod_revision,omitempty"`
	Version        uint64 `json:"version,omitempty"`
}

func kvToJSON(it *pb.KeyValue) jsonKV {
	if it == nil {
		return jsonKV{}
	}
	return jsonKV{
		Key:            it.Key,
		Value:          string(it.Value),
		CreateRevision: it.CreateRevision,
		ModRevision:    it.ModRevision,
		Version:        it.Version,
	}
}

type jsonTxnOpResult struct {
	Type    string   `json:"type"`
	Key     string   `json:"key,omitempty"`
	Found   bool     `json:"found,omitempty"`
	KV      *jsonKV  `json:"kv,omitempty"`
	Items   []jsonKV `json:"items,omitempty"`
	Deleted bool     `json:"deleted,omitempty"`
}

func txnResultsToJSON(rs []*pb.TxnOpResult) []jsonTxnOpResult {
	out := make([]jsonTxnOpResult, len(rs))
	for i, r := range rs {
		jr := jsonTxnOpResult{Type: strings.ToLower(strings.TrimPrefix(r.Type.String(), "TXN_OP_")), Key: r.Key, Found: r.Found, Deleted: r.Deleted}
		if r.Kv != nil {
			kv := kvToJSON(r.Kv)
			jr.KV = &kv
		}
		if r.Type == pb.TxnOpType_TXN_OP_RANGE {
			jr.Items = make([]jsonKV, len(r.Items))
			for j, it := range r.Items {
				jr.Items[j] = kvToJSON(it)
			}
		}
		out[i] = jr
	}
	return out
}

// jsonTxn is the HTTP JSON form of a transaction. Values are strings.
type jsonTxnOp struct {
	Type     string `json:"type"`
	Key      string `json:"key"`
	Value    string `json:"value"`
	Prefix   string `json:"prefix"`
	StartKey string `json:"start"`
	EndKey   string `json:"end"`
	Limit    uint32 `json:"limit"`
}

type jsonCompare struct {
	Key    string `json:"key"`
	Target string `json:"target"`
	Op     string `json:"op"`
	Int    uint64 `json:"int"`
	Value  string `json:"value"`
	Exists bool   `json:"exists"`
}

func jsonOpsToProto(ops []jsonTxnOp) ([]*pb.TxnOp, error) {
	out := make([]*pb.TxnOp, 0, len(ops))
	for _, op := range ops {
		var t pb.TxnOpType
		switch strings.ToLower(op.Type) {
		case "get":
			t = pb.TxnOpType_TXN_OP_GET
		case "range", "scan":
			t = pb.TxnOpType_TXN_OP_RANGE
		case "put":
			t = pb.TxnOpType_TXN_OP_PUT
		case "delete", "del":
			t = pb.TxnOpType_TXN_OP_DELETE
		default:
			return nil, fmt.Errorf("unknown txn op type %q", op.Type)
		}
		out = append(out, &pb.TxnOp{
			Type: t, Key: op.Key, Value: []byte(op.Value), Prefix: op.Prefix,
			StartKey: op.StartKey, EndKey: op.EndKey, Limit: op.Limit,
		})
	}
	return out, nil
}

func jsonComparesToProto(cs []jsonCompare) ([]*pb.Compare, error) {
	out := make([]*pb.Compare, 0, len(cs))
	for _, c := range cs {
		var target pb.CompareTarget
		switch strings.ToLower(c.Target) {
		case "", "value":
			target = pb.CompareTarget_COMPARE_TARGET_VALUE
		case "version":
			target = pb.CompareTarget_COMPARE_TARGET_VERSION
		case "create", "create_revision":
			target = pb.CompareTarget_COMPARE_TARGET_CREATE_REVISION
		case "mod", "mod_revision":
			target = pb.CompareTarget_COMPARE_TARGET_MOD_REVISION
		case "exists":
			target = pb.CompareTarget_COMPARE_TARGET_EXISTS
		default:
			return nil, fmt.Errorf("unknown compare target %q", c.Target)
		}
		var op pb.CompareOp
		switch c.Op {
		case "", "=", "==":
			op = pb.CompareOp_COMPARE_OP_EQUAL
		case "!=":
			op = pb.CompareOp_COMPARE_OP_NOT_EQUAL
		case "<":
			op = pb.CompareOp_COMPARE_OP_LESS
		case ">":
			op = pb.CompareOp_COMPARE_OP_GREATER
		default:
			return nil, fmt.Errorf("unknown compare op %q", c.Op)
		}
		out = append(out, &pb.Compare{
			Key: c.Key, Target: target, Op: op, IntValue: c.Int,
			BytesValue: []byte(c.Value), Exists: c.Exists,
		})
	}
	return out, nil
}

func (s *Server) handleHTTPTxn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Compare  []jsonCompare `json:"compare"`
		Then     []jsonTxnOp   `json:"then"`
		Else     []jsonTxnOp   `json:"else"`
		ClientID uint64        `json:"client_id"`
		SeqNum   uint64        `json:"seq_num"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	cmps, err := jsonComparesToProto(body.Compare)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	thenOps, err := jsonOpsToProto(body.Then)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	elseOps, err := jsonOpsToProto(body.Else)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req := &pb.TxnRequest{Compare: cmps, ThenOps: thenOps, ElseOps: elseOps, ClientId: body.ClientID, SeqNum: body.SeqNum}
	resp, err := s.Txn(r.Context(), req)
	if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
		if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
			resp, err = fc.Txn(r.Context(), req)
		}
	}
	if err != nil {
		writeRPCError(w, err)
		return
	}
	if resp.NotLeader {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"succeeded": resp.Succeeded, "revision": resp.Revision,
		"responses": txnResultsToJSON(resp.Responses), "duplicate": resp.Duplicate,
	})
}

func (s *Server) handleHTTPReadTxn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Revision uint64      `json:"revision"`
		Ops      []jsonTxnOp `json:"ops"`
		Stale    bool        `json:"stale"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ops, err := jsonOpsToProto(body.Ops)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req := &pb.ReadTxnRequest{Revision: body.Revision, Ops: ops, Stale: body.Stale}
	resp, err := s.ReadTxn(r.Context(), req)
	if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
		if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
			resp, err = fc.ReadTxn(r.Context(), req)
		}
	}
	if err != nil {
		writeRPCError(w, err)
		return
	}
	if resp.NotLeader {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"revision": resp.Revision, "responses": txnResultsToJSON(resp.Responses)})
}

func (s *Server) handleHTTPCompact(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Revision uint64 `json:"revision"`
		ClientID uint64 `json:"client_id"`
		SeqNum   uint64 `json:"seq_num"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req := &pb.CompactRequest{Revision: body.Revision, ClientId: body.ClientID, SeqNum: body.SeqNum}
	resp, err := s.Compact(r.Context(), req)
	if err == nil && resp.NotLeader && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" {
		if fc, ferr := s.getForwardClient(resp.LeaderHint.LeaderAddr); ferr == nil {
			resp, err = fc.Compact(r.Context(), req)
		}
	}
	if err != nil {
		writeRPCError(w, err)
		return
	}
	if resp.NotLeader {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "leader": resp.LeaderHint})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"compacted": resp.Compacted, "compacted_revision": resp.CompactedRevision,
		"revision": resp.Revision, "duplicate": resp.Duplicate,
	})
}
