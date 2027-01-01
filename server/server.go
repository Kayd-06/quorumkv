package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Kayd-06/quorumkv/kv"
	pb "github.com/Kayd-06/quorumkv/proto"
	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/wal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Config configures a quorumkv server node.
type Config struct {
	ID                raft.NodeID
	Peers             map[raft.NodeID]string // nodeID -> gRPC address
	DataDir           string
	GRPCAddr          string
	HTTPAddr          string
	TickInterval      time.Duration
	ElectionTick      int
	HeartbeatTick     int
	SnapshotThreshold uint64
	// EnableLeaseRead enables the optional leader-lease linearizable read path
	// (avoids a ReadIndex heartbeat RTT). Assumes bounded clock drift between
	// nodes strictly less than (ElectionTick/2) * TickInterval.
	EnableLeaseRead bool
	Sync            bool
	WALSegmentSize  int64
}

func (c *Config) setDefaults() {
	if c.TickInterval <= 0 {
		c.TickInterval = 50 * time.Millisecond
	}
	if c.ElectionTick <= 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick <= 0 {
		c.HeartbeatTick = 1
	}
}

type proposeWaiter struct {
	term uint64
	ch   chan proposeOutcome
}

type proposeOutcome struct {
	res kv.Result
	err error
}

type proposeCall struct {
	data []byte
	ch   chan proposeOutcome
}

type readIndexCall struct {
	ch chan readIndexOutcome
}

type readIndexOutcome struct {
	err error
}

type pendingReadWaiter struct {
	id          uint64
	confirmedAt uint64
	confirmed   bool
	ch          chan readIndexOutcome
}

// Server hosts a single quorumkv Raft node with WAL persistence, KV state
// machine, gRPC Raft/KV API, HTTP/JSON gateway, and Prometheus /metrics.
type Server struct {
	pb.UnimplementedRaftTransportServer
	pb.UnimplementedKVServer

	cfg       Config
	walStore  *wal.Store
	kvStore   *kv.Store
	rn        *raft.RawNode
	transport *grpcTransport

	grpcSrv *grpc.Server
	grpcLis net.Listener
	httpSrv *http.Server
	httpLis net.Listener

	stepCh    chan raft.Message
	proposeCh chan proposeCall
	readCh    chan readIndexCall
	statusCh  chan chan raft.Status
	stopCh    chan struct{}
	doneCh    chan struct{}
	stopOnce  sync.Once

	applied        uint64
	lastSnapIdx    uint64
	proposeWaiters map[uint64]*proposeWaiter
	nextReadCtxID  uint64
	readWaiters    map[uint64]*pendingReadWaiter
	peerAckTimes   map[raft.NodeID]time.Time
	leaseTerm      uint64

	reqPutTotal    atomic.Int64
	reqGetTotal    atomic.Int64
	reqDelTotal    atomic.Int64
	reqCASTotal    atomic.Int64
	reqScanTotal   atomic.Int64
	reqReadIdx     atomic.Int64
	reqLeaseRead   atomic.Int64
	reqStaleRead   atomic.Int64
	reqNotLeader   atomic.Int64
	cachedStatusMu sync.RWMutex
	cachedStatus   raft.Status

	fwdMu      sync.Mutex
	fwdClients map[string]pb.KVClient
	fwdConns   []*grpc.ClientConn
}

// Start creates and starts a quorumkv Server. Call Stop() for graceful shutdown.
func Start(cfg Config) (*Server, error) {
	cfg.setDefaults()
	if cfg.ID == 0 {
		return nil, errors.New("server: Config.ID must be non-zero")
	}
	if len(cfg.Peers) == 0 {
		return nil, errors.New("server: Config.Peers must not be empty")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("server: Config.DataDir must not be empty")
	}

	walOpts := wal.DefaultOptions()
	walOpts.Sync = cfg.Sync
	walOpts.GroupCommit = cfg.Sync
	if cfg.WALSegmentSize > 0 {
		walOpts.SegmentSize = cfg.WALSegmentSize
	}
	ws, err := wal.Open(cfg.DataDir, walOpts)
	if err != nil {
		return nil, fmt.Errorf("server: open wal: %w", err)
	}

	ks := kv.NewStore()
	snap, err := ws.Snapshot()
	if err != nil {
		_ = ws.Close()
		return nil, fmt.Errorf("server: load snapshot: %w", err)
	}
	var applied uint64
	if !snap.IsEmpty() {
		if err := ks.Restore(snap.Data); err != nil {
			_ = ws.Close()
			return nil, fmt.Errorf("server: restore kv snapshot: %w", err)
		}
		applied = snap.Metadata.Index
	}

	peerIDs := make([]raft.NodeID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		peerIDs = append(peerIDs, id)
	}
	slices.Sort(peerIDs)

	rn, err := raft.NewRawNode(raft.Config{
		ID:            cfg.ID,
		Peers:         peerIDs,
		ElectionTick:  cfg.ElectionTick,
		HeartbeatTick: cfg.HeartbeatTick,
		PreVote:       true,
		Storage:       ws,
		Rand:          rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(cfg.ID)*1000003)),
	})
	if err != nil {
		_ = ws.Close()
		return nil, fmt.Errorf("server: new raft node: %w", err)
	}

	tr, err := newGRPCTransport(cfg.ID, cfg.Peers)
	if err != nil {
		_ = ws.Close()
		return nil, fmt.Errorf("server: new transport: %w", err)
	}

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		tr.Close()
		_ = ws.Close()
		return nil, fmt.Errorf("server: listen grpc %s: %w", cfg.GRPCAddr, err)
	}

	s := &Server{
		cfg:            cfg,
		walStore:       ws,
		kvStore:        ks,
		rn:             rn,
		transport:      tr,
		grpcLis:        grpcLis,
		stepCh:         make(chan raft.Message, 512),
		proposeCh:      make(chan proposeCall, 256),
		readCh:         make(chan readIndexCall, 256),
		statusCh:       make(chan chan raft.Status, 32),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
		applied:        applied,
		lastSnapIdx:    snap.Metadata.Index,
		proposeWaiters: make(map[uint64]*proposeWaiter),
		readWaiters:    make(map[uint64]*pendingReadWaiter),
		peerAckTimes:   make(map[raft.NodeID]time.Time),
		fwdClients:     make(map[string]pb.KVClient),
	}
	s.cachedStatus = rn.Status()

	s.grpcSrv = grpc.NewServer()
	pb.RegisterRaftTransportServer(s.grpcSrv, s)
	pb.RegisterKVServer(s.grpcSrv, s)

	go s.run()
	go func() {
		_ = s.grpcSrv.Serve(grpcLis)
	}()

	if cfg.HTTPAddr != "" {
		httpLis, err := net.Listen("tcp", cfg.HTTPAddr)
		if err != nil {
			s.Stop()
			return nil, fmt.Errorf("server: listen http %s: %w", cfg.HTTPAddr, err)
		}
		s.httpLis = httpLis
		s.httpSrv = &http.Server{
			Handler:           s.httpHandler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			_ = s.httpSrv.Serve(httpLis)
		}()
	}

	return s, nil
}

// GRPCAddr returns the actual bound gRPC address.
func (s *Server) GRPCAddr() string {
	return s.grpcLis.Addr().String()
}

// HTTPAddr returns the actual bound HTTP address (or empty if HTTP is disabled).
func (s *Server) HTTPAddr() string {
	if s.httpLis == nil {
		return ""
	}
	return s.httpLis.Addr().String()
}

// Stop gracefully shuts down HTTP, gRPC, the Raft loop, transport, and WAL.
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		if s.httpSrv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = s.httpSrv.Shutdown(ctx)
			cancel()
		}
		if s.grpcSrv != nil {
			s.grpcSrv.Stop()
		}
		close(s.stopCh)
		<-s.doneCh
		s.transport.Close()
		s.fwdMu.Lock()
		for _, conn := range s.fwdConns {
			_ = conn.Close()
		}
		s.fwdMu.Unlock()
		_ = s.walStore.Close()
	})
}

func (s *Server) run() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()

	s.processReady()

	for {
		select {
		case <-s.stopCh:
			s.failAllWaiters(raft.ErrStopped)
			return

		case <-ticker.C:
			s.rn.Tick()
			s.processReady()

		case m := <-s.stepCh:
			s.handleIncomingMessage(m)
		drainMsgs:
			for range 64 {
				select {
				case m2 := <-s.stepCh:
					s.handleIncomingMessage(m2)
				default:
					break drainMsgs
				}
			}
			s.processReady()

		case req := <-s.proposeCh:
			s.handlePropose(req)
			s.processReady()

		case req := <-s.readCh:
			s.handleReadIndex(req)
			s.processReady()

		case ch := <-s.statusCh:
			ch <- s.rn.Status()
		}
	}
}

func (s *Server) handleIncomingMessage(m raft.Message) {
	stBefore := s.rn.Status()
	if m.Type == raft.MsgAppendEntriesResp && stBefore.Role == raft.RoleLeader && m.Term == stBefore.Term {
		if s.leaseTerm != stBefore.Term {
			s.leaseTerm = stBefore.Term
			clear(s.peerAckTimes)
		}
		s.peerAckTimes[m.From] = time.Now()
	}
	s.rn.Step(m)
}

func (s *Server) handlePropose(req proposeCall) {
	idx, term, err := s.rn.ProposeWithIndex(req.data)
	if err != nil {
		req.ch <- proposeOutcome{err: err}
		return
	}
	s.proposeWaiters[idx] = &proposeWaiter{term: term, ch: req.ch}
}

func (s *Server) hasValidLease() bool {
	if !s.cfg.EnableLeaseRead {
		return false
	}
	st := s.rn.Status()
	if st.Role != raft.RoleLeader || !s.rn.CommittedInCurrentTerm() {
		return false
	}
	if len(s.cfg.Peers) == 1 {
		return true
	}
	if s.leaseTerm != st.Term {
		return false
	}
	leaseWindow := time.Duration(s.cfg.ElectionTick/2) * s.cfg.TickInterval
	if leaseWindow <= 0 {
		return false
	}
	now := time.Now()
	acked := 1
	quorum := len(s.cfg.Peers)/2 + 1
	for id := range s.cfg.Peers {
		if id == s.cfg.ID {
			continue
		}
		if ts, ok := s.peerAckTimes[id]; ok && now.Sub(ts) < leaseWindow {
			acked++
		}
	}
	return acked >= quorum
}

func (s *Server) handleReadIndex(req readIndexCall) {
	st := s.rn.Status()
	if st.Role != raft.RoleLeader {
		req.ch <- readIndexOutcome{err: raft.ErrNotLeader}
		return
	}

	if s.hasValidLease() {
		s.reqLeaseRead.Add(1)
		if s.applied >= st.CommitIndex {
			req.ch <- readIndexOutcome{err: nil}
			return
		}
		s.nextReadCtxID++
		id := s.nextReadCtxID
		s.readWaiters[id] = &pendingReadWaiter{
			id:          id,
			confirmed:   true,
			confirmedAt: st.CommitIndex,
			ch:          req.ch,
		}
		return
	}

	s.reqReadIdx.Add(1)
	s.nextReadCtxID++
	id := s.nextReadCtxID
	var ctxBuf [8]byte
	binary.BigEndian.PutUint64(ctxBuf[:], id)
	if err := s.rn.ReadIndex(ctxBuf[:]); err != nil {
		req.ch <- readIndexOutcome{err: err}
		return
	}
	s.readWaiters[id] = &pendingReadWaiter{
		id: id,
		ch: req.ch,
	}
}

func (s *Server) processReady() {
	if !s.rn.HasReady() {
		return
	}
	rd := s.rn.Ready()

	if !rd.Snapshot.IsEmpty() {
		if err := s.walStore.ApplySnapshot(rd.Snapshot); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
			panic(fmt.Sprintf("server %d: ApplySnapshot failed: %v", s.cfg.ID, err))
		}
		if err := s.kvStore.Restore(rd.Snapshot.Data); err != nil {
			panic(fmt.Sprintf("server %d: Restore kv snapshot failed: %v", s.cfg.ID, err))
		}
		s.applied = rd.Snapshot.Metadata.Index
		s.lastSnapIdx = rd.Snapshot.Metadata.Index
	}

	if rd.MustSync && (!rd.HardState.IsEmpty() || len(rd.Entries) > 0) {
		if err := s.walStore.Save(rd.HardState, rd.Entries); err != nil {
			panic(fmt.Sprintf("server %d: WAL Save failed: %v", s.cfg.ID, err))
		}
	}

	if len(rd.Messages) > 0 {
		s.transport.Send(rd.Messages)
	}

	for _, e := range rd.CommittedEntries {
		var res kv.Result
		if e.Type == raft.EntryNormal && len(e.Data) > 0 {
			var err error
			res, err = s.kvStore.ApplyBytes(e.Data)
			if err != nil {
				panic(fmt.Sprintf("server %d: ApplyBytes at index %d failed: %v", s.cfg.ID, e.Index, err))
			}
		}
		s.applied = e.Index
		if w, ok := s.proposeWaiters[e.Index]; ok {
			delete(s.proposeWaiters, e.Index)
			if w.term == e.Term {
				w.ch <- proposeOutcome{res: res}
			} else {
				w.ch <- proposeOutcome{err: raft.ErrNotLeader}
			}
		}
	}

	for _, rs := range rd.ReadStates {
		if len(rs.RequestCtx) != 8 {
			continue
		}
		id := binary.BigEndian.Uint64(rs.RequestCtx)
		if w, ok := s.readWaiters[id]; ok {
			w.confirmed = true
			w.confirmedAt = rs.Index
		}
	}

	for id, w := range s.readWaiters {
		if w.confirmed && s.applied >= w.confirmedAt {
			delete(s.readWaiters, id)
			w.ch <- readIndexOutcome{err: nil}
		}
	}

	s.rn.Advance(rd)

	st := s.rn.Status()
	s.cachedStatusMu.Lock()
	s.cachedStatus = st
	s.cachedStatusMu.Unlock()

	if st.Role != raft.RoleLeader {
		s.failAllWaiters(raft.ErrNotLeader)
	}

	if s.cfg.SnapshotThreshold > 0 && s.applied >= s.lastSnapIdx+s.cfg.SnapshotThreshold {
		s.maybeTakeSnapshot()
	}
}

func (s *Server) maybeTakeSnapshot() {
	idx := s.applied
	if idx <= s.lastSnapIdx {
		return
	}
	term, err := s.walStore.Term(idx)
	if err != nil {
		return
	}
	data, err := s.kvStore.Snapshot()
	if err != nil {
		return
	}
	snap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{
			Index:     idx,
			Term:      term,
			ConfState: raft.ConfState{Voters: s.rn.Peers()},
		},
		Data: data,
	}
	if err := s.walStore.SaveSnapshot(snap); err != nil {
		return
	}
	if err := s.walStore.Compact(idx); err != nil {
		return
	}
	s.lastSnapIdx = idx
}

func (s *Server) failAllWaiters(err error) {
	for idx, w := range s.proposeWaiters {
		delete(s.proposeWaiters, idx)
		w.ch <- proposeOutcome{err: err}
	}
	for id, w := range s.readWaiters {
		delete(s.readWaiters, id)
		w.ch <- readIndexOutcome{err: err}
	}
}

func (s *Server) leaderHint() *pb.LeaderHint {
	s.cachedStatusMu.RLock()
	st := s.cachedStatus
	s.cachedStatusMu.RUnlock()
	if st.Lead == 0 {
		return nil
	}
	return &pb.LeaderHint{
		LeaderId:   uint64(st.Lead),
		LeaderAddr: s.cfg.Peers[st.Lead],
	}
}

func (s *Server) proposeCommand(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	raw := kv.EncodeCommand(cmd)
	ch := make(chan proposeOutcome, 1)
	select {
	case s.proposeCh <- proposeCall{data: raw, ch: ch}:
	case <-ctx.Done():
		return kv.Result{}, ctx.Err()
	case <-s.doneCh:
		return kv.Result{}, raft.ErrStopped
	}
	select {
	case out := <-ch:
		return out.res, out.err
	case <-ctx.Done():
		return kv.Result{}, ctx.Err()
	case <-s.doneCh:
		return kv.Result{}, raft.ErrStopped
	}
}

func (s *Server) waitLinearizableRead(ctx context.Context) error {
	ch := make(chan readIndexOutcome, 1)
	select {
	case s.readCh <- readIndexCall{ch: ch}:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.doneCh:
		return raft.ErrStopped
	}
	select {
	case out := <-ch:
		return out.err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.doneCh:
		return raft.ErrStopped
	}
}

func (s *Server) currentStatus(ctx context.Context) (raft.Status, error) {
	ch := make(chan raft.Status, 1)
	select {
	case s.statusCh <- ch:
	case <-ctx.Done():
		return raft.Status{}, ctx.Err()
	case <-s.doneCh:
		return raft.Status{}, raft.ErrStopped
	}
	select {
	case st := <-ch:
		return st, nil
	case <-ctx.Done():
		return raft.Status{}, ctx.Err()
	case <-s.doneCh:
		return raft.Status{}, raft.ErrStopped
	}
}

func (s *Server) Send(ctx context.Context, req *pb.SendRequest) (*pb.SendResponse, error) {
	for _, pm := range req.Messages {
		m := fromProtoMessage(pm)
		select {
		case s.stepCh <- m:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.doneCh:
			return &pb.SendResponse{}, nil
		}
	}
	return &pb.SendResponse{}, nil
}

func (s *Server) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	s.reqPutTotal.Add(1)
	res, err := s.proposeCommand(ctx, kv.Command{
		Op:       kv.OpPut,
		ClientID: req.ClientId,
		SeqNum:   req.SeqNum,
		Key:      req.Key,
		Value:    req.Value,
	})
	if errors.Is(err, raft.ErrNotLeader) {
		s.reqNotLeader.Add(1)
		return &pb.PutResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.PutResponse{Duplicate: res.Duplicate}, nil
}

func (s *Server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	s.reqGetTotal.Add(1)
	if req.Stale {
		s.reqStaleRead.Add(1)
		val, ok := s.kvStore.Get(req.Key)
		return &pb.GetResponse{Found: ok, Value: val}, nil
	}
	if err := s.waitLinearizableRead(ctx); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			s.reqNotLeader.Add(1)
			return &pb.GetResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
		}
		return nil, err
	}
	val, ok := s.kvStore.Get(req.Key)
	return &pb.GetResponse{Found: ok, Value: val}, nil
}

func (s *Server) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	s.reqDelTotal.Add(1)
	res, err := s.proposeCommand(ctx, kv.Command{
		Op:       kv.OpDelete,
		ClientID: req.ClientId,
		SeqNum:   req.SeqNum,
		Key:      req.Key,
	})
	if errors.Is(err, raft.ErrNotLeader) {
		s.reqNotLeader.Add(1)
		return &pb.DeleteResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.DeleteResponse{Deleted: res.Deleted, Duplicate: res.Duplicate}, nil
}

func (s *Server) CompareAndSwap(ctx context.Context, req *pb.CASRequest) (*pb.CASResponse, error) {
	s.reqCASTotal.Add(1)
	res, err := s.proposeCommand(ctx, kv.Command{
		Op:             kv.OpCAS,
		ClientID:       req.ClientId,
		SeqNum:         req.SeqNum,
		Key:            req.Key,
		ExpectedExists: req.ExpectedExists,
		ExpectedValue:  req.ExpectedValue,
		Value:          req.NewValue,
	})
	if errors.Is(err, raft.ErrNotLeader) {
		s.reqNotLeader.Add(1)
		return &pb.CASResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.CASResponse{
		Swapped:       res.Swapped,
		CurrentExists: res.CurrentExists,
		CurrentValue:  res.CurrentValue,
		Duplicate:     res.Duplicate,
	}, nil
}

func (s *Server) Scan(ctx context.Context, req *pb.ScanRequest) (*pb.ScanResponse, error) {
	s.reqScanTotal.Add(1)
	if req.Stale {
		s.reqStaleRead.Add(1)
	} else {
		if err := s.waitLinearizableRead(ctx); err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				s.reqNotLeader.Add(1)
				return &pb.ScanResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
			}
			return nil, err
		}
	}
	items := s.kvStore.Scan(req.Prefix, req.StartKey, req.EndKey, int(req.Limit))
	pbItems := make([]*pb.KeyValue, len(items))
	for i, it := range items {
		pbItems[i] = &pb.KeyValue{Key: it.Key, Value: it.Value}
	}
	return &pb.ScanResponse{Items: pbItems}, nil
}

func (s *Server) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	st, err := s.currentStatus(ctx)
	if err != nil {
		return nil, err
	}
	peerIDs := make([]raft.NodeID, 0, len(s.cfg.Peers))
	for id := range s.cfg.Peers {
		peerIDs = append(peerIDs, id)
	}
	slices.Sort(peerIDs)
	peers := make([]*pb.PeerInfo, len(peerIDs))
	for i, id := range peerIDs {
		peers[i] = &pb.PeerInfo{Id: uint64(id), Addr: s.cfg.Peers[id]}
	}
	return &pb.StatusResponse{
		NodeId:        uint64(st.ID),
		Role:          st.Role.String(),
		Term:          st.Term,
		LeaderId:      uint64(st.Lead),
		LeaderAddr:    s.cfg.Peers[st.Lead],
		CommitIndex:   st.CommitIndex,
		LastApplied:   st.LastApplied,
		SnapshotIndex: st.SnapshotIndex,
		LastIndex:     st.LastIndex,
		Peers:         peers,
	}, nil
}

func (s *Server) getForwardClient(addr string) (pb.KVClient, error) {
	s.fwdMu.Lock()
	defer s.fwdMu.Unlock()
	if c, ok := s.fwdClients[addr]; ok {
		return c, nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	c := pb.NewKVClient(conn)
	s.fwdClients[addr] = c
	s.fwdConns = append(s.fwdConns, conn)
	return c, nil
}
