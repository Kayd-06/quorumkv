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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const maxGRPCMsgSize = 64 * 1024 * 1024 // 64 MiB for large InstallSnapshot transfers

// Config configures a quorumkv server node.
type Config struct {
	ID        raft.NodeID
	Peers     map[raft.NodeID]string // nodeID -> gRPC address (optional when JoinAddrs is set)
	JoinAddrs []string               // existing cluster gRPC addresses to join as a new node
	DataDir   string
	GRPCAddr  string
	HTTPAddr  string

	TickInterval      time.Duration
	ElectionTick      int
	HeartbeatTick     int
	SnapshotThreshold uint64
	// CatchUpThreshold is the maximum log lag (leader lastIndex - learner matchIndex)
	// required before AddMember(learner=false) auto-promotes a learner to voter.
	// Defaults to 10 entries.
	CatchUpThreshold uint64
	// ProposalQueueSize bounds the server's buffered proposal channel.
	// When full, incoming proposals fail fast with ErrProposalDropped
	// (gRPC ResourceExhausted / HTTP 429). Defaults to 256.
	ProposalQueueSize int
	// MaxUncommittedEntriesSize caps aggregate uncommitted proposal bytes on the
	// leader (defaults to 16 MiB). Proposals over the cap fail fast with
	// ErrProposalDropped while at least one entry and ConfChanges are always permitted.
	MaxUncommittedEntriesSize uint64
	// Optional Raft pipelining caps (0 uses Raft defaults).
	MaxSizePerMsg    uint64
	MaxInflightMsgs  int
	MaxInflightBytes uint64
	// EnableLeaseRead enables the optional leader-lease linearizable read path
	// (avoids a ReadIndex heartbeat RTT). Assumes bounded clock drift between
	// nodes strictly less than (ElectionTick/2) * TickInterval.
	EnableLeaseRead bool
	// Clock optionally overrides time.Now for leader-lease checks (defaults to time.Now).
	Clock          func() time.Time
	Sync           bool
	WALSegmentSize int64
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
	if c.CatchUpThreshold == 0 {
		c.CatchUpThreshold = 10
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

type confChangeCall struct {
	cc raft.ConfChange
	ch chan proposeOutcome
}

type transferLeaderCall struct {
	target raft.NodeID
	ch     chan error
}

type memberProgressCall struct {
	ch chan memberProgressResult
}

type memberProgressResult struct {
	status     raft.Status
	matchIndex map[raft.NodeID]uint64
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

	stepCh     chan raft.Message
	proposeCh  chan proposeCall
	confCh     chan confChangeCall
	transferCh chan transferLeaderCall
	progressCh chan memberProgressCall
	readCh     chan readIndexCall
	statusCh   chan chan raft.Status
	stopCh     chan struct{}
	sseStopCh  chan struct{}
	doneCh     chan struct{}
	stopOnce   sync.Once
	removeOnce sync.Once

	applied        uint64
	lastSnapIdx    uint64
	proposeWaiters map[uint64]*proposeWaiter
	nextReadCtxID  uint64
	readWaiters    map[uint64]*pendingReadWaiter
	peerAckTimes   map[raft.NodeID]time.Time
	leaseTerm      uint64

	peersMu sync.RWMutex
	peers   map[raft.NodeID]string

	reqPutTotal        atomic.Int64
	reqGetTotal        atomic.Int64
	reqDelTotal        atomic.Int64
	reqCASTotal        atomic.Int64
	reqScanTotal       atomic.Int64
	reqTxnTotal        atomic.Int64
	reqReadTxnTotal    atomic.Int64
	reqCompactTotal    atomic.Int64
	reqReadIdx         atomic.Int64
	reqLeaseRead       atomic.Int64
	reqStaleRead       atomic.Int64
	reqNotLeader       atomic.Int64
	reqProposalDropped atomic.Int64
	cachedStatusMu     sync.RWMutex
	cachedStatus       raft.Status
	events             *eventBroker
	logCacheMu         sync.Mutex
	logCache           []LogEntryView

	fwdMu      sync.Mutex
	fwdClients map[string]pb.KVClient
	fwdConns   []*grpc.ClientConn
}

func discoverClusterPeers(addrs []string) map[raft.NodeID]string {
	discovered := make(map[raft.NodeID]string)
	for _, addr := range addrs {
		if addr == "" {
			continue
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		c := pb.NewKVClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := c.Status(ctx, &pb.StatusRequest{})
		cancel()
		_ = conn.Close()
		if err != nil {
			continue
		}
		for _, p := range resp.Peers {
			if p.Id != 0 && p.Addr != "" {
				discovered[raft.NodeID(p.Id)] = p.Addr
			}
		}
		for _, l := range resp.Learners {
			if l.Id != 0 && l.Addr != "" {
				discovered[raft.NodeID(l.Id)] = l.Addr
			}
		}
		if resp.LeaderId != 0 && resp.LeaderAddr != "" {
			discovered[raft.NodeID(resp.LeaderId)] = resp.LeaderAddr
		}
		if len(discovered) > 0 {
			break
		}
	}
	return discovered
}

// Start creates and starts a quorumkv Server. Call Stop() for graceful shutdown.
func Start(cfg Config) (*Server, error) {
	cfg.setDefaults()
	if cfg.ID == 0 {
		return nil, errors.New("server: Config.ID must be non-zero")
	}
	if len(cfg.Peers) == 0 && len(cfg.JoinAddrs) == 0 {
		return nil, errors.New("server: Config.Peers or Config.JoinAddrs must be provided")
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

	peers := make(map[raft.NodeID]string, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		peers[id] = addr
	}
	for id, addr := range snap.Metadata.ConfState.Addresses {
		if addr != "" {
			peers[id] = addr
		}
	}

	isJoin := len(cfg.JoinAddrs) > 0 && len(cfg.Peers) == 0
	if isJoin {
		for id, addr := range discoverClusterPeers(cfg.JoinAddrs) {
			peers[id] = addr
		}
	}

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		_ = ws.Close()
		return nil, fmt.Errorf("server: listen grpc %s: %w", cfg.GRPCAddr, err)
	}
	if peers[cfg.ID] == "" {
		peers[cfg.ID] = grpcLis.Addr().String()
	}

	var peerIDs []raft.NodeID
	if !isJoin {
		peerIDs = make([]raft.NodeID, 0, len(cfg.Peers))
		for id := range cfg.Peers {
			peerIDs = append(peerIDs, id)
		}
		slices.Sort(peerIDs)
	}

	maxUncommitted := cfg.MaxUncommittedEntriesSize
	if maxUncommitted == 0 {
		maxUncommitted = 16 << 20 // 16 MiB default
	}
	proposalQueueSize := cfg.ProposalQueueSize
	if proposalQueueSize <= 0 {
		proposalQueueSize = 256
	}
	rn, err := raft.NewRawNode(raft.Config{
		ID:                        cfg.ID,
		Peers:                     peerIDs,
		PeerAddrs:                 peers,
		Join:                      isJoin,
		ElectionTick:              cfg.ElectionTick,
		HeartbeatTick:             cfg.HeartbeatTick,
		MaxSizePerMsg:             cfg.MaxSizePerMsg,
		MaxInflightMsgs:           cfg.MaxInflightMsgs,
		MaxInflightBytes:          cfg.MaxInflightBytes,
		MaxUncommittedEntriesSize: maxUncommitted,
		PreVote:                   true,
		Storage:                   ws,
		Rand:                      rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(cfg.ID)*1000003)),
	})
	if err != nil {
		_ = grpcLis.Close()
		_ = ws.Close()
		return nil, fmt.Errorf("server: new raft node: %w", err)
	}

	// Merge any addresses recovered from replayed ConfChange entries in WAL.
	for id, addr := range rn.ConfState().Addresses {
		if addr != "" {
			peers[id] = addr
		}
	}

	var localIP net.IP
	if host, _, splitErr := net.SplitHostPort(cfg.GRPCAddr); splitErr == nil && host != "" {
		if ip := net.ParseIP(host); ip != nil && !ip.IsUnspecified() {
			localIP = ip
		}
	}
	tr, err := newGRPCTransport(cfg.ID, localIP, peers)
	if err != nil {
		_ = grpcLis.Close()
		_ = ws.Close()
		return nil, fmt.Errorf("server: new transport: %w", err)
	}

	s := &Server{
		cfg:            cfg,
		walStore:       ws,
		kvStore:        ks,
		rn:             rn,
		transport:      tr,
		grpcLis:        grpcLis,
		stepCh:         make(chan raft.Message, 512),
		proposeCh:      make(chan proposeCall, proposalQueueSize),
		confCh:         make(chan confChangeCall, 32),
		transferCh:     make(chan transferLeaderCall, 16),
		progressCh:     make(chan memberProgressCall, 32),
		readCh:         make(chan readIndexCall, 256),
		statusCh:       make(chan chan raft.Status, 32),
		stopCh:         make(chan struct{}),
		sseStopCh:      make(chan struct{}),
		doneCh:         make(chan struct{}),
		applied:        applied,
		lastSnapIdx:    snap.Metadata.Index,
		proposeWaiters: make(map[uint64]*proposeWaiter),
		readWaiters:    make(map[uint64]*pendingReadWaiter),
		peerAckTimes:   make(map[raft.NodeID]time.Time),
		events:         newEventBroker(),
		peers:          peers,
		fwdClients:     make(map[string]pb.KVClient),
	}
	s.cachedStatus = rn.Status()

	s.grpcSrv = grpc.NewServer(
		grpc.MaxRecvMsgSize(maxGRPCMsgSize),
		grpc.MaxSendMsgSize(maxGRPCMsgSize),
	)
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

// Done returns a channel that is closed when the server has stopped
// (either via Stop() or clean self-shutdown after removal from the cluster).
func (s *Server) Done() <-chan struct{} {
	return s.doneCh
}

// Stop gracefully shuts down HTTP, gRPC, the Raft loop, transport, and WAL.
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		// Unblock any active SSE streams before shutting down HTTP so Shutdown
		// does not stall for the full 2-second timeout.
		close(s.sseStopCh)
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

func (s *Server) peerAddr(id raft.NodeID) string {
	s.peersMu.RLock()
	addr := s.peers[id]
	s.peersMu.RUnlock()
	return addr
}

func (s *Server) syncPeersFromConfState(cs raft.ConfState, allowPrune bool) {
	if len(cs.Addresses) == 0 {
		return
	}
	s.peersMu.Lock()
	changed := false
	for id, addr := range cs.Addresses {
		if addr != "" && s.peers[id] != addr {
			s.peers[id] = addr
			changed = true
		}
	}
	// Only prune removed peers after the removal is committed so followers can
	// still deliver AppendEntriesResp back to a departing leader (Raft section 4.1).
	if allowPrune {
		memberSet := make(map[raft.NodeID]bool, len(cs.Voters)+len(cs.Learners))
		for _, id := range cs.Voters {
			memberSet[id] = true
		}
		for _, id := range cs.Learners {
			memberSet[id] = true
		}
		if len(memberSet) > 0 {
			for id := range s.peers {
				if id != s.cfg.ID && !memberSet[id] {
					delete(s.peers, id)
					changed = true
				}
			}
		}
	}
	var snap map[raft.NodeID]string
	if changed {
		snap = make(map[raft.NodeID]string, len(s.peers))
		for id, addr := range s.peers {
			snap[id] = addr
		}
	}
	s.peersMu.Unlock()
	if changed {
		s.transport.SyncPeers(snap)
	}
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
			batch := make([]proposeCall, 1, 64)
			batch[0] = req
		drainPropose:
			for len(batch) < 64 {
				select {
				case req2 := <-s.proposeCh:
					batch = append(batch, req2)
				default:
					break drainPropose
				}
			}
			s.handleProposeBatch(batch)
			s.processReady()

		case req := <-s.confCh:
			s.handleConfChange(req)
			s.processReady()

		case req := <-s.transferCh:
			req.ch <- s.rn.TransferLeader(req.target)
			s.processReady()

		case req := <-s.progressCh:
			st := s.rn.Status()
			mi := make(map[raft.NodeID]uint64, len(st.ConfState.Voters)+len(st.ConfState.Learners))
			for _, id := range st.ConfState.Voters {
				mi[id] = s.rn.MatchIndex(id)
			}
			for _, id := range st.ConfState.Learners {
				mi[id] = s.rn.MatchIndex(id)
			}
			req.ch <- memberProgressResult{status: st, matchIndex: mi}

		case req := <-s.readCh:
			s.handleReadIndex(req)
		drainReads:
			for range 63 {
				select {
				case req2 := <-s.readCh:
					s.handleReadIndex(req2)
				default:
					break drainReads
				}
			}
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
			clear(s.peerAckTimes)
			s.leaseTerm = stBefore.Term
		}
		s.peerAckTimes[m.From] = s.now()
	}
	s.rn.Step(m)
}

func (s *Server) handleProposeBatch(batch []proposeCall) {
	datas := make([][]byte, len(batch))
	for i, req := range batch {
		datas[i] = req.data
	}
	firstIdx, term, err := s.rn.ProposeBatch(datas)
	if err != nil {
		if errors.Is(err, raft.ErrProposalDropped) {
			s.reqProposalDropped.Add(int64(len(batch)))
		}
		for _, req := range batch {
			req.ch <- proposeOutcome{err: err}
		}
		return
	}
	for i, req := range batch {
		s.proposeWaiters[firstIdx+uint64(i)] = &proposeWaiter{term: term, ch: req.ch}
	}
}

func (s *Server) handleConfChange(req confChangeCall) {
	// Ensure transport knows about the new node's address before Raft sends AppendEntries.
	if len(req.cc.Context) > 0 && req.cc.NodeID != 0 {
		addr := string(req.cc.Context)
		s.peersMu.Lock()
		s.peers[req.cc.NodeID] = addr
		s.peersMu.Unlock()
		_ = s.transport.AddPeer(req.cc.NodeID, addr)
	}
	idx, term, err := s.rn.ProposeConfChange(req.cc)
	if err != nil {
		req.ch <- proposeOutcome{err: err}
		return
	}
	s.proposeWaiters[idx] = &proposeWaiter{term: term, ch: req.ch}
}

func (s *Server) now() time.Time {
	if s.cfg.Clock != nil {
		return s.cfg.Clock()
	}
	return time.Now()
}

func (s *Server) hasValidLease(st raft.Status) bool {
	if !s.cfg.EnableLeaseRead || st.Role != raft.RoleLeader || !s.rn.CommittedInCurrentTerm() {
		return false
	}
	if s.leaseTerm != st.Term {
		return false
	}
	voters := st.ConfState.Voters
	quorum := len(voters)/2 + 1
	if quorum <= 1 {
		return true
	}
	leaseWindow := time.Duration(s.cfg.ElectionTick/2) * s.cfg.TickInterval
	if leaseWindow <= 0 {
		return false
	}
	now := s.now()
	acks := 1 // self
	for _, id := range voters {
		if id == s.cfg.ID {
			continue
		}
		if t, ok := s.peerAckTimes[id]; ok && now.Sub(t) < leaseWindow {
			acks++
		}
	}
	return acks >= quorum
}

func (s *Server) handleReadIndex(req readIndexCall) {
	st := s.rn.Status()
	if st.Role != raft.RoleLeader || !s.rn.CommittedInCurrentTerm() {
		req.ch <- readIndexOutcome{err: raft.ErrNotLeader}
		return
	}
	if s.hasValidLease(st) && s.applied >= st.CommitIndex {
		s.reqLeaseRead.Add(1)
		req.ch <- readIndexOutcome{err: nil}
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

	// Sync dynamic peer addresses BEFORE sending messages so new peers are dialable immediately.
	s.syncPeersFromConfState(s.rn.ConfState(), false)

	if !rd.Snapshot.IsEmpty() {
		if err := s.walStore.ApplySnapshot(rd.Snapshot); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
			panic(fmt.Sprintf("server %d: ApplySnapshot failed: %v", s.cfg.ID, err))
		}
		if err := s.kvStore.Restore(rd.Snapshot.Data); err != nil {
			panic(fmt.Sprintf("server %d: Restore kv snapshot failed: %v", s.cfg.ID, err))
		}
		s.applied = rd.Snapshot.Metadata.Index
		s.lastSnapIdx = rd.Snapshot.Metadata.Index
		s.syncPeersFromConfState(rd.Snapshot.Metadata.ConfState, false)
	}

	if rd.MustSync && (!rd.HardState.IsEmpty() || len(rd.Entries) > 0) {
		if err := s.walStore.Save(rd.HardState, rd.Entries); err != nil {
			panic(fmt.Sprintf("server %d: WAL Save failed: %v", s.cfg.ID, err))
		}
	}

	if len(rd.Messages) > 0 {
		s.emitMessages(rd.Messages)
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
	prev := s.cachedStatus
	s.cachedStatus = st
	s.cachedStatusMu.Unlock()
	s.recordLogCache(rd.Entries, st.CommitIndex)
	if s.events != nil && (st.Role != prev.Role || st.Term != prev.Term || st.Lead != prev.Lead) {
		s.events.publish(RaftEvent{
			TimeMs:       time.Now().UnixMilli(),
			Kind:         "role_change",
			From:         uint64(s.cfg.ID),
			Term:         st.Term,
			CommitIndex:  st.CommitIndex,
			AppliedIndex: s.applied,
			Role:         st.Role.String(),
			LeaderID:     uint64(st.Lead),
		})
	}
	s.syncPeersFromConfState(st.ConfState, st.CommitIndex >= st.LastIndex && len(rd.Messages) == 0)

	if st.Removed {
		s.failAllWaiters(raft.ErrStopped)
		s.removeOnce.Do(func() {
			// Give gRPC a brief moment to flush the RemoveMember response before shutting down.
			go func() {
				time.Sleep(50 * time.Millisecond)
				s.Stop()
			}()
		})
		return
	}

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
	cs := s.rn.ConfStateAt(idx)
	// Ensure ConfState.Addresses has all known member addresses.
	if cs.Addresses == nil {
		cs.Addresses = make(map[raft.NodeID]string)
	}
	s.peersMu.RLock()
	for _, id := range cs.Voters {
		if addr := s.peers[id]; addr != "" {
			cs.Addresses[id] = addr
		}
	}
	for _, id := range cs.Learners {
		if addr := s.peers[id]; addr != "" {
			cs.Addresses[id] = addr
		}
	}
	s.peersMu.RUnlock()

	snap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{
			Index:     idx,
			Term:      term,
			ConfState: cs,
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
		LeaderAddr: s.peerAddr(st.Lead),
	}
}

func (s *Server) proposeCommand(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	raw := kv.EncodeCommand(cmd)
	ch := make(chan proposeOutcome, 1)
	select {
	case s.proposeCh <- proposeCall{data: raw, ch: ch}:
	case <-s.doneCh:
		return kv.Result{}, raft.ErrStopped
	default:
		s.reqProposalDropped.Add(1)
		return kv.Result{}, raft.ErrProposalDropped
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

func (s *Server) proposeConfChange(ctx context.Context, cc raft.ConfChange) error {
	ch := make(chan proposeOutcome, 1)
	select {
	case s.confCh <- confChangeCall{cc: cc, ch: ch}:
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

func (s *Server) getMemberProgress(ctx context.Context) (memberProgressResult, error) {
	ch := make(chan memberProgressResult, 1)
	select {
	case s.progressCh <- memberProgressCall{ch: ch}:
	case <-ctx.Done():
		return memberProgressResult{}, ctx.Err()
	case <-s.doneCh:
		return memberProgressResult{}, raft.ErrStopped
	}
	select {
	case res := <-ch:
		return res, nil
	case <-ctx.Done():
		return memberProgressResult{}, ctx.Err()
	case <-s.doneCh:
		return memberProgressResult{}, raft.ErrStopped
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

func isRetryableLeaderErr(err error) bool {
	return errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrTransferInProgress)
}

func writeStatusError(err error) error {
	if errors.Is(err, raft.ErrProposalDropped) {
		return status.Error(codes.ResourceExhausted, "proposal dropped: cluster overloaded, retry with jittered backoff")
	}
	return err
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
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	s.reqPutTotal.Add(1)
	res, err := s.proposeCommand(ctx, kv.Command{
		Op:       kv.OpPut,
		ClientID: req.ClientId,
		SeqNum:   req.SeqNum,
		Key:      req.Key,
		Value:    req.Value,
	})
	if isRetryableLeaderErr(err) {
		s.reqNotLeader.Add(1)
		return &pb.PutResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, writeStatusError(err)
	}
	return &pb.PutResponse{Duplicate: res.Duplicate, Revision: res.Revision}, nil
}

func (s *Server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	s.reqGetTotal.Add(1)
	if req.Stale {
		s.reqStaleRead.Add(1)
	} else if err := s.waitLinearizableRead(ctx); err != nil {
		if isRetryableLeaderErr(err) {
			s.reqNotLeader.Add(1)
			return &pb.GetResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
		}
		return nil, err
	}
	kvv, ok, err := s.kvStore.GetAt(req.Key, req.Revision)
	if err != nil {
		return nil, mvccStatusError(err)
	}
	readRev := req.Revision
	if readRev == 0 {
		readRev = s.kvStore.Revision()
	}
	return &pb.GetResponse{
		Found:          ok,
		Value:          kvv.Value,
		Revision:       readRev,
		CreateRevision: kvv.CreateRev,
		ModRevision:    kvv.ModRev,
		Version:        kvv.Version,
	}, nil
}

func (s *Server) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	s.reqDelTotal.Add(1)
	res, err := s.proposeCommand(ctx, kv.Command{
		Op:       kv.OpDelete,
		ClientID: req.ClientId,
		SeqNum:   req.SeqNum,
		Key:      req.Key,
	})
	if isRetryableLeaderErr(err) {
		s.reqNotLeader.Add(1)
		return &pb.DeleteResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, writeStatusError(err)
	}
	return &pb.DeleteResponse{Deleted: res.Deleted, Duplicate: res.Duplicate, Revision: res.Revision}, nil
}

func (s *Server) CompareAndSwap(ctx context.Context, req *pb.CASRequest) (*pb.CASResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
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
	if isRetryableLeaderErr(err) {
		s.reqNotLeader.Add(1)
		return &pb.CASResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, writeStatusError(err)
	}
	return &pb.CASResponse{
		Swapped:       res.Swapped,
		CurrentExists: res.CurrentExists,
		CurrentValue:  res.CurrentValue,
		Duplicate:     res.Duplicate,
		Revision:      res.Revision,
	}, nil
}

func (s *Server) Scan(ctx context.Context, req *pb.ScanRequest) (*pb.ScanResponse, error) {
	s.reqScanTotal.Add(1)
	if req.Stale {
		s.reqStaleRead.Add(1)
	} else {
		if err := s.waitLinearizableRead(ctx); err != nil {
			if isRetryableLeaderErr(err) {
				s.reqNotLeader.Add(1)
				return &pb.ScanResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
			}
			return nil, err
		}
	}
	items, readRev, err := s.kvStore.ScanAt(req.Prefix, req.StartKey, req.EndKey, int(req.Limit), req.Revision)
	if err != nil {
		return nil, mvccStatusError(err)
	}
	return &pb.ScanResponse{Items: itemsToProto(items), Revision: readRev}, nil
}

func (s *Server) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	st, err := s.currentStatus(ctx)
	if err != nil {
		return nil, err
	}
	voters := make([]*pb.PeerInfo, len(st.ConfState.Voters))
	for i, id := range st.ConfState.Voters {
		voters[i] = &pb.PeerInfo{Id: uint64(id), Addr: s.peerAddr(id)}
	}
	learners := make([]*pb.PeerInfo, len(st.ConfState.Learners))
	for i, id := range st.ConfState.Learners {
		learners[i] = &pb.PeerInfo{Id: uint64(id), Addr: s.peerAddr(id)}
	}
	return &pb.StatusResponse{
		NodeId:        uint64(st.ID),
		Role:          st.Role.String(),
		Term:          st.Term,
		LeaderId:      uint64(st.Lead),
		LeaderAddr:    s.peerAddr(st.Lead),
		CommitIndex:   st.CommitIndex,
		LastApplied:   st.LastApplied,
		SnapshotIndex: st.SnapshotIndex,
		LastIndex:     st.LastIndex,
		Peers:         voters,
		Learners:      learners,
	}, nil
}

func (s *Server) AddMember(ctx context.Context, req *pb.AddMemberRequest) (*pb.AddMemberResponse, error) {
	nodeID := raft.NodeID(req.NodeId)
	// Step 1: add as non-voting learner first (so it catches up without shrinking quorum).
	err := s.proposeConfChange(ctx, raft.ConfChange{
		Type:    raft.ConfChangeAddLearner,
		NodeID:  nodeID,
		Context: []byte(req.Addr),
	})
	if isRetryableLeaderErr(err) {
		return &pb.AddMemberResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}
	if req.Learner {
		return &pb.AddMemberResponse{}, nil
	}

	// Step 2: wait until learner catches up within CatchUpThreshold before auto-promoting.
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		prog, err := s.getMemberProgress(ctx)
		if err != nil {
			return nil, err
		}
		if prog.status.Role != raft.RoleLeader {
			return &pb.AddMemberResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
		}
		match := prog.matchIndex[nodeID]
		if prog.status.LastIndex <= match+s.cfg.CatchUpThreshold {
			break
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("learner %d did not catch up before deadline (match=%d last=%d): %w",
				nodeID, match, prog.status.LastIndex, ctx.Err())
		case <-ticker.C:
		}
	}

	// Step 3: promote caught-up learner to voting member.
	err = s.proposeConfChange(ctx, raft.ConfChange{
		Type:    raft.ConfChangeAddNode,
		NodeID:  nodeID,
		Context: []byte(req.Addr),
	})
	if isRetryableLeaderErr(err) {
		return &pb.AddMemberResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.AddMemberResponse{}, nil
}

func (s *Server) PromoteMember(ctx context.Context, req *pb.PromoteMemberRequest) (*pb.PromoteMemberResponse, error) {
	nodeID := raft.NodeID(req.NodeId)
	err := s.proposeConfChange(ctx, raft.ConfChange{
		Type:    raft.ConfChangeAddNode,
		NodeID:  nodeID,
		Context: []byte(s.peerAddr(nodeID)),
	})
	if isRetryableLeaderErr(err) {
		return &pb.PromoteMemberResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.PromoteMemberResponse{}, nil
}

func (s *Server) RemoveMember(ctx context.Context, req *pb.RemoveMemberRequest) (*pb.RemoveMemberResponse, error) {
	err := s.proposeConfChange(ctx, raft.ConfChange{
		Type:   raft.ConfChangeRemoveNode,
		NodeID: raft.NodeID(req.NodeId),
	})
	if isRetryableLeaderErr(err) {
		return &pb.RemoveMemberResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.RemoveMemberResponse{}, nil
}

func (s *Server) ListMembers(ctx context.Context, _ *pb.ListMembersRequest) (*pb.ListMembersResponse, error) {
	prog, err := s.getMemberProgress(ctx)
	if err != nil {
		return nil, err
	}
	st := prog.status
	members := make([]*pb.MemberInfo, 0, len(st.ConfState.Voters)+len(st.ConfState.Learners))
	for _, id := range st.ConfState.Voters {
		members = append(members, &pb.MemberInfo{
			Id:         uint64(id),
			Addr:       s.peerAddr(id),
			IsLearner:  false,
			IsLeader:   id == st.Lead,
			MatchIndex: prog.matchIndex[id],
		})
	}
	for _, id := range st.ConfState.Learners {
		members = append(members, &pb.MemberInfo{
			Id:         uint64(id),
			Addr:       s.peerAddr(id),
			IsLearner:  true,
			IsLeader:   false,
			MatchIndex: prog.matchIndex[id],
		})
	}
	return &pb.ListMembersResponse{
		Members:  members,
		LeaderId: uint64(st.Lead),
		Term:     st.Term,
	}, nil
}

func (s *Server) TransferLeader(ctx context.Context, req *pb.TransferLeaderRequest) (*pb.TransferLeaderResponse, error) {
	ch := make(chan error, 1)
	select {
	case s.transferCh <- transferLeaderCall{target: raft.NodeID(req.TargetId), ch: ch}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.doneCh:
		return nil, raft.ErrStopped
	}
	var err error
	select {
	case err = <-ch:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.doneCh:
		return nil, raft.ErrStopped
	}
	if errors.Is(err, raft.ErrNotLeader) {
		return &pb.TransferLeaderResponse{NotLeader: true, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return nil, err
	}

	// Wait briefly until leadership actually steps down (or context expires).
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		st, err := s.currentStatus(ctx)
		if err != nil {
			return &pb.TransferLeaderResponse{}, nil
		}
		if st.Role != raft.RoleLeader {
			return &pb.TransferLeaderResponse{}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Server) getForwardClient(addr string) (pb.KVClient, error) {
	s.fwdMu.Lock()
	defer s.fwdMu.Unlock()
	if c, ok := s.fwdClients[addr]; ok {
		return c, nil
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(maxGRPCMsgSize),
			grpc.MaxCallRecvMsgSize(maxGRPCMsgSize),
		),
	)
	if err != nil {
		return nil, err
	}
	c := pb.NewKVClient(conn)
	s.fwdClients[addr] = c
	s.fwdConns = append(s.fwdConns, conn)
	return c, nil
}
