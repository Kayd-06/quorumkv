package client

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Kayd-06/quorumkv/kv"
	pb "github.com/Kayd-06/quorumkv/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Client is a concurrency-safe Go client for quorumkv with automatic leader
// discovery, backoff retries on leader change, and client-session sequence
// tracking for exactly-once writes.
type Client struct {
	mu       sync.RWMutex
	addrs    []string
	leader   string
	conns    map[string]*grpc.ClientConn
	clients  map[string]pb.KVClient
	rrIdx    int
	clientID uint64
	seqNum   atomic.Uint64
}

// New creates a Client targeting the given gRPC server addresses.
func New(addrs []string) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("client: at least one endpoint address is required")
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	cid := binary.BigEndian.Uint64(b[:])
	if cid == 0 {
		cid = uint64(time.Now().UnixNano())
	}
	cp := make([]string, len(addrs))
	copy(cp, addrs)
	return &Client{
		addrs:    cp,
		leader:   cp[0],
		conns:    make(map[string]*grpc.ClientConn, len(cp)),
		clients:  make(map[string]pb.KVClient, len(cp)),
		clientID: cid,
	}, nil
}

// Close closes all cached gRPC connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	for addr, conn := range c.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(c.conns, addr)
		delete(c.clients, addr)
	}
	return firstErr
}

func (c *Client) getClient(addr string) (pb.KVClient, error) {
	c.mu.RLock()
	cl, ok := c.clients[addr]
	c.mu.RUnlock()
	if ok {
		return cl, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if cl, ok := c.clients[addr]; ok {
		return cl, nil
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(64*1024*1024),
			grpc.MaxCallRecvMsgSize(64*1024*1024),
		),
	)
	if err != nil {
		return nil, err
	}
	cl = pb.NewKVClient(conn)
	c.conns[addr] = conn
	c.clients[addr] = cl
	return cl, nil
}

func (c *Client) pickAddr() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.leader != "" {
		return c.leader
	}
	return c.addrs[0]
}

func (c *Client) setLeader(addr string) {
	if addr == "" {
		return
	}
	c.mu.Lock()
	c.leader = addr
	found := false
	for _, a := range c.addrs {
		if a == addr {
			found = true
			break
		}
	}
	if !found {
		c.addrs = append(c.addrs, addr)
	}
	c.mu.Unlock()
}

// AddEndpoint registers an additional gRPC endpoint address for failover discovery.
func (c *Client) AddEndpoint(addr string) {
	if addr == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.addrs {
		if a == addr {
			return
		}
	}
	c.addrs = append(c.addrs, addr)
}

func (c *Client) rotateAddr(failed string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rrIdx = (c.rrIdx + 1) % len(c.addrs)
	next := c.addrs[c.rrIdx]
	if next == failed && len(c.addrs) > 1 {
		c.rrIdx = (c.rrIdx + 1) % len(c.addrs)
		next = c.addrs[c.rrIdx]
	}
	c.leader = next
	return next
}

func isOverloadedErr(err error) bool {
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.ResourceExhausted
}

// sleepBackoff waits for a jittered exponential backoff duration in
// [0.5*base, base) where base = min(20ms * 2^attempt, 500ms).
func sleepBackoff(ctx context.Context, attempt int) error {
	base := 20 * time.Millisecond * (1 << min(attempt, 5))
	if base > 500*time.Millisecond {
		base = 500 * time.Millisecond
	}
	d := time.Duration(float64(base) * (0.5 + 0.5*mathrand.Float64()))
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Put writes key=value with exactly-once session semantics.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	seq := c.seqNum.Add(1)
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.Put(rpcCtx, &pb.PutRequest{
			Key:      key,
			Value:    value,
			ClientId: c.clientID,
			SeqNum:   seq,
		})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return mapRPCError(err)
		}
		if err == nil && !resp.NotLeader {
			c.setLeader(addr)
			return nil
		}
		if isOverloadedErr(err) {
			if berr := sleepBackoff(ctx, attempt); berr != nil {
				return err
			}
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return err
		}
	}
}

// GetOption configures a Get or Scan read.
type GetOption func(*readOpts)

type readOpts struct {
	stale bool
	rev   uint64
}

// WithRevision reads the keyspace as of MVCC revision rev (0 = latest).
// A revision below the compaction floor fails with an error matching
// ErrCompacted; a revision above the current revision fails with ErrFutureRevision.
func WithRevision(rev uint64) GetOption {
	return func(o *readOpts) { o.rev = rev }
}

// WithStale opts into a serializable/stale read served directly from any node's
// local applied state machine without ReadIndex confirmation.
func WithStale() GetOption {
	return func(o *readOpts) { o.stale = true }
}

// Get reads key (linearizable by default; pass WithStale() for opt-in stale reads).
func (c *Client) Get(ctx context.Context, key string, opts ...GetOption) ([]byte, bool, error) {
	var ro readOpts
	for _, fn := range opts {
		fn(&ro)
	}
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return nil, false, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.Get(rpcCtx, &pb.GetRequest{Key: key, Stale: ro.stale, Revision: ro.rev})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return nil, false, mapRPCError(err)
		}
		if err == nil && !resp.NotLeader {
			if !ro.stale {
				c.setLeader(addr)
			}
			return resp.Value, resp.Found, nil
		}
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return nil, false, err
		}
	}
}

// Delete removes key with exactly-once session semantics.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	seq := c.seqNum.Add(1)
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return false, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.Delete(rpcCtx, &pb.DeleteRequest{
			Key:      key,
			ClientId: c.clientID,
			SeqNum:   seq,
		})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return false, mapRPCError(err)
		}
		if err == nil && !resp.NotLeader {
			c.setLeader(addr)
			return resp.Deleted, nil
		}
		if isOverloadedErr(err) {
			if berr := sleepBackoff(ctx, attempt); berr != nil {
				return false, err
			}
			continue
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return false, err
		}
	}
}

// CASResult holds the outcome of CompareAndSwap.
type CASResult struct {
	Swapped       bool
	CurrentExists bool
	CurrentValue  []byte
}

// CompareAndSwap atomically updates key to newVal if its current state matches
// (expectedExists, expectedVal), with exactly-once session semantics.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expectedExists bool, expectedVal, newVal []byte) (CASResult, error) {
	seq := c.seqNum.Add(1)
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return CASResult{}, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.CompareAndSwap(rpcCtx, &pb.CASRequest{
			Key:            key,
			ExpectedExists: expectedExists,
			ExpectedValue:  expectedVal,
			NewValue:       newVal,
			ClientId:       c.clientID,
			SeqNum:         seq,
		})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return CASResult{}, mapRPCError(err)
		}
		if isOverloadedErr(err) {
			if berr := sleepBackoff(ctx, attempt); berr != nil {
				return CASResult{}, err
			}
			continue
		}
		if err == nil && !resp.NotLeader {
			c.setLeader(addr)
			return CASResult{
				Swapped:       resp.Swapped,
				CurrentExists: resp.CurrentExists,
				CurrentValue:  resp.CurrentValue,
			}, nil
		}
		if ctx.Err() != nil {
			return CASResult{}, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return CASResult{}, err
		}
	}
}

// Scan returns sorted key-value items matching prefix and [startKey, endKey).
func (c *Client) Scan(ctx context.Context, prefix, startKey, endKey string, limit int, opts ...GetOption) ([]kv.Item, error) {
	var ro readOpts
	for _, fn := range opts {
		fn(&ro)
	}
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return nil, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.Scan(rpcCtx, &pb.ScanRequest{
			Prefix:   prefix,
			StartKey: startKey,
			EndKey:   endKey,
			Limit:    uint32(max(0, limit)),
			Stale:    ro.stale,
			Revision: ro.rev,
		})
		cancel()
		if err != nil && isTerminalRPCError(err) {
			return nil, mapRPCError(err)
		}
		if err == nil && !resp.NotLeader {
			if !ro.stale {
				c.setLeader(addr)
			}
			items := make([]kv.Item, len(resp.Items))
			for i, it := range resp.Items {
				items[i] = kv.Item{Key: it.Key, Value: it.Value}
			}
			return items, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return nil, err
		}
	}
}

// Status queries cluster status from the specified endpoint (or any reachable
// endpoint if targetAddr is empty).
func (c *Client) Status(ctx context.Context, targetAddr string) (*pb.StatusResponse, error) {
	addrs := c.addrs
	if targetAddr != "" {
		addrs = []string{targetAddr}
	}
	var lastErr error
	for _, addr := range addrs {
		cl, err := c.getClient(addr)
		if err != nil {
			lastErr = err
			continue
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.Status(rpcCtx, &pb.StatusRequest{})
		cancel()
		if err == nil {
			if resp.LeaderAddr != "" {
				c.setLeader(resp.LeaderAddr)
			}
			return resp, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("client: status failed: %w", lastErr)
}

// AddMember adds a node to the cluster. When learner is true, it is added as a
// non-voting learner only; when false, the leader adds it as a learner, waits
// for it to catch up, and automatically promotes it to a voting member.
func (c *Client) AddMember(ctx context.Context, nodeID uint64, peerAddr string, learner bool) error {
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return err
		}
		resp, err := cl.AddMember(ctx, &pb.AddMemberRequest{
			NodeId:  nodeID,
			Addr:    peerAddr,
			Learner: learner,
		})
		if err == nil && !resp.NotLeader {
			c.setLeader(addr)
			c.AddEndpoint(peerAddr)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			// Rotate on transport errors, otherwise propagate application errors after checking leadership.
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return err
		}
	}
}

// PromoteMember promotes an existing non-voting learner to a voting member.
func (c *Client) PromoteMember(ctx context.Context, nodeID uint64) error {
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := cl.PromoteMember(rpcCtx, &pb.PromoteMemberRequest{NodeId: nodeID})
		cancel()
		if err == nil && !resp.NotLeader {
			c.setLeader(addr)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return err
		}
	}
}

// RemoveMember removes a voter or learner from the cluster (including the current leader).
func (c *Client) RemoveMember(ctx context.Context, nodeID uint64) error {
	addr := c.pickAddr()
	var lastErr error
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := cl.RemoveMember(rpcCtx, &pb.RemoveMemberRequest{NodeId: nodeID})
		cancel()
		if err == nil && !resp.NotLeader {
			c.setLeader(addr)
			return nil
		}
		if err != nil {
			lastErr = err
		}
		if ctx.Err() != nil {
			if lastErr != nil {
				return fmt.Errorf("%w (last rpc err: %v)", ctx.Err(), lastErr)
			}
			return ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			if lastErr != nil {
				return fmt.Errorf("%w (last rpc err: %v)", err, lastErr)
			}
			return err
		}
	}
}

// ListMembers returns the cluster's current voters and learners.
func (c *Client) ListMembers(ctx context.Context) (*pb.ListMembersResponse, error) {
	c.mu.RLock()
	addrs := make([]string, len(c.addrs))
	copy(addrs, c.addrs)
	leader := c.leader
	c.mu.RUnlock()

	order := make([]string, 0, len(addrs)+1)
	if leader != "" {
		order = append(order, leader)
	}
	order = append(order, addrs...)

	var lastErr error
	for _, addr := range order {
		cl, err := c.getClient(addr)
		if err != nil {
			lastErr = err
			continue
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cl.ListMembers(rpcCtx, &pb.ListMembersRequest{})
		cancel()
		if err == nil {
			for _, m := range resp.Members {
				if m.Addr != "" {
					c.AddEndpoint(m.Addr)
				}
			}
			return resp, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("client: list members failed: %w", lastErr)
}

// TransferLeader initiates a graceful Raft TimeoutNow leadership transfer to
// targetID (0 instructs the leader to pick the most caught-up remote voter).
func (c *Client) TransferLeader(ctx context.Context, targetID uint64) error {
	addr := c.pickAddr()
	for attempt := 0; ; attempt++ {
		cl, err := c.getClient(addr)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := cl.TransferLeader(rpcCtx, &pb.TransferLeaderRequest{TargetId: targetID})
		cancel()
		if err == nil && !resp.NotLeader {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && resp.LeaderHint != nil && resp.LeaderHint.LeaderAddr != "" && resp.LeaderHint.LeaderAddr != addr {
			addr = resp.LeaderHint.LeaderAddr
			c.setLeader(addr)
			continue
		}
		addr = c.rotateAddr(addr)
		if err := sleepBackoff(ctx, attempt); err != nil {
			return err
		}
	}
}
