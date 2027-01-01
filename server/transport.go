package server

import (
	"context"
	"net"
	"sync"
	"time"

	pb "github.com/Kayd-06/quorumkv/proto"
	"github.com/Kayd-06/quorumkv/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type peerSender struct {
	addr   string
	ch     chan raft.Message
	stopCh chan struct{}
	conn   *grpc.ClientConn
	client pb.RaftTransportClient
}

// grpcTransport implements raft.Transport over gRPC with non-blocking per-peer
// send queues and dynamic peer addition/removal for live membership changes.
type grpcTransport struct {
	selfID  raft.NodeID
	localIP net.IP
	mu      sync.RWMutex
	senders map[raft.NodeID]*peerSender
	closed  bool
	wg      sync.WaitGroup
}

func newGRPCTransport(selfID raft.NodeID, localIP net.IP, peers map[raft.NodeID]string) (*grpcTransport, error) {
	t := &grpcTransport{
		selfID:  selfID,
		localIP: localIP,
		senders: make(map[raft.NodeID]*peerSender, len(peers)),
	}
	for id, addr := range peers {
		if id == selfID || addr == "" {
			continue
		}
		if err := t.AddPeer(id, addr); err != nil {
			t.Close()
			return nil, err
		}
	}
	return t, nil
}

// AddPeer dynamically dials and registers a sender for peer id (or replaces it if addr changed).
func (t *grpcTransport) AddPeer(id raft.NodeID, addr string) error {
	if id == t.selfID || addr == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	if existing, ok := t.senders[id]; ok {
		if existing.addr == addr {
			return nil
		}
		close(existing.stopCh)
		delete(t.senders, id)
	}
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(64*1024*1024),
			grpc.MaxCallRecvMsgSize(64*1024*1024),
		),
	}
	if t.localIP != nil && !t.localIP.IsUnspecified() {
		ip := t.localIP
		dialOpts = append(dialOpts, grpc.WithContextDialer(func(ctx context.Context, target string) (net.Conn, error) {
			d := net.Dialer{LocalAddr: &net.TCPAddr{IP: ip}}
			return d.DialContext(ctx, "tcp", target)
		}))
	}
	conn, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		return err
	}
	ps := &peerSender{
		addr:   addr,
		ch:     make(chan raft.Message, 256),
		stopCh: make(chan struct{}),
		conn:   conn,
		client: pb.NewRaftTransportClient(conn),
	}
	t.senders[id] = ps
	t.wg.Add(1)
	go t.senderLoop(ps)
	return nil
}

// RemovePeer stops the sender goroutine and closes the gRPC connection for peer id.
func (t *grpcTransport) RemovePeer(id raft.NodeID) {
	t.mu.Lock()
	ps, ok := t.senders[id]
	if ok {
		delete(t.senders, id)
		close(ps.stopCh)
	}
	t.mu.Unlock()
}

// SyncPeers reconciles active transport senders against the latest peer map.
func (t *grpcTransport) SyncPeers(peers map[raft.NodeID]string) {
	for id, addr := range peers {
		if id != t.selfID && addr != "" {
			_ = t.AddPeer(id, addr)
		}
	}
	t.mu.Lock()
	var toRemove []*peerSender
	for id, ps := range t.senders {
		if _, ok := peers[id]; !ok {
			delete(t.senders, id)
			toRemove = append(toRemove, ps)
		}
	}
	t.mu.Unlock()
	for _, ps := range toRemove {
		close(ps.stopCh)
	}
}

func (t *grpcTransport) Send(msgs []raft.Message) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, m := range msgs {
		ps, ok := t.senders[m.To]
		if !ok {
			continue
		}
		select {
		case ps.ch <- m:
		default:
			// Drop when peer send buffer is full; Raft retransmits automatically.
		}
	}
}

func (t *grpcTransport) senderLoop(ps *peerSender) {
	defer t.wg.Done()
	defer func() { _ = ps.conn.Close() }()
	for {
		select {
		case <-ps.stopCh:
			return
		case first := <-ps.ch:
			batch := make([]*pb.RaftMessage, 1, 16)
			batch[0] = toProtoMessage(first)
		drain:
			for len(batch) < 32 {
				select {
				case m := <-ps.ch:
					batch = append(batch, toProtoMessage(m))
				default:
					break drain
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = ps.client.Send(ctx, &pb.SendRequest{Messages: batch})
			cancel()
		}
	}
}

func (t *grpcTransport) Close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	senders := make([]*peerSender, 0, len(t.senders))
	for id, ps := range t.senders {
		senders = append(senders, ps)
		delete(t.senders, id)
	}
	t.mu.Unlock()
	for _, ps := range senders {
		close(ps.stopCh)
	}
	t.wg.Wait()
}
