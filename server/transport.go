package server

import (
	"context"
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
	conn   *grpc.ClientConn
	client pb.RaftTransportClient
}

// grpcTransport implements raft.Transport over gRPC with non-blocking per-peer
// send queues so unreachable peers never stall the Raft event loop.
type grpcTransport struct {
	mu      sync.RWMutex
	senders map[raft.NodeID]*peerSender
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func newGRPCTransport(selfID raft.NodeID, peers map[raft.NodeID]string) (*grpcTransport, error) {
	t := &grpcTransport{
		senders: make(map[raft.NodeID]*peerSender, len(peers)),
		stopCh:  make(chan struct{}),
	}
	for id, addr := range peers {
		if id == selfID {
			continue
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Close()
			return nil, err
		}
		ps := &peerSender{
			addr:   addr,
			ch:     make(chan raft.Message, 256),
			conn:   conn,
			client: pb.NewRaftTransportClient(conn),
		}
		t.senders[id] = ps
		t.wg.Add(1)
		go t.senderLoop(ps)
	}
	return t, nil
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
	for {
		select {
		case <-t.stopCh:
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
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = ps.client.Send(ctx, &pb.SendRequest{Messages: batch})
			cancel()
		}
	}
}

func (t *grpcTransport) Close() {
	close(t.stopCh)
	t.wg.Wait()
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, ps := range t.senders {
		_ = ps.conn.Close()
	}
}
