package ui

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/server"
)

// SingleNodeBackend adapts a running server.Server to the ui.Backend interface
// when quorumkv is started directly with --ui-addr.
type SingleNodeBackend struct {
	srv        *server.Server
	demoFaults bool
	mu         sync.Mutex
	prevOps    int64
	prevTime   time.Time
	lastTput   float64
}

func NewSingleNodeBackend(srv *server.Server, demoFaults bool) *SingleNodeBackend {
	return &SingleNodeBackend{
		srv:        srv,
		demoFaults: demoFaults,
		prevTime:   time.Now(),
	}
}

func (b *SingleNodeBackend) DemoFaultsEnabled() bool { return b.demoFaults }

func (b *SingleNodeBackend) Subscribe() (<-chan server.RaftEvent, func()) {
	return b.srv.SubscribeEvents()
}

func (b *SingleNodeBackend) Snapshot() ClusterSnapshot {
	st := b.srv.NodeState()
	now := time.Now()
	b.mu.Lock()
	dt := now.Sub(b.prevTime).Seconds()
	if dt > 0.05 {
		if st.OpsTotal >= b.prevOps {
			b.lastTput = float64(st.OpsTotal-b.prevOps) / dt
		}
		b.prevOps = st.OpsTotal
		b.prevTime = now
	}
	tput := b.lastTput
	b.mu.Unlock()

	rawKeys := b.srv.LocalKeys(50)
	keys := make([]KVEntry, 0, len(rawKeys))
	for _, it := range rawKeys {
		keys = append(keys, KVEntry{Key: it.Key, Value: string(it.Value)})
	}

	return ClusterSnapshot{
		DemoFaults: b.demoFaults,
		Keys:       keys,
		Nodes: []NodeSnapshot{{
			ID:            st.NodeID,
			Alive:         true,
			Role:          st.Role,
			Term:          st.Term,
			LeaderID:      st.LeaderID,
			CommitIndex:   st.CommitIndex,
			AppliedIndex:  st.AppliedIndex,
			LastIndex:     st.LastIndex,
			Voters:        st.Voters,
			Learners:      st.Learners,
			OpsTotal:      st.OpsTotal,
			LogEntries:    st.LogEntries,
			SnapshotIndex: st.SnapshotIndex,
			FirstIndex:    st.FirstIndex,
		}},
		Throughput: tput,
		Timestamp:  now.UnixMilli(),
	}
}

func (b *SingleNodeBackend) PutKey(key, value string) error {
	cli, err := client.New([]string{b.srv.GRPCAddr()})
	if err != nil {
		return err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return cli.Put(ctx, key, []byte(value))
}

func (b *SingleNodeBackend) DeleteKey(key string) error {
	cli, err := client.New([]string{b.srv.GRPCAddr()})
	if err != nil {
		return err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = cli.Delete(ctx, key)
	return err
}

func (b *SingleNodeBackend) TransferLeader(targetID uint64) error {
	cli, err := client.New([]string{b.srv.GRPCAddr()})
	if err != nil {
		return err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return cli.TransferLeader(ctx, targetID)
}

var errSingleNodeUnsupported = errors.New("multi-node fault control requires qkvdemo")

func (b *SingleNodeBackend) KillNode(uint64) error                 { return errSingleNodeUnsupported }
func (b *SingleNodeBackend) RestartNode(uint64) error              { return errSingleNodeUnsupported }
func (b *SingleNodeBackend) SetLinkCut(uint64, uint64, bool) error { return errSingleNodeUnsupported }
func (b *SingleNodeBackend) HealAll() error                        { return errSingleNodeUnsupported }
func (b *SingleNodeBackend) PartitionMajority() error              { return errSingleNodeUnsupported }
func (b *SingleNodeBackend) IsolateLeader() error                  { return errSingleNodeUnsupported }
func (b *SingleNodeBackend) AddMember(uint64) error                { return errSingleNodeUnsupported }
func (b *SingleNodeBackend) RemoveMember(uint64) error             { return errSingleNodeUnsupported }
