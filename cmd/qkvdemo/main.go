package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/Kayd-06/quorumkv/jepsen"
	"github.com/Kayd-06/quorumkv/server"
	"github.com/Kayd-06/quorumkv/ui"
)

type demoBackend struct {
	cluster     *jepsen.Cluster
	mu          sync.RWMutex
	killed      map[uint64]bool
	cuts        map[string]ui.LinkPair
	node6       *jepsen.NodeProcess
	node6Cancel context.CancelFunc
	adding6     bool

	subsMu sync.RWMutex
	subs   map[chan server.RaftEvent]struct{}

	prevOps  int64
	prevTime time.Time
	lastTput float64
}

func newDemoBackend(c *jepsen.Cluster) *demoBackend {
	b := &demoBackend{
		cluster:  c,
		killed:   make(map[uint64]bool),
		cuts:     make(map[string]ui.LinkPair),
		subs:     make(map[chan server.RaftEvent]struct{}),
		prevTime: time.Now(),
	}
	for _, id := range c.NodeIDs {
		go b.followNodeSSE(id, c.Nodes[id].HTTPAddr)
	}
	return b
}

func (b *demoBackend) DemoFaultsEnabled() bool { return true }

func (b *demoBackend) Subscribe() (<-chan server.RaftEvent, func()) {
	ch := make(chan server.RaftEvent, 256)
	b.subsMu.Lock()
	b.subs[ch] = struct{}{}
	b.subsMu.Unlock()
	return ch, func() {
		b.subsMu.Lock()
		delete(b.subs, ch)
		b.subsMu.Unlock()
	}
}

func (b *demoBackend) broadcast(ev server.RaftEvent) {
	b.subsMu.RLock()
	for ch := range b.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	b.subsMu.RUnlock()
}

func (b *demoBackend) followNodeSSE(id uint64, httpAddr string) {
	b.followNodeSSEContext(context.Background(), id, httpAddr)
}

func (b *demoBackend) followNodeSSEContext(ctx context.Context, id uint64, httpAddr string) {
	url := "http://" + httpAddr + "/debug/raft-events"
	for {
		if ctx.Err() != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			time.Sleep(400 * time.Millisecond)
			continue
		}
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var ev server.RaftEvent
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err == nil {
				b.broadcast(ev)
			}
		}
		_ = resp.Body.Close()
		time.Sleep(300 * time.Millisecond)
	}
}

func (b *demoBackend) Snapshot() ui.ClusterSnapshot {
	b.mu.RLock()
	ids := make([]uint64, len(b.cluster.NodeIDs))
	copy(ids, b.cluster.NodeIDs)
	has6 := b.node6 != nil
	n6 := b.node6
	cuts := make([]ui.LinkPair, 0, len(b.cuts))
	for _, lp := range b.cuts {
		cuts = append(cuts, lp)
	}
	b.mu.RUnlock()

	if has6 {
		ids = append(ids, 6)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	httpCli := &http.Client{Timeout: 350 * time.Millisecond}
	nodes := make([]ui.NodeSnapshot, 0, len(ids))
	var totalOps int64
	for _, id := range ids {
		var httpAddr string
		if id == 6 && n6 != nil {
			httpAddr = n6.HTTPAddr
		} else if np, ok := b.cluster.Nodes[id]; ok {
			httpAddr = np.HTTPAddr
		}
		b.mu.RLock()
		isKilled := b.killed[id]
		b.mu.RUnlock()

		ns := ui.NodeSnapshot{ID: id, Alive: !isKilled, Role: "Offline"}
		if !isKilled && httpAddr != "" {
			resp, err := httpCli.Get("http://" + httpAddr + "/debug/raft-state")
			if err == nil {
				var sv server.NodeStateView
				if json.NewDecoder(resp.Body).Decode(&sv) == nil {
					ns.Alive = true
					ns.Role = sv.Role
					ns.Term = sv.Term
					ns.LeaderID = sv.LeaderID
					ns.CommitIndex = sv.CommitIndex
					ns.AppliedIndex = sv.AppliedIndex
					ns.LastIndex = sv.LastIndex
					ns.Voters = sv.Voters
					ns.Learners = sv.Learners
					ns.OpsTotal = sv.OpsTotal
					ns.LogEntries = sv.LogEntries
					ns.SnapshotIndex = sv.SnapshotIndex
					ns.FirstIndex = sv.FirstIndex
					totalOps += sv.OpsTotal
				}
				_ = resp.Body.Close()
			} else {
				ns.Alive = false
			}
		}
		nodes = append(nodes, ns)
	}

	b.mu.Lock()
	now := time.Now()
	dt := now.Sub(b.prevTime).Seconds()
	if dt >= 0.5 {
		if totalOps >= b.prevOps {
			b.lastTput = float64(totalOps-b.prevOps) / dt
		}
		b.prevOps = totalOps
		b.prevTime = now
	}
	tput := b.lastTput
	b.mu.Unlock()

	var keys []ui.KVEntry
	if cli, err := client.New(b.cluster.DirectAddrs()); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		items, err := cli.Scan(ctx, "", "", "", 50, client.WithStale())
		cancel()
		_ = cli.Close()
		if err == nil {
			for _, it := range items {
				keys = append(keys, ui.KVEntry{Key: it.Key, Value: string(it.Value)})
			}
		}
	}

	return ui.ClusterSnapshot{
		DemoFaults: true,
		Nodes:      nodes,
		CutLinks:   cuts,
		Keys:       keys,
		Throughput: tput,
		Timestamp:  now.UnixMilli(),
	}
}

func pairKey(a, b uint64) string {
	if a > b {
		a, b = b, a
	}
	return fmt.Sprintf("%d-%d", a, b)
}

func (b *demoBackend) nodeProcess(id uint64) (*jepsen.NodeProcess, bool) {
	if np, ok := b.cluster.Nodes[id]; ok {
		return np, true
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if id == 6 && b.node6 != nil {
		return b.node6, true
	}
	return nil, false
}

func (b *demoBackend) KillNode(id uint64) error {
	np, ok := b.nodeProcess(id)
	if !ok {
		return fmt.Errorf("unknown node %d", id)
	}
	b.mu.Lock()
	b.killed[id] = true
	b.mu.Unlock()
	if err := np.Kill(); err != nil {
		return err
	}
	b.broadcast(server.RaftEvent{
		TimeMs: time.Now().UnixMilli(), Kind: "fault", From: id,
		Detail: fmt.Sprintf("SIGKILL node %d", id),
	})
	return nil
}

func (b *demoBackend) RestartNode(id uint64) error {
	np, ok := b.nodeProcess(id)
	if !ok {
		return fmt.Errorf("unknown node %d", id)
	}
	if err := np.Start(); err != nil {
		return err
	}
	b.mu.Lock()
	delete(b.killed, id)
	b.mu.Unlock()
	b.broadcast(server.RaftEvent{
		TimeMs: time.Now().UnixMilli(), Kind: "fault", From: id,
		Detail: fmt.Sprintf("RESTART node %d", id),
	})
	return nil
}

func (b *demoBackend) SetLinkCut(a, c uint64, cut bool) error {
	if cut {
		b.cluster.Proxy.CutBidirectional(a, c)
	} else {
		b.cluster.Proxy.SetLink(a, c, false, 0)
		b.cluster.Proxy.SetLink(c, a, false, 0)
	}
	k := pairKey(a, c)
	b.mu.Lock()
	if cut {
		if a > c {
			a, c = c, a
		}
		b.cuts[k] = ui.LinkPair{A: a, B: c}
	} else {
		delete(b.cuts, k)
	}
	b.mu.Unlock()
	action := "HEAL"
	if cut {
		action = "CUT"
	}
	b.broadcast(server.RaftEvent{
		TimeMs: time.Now().UnixMilli(), Kind: "fault", From: a, To: c,
		Detail: fmt.Sprintf("%s link %d <-> %d", action, a, c),
	})
	return nil
}

func (b *demoBackend) HealAll() error {
	b.cluster.Proxy.Heal()
	b.mu.Lock()
	b.cuts = make(map[string]ui.LinkPair)
	b.mu.Unlock()
	b.broadcast(server.RaftEvent{
		TimeMs: time.Now().UnixMilli(), Kind: "fault",
		Detail: "HEAL ALL partitions",
	})
	return nil
}

func (b *demoBackend) PartitionMajority() error {
	_ = b.HealAll()
	left := []uint64{1, 2, 3}
	right := []uint64{4, 5}
	for _, a := range left {
		for _, c := range right {
			_ = b.SetLinkCut(a, c, true)
		}
	}
	return nil
}

func (b *demoBackend) IsolateLeader() error {
	leader := b.cluster.FindLeader()
	if leader == 0 {
		return fmt.Errorf("no leader currently elected")
	}
	_ = b.HealAll()
	b.mu.RLock()
	allIDs := append([]uint64(nil), b.cluster.NodeIDs...)
	if b.node6 != nil {
		allIDs = append(allIDs, 6)
	}
	b.mu.RUnlock()
	for _, id := range allIDs {
		if id != leader {
			_ = b.SetLinkCut(leader, id, true)
		}
	}
	return nil
}

func (b *demoBackend) PutKey(key, value string) error {
	cli, err := client.New(b.cluster.DirectAddrs())
	if err != nil {
		return err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return cli.Put(ctx, key, []byte(value))
}

func (b *demoBackend) DeleteKey(key string) error {
	cli, err := client.New(b.cluster.DirectAddrs())
	if err != nil {
		return err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = cli.Delete(ctx, key)
	return err
}

func (b *demoBackend) TransferLeader(targetID uint64) error {
	cli, err := client.New(b.cluster.DirectAddrs())
	if err != nil {
		return err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = cli.TransferLeader(ctx, targetID)
	if err == nil {
		b.broadcast(server.RaftEvent{
			TimeMs: time.Now().UnixMilli(), Kind: "fault", To: targetID,
			Detail: fmt.Sprintf("TRANSFER leadership -> node %d", targetID),
		})
	}
	return err
}

func (b *demoBackend) AddMember(id uint64) error {
	if id != 6 {
		return fmt.Errorf("demo supports adding node 6")
	}
	b.mu.Lock()
	if b.node6 != nil || b.adding6 {
		b.mu.Unlock()
		return fmt.Errorf("node 6 already exists or is joining")
	}
	b.adding6 = true
	b.mu.Unlock()

	b.broadcast(server.RaftEvent{
		TimeMs: time.Now().UnixMilli(), Kind: "fault", From: 6,
		Detail: "MEMBERSHIP joining node 6 (learner -> voter)",
	})

	go func() {
		np, err := b.cluster.AddNode(6)
		b.mu.Lock()
		b.adding6 = false
		if err != nil {
			b.mu.Unlock()
			b.broadcast(server.RaftEvent{TimeMs: time.Now().UnixMilli(), Kind: "fault", Detail: "membership err: " + err.Error()})
			return
		}
		sseCtx, cancel := context.WithCancel(context.Background())
		b.node6 = np
		b.node6Cancel = cancel
		delete(b.killed, 6)
		b.mu.Unlock()

		go b.followNodeSSEContext(sseCtx, 6, np.HTTPAddr)
		b.broadcast(server.RaftEvent{
			TimeMs: time.Now().UnixMilli(), Kind: "fault", From: 6,
			Detail: "MEMBERSHIP node 6 promoted to voter",
		})
	}()
	return nil
}

func (b *demoBackend) RemoveMember(id uint64) error {
	cli, err := client.New(b.cluster.DirectAddrs())
	if err != nil {
		return err
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cli.RemoveMember(ctx, id); err != nil {
		return err
	}
	if id == 6 {
		b.mu.Lock()
		np := b.node6
		sseCancel := b.node6Cancel
		b.node6 = nil
		b.node6Cancel = nil
		delete(b.killed, 6)
		b.mu.Unlock()
		if sseCancel != nil {
			sseCancel()
		}
		if np != nil {
			_ = np.Kill()
		}
		b.broadcast(server.RaftEvent{
			TimeMs: time.Now().UnixMilli(), Kind: "fault", From: 6,
			Detail: "MEMBERSHIP removed node 6",
		})
	}
	return nil
}

func main() {
	uiAddr := flag.String("ui-addr", "127.0.0.1:8090", "embedded 3D visualizer HTTP listen address")
	seedData := flag.Bool("seed", true, "write a few initial keys on startup so the log view is populated")
	flag.Parse()

	wd, err := os.Getwd()
	if err != nil {
		log.Fatal(err)
	}
	tmpDir, err := os.MkdirTemp("", "quorumkv-demo-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	binPath, err := jepsen.BuildBinary(wd, tmpDir)
	if err != nil {
		log.Fatalf("qkvdemo: build quorumkv binary: %v", err)
	}

	cluster, err := jepsen.StartCluster(binPath, filepath.Join(tmpDir, "cluster"), 5, false)
	if err != nil {
		log.Fatalf("qkvdemo: start 5-node cluster: %v", err)
	}
	defer cluster.Stop()

	backend := newDemoBackend(cluster)
	if *seedData {
		_ = backend.PutKey("cluster", "quorumkv-v0.2.0")
		_ = backend.PutKey("consensus", "raft-readindex")
		_ = backend.PutKey("nodes", "5")
	}

	srv := &http.Server{
		Addr:    *uiAddr,
		Handler: ui.NewHandler(backend),
	}
	go func() {
		log.Printf("qkvdemo: 5-node cluster ready — open http://%s", *uiAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("qkvdemo: http server: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("qkvdemo: shutting down 5-node cluster")
	_ = srv.Close()
}
