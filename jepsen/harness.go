package jepsen

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Kayd-06/quorumkv/client"
	"github.com/anishathalye/porcupine"
)

// NodeProcess represents a single real quorumkv OS process.
type NodeProcess struct {
	ID        uint64
	IP        string
	GRPCAddr  string
	HTTPAddr  string
	ProxyAddr string
	DataDir   string
	LeaseRead bool

	mu        sync.Mutex
	cmd       *exec.Cmd
	paused    bool
	stopped   bool
	joinArg   string
	peers     string
	binPath   string
	extraArgs []string
}

// Cluster manages N real quorumkv processes wired through a ProxyMesh.
type Cluster struct {
	BinPath string
	BaseDir string
	Proxy   *ProxyMesh
	Nodes   map[uint64]*NodeProcess
	NodeIDs []uint64
	Lease   bool
	// ExtraArgs are appended to every node's quorumkv command line (for example
	// benchmark knobs such as --max-inflight-msgs=1).
	ExtraArgs []string

	mu sync.Mutex
}

// BuildBinary compiles ./cmd/quorumkv once into outDir/quorumkv.
func BuildBinary(repoRoot, outDir string) (string, error) {
	binPath := filepath.Join(outDir, "quorumkv")
	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/quorumkv")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("go build quorumkv: %w: %s", err, string(out))
	}
	return binPath, nil
}

func reservePorts(ip string, n int) ([]int, error) {
	lns := make([]net.Listener, 0, n)
	ports := make([]int, 0, n)
	for range n {
		ln, err := net.Listen("tcp", fmt.Sprintf("%s:0", ip))
		if err != nil {
			for _, l := range lns {
				_ = l.Close()
			}
			return nil, err
		}
		lns = append(lns, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	for _, l := range lns {
		_ = l.Close()
	}
	return ports, nil
}

// StartCluster boots n real quorumkv processes on localhost with per-node data
// directories and a zero-root per-link TCP proxy mesh between them.
func StartCluster(binPath, baseDir string, n int, leaseRead bool) (*Cluster, error) {
	return StartClusterWithArgs(binPath, baseDir, n, leaseRead, nil)
}

// StartClusterWithArgs is StartCluster with extra quorumkv flags applied to every node.
func StartClusterWithArgs(binPath, baseDir string, n int, leaseRead bool, extraArgs []string) (*Cluster, error) {
	mesh := NewProxyMesh()
	c := &Cluster{
		BinPath:   binPath,
		BaseDir:   baseDir,
		Proxy:     mesh,
		Nodes:     make(map[uint64]*NodeProcess, n),
		NodeIDs:   make([]uint64, 0, n),
		Lease:     leaseRead,
		ExtraArgs: extraArgs,
	}

	var peerParts []string
	for i := 1; i <= n; i++ {
		id := uint64(i)
		ip := fmt.Sprintf("127.0.0.%d", 100+i)
		ports, err := reservePorts(ip, 2)
		if err != nil {
			c.Stop()
			return nil, fmt.Errorf("reserve ports node %d: %w", id, err)
		}
		grpcAddr := fmt.Sprintf("%s:%d", ip, ports[0])
		httpAddr := fmt.Sprintf("%s:%d", ip, ports[1])
		proxyAddr, err := mesh.RegisterNode(id, ip, grpcAddr)
		if err != nil {
			c.Stop()
			return nil, err
		}
		dataDir := filepath.Join(baseDir, fmt.Sprintf("node-%d", id))
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			c.Stop()
			return nil, err
		}
		np := &NodeProcess{
			ID:        id,
			IP:        ip,
			GRPCAddr:  grpcAddr,
			HTTPAddr:  httpAddr,
			ProxyAddr: proxyAddr,
			DataDir:   dataDir,
			LeaseRead: leaseRead,
			binPath:   binPath,
			extraArgs: extraArgs,
		}
		c.Nodes[id] = np
		c.NodeIDs = append(c.NodeIDs, id)
		peerParts = append(peerParts, fmt.Sprintf("%d=%s", id, proxyAddr))
	}

	peersArg := strings.Join(peerParts, ",")
	for _, id := range c.NodeIDs {
		np := c.Nodes[id]
		np.peers = peersArg
		if err := np.Start(); err != nil {
			c.Stop()
			return nil, err
		}
	}

	if _, err := c.WaitLeader(15 * time.Second); err != nil {
		c.Stop()
		return nil, fmt.Errorf("initial leader election: %w", err)
	}
	return c, nil
}

func (n *NodeProcess) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil && n.cmd.Process != nil && !n.stopped {
		return nil
	}
	args := []string{
		fmt.Sprintf("--id=%d", n.ID),
		fmt.Sprintf("--data-dir=%s", n.DataDir),
		fmt.Sprintf("--grpc-addr=%s", n.GRPCAddr),
		fmt.Sprintf("--http-addr=%s", n.HTTPAddr),
		"--tick-ms=50",
		"--election-ticks=10",
		"--heartbeat-ticks=1",
		"--snapshot-threshold=500",
		"--sync=true",
	}
	if n.LeaseRead {
		args = append(args, "--lease-read=true")
	}
	if n.joinArg != "" {
		args = append(args, fmt.Sprintf("--join=%s", n.joinArg))
	} else {
		args = append(args, fmt.Sprintf("--peers=%s", n.peers))
	}

	args = append(args, n.extraArgs...)
	cmd := exec.Command(n.binPath, args...)
	logFile, err := os.OpenFile(filepath.Join(n.DataDir, "node.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err == nil {
		cmd.Stdout = logFile
		cmd.Stderr = logFile
	}
	if err := cmd.Start(); err != nil {
		if logFile != nil {
			_ = logFile.Close()
		}
		return fmt.Errorf("start node %d: %w", n.ID, err)
	}
	n.cmd = cmd
	n.paused = false
	n.stopped = false
	go func() {
		_ = cmd.Wait()
		if logFile != nil {
			_ = logFile.Close()
		}
	}()
	return nil
}

func (n *NodeProcess) Kill() error {
	n.mu.Lock()
	cmd := n.cmd
	wasPaused := n.paused
	n.paused = false
	n.stopped = true
	n.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	if wasPaused {
		_ = cmd.Process.Signal(syscall.SIGCONT)
	}
	_ = cmd.Process.Signal(syscall.SIGKILL)
	time.Sleep(150 * time.Millisecond)
	return nil
}

func (n *NodeProcess) Pause() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil || n.cmd.Process == nil || n.stopped || n.paused {
		return nil
	}
	if err := n.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	n.paused = true
	return nil
}

func (n *NodeProcess) Resume() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil || n.cmd.Process == nil || n.stopped || !n.paused {
		return nil
	}
	if err := n.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		return err
	}
	n.paused = false
	return nil
}

func (c *Cluster) DirectAddrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	addrs := make([]string, 0, len(c.NodeIDs))
	for _, id := range c.NodeIDs {
		if np, ok := c.Nodes[id]; ok {
			addrs = append(addrs, np.GRPCAddr)
		}
	}
	return addrs
}

func (c *Cluster) WaitLeader(timeout time.Duration) (uint64, error) {
	deadline := time.Now().Add(timeout)
	cli, err := client.New(c.DirectAddrs())
	if err != nil {
		return 0, err
	}
	defer cli.Close()

	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		st, err := cli.Status(ctx, "")
		cancel()
		if err == nil && st.LeaderId != 0 {
			return st.LeaderId, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return 0, fmt.Errorf("no leader elected within %v", timeout)
}

func (c *Cluster) FindLeader() uint64 {
	cli, err := client.New(c.DirectAddrs())
	if err != nil {
		return 0
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	st, err := cli.Status(ctx, "")
	if err != nil {
		return 0
	}
	return st.LeaderId
}

// AddNode starts a new node process, registers it with the fault proxy, and
// promotes it into the cluster as a voter without removing it.
func (c *Cluster) AddNode(newID uint64) (*NodeProcess, error) {
	ip := fmt.Sprintf("127.0.0.%d", 100+newID)
	ports, err := reservePorts(ip, 2)
	if err != nil {
		return nil, err
	}
	grpcAddr := fmt.Sprintf("%s:%d", ip, ports[0])
	httpAddr := fmt.Sprintf("%s:%d", ip, ports[1])
	proxyAddr, err := c.Proxy.RegisterNode(newID, ip, grpcAddr)
	if err != nil {
		return nil, err
	}
	dataDir := filepath.Join(c.BaseDir, fmt.Sprintf("node-%d-%d", newID, time.Now().UnixNano()))
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}

	cli, err := client.New(c.DirectAddrs())
	if err != nil {
		return nil, err
	}
	defer cli.Close()

	var joinParts []string
	for _, id := range c.NodeIDs {
		joinParts = append(joinParts, c.Proxy.ProxyAddr(id))
	}

	np := &NodeProcess{
		ID:        newID,
		IP:        ip,
		GRPCAddr:  grpcAddr,
		HTTPAddr:  httpAddr,
		ProxyAddr: proxyAddr,
		DataDir:   dataDir,
		LeaseRead: c.Lease,
		joinArg:   strings.Join(joinParts, ","),
		binPath:   c.BinPath,
	}
	if err := np.Start(); err != nil {
		return nil, err
	}

	time.Sleep(400 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	err = cli.AddMember(ctx, newID, proxyAddr, false)
	cancel()
	if err != nil {
		_ = np.Kill()
		return nil, fmt.Errorf("AddMember(%d): %w", newID, err)
	}
	return np, nil
}

func (c *Cluster) AddAndRemoveNode(newID uint64) error {
	ip := fmt.Sprintf("127.0.0.%d", 100+newID)
	ports, err := reservePorts(ip, 2)
	if err != nil {
		return err
	}
	grpcAddr := fmt.Sprintf("%s:%d", ip, ports[0])
	httpAddr := fmt.Sprintf("%s:%d", ip, ports[1])
	proxyAddr, err := c.Proxy.RegisterNode(newID, ip, grpcAddr)
	if err != nil {
		return err
	}
	dataDir := filepath.Join(c.BaseDir, fmt.Sprintf("node-%d-%d", newID, time.Now().UnixNano()))
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}

	cli, err := client.New(c.DirectAddrs())
	if err != nil {
		return err
	}
	defer cli.Close()

	var joinParts []string
	for _, id := range c.NodeIDs {
		joinParts = append(joinParts, c.Proxy.ProxyAddr(id))
	}

	// Start node 6 with --peers pointing only to existing cluster + self, then
	// register it via AddMember(learner=false) so the leader replicates the log
	// and promotes it to a full voter.
	np := &NodeProcess{
		ID:        newID,
		IP:        ip,
		GRPCAddr:  grpcAddr,
		HTTPAddr:  httpAddr,
		ProxyAddr: proxyAddr,
		DataDir:   dataDir,
		LeaseRead: c.Lease,
		joinArg:   strings.Join(joinParts, ","),
		binPath:   c.BinPath,
	}
	if err := np.Start(); err != nil {
		return err
	}
	defer func() { _ = np.Kill() }()

	// Wait for node 6's gRPC listener to be ready before calling AddMember.
	time.Sleep(400 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	err = cli.AddMember(ctx, newID, proxyAddr, false)
	cancel()
	if err != nil {
		return fmt.Errorf("AddMember(%d): %w", newID, err)
	}

	time.Sleep(1500 * time.Millisecond)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	err = cli.RemoveMember(ctx2, newID)
	cancel2()
	if err != nil {
		return fmt.Errorf("RemoveNode(%d): %w", newID, err)
	}
	return nil
}

func (c *Cluster) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, np := range c.Nodes {
		_ = np.Kill()
	}
	if c.Proxy != nil {
		c.Proxy.Close()
	}
}

type NemesisReport struct {
	SIGKILLs          int
	SIGSTOPs          int
	Partitions        int
	MembershipChanges int
	Events            []string
}

func (r *NemesisReport) TotalFaults() int {
	return r.SIGKILLs + r.SIGSTOPs + r.Partitions + r.MembershipChanges
}

func RunNemesis(ctx context.Context, c *Cluster, seed int64, interval time.Duration) *NemesisReport {
	rng := rand.New(rand.NewSource(seed))
	rep := &NemesisReport{}
	defer func() {
		c.Proxy.Heal()
		for _, id := range c.NodeIDs {
			_ = c.Nodes[id].Resume()
			_ = c.Nodes[id].Start()
		}
	}()

	step := 0
	for {
		select {
		case <-ctx.Done():
			return rep
		case <-time.After(interval):
		}

		switch step % 6 {
		case 0:
			target := c.FindLeader()
			if target == 0 {
				target = c.NodeIDs[rng.Intn(len(c.NodeIDs))]
			}
			_ = c.Nodes[target].Kill()
			rep.SIGKILLs++
			rep.Events = append(rep.Events, fmt.Sprintf("SIGKILL node %d", target))
			select {
			case <-ctx.Done():
				return rep
			case <-time.After(1500 * time.Millisecond):
			}
			_ = c.Nodes[target].Start()
			rep.Events = append(rep.Events, fmt.Sprintf("RESTART node %d", target))

		case 1:
			c.Proxy.PartitionGroups(c.NodeIDs[:3], c.NodeIDs[3:])
			rep.Partitions++
			rep.Events = append(rep.Events, "PARTITION majority/minority [1,2,3]|[4,5]")
			select {
			case <-ctx.Done():
				return rep
			case <-time.After(2 * time.Second):
			}
			c.Proxy.Heal()
			rep.Events = append(rep.Events, "HEAL majority/minority")

		case 2:
			target := c.FindLeader()
			if target == 0 {
				target = c.NodeIDs[rng.Intn(len(c.NodeIDs))]
			}
			_ = c.Nodes[target].Pause()
			rep.SIGSTOPs++
			rep.Events = append(rep.Events, fmt.Sprintf("SIGSTOP node %d", target))
			select {
			case <-ctx.Done():
				return rep
			case <-time.After(1500 * time.Millisecond):
			}
			_ = c.Nodes[target].Resume()
			rep.Events = append(rep.Events, fmt.Sprintf("SIGCONT node %d", target))

		case 3:
			c.Proxy.PartitionBridge(c.NodeIDs[:2], c.NodeIDs[2:3], c.NodeIDs[3:])
			rep.Partitions++
			rep.Events = append(rep.Events, "PARTITION bridge [1,2]-[3]-[4,5]")
			select {
			case <-ctx.Done():
				return rep
			case <-time.After(2 * time.Second):
			}
			c.Proxy.Heal()
			rep.Events = append(rep.Events, "HEAL bridge")

		case 4:
			leader := c.FindLeader()
			if leader == 0 {
				leader = c.NodeIDs[0]
			}
			c.Proxy.IsolateNode(leader, c.NodeIDs)
			rep.Partitions++
			rep.Events = append(rep.Events, fmt.Sprintf("ISOLATE leader node %d", leader))
			select {
			case <-ctx.Done():
				return rep
			case <-time.After(2 * time.Second):
			}
			c.Proxy.Heal()
			rep.Events = append(rep.Events, fmt.Sprintf("HEAL leader node %d", leader))

		case 5:
			if err := c.AddAndRemoveNode(6); err == nil {
				rep.MembershipChanges++
				rep.Events = append(rep.Events, "MEMBERSHIP add+remove node 6")
			} else {
				rep.Events = append(rep.Events, fmt.Sprintf("MEMBERSHIP attempt err: %v", err))
			}
		}
		step++
	}
}

type WorkloadConfig struct {
	Clients    int
	Keys       []string
	Stale      bool
	IncludeDel bool
	OpTimeout  time.Duration
	Seed       int64
}

type WorkloadResult struct {
	Ops             []porcupine.Operation
	UniqueWriteSeqs int64
}

func RunWorkload(ctx context.Context, c *Cluster, cfg WorkloadConfig) (*WorkloadResult, error) {
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 1500 * time.Millisecond
	}
	var (
		mu     sync.Mutex
		ops    []porcupine.Operation
		valSeq atomic.Int64
		wg     sync.WaitGroup
	)

	addrs := c.DirectAddrs()
	for cid := 0; cid < cfg.Clients; cid++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			cli, err := client.New(addrs)
			if err != nil {
				return
			}
			defer cli.Close()
			rng := rand.New(rand.NewSource(cfg.Seed + int64(clientID)*997))
			lastKnown := make(map[string]string)

			for {
				select {
				case <-ctx.Done():
					return
				default:
				}

				key := cfg.Keys[rng.Intn(len(cfg.Keys))]
				roll := rng.Intn(100)
				opCtx, cancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
				callTS := time.Now().UnixNano()

				var in KVInput
				var out KVOutput

				switch {
				case roll < 40:
					in = KVInput{Op: OpGet, Key: key}
					var getOpts []client.GetOption
					if cfg.Stale {
						getOpts = append(getOpts, client.WithStale())
					}
					val, found, err := cli.Get(opCtx, key, getOpts...)
					if err != nil {
						out = KVOutput{Unknown: true, Err: err.Error()}
					} else {
						out = KVOutput{Found: found, Value: string(val)}
						if found {
							lastKnown[key] = string(val)
						} else {
							lastKnown[key] = ""
						}
					}

				case roll < 70:
					v := fmt.Sprintf("v-%d-%d", clientID, valSeq.Add(1))
					in = KVInput{Op: OpPut, Key: key, Value: v}
					if err := cli.Put(opCtx, key, []byte(v)); err != nil {
						out = KVOutput{Unknown: true, Err: err.Error()}
					} else {
						out = KVOutput{}
						lastKnown[key] = v
					}

				case roll < 90:
					exp := lastKnown[key]
					expExists := exp != ""
					v := fmt.Sprintf("c-%d-%d", clientID, valSeq.Add(1))
					in = KVInput{Op: OpCAS, Key: key, Expected: exp, Value: v}
					res, err := cli.CompareAndSwap(opCtx, key, expExists, []byte(exp), []byte(v))
					if err != nil {
						out = KVOutput{Unknown: true, Err: err.Error()}
					} else {
						out = KVOutput{Swapped: res.Swapped}
						if res.Swapped {
							lastKnown[key] = v
						}
					}

				default:
					if cfg.IncludeDel {
						in = KVInput{Op: OpDelete, Key: key}
						if _, err := cli.Delete(opCtx, key); err != nil {
							out = KVOutput{Unknown: true, Err: err.Error()}
						} else {
							out = KVOutput{}
							lastKnown[key] = ""
						}
					} else {
						in = KVInput{Op: OpGet, Key: key}
						var getOpts []client.GetOption
						if cfg.Stale {
							getOpts = append(getOpts, client.WithStale())
						}
						val, found, err := cli.Get(opCtx, key, getOpts...)
						if err != nil {
							out = KVOutput{Unknown: true, Err: err.Error()}
						} else {
							out = KVOutput{Found: found, Value: string(val)}
						}
					}
				}

				retTS := time.Now().UnixNano()
				cancel()

				mu.Lock()
				ops = append(ops, porcupine.Operation{
					ClientId: clientID,
					Input:    in,
					Call:     callTS,
					Output:   out,
					Return:   retTS,
				})
				mu.Unlock()

				time.Sleep(15 * time.Millisecond)
			}
		}(cid)
	}

	wg.Wait()
	return &WorkloadResult{
		Ops:             ops,
		UniqueWriteSeqs: valSeq.Load(),
	}, nil
}
