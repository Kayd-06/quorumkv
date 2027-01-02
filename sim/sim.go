package sim

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"

	"github.com/Kayd-06/quorumkv/raft"
	"github.com/Kayd-06/quorumkv/wal"
)

// Config controls a deterministic Raft cluster simulation.
type Config struct {
	Seed                   int64
	NumNodes               int
	ElectionTick           int
	HeartbeatTick          int
	MaxEntriesPerMsg       int
	MaxSizePerMsg          uint64
	MaxInflightMsgs        int
	MaxInflightBytes       uint64
	PreVote                bool
	DropRate               float64 // Probability [0,1] of dropping any sent message
	DuplicateRate          float64 // Probability [0,1] of duplicating a sent message
	MinDelay               int     // Minimum delivery delay in ticks (>= 0)
	MaxDelay               int     // Maximum delivery delay in ticks (>= MinDelay)
	PartitionProb          float64 // Per-tick probability of injecting a partition
	HealProb               float64 // Per-tick probability of healing all partitions
	CrashProb              float64 // Per-tick probability of crashing a random live node
	RestartProb            float64 // Per-tick probability of restarting a crashed node
	LoseUnsyncedProb       float64 // Probability of crashing mid-persist (losing unsynced writes) before sending Ready messages
	CompactEvery           uint64  // Automatically snapshot & compact every N applied entries (0 disables)
	AsymmetricPartition    bool    // Allow unidirectional network partitions
	DisableInvariantChecks bool    // Disable per-step O(N^2) invariant checks (for throughput benchmarks only)

	// Optional real on-disk WAL backing (for disk crash-recovery tests).
	UseDiskWAL     bool
	WALDir         string
	WALSegmentSize int64
	WALSync        bool
}

// DefaultConfig returns a balanced fault-injection configuration for a given seed.
func DefaultConfig(seed int64, numNodes int) Config {
	return Config{
		Seed:                seed,
		NumNodes:            numNodes,
		ElectionTick:        10,
		HeartbeatTick:       1,
		MaxEntriesPerMsg:    32,
		PreVote:             true,
		DropRate:            0.05,
		DuplicateRate:       0.05,
		MinDelay:            0,
		MaxDelay:            4,
		PartitionProb:       0.02,
		HealProb:            0.08,
		CrashProb:           0.01,
		RestartProb:         0.08,
		LoseUnsyncedProb:    0.02,
		CompactEvery:        12,
		AsymmetricPartition: true,
	}
}

type envelope struct {
	deliverAt int
	seq       uint64
	msg       raft.Message
}

type committedRecord struct {
	entry      raft.Entry
	commitTerm uint64
}

// Stats summarizes a simulation run.
type Stats struct {
	Ticks              int
	Steps              int
	MessagesSent       int
	MessagesDelivered  int
	MessagesDropped    int
	MessagesDuped      int
	Partitions         int
	Crashes            int
	Restarts           int
	UnsyncedLosses     int
	Compactions        int
	SnapshotsSent      int
	SnapshotsInstalled int
	ConfChanges        int
	LeaderTransfers    int
	Proposals          int
	CommittedEntries   int
}

// Cluster is a deterministic, single-threaded Raft cluster simulator with
// seeded fault injection, snapshots/compaction, simulated or on-disk WAL
// storage, and per-step Raft invariant verification.
type Cluster struct {
	cfg          Config
	rng          *rand.Rand
	initialPeers []raft.NodeID
	peers        []raft.NodeID
	joining      map[raft.NodeID]bool

	nodes       map[raft.NodeID]*raft.RawNode
	storages    map[raft.NodeID]raft.Storage
	simDisks    map[raft.NodeID]*SimulatedDisk
	walStores   map[raft.NodeID]*wal.Store
	crashed     map[raft.NodeID]bool
	lastApplied map[raft.NodeID]uint64
	smDigest    map[raft.NodeID][32]byte
	readStates  map[raft.NodeID][]raft.ReadState

	// blocked[from][to] == true drops traffic from -> to.
	blocked map[raft.NodeID]map[raft.NodeID]bool

	queue   []envelope
	nextSeq uint64
	tick    int
	stats   Stats

	// Invariant tracking across the entire run.
	leaderByTerm       map[uint64]raft.NodeID
	committed          map[uint64]committedRecord
	committedWatermark uint64
	committedConfIdx   uint64
	appliedGlobal      map[uint64]raft.Entry
	digestByIndex      map[uint64][32]byte
}

// NewCluster initializes a deterministic simulated cluster.
func NewCluster(cfg Config) (*Cluster, error) {
	if cfg.NumNodes < 1 {
		return nil, fmt.Errorf("sim: NumNodes must be >= 1, got %d", cfg.NumNodes)
	}
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = 1
	}
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}

	rng := rand.New(rand.NewSource(cfg.Seed))
	peers := make([]raft.NodeID, cfg.NumNodes)
	for i := range cfg.NumNodes {
		peers[i] = raft.NodeID(i + 1)
	}

	initialPeers := slices.Clone(peers)
	c := &Cluster{
		cfg:           cfg,
		rng:           rng,
		initialPeers:  initialPeers,
		peers:         peers,
		joining:       make(map[raft.NodeID]bool),
		nodes:         make(map[raft.NodeID]*raft.RawNode, cfg.NumNodes),
		storages:      make(map[raft.NodeID]raft.Storage, cfg.NumNodes),
		simDisks:      make(map[raft.NodeID]*SimulatedDisk, cfg.NumNodes),
		walStores:     make(map[raft.NodeID]*wal.Store, cfg.NumNodes),
		crashed:       make(map[raft.NodeID]bool, cfg.NumNodes),
		lastApplied:   make(map[raft.NodeID]uint64, cfg.NumNodes),
		smDigest:      make(map[raft.NodeID][32]byte, cfg.NumNodes),
		readStates:    make(map[raft.NodeID][]raft.ReadState, cfg.NumNodes),
		blocked:       make(map[raft.NodeID]map[raft.NodeID]bool, cfg.NumNodes),
		leaderByTerm:  make(map[uint64]raft.NodeID),
		committed:     make(map[uint64]committedRecord),
		appliedGlobal: make(map[uint64]raft.Entry),
		digestByIndex: make(map[uint64][32]byte),
	}

	for _, id := range peers {
		c.blocked[id] = make(map[raft.NodeID]bool, cfg.NumNodes)
		if err := c.openNodeStorage(id); err != nil {
			_ = c.Close()
			return nil, err
		}
		rn, err := c.newRawNode(id, c.storages[id])
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		c.nodes[id] = rn
	}

	return c, nil
}

// Close closes any open on-disk WAL stores.
func (c *Cluster) Close() error {
	var firstErr error
	for id, ws := range c.walStores {
		if ws != nil {
			if err := ws.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			c.walStores[id] = nil
		}
	}
	return firstErr
}

func (c *Cluster) openNodeStorage(id raft.NodeID) error {
	if c.cfg.UseDiskWAL {
		opts := wal.DefaultOptions()
		opts.Sync = c.cfg.WALSync
		opts.GroupCommit = false
		if c.cfg.WALSegmentSize > 0 {
			opts.SegmentSize = c.cfg.WALSegmentSize
		}
		dir := filepath.Join(c.cfg.WALDir, fmt.Sprintf("node-%d", id))
		ws, err := wal.Open(dir, opts)
		if err != nil {
			return err
		}
		c.walStores[id] = ws
		c.storages[id] = ws
		return nil
	}
	d := NewSimulatedDisk()
	c.simDisks[id] = d
	c.storages[id] = d
	return nil
}

func (c *Cluster) newRawNode(id raft.NodeID, st raft.Storage) (*raft.RawNode, error) {
	nodeRng := rand.New(rand.NewSource(c.rng.Int63()))
	rcfg := raft.Config{
		ID:               id,
		ElectionTick:     c.cfg.ElectionTick,
		HeartbeatTick:    c.cfg.HeartbeatTick,
		MaxEntriesPerMsg: c.cfg.MaxEntriesPerMsg,
		MaxSizePerMsg:    c.cfg.MaxSizePerMsg,
		MaxInflightMsgs:  c.cfg.MaxInflightMsgs,
		MaxInflightBytes: c.cfg.MaxInflightBytes,
		PreVote:          c.cfg.PreVote,
		Storage:          st,
		Rand:             nodeRng,
	}
	if c.joining[id] {
		rcfg.Join = true
	} else {
		rcfg.Peers = c.initialPeers
	}
	return raft.NewRawNode(rcfg)
}

// AddJoiningNode spawns a new non-voting joining node in the simulated cluster.
func (c *Cluster) AddJoiningNode(id raft.NodeID) error {
	if _, exists := c.nodes[id]; exists {
		return fmt.Errorf("sim: node %d already exists", id)
	}
	c.joining[id] = true
	c.peers = append(c.peers, id)
	c.blocked[id] = make(map[raft.NodeID]bool)
	if err := c.openNodeStorage(id); err != nil {
		return err
	}
	rn, err := c.newRawNode(id, c.storages[id])
	if err != nil {
		return err
	}
	c.nodes[id] = rn
	return nil
}

// ProposeConfChange submits a single-server membership change to node id.
func (c *Cluster) ProposeConfChange(id raft.NodeID, cc raft.ConfChange) error {
	if c.crashed[id] {
		return raft.ErrStopped
	}
	rn, ok := c.nodes[id]
	if !ok {
		return raft.ErrStopped
	}
	if _, _, err := rn.ProposeConfChange(cc); err != nil {
		return err
	}
	c.stats.ConfChanges++
	if err := c.drainNode(id, false); err != nil {
		return err
	}
	return c.checkInvariants()
}

// TransferLeader initiates a TimeoutNow leadership transfer from id to target.
func (c *Cluster) TransferLeader(id, target raft.NodeID) error {
	if c.crashed[id] {
		return raft.ErrStopped
	}
	rn, ok := c.nodes[id]
	if !ok {
		return raft.ErrStopped
	}
	if err := rn.TransferLeader(target); err != nil {
		return err
	}
	c.stats.LeaderTransfers++
	if err := c.drainNode(id, false); err != nil {
		return err
	}
	return c.checkInvariants()
}

// Removed reports whether node id has committed a config removing itself.
func (c *Cluster) Removed(id raft.NodeID) bool {
	rn, ok := c.nodes[id]
	return ok && rn != nil && rn.Removed()
}

// Peers returns all node IDs in the cluster.
func (c *Cluster) Peers() []raft.NodeID {
	out := make([]raft.NodeID, len(c.peers))
	copy(out, c.peers)
	return out
}

// Tick returns the current logical tick.
func (c *Cluster) Tick() int {
	return c.tick
}

// Stats returns a snapshot of simulation counters.
func (c *Cluster) Stats() Stats {
	s := c.stats
	s.CommittedEntries = len(c.committed)
	return s
}

// NodeStatus returns the status of node id and whether it is currently live.
func (c *Cluster) NodeStatus(id raft.NodeID) (raft.Status, bool) {
	if c.crashed[id] {
		return raft.Status{ID: id}, false
	}
	return c.nodes[id].Status(), true
}

// Storage returns the underlying raft.Storage for node id.
func (c *Cluster) Storage(id raft.NodeID) raft.Storage {
	return c.storages[id]
}

// Leader returns the ID of the live leader with the highest term, or 0 if none.
func (c *Cluster) Leader() raft.NodeID {
	var bestID raft.NodeID
	var bestTerm uint64
	for _, id := range c.peers {
		if c.crashed[id] {
			continue
		}
		st := c.nodes[id].Status()
		if st.Role == raft.RoleLeader && st.Term >= bestTerm {
			bestID = id
			bestTerm = st.Term
		}
	}
	return bestID
}

// Propose submits data to node id. Returns raft.ErrNotLeader if id is not a
// live leader.
func (c *Cluster) Propose(id raft.NodeID, data []byte) error {
	if c.crashed[id] {
		return raft.ErrStopped
	}
	if err := c.nodes[id].Propose(data); err != nil {
		return err
	}
	c.stats.Proposals++
	if err := c.drainNode(id, false); err != nil {
		return err
	}
	return c.checkInvariants()
}

// ReadIndex initiates a linearizable ReadIndex confirmation on node id.
func (c *Cluster) ReadIndex(id raft.NodeID, ctx []byte) error {
	if c.crashed[id] {
		return raft.ErrStopped
	}
	if err := c.nodes[id].ReadIndex(ctx); err != nil {
		return err
	}
	return c.drainNode(id, false)
}

// PopReadStates returns and clears all confirmed ReadStates accumulated on node id.
func (c *Cluster) PopReadStates(id raft.NodeID) []raft.ReadState {
	out := c.readStates[id]
	c.readStates[id] = nil
	return out
}

// ProposeToLeader submits data to the current highest-term live leader.
func (c *Cluster) ProposeToLeader(data []byte) error {
	lead := c.Leader()
	if lead == 0 {
		return raft.ErrNotLeader
	}
	return c.Propose(lead, data)
}

// CompactNode manually triggers a snapshot and log compaction on node id at
// its current lastApplied index.
func (c *Cluster) CompactNode(id raft.NodeID) error {
	if c.crashed[id] {
		return raft.ErrStopped
	}
	idx := c.lastApplied[id]
	if idx == 0 {
		return nil
	}
	st := c.storages[id]
	snap, err := st.Snapshot()
	if err != nil {
		return err
	}
	if idx <= snap.Metadata.Index {
		return nil
	}
	term, err := st.Term(idx)
	if err != nil {
		return err
	}
	d := c.smDigest[id]
	newSnap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{
			Index:     idx,
			Term:      term,
			ConfState: c.nodes[id].ConfStateAt(idx),
		},
		Data: append([]byte(nil), d[:]...),
	}
	if err := st.SaveSnapshot(newSnap); err != nil {
		if errors.Is(err, raft.ErrSnapOutOfDate) {
			return nil
		}
		return err
	}
	if err := st.Compact(idx); err != nil {
		if errors.Is(err, raft.ErrCompacted) {
			return nil
		}
		return err
	}
	c.stats.Compactions++
	return nil
}

// BlockLink drops all traffic from -> to (unidirectional).
func (c *Cluster) BlockLink(from, to raft.NodeID) {
	c.blocked[from][to] = true
}

// UnblockLink restores traffic from -> to.
func (c *Cluster) UnblockLink(from, to raft.NodeID) {
	c.blocked[from][to] = false
}

// Partition splits the cluster symmetrically into groupA and the remaining nodes.
func (c *Cluster) Partition(groupA []raft.NodeID) {
	inA := make(map[raft.NodeID]bool, len(groupA))
	for _, id := range groupA {
		inA[id] = true
	}
	for _, a := range c.peers {
		for _, b := range c.peers {
			if a == b {
				continue
			}
			if inA[a] != inA[b] {
				c.blocked[a][b] = true
			}
		}
	}
	c.stats.Partitions++
}

// HealAll removes all network partitions.
func (c *Cluster) HealAll() {
	for _, a := range c.peers {
		for _, b := range c.peers {
			c.blocked[a][b] = false
		}
	}
}

// Crash stops node id, discarding its volatile state while preserving durable
// storage (closing the WAL file when UseDiskWAL is enabled).
func (c *Cluster) Crash(id raft.NodeID) {
	if c.crashed[id] {
		return
	}
	c.crashed[id] = true
	c.nodes[id] = nil
	c.lastApplied[id] = 0
	c.smDigest[id] = [32]byte{}
	if c.cfg.UseDiskWAL && c.walStores[id] != nil {
		_ = c.walStores[id].Close()
		c.walStores[id] = nil
		c.storages[id] = nil
	}
	c.stats.Crashes++
}

// Restart brings a crashed node back online by reloading its durable storage
// (reopening the on-disk WAL if UseDiskWAL is enabled).
func (c *Cluster) Restart(id raft.NodeID) error {
	if !c.crashed[id] {
		return nil
	}
	if c.cfg.UseDiskWAL {
		if err := c.openNodeStorage(id); err != nil {
			return err
		}
	}
	st := c.storages[id]
	snap, err := st.Snapshot()
	if err != nil {
		return err
	}
	rn, err := c.newRawNode(id, st)
	if err != nil {
		return err
	}
	c.nodes[id] = rn
	c.crashed[id] = false
	if !snap.IsEmpty() {
		c.lastApplied[id] = snap.Metadata.Index
		var d [32]byte
		copy(d[:], snap.Data)
		c.smDigest[id] = d
	} else {
		c.lastApplied[id] = 0
		c.smDigest[id] = [32]byte{}
	}
	c.stats.Restarts++
	// Drain any already-committed entries from HardState.Commit so the restarted
	// node replays its state machine up to its persisted commit index.
	return c.drainNode(id, false)
}

// RestartAll brings all crashed nodes back online.
func (c *Cluster) RestartAll() error {
	for _, id := range c.peers {
		if err := c.Restart(id); err != nil {
			return err
		}
	}
	return nil
}

// Step advances the simulation by one logical tick.
func (c *Cluster) Step(injectFaults bool) error {
	if err := c.deliverDueMessages(injectFaults); err != nil {
		return err
	}

	for _, id := range c.peers {
		if c.crashed[id] {
			continue
		}
		c.nodes[id].Tick()
		c.stats.Steps++
		if err := c.drainNode(id, injectFaults); err != nil {
			return err
		}
		if err := c.checkInvariants(); err != nil {
			return err
		}
	}

	if err := c.deliverDueMessages(injectFaults); err != nil {
		return err
	}

	if injectFaults {
		if err := c.maybeInjectFaults(); err != nil {
			return err
		}
	}

	c.tick++
	c.stats.Ticks++
	return nil
}

// RunTicks runs n ticks with optional fault injection.
func (c *Cluster) RunTicks(n int, injectFaults bool) error {
	for range n {
		if err := c.Step(injectFaults); err != nil {
			return err
		}
	}
	return nil
}

// RunUntilLeader runs up to maxTicks without faults until a live leader exists.
func (c *Cluster) RunUntilLeader(maxTicks int) (int, raft.NodeID, error) {
	for i := range maxTicks {
		if err := c.Step(false); err != nil {
			return i, 0, err
		}
		if lead := c.Leader(); lead != 0 {
			return i + 1, lead, nil
		}
	}
	return maxTicks, 0, nil
}

// WaitAllCommitted runs up to maxTicks without faults until every live node has
// applied at least targetIndex.
func (c *Cluster) WaitAllCommitted(targetIndex uint64, maxTicks int) error {
	for range maxTicks {
		if c.allLiveAppliedAtLeast(targetIndex) {
			return nil
		}
		if err := c.Step(false); err != nil {
			return err
		}
	}
	if c.allLiveAppliedAtLeast(targetIndex) {
		return nil
	}
	return fmt.Errorf("sim(seed=%d,tick=%d): timed out waiting for all live nodes to apply index %d", c.cfg.Seed, c.tick, targetIndex)
}

func (c *Cluster) allLiveAppliedAtLeast(target uint64) bool {
	lead := c.Leader()
	var activeSet map[raft.NodeID]bool
	if lead != 0 {
		cs := c.nodes[lead].ConfState()
		activeSet = make(map[raft.NodeID]bool, len(cs.Voters)+len(cs.Learners))
		for _, id := range cs.Voters {
			activeSet[id] = true
		}
		for _, id := range cs.Learners {
			activeSet[id] = true
		}
	}
	for _, id := range c.peers {
		if c.crashed[id] || c.Removed(id) {
			continue
		}
		if activeSet != nil && !activeSet[id] {
			continue
		}
		if c.joining[id] && c.lastApplied[id] == 0 && c.nodes[id].Status().CommitIndex == 0 {
			continue
		}
		if c.lastApplied[id] < target {
			return false
		}
	}
	return true
}

func (c *Cluster) deliverDueMessages(injectFaults bool) error {
	for iter := 0; iter < 10000; iter++ {
		idx := -1
		for i, env := range c.queue {
			if env.deliverAt <= c.tick {
				if idx == -1 || env.deliverAt < c.queue[idx].deliverAt ||
					(env.deliverAt == c.queue[idx].deliverAt && env.seq < c.queue[idx].seq) {
					idx = i
				}
			}
		}
		if idx == -1 {
			return nil
		}
		env := c.queue[idx]
		c.queue = slices.Delete(c.queue, idx, idx+1)

		if c.crashed[env.msg.To] || c.blocked[env.msg.From][env.msg.To] {
			c.stats.MessagesDropped++
			continue
		}

		c.nodes[env.msg.To].Step(env.msg)
		c.stats.Steps++
		c.stats.MessagesDelivered++
		if err := c.drainNode(env.msg.To, injectFaults); err != nil {
			return err
		}
		if err := c.checkInvariants(); err != nil {
			return err
		}
	}
	return fmt.Errorf("sim(seed=%d,tick=%d): exceeded max zero-delay message iterations", c.cfg.Seed, c.tick)
}

func (c *Cluster) liveCount() int {
	n := 0
	for _, id := range c.peers {
		if !c.crashed[id] {
			n++
		}
	}
	return n
}

func (c *Cluster) drainNode(id raft.NodeID, injectFaults bool) error {
	rn := c.nodes[id]
	if rn == nil || !rn.HasReady() {
		return nil
	}
	rd := rn.Ready()
	st := c.storages[id]

	// Simulated "lose unsynced writes" crash fault:
	// Writes go to the volatile layer, then the node crashes BEFORE Sync()
	// completes and BEFORE any outbound messages from this Ready are sent.
	// Raft safety must hold across this fault!
	if injectFaults && !c.cfg.UseDiskWAL && c.cfg.LoseUnsyncedProb > 0 && rd.MustSync && c.liveCount() > 1 {
		if c.rng.Float64() < c.cfg.LoseUnsyncedProb {
			disk := c.simDisks[id]
			if !rd.HardState.IsEmpty() || len(rd.Entries) > 0 {
				_ = disk.SaveUnsynced(rd.HardState, rd.Entries)
			}
			disk.DropUnsynced()
			c.Crash(id)
			c.stats.UnsyncedLosses++
			return nil
		}
	}

	// 1. Persist snapshot (if any) and HardState + Entries BEFORE sending messages.
	if !rd.Snapshot.IsEmpty() {
		if err := st.ApplySnapshot(rd.Snapshot); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
			return err
		}
	}
	if rd.MustSync && (!rd.HardState.IsEmpty() || len(rd.Entries) > 0) {
		if err := st.Save(rd.HardState, rd.Entries); err != nil {
			return err
		}
	}

	// 2. Enqueue outbound messages into the simulated network.
	for _, m := range rd.Messages {
		if m.Type == raft.MsgInstallSnapshot {
			c.stats.SnapshotsSent++
		}
		c.enqueueMessage(m)
	}

	// 3. Apply incoming snapshot (if any) and check snapshot State Machine Safety.
	if !rd.Snapshot.IsEmpty() {
		snap := rd.Snapshot
		if want, ok := c.digestByIndex[snap.Metadata.Index]; ok {
			if !bytes.Equal(want[:], snap.Data) {
				return fmt.Errorf("sim(seed=%d,tick=%d): State Machine Safety violated on snapshot at index %d (node %d)",
					c.cfg.Seed, c.tick, snap.Metadata.Index, id)
			}
		}
		c.lastApplied[id] = snap.Metadata.Index
		var d [32]byte
		copy(d[:], snap.Data)
		c.smDigest[id] = d
		c.stats.SnapshotsInstalled++
	}

	// 4. Apply committed entries and check State Machine Safety.
	for _, e := range rd.CommittedEntries {
		expected := c.lastApplied[id] + 1
		if e.Index != expected {
			return fmt.Errorf("sim(seed=%d,tick=%d): node %d applied index %d out of order (expected %d)",
				c.cfg.Seed, c.tick, id, e.Index, expected)
		}
		c.lastApplied[id] = e.Index
		c.smDigest[id] = advanceDigest(c.smDigest[id], e)

		if prev, ok := c.appliedGlobal[e.Index]; ok {
			if prev.Term != e.Term || prev.Type != e.Type || !bytes.Equal(prev.Data, e.Data) {
				return fmt.Errorf("sim(seed=%d,tick=%d): State Machine Safety violated at index %d: prev=(term=%d,type=%d,data=%q) vs node %d=(term=%d,type=%d,data=%q)",
					c.cfg.Seed, c.tick, e.Index, prev.Term, prev.Type, prev.Data, id, e.Term, e.Type, e.Data)
			}
		} else {
			c.appliedGlobal[e.Index] = e.Clone()
			c.digestByIndex[e.Index] = c.smDigest[id]
		}
	}

	// 5. Track Leader Completeness commit records when a leader commits entries.
	status := rn.Status()
	if status.Role == raft.RoleLeader && status.CommitIndex > c.committedWatermark {
		firstIdx, _ := st.FirstIndex()
		start := c.committedWatermark + 1
		if start < firstIdx {
			start = firstIdx
		}
		for idx := start; idx <= status.CommitIndex; idx++ {
			if _, ok := c.committed[idx]; ok {
				continue
			}
			ents, err := st.Entries(idx, idx+1)
			if err != nil || len(ents) != 1 {
				return fmt.Errorf("sim(seed=%d,tick=%d): leader %d missing committed entry %d in storage: %v",
					c.cfg.Seed, c.tick, id, idx, err)
			}
			c.committed[idx] = committedRecord{
				entry:      ents[0].Clone(),
				commitTerm: status.Term,
			}
			if ents[0].Type == raft.EntryConfChange && idx > c.committedConfIdx {
				c.committedConfIdx = idx
			}
		}
		c.committedWatermark = status.CommitIndex
	}

	if len(rd.ReadStates) > 0 {
		c.readStates[id] = append(c.readStates[id], rd.ReadStates...)
	}

	// 6. Advance RawNode.
	rn.Advance(rd)

	// 7. Trigger periodic snapshot & log compaction if configured.
	if c.cfg.CompactEvery > 0 && c.lastApplied[id] > 0 {
		snap, err := st.Snapshot()
		if err == nil && c.lastApplied[id] >= snap.Metadata.Index+c.cfg.CompactEvery {
			if err := c.CompactNode(id); err != nil {
				return err
			}
		}
	}

	return nil
}

func advanceDigest(prev [32]byte, e raft.Entry) [32]byte {
	h := sha256.New()
	h.Write(prev[:])
	var hdr [17]byte
	binary.BigEndian.PutUint64(hdr[0:8], e.Index)
	binary.BigEndian.PutUint64(hdr[8:16], e.Term)
	hdr[16] = byte(e.Type)
	h.Write(hdr[:])
	h.Write(e.Data)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func (c *Cluster) enqueueMessage(m raft.Message) {
	c.stats.MessagesSent++
	if c.blocked[m.From][m.To] {
		c.stats.MessagesDropped++
		return
	}
	if c.cfg.DropRate > 0 && c.rng.Float64() < c.cfg.DropRate {
		c.stats.MessagesDropped++
		return
	}

	delay := c.cfg.MinDelay
	if c.cfg.MaxDelay > c.cfg.MinDelay {
		delay += c.rng.Intn(c.cfg.MaxDelay - c.cfg.MinDelay + 1)
	}
	c.nextSeq++
	c.queue = append(c.queue, envelope{
		deliverAt: c.tick + delay,
		seq:       c.nextSeq,
		msg:       m.Clone(),
	})

	if c.cfg.DuplicateRate > 0 && c.rng.Float64() < c.cfg.DuplicateRate {
		c.stats.MessagesDuped++
		dupDelay := c.cfg.MinDelay
		if c.cfg.MaxDelay > c.cfg.MinDelay {
			dupDelay += c.rng.Intn(c.cfg.MaxDelay - c.cfg.MinDelay + 1)
		}
		c.nextSeq++
		c.queue = append(c.queue, envelope{
			deliverAt: c.tick + dupDelay,
			seq:       c.nextSeq,
			msg:       m.Clone(),
		})
	}
}

func (c *Cluster) maybeInjectFaults() error {
	if c.cfg.HealProb > 0 && c.rng.Float64() < c.cfg.HealProb {
		c.HealAll()
	}

	if c.cfg.PartitionProb > 0 && c.rng.Float64() < c.cfg.PartitionProb && len(c.peers) >= 2 {
		if c.cfg.AsymmetricPartition && c.rng.Float64() < 0.5 {
			a := c.peers[c.rng.Intn(len(c.peers))]
			b := c.peers[c.rng.Intn(len(c.peers))]
			if a != b {
				c.BlockLink(a, b)
				c.stats.Partitions++
			}
		} else {
			k := 1 + c.rng.Intn(len(c.peers)-1)
			perm := c.rng.Perm(len(c.peers))
			groupA := make([]raft.NodeID, k)
			for i := range k {
				groupA[i] = c.peers[perm[i]]
			}
			c.Partition(groupA)
		}
	}

	if c.cfg.RestartProb > 0 && c.rng.Float64() < c.cfg.RestartProb {
		var down []raft.NodeID
		for _, id := range c.peers {
			if c.crashed[id] && !c.Removed(id) {
				down = append(down, id)
			}
		}
		if len(down) > 0 {
			pick := down[c.rng.Intn(len(down))]
			if err := c.Restart(pick); err != nil {
				return err
			}
		}
	}

	if c.cfg.CrashProb > 0 && c.rng.Float64() < c.cfg.CrashProb {
		var live []raft.NodeID
		for _, id := range c.peers {
			if !c.crashed[id] && !c.Removed(id) {
				live = append(live, id)
			}
		}
		if len(live) > 1 {
			pick := live[c.rng.Intn(len(live))]
			c.Crash(pick)
		}
	}

	return nil
}

// checkInvariants verifies all four Raft safety properties after every step,
// accounting for compacted logs and snapshots.
func (c *Cluster) checkInvariants() error {
	if c.cfg.DisableInvariantChecks {
		return nil
	}

	// 1. Election Safety: at most one leader per term across the entire run.
	for _, id := range c.peers {
		if c.crashed[id] {
			continue
		}
		st := c.nodes[id].Status()
		if st.Role == raft.RoleLeader {
			if prev, ok := c.leaderByTerm[st.Term]; ok && prev != id {
				return fmt.Errorf("sim(seed=%d,tick=%d): Election Safety violated in term %d: leaders %d and %d",
					c.cfg.Seed, c.tick, st.Term, prev, id)
			}
			c.leaderByTerm[st.Term] = id
		}
	}

	// Gather log views for all nodes with open storage.
	type nodeLogView struct {
		first uint64
		last  uint64
		snap  raft.Snapshot
		ents  map[uint64]raft.Entry
	}
	views := make(map[raft.NodeID]nodeLogView, len(c.peers))
	for _, id := range c.peers {
		st := c.storages[id]
		if st == nil {
			continue
		}
		first, err := st.FirstIndex()
		if err != nil {
			return err
		}
		last, err := st.LastIndex()
		if err != nil {
			return err
		}
		snap, err := st.Snapshot()
		if err != nil {
			return err
		}
		entMap := make(map[uint64]raft.Entry)
		if last >= first {
			slice, err := st.Entries(first, last+1)
			if err != nil {
				return err
			}
			for _, e := range slice {
				entMap[e.Index] = e
			}
		}
		views[id] = nodeLogView{first: first, last: last, snap: snap, ents: entMap}
	}

	// 2. Log Matching across every pair of nodes over their overlapping
	// non-compacted log range.
	for i := 0; i < len(c.peers); i++ {
		for j := i + 1; j < len(c.peers); j++ {
			idA, idB := c.peers[i], c.peers[j]
			vA, okA := views[idA]
			vB, okB := views[idB]
			if !okA || !okB {
				continue
			}
			lo := max(vA.first, vB.first)
			hi := min(vA.last, vB.last)
			if lo > hi {
				continue
			}
			var matchedIdx uint64
			for idx := hi; idx >= lo; idx-- {
				if vA.ents[idx].Term == vB.ents[idx].Term {
					matchedIdx = idx
					break
				}
				if idx == lo {
					break
				}
			}
			if matchedIdx == 0 {
				continue
			}
			for idx := lo; idx <= matchedIdx; idx++ {
				eA, eB := vA.ents[idx], vB.ents[idx]
				if eA.Term != eB.Term || eA.Type != eB.Type || !bytes.Equal(eA.Data, eB.Data) {
					return fmt.Errorf("sim(seed=%d,tick=%d): Log Matching violated between nodes %d and %d at index %d (matched at %d)",
						c.cfg.Seed, c.tick, idA, idB, idx, matchedIdx)
				}
			}
		}
	}

	// 3. Leader Completeness (accounting for snapshots/compaction).
	for _, id := range c.peers {
		if c.crashed[id] {
			continue
		}
		st := c.nodes[id].Status()
		if st.Role != raft.RoleLeader {
			continue
		}
		v := views[id]
		for idx, rec := range c.committed {
			if st.Term < rec.commitTerm {
				continue
			}
			if idx < v.first {
				// Covered by leader's snapshot; if it equals the snapshot anchor,
				// verify term matches.
				if idx == v.snap.Metadata.Index && v.snap.Metadata.Term != rec.entry.Term {
					return fmt.Errorf("sim(seed=%d,tick=%d): Leader Completeness violated at snapshot anchor %d on leader %d",
						c.cfg.Seed, c.tick, idx, id)
				}
				continue
			}
			got, ok := v.ents[idx]
			if !ok {
				return fmt.Errorf("sim(seed=%d,tick=%d): Leader Completeness violated: leader %d (term %d) missing entry %d committed in term %d",
					c.cfg.Seed, c.tick, id, st.Term, idx, rec.commitTerm)
			}
			if got.Term != rec.entry.Term || got.Type != rec.entry.Type || !bytes.Equal(got.Data, rec.entry.Data) {
				return fmt.Errorf("sim(seed=%d,tick=%d): Leader Completeness violated: leader %d (term %d) mismatched entry at %d",
					c.cfg.Seed, c.tick, id, st.Term, idx)
			}
		}
	}

	// 4. Config Safety (Raft dissertation section 4.1):
	// Among all live, non-removed nodes that have observed the latest committed
	// configuration (CommitIndex >= committedConfIdx), any two active voter sets
	// must guarantee overlapping majorities (quorum(A) + quorum(B) > |A U B|).
	var activeConfs []struct {
		id     raft.NodeID
		voters []raft.NodeID
	}
	for _, id := range c.peers {
		if c.crashed[id] || c.Removed(id) {
			continue
		}
		st := c.nodes[id].Status()
		if len(st.ConfState.Voters) == 0 || st.CommitIndex < c.committedConfIdx {
			continue
		}
		activeConfs = append(activeConfs, struct {
			id     raft.NodeID
			voters []raft.NodeID
		}{id: id, voters: st.ConfState.Voters})
	}
	for i := 0; i < len(activeConfs); i++ {
		for j := i + 1; j < len(activeConfs); j++ {
			a, b := activeConfs[i], activeConfs[j]
			if !quorumsIntersect(a.voters, b.voters) {
				return fmt.Errorf("sim(seed=%d,tick=%d): Config Safety violated: disjoint majorities possible between node %d voters=%v and node %d voters=%v",
					c.cfg.Seed, c.tick, a.id, a.voters, b.id, b.voters)
			}
		}
	}

	return nil
}

func quorumsIntersect(a, b []raft.NodeID) bool {
	if len(a) == 0 || len(b) == 0 {
		return true
	}
	union := make(map[raft.NodeID]struct{}, len(a)+len(b))
	for _, id := range a {
		union[id] = struct{}{}
	}
	for _, id := range b {
		union[id] = struct{}{}
	}
	qA := len(a)/2 + 1
	qB := len(b)/2 + 1
	return qA+qB > len(union)
}
