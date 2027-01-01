package sim

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"

	"github.com/Kayd-06/quorumkv/raft"
)

// Config controls a deterministic Raft cluster simulation.
type Config struct {
	Seed                int64
	NumNodes            int
	ElectionTick        int
	HeartbeatTick       int
	MaxEntriesPerMsg    int
	PreVote             bool
	DropRate            float64 // Probability [0,1] of dropping any sent message
	DuplicateRate       float64 // Probability [0,1] of duplicating a sent message
	MinDelay            int     // Minimum delivery delay in ticks (>= 0)
	MaxDelay            int     // Maximum delivery delay in ticks (>= MinDelay)
	PartitionProb       float64 // Per-tick probability of injecting a partition
	HealProb            float64 // Per-tick probability of healing all partitions
	CrashProb           float64 // Per-tick probability of crashing a random live node
	RestartProb         float64 // Per-tick probability of restarting a crashed node
	AsymmetricPartition    bool    // Allow unidirectional network partitions
	DisableInvariantChecks bool    // Disable per-step O(N^2) invariant checks (for throughput benchmarks only)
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
	Ticks            int
	Steps            int
	MessagesSent     int
	MessagesDelivered int
	MessagesDropped  int
	MessagesDuped    int
	Partitions       int
	Crashes          int
	Restarts         int
	Proposals        int
	CommittedEntries int
}

// Cluster is a deterministic, single-threaded Raft cluster simulator with
// seeded fault injection and per-step Raft invariant verification.
type Cluster struct {
	cfg   Config
	rng   *rand.Rand
	peers []raft.NodeID

	nodes       map[raft.NodeID]*raft.RawNode
	storages    map[raft.NodeID]*raft.MemoryStorage
	crashed     map[raft.NodeID]bool
	lastApplied map[raft.NodeID]uint64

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
	appliedGlobal      map[uint64]raft.Entry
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

	c := &Cluster{
		cfg:           cfg,
		rng:           rng,
		peers:         peers,
		nodes:         make(map[raft.NodeID]*raft.RawNode, cfg.NumNodes),
		storages:      make(map[raft.NodeID]*raft.MemoryStorage, cfg.NumNodes),
		crashed:       make(map[raft.NodeID]bool, cfg.NumNodes),
		lastApplied:   make(map[raft.NodeID]uint64, cfg.NumNodes),
		blocked:       make(map[raft.NodeID]map[raft.NodeID]bool, cfg.NumNodes),
		leaderByTerm:  make(map[uint64]raft.NodeID),
		committed:     make(map[uint64]committedRecord),
		appliedGlobal: make(map[uint64]raft.Entry),
	}

	for _, id := range peers {
		c.blocked[id] = make(map[raft.NodeID]bool, cfg.NumNodes)
		st := raft.NewMemoryStorage()
		c.storages[id] = st
		rn, err := c.newRawNode(id, st)
		if err != nil {
			return nil, err
		}
		c.nodes[id] = rn
	}

	return c, nil
}

func (c *Cluster) newRawNode(id raft.NodeID, st *raft.MemoryStorage) (*raft.RawNode, error) {
	nodeRng := rand.New(rand.NewSource(c.rng.Int63()))
	return raft.NewRawNode(raft.Config{
		ID:               id,
		Peers:            c.peers,
		ElectionTick:     c.cfg.ElectionTick,
		HeartbeatTick:    c.cfg.HeartbeatTick,
		MaxEntriesPerMsg: c.cfg.MaxEntriesPerMsg,
		PreVote:          c.cfg.PreVote,
		Storage:          st,
		Rand:             nodeRng,
	})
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

// Storage returns the durable MemoryStorage for node id.
func (c *Cluster) Storage(id raft.NodeID) *raft.MemoryStorage {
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
	if err := c.drainNode(id); err != nil {
		return err
	}
	return c.checkInvariants()
}

// ProposeToLeader submits data to the current highest-term live leader.
func (c *Cluster) ProposeToLeader(data []byte) error {
	lead := c.Leader()
	if lead == 0 {
		return raft.ErrNotLeader
	}
	return c.Propose(lead, data)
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

// Crash stops node id, discarding its volatile state while preserving its
// durable MemoryStorage.
func (c *Cluster) Crash(id raft.NodeID) {
	if c.crashed[id] {
		return
	}
	c.crashed[id] = true
	c.nodes[id] = nil
	c.lastApplied[id] = 0
	c.stats.Crashes++
}

// Restart brings a crashed node back online from its durable MemoryStorage.
func (c *Cluster) Restart(id raft.NodeID) error {
	if !c.crashed[id] {
		return nil
	}
	rn, err := c.newRawNode(id, c.storages[id])
	if err != nil {
		return err
	}
	c.nodes[id] = rn
	c.crashed[id] = false
	c.lastApplied[id] = 0
	c.stats.Restarts++
	return nil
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

// Step advances the simulation by one logical tick:
//  1. Delivers all messages scheduled for the current tick (checking invariants after each).
//  2. Ticks every live node (checking invariants after each).
//  3. Optionally injects random faults according to Config.
func (c *Cluster) Step(injectFaults bool) error {
	// 1. Deliver all due messages in deterministic order.
	if err := c.deliverDueMessages(); err != nil {
		return err
	}

	// 2. Tick all live nodes in deterministic peer order.
	for _, id := range c.peers {
		if c.crashed[id] {
			continue
		}
		c.nodes[id].Tick()
		c.stats.Steps++
		if err := c.drainNode(id); err != nil {
			return err
		}
		if err := c.checkInvariants(); err != nil {
			return err
		}
	}

	// 3. Deliver any zero-delay messages produced during ticks.
	if err := c.deliverDueMessages(); err != nil {
		return err
	}

	// 4. Random fault injection.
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

// RunUntilLeader heals nothing and runs up to maxTicks until a live leader exists.
// Returns the ticks elapsed and the leader ID (or 0 if none elected).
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
	for _, id := range c.peers {
		if c.crashed[id] {
			continue
		}
		if c.lastApplied[id] < target {
			return false
		}
	}
	return true
}

func (c *Cluster) deliverDueMessages() error {
	// Loop because zero-delay responses may become due at the same tick.
	// Cap iterations per tick to guard against infinite zero-delay loops.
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
		if err := c.drainNode(env.msg.To); err != nil {
			return err
		}
		if err := c.checkInvariants(); err != nil {
			return err
		}
	}
	return fmt.Errorf("sim(seed=%d,tick=%d): exceeded max zero-delay message iterations", c.cfg.Seed, c.tick)
}

func (c *Cluster) drainNode(id raft.NodeID) error {
	rn := c.nodes[id]
	if rn == nil || !rn.HasReady() {
		return nil
	}
	rd := rn.Ready()

	// 1. Persist durable state BEFORE sending messages or applying entries.
	if rd.MustSync {
		if !rd.HardState.IsEmpty() {
			if err := c.storages[id].SetPersistentState(raft.PersistentState{
				Term: rd.HardState.Term,
				Vote: rd.HardState.Vote,
			}); err != nil {
				return err
			}
		}
		if len(rd.Entries) > 0 {
			if err := c.storages[id].Append(rd.Entries); err != nil {
				return err
			}
		}
	}

	// 2. Enqueue outbound messages into the simulated network.
	for _, m := range rd.Messages {
		c.enqueueMessage(m)
	}

	// 3. Record committed entries and check State Machine Safety immediately.
	st := rn.Status()
	for _, e := range rd.CommittedEntries {
		expected := c.lastApplied[id] + 1
		if e.Index != expected {
			return fmt.Errorf("sim(seed=%d,tick=%d): node %d applied index %d out of order (expected %d)",
				c.cfg.Seed, c.tick, id, e.Index, expected)
		}
		c.lastApplied[id] = e.Index

		if prev, ok := c.appliedGlobal[e.Index]; ok {
			if prev.Term != e.Term || prev.Type != e.Type || !bytes.Equal(prev.Data, e.Data) {
				return fmt.Errorf("sim(seed=%d,tick=%d): State Machine Safety violated at index %d: prev=(term=%d,type=%d,data=%q) vs node %d=(term=%d,type=%d,data=%q)",
					c.cfg.Seed, c.tick, e.Index, prev.Term, prev.Type, prev.Data, id, e.Term, e.Type, e.Data)
			}
		} else {
			c.appliedGlobal[e.Index] = e.Clone()
		}
	}

	// Track Leader Completeness commit records when a leader commits entries.
	if st.Role == raft.RoleLeader && st.CommitIndex > c.committedWatermark {
		for idx := c.committedWatermark + 1; idx <= st.CommitIndex; idx++ {
			if _, ok := c.committed[idx]; ok {
				continue
			}
			ents, err := c.storages[id].Entries(idx, idx+1)
			if err != nil || len(ents) != 1 {
				return fmt.Errorf("sim(seed=%d,tick=%d): leader %d missing committed entry %d in storage: %v",
					c.cfg.Seed, c.tick, id, idx, err)
			}
			c.committed[idx] = committedRecord{
				entry:      ents[0].Clone(),
				commitTerm: st.Term,
			}
		}
		c.committedWatermark = st.CommitIndex
	}

	// 4. Advance RawNode.
	rn.Advance(rd)
	return nil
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
	// Heal partitions.
	if c.cfg.HealProb > 0 && c.rng.Float64() < c.cfg.HealProb {
		c.HealAll()
	}

	// Inject partition (symmetric or asymmetric).
	if c.cfg.PartitionProb > 0 && c.rng.Float64() < c.cfg.PartitionProb && len(c.peers) >= 2 {
		if c.cfg.AsymmetricPartition && c.rng.Float64() < 0.5 {
			// Block a single directed link.
			a := c.peers[c.rng.Intn(len(c.peers))]
			b := c.peers[c.rng.Intn(len(c.peers))]
			if a != b {
				c.BlockLink(a, b)
				c.stats.Partitions++
			}
		} else {
			// Symmetric partition isolating a non-empty strict subset.
			k := 1 + c.rng.Intn(len(c.peers)-1)
			perm := c.rng.Perm(len(c.peers))
			groupA := make([]raft.NodeID, k)
			for i := range k {
				groupA[i] = c.peers[perm[i]]
			}
			c.Partition(groupA)
		}
	}

	// Restart a crashed node.
	if c.cfg.RestartProb > 0 && c.rng.Float64() < c.cfg.RestartProb {
		var down []raft.NodeID
		for _, id := range c.peers {
			if c.crashed[id] {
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

	// Crash a live node (keep at least 1 node live so simulation stays interesting).
	if c.cfg.CrashProb > 0 && c.rng.Float64() < c.cfg.CrashProb {
		var live []raft.NodeID
		for _, id := range c.peers {
			if !c.crashed[id] {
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

// checkInvariants verifies all four Raft safety properties after every step:
//  1. Election Safety: at most one leader per term.
//  2. Log Matching: matching (index, term) implies identical prefixes.
//  3. Leader Completeness: committed entries appear in every leader of >= commitTerm.
//  4. State Machine Safety: verified both on apply (in drainNode) and across committed logs.
func (c *Cluster) checkInvariants() error {
	if c.cfg.DisableInvariantChecks {
		return nil
	}
	// 1. Election Safety.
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

	// Snapshot all durable logs (including crashed nodes).
	logs := make(map[raft.NodeID][]raft.Entry, len(c.peers))
	for _, id := range c.peers {
		logs[id] = c.storages[id].AllEntries()
	}

	// 2. Log Matching.
	for i := 0; i < len(c.peers); i++ {
		for j := i + 1; j < len(c.peers); j++ {
			idA, idB := c.peers[i], c.peers[j]
			logA, logB := logs[idA], logs[idB]
			limit := min(len(logA), len(logB))
			// Find the highest index where terms match, then verify all prior entries match.
			matchedIdx := -1
			for k := limit - 1; k >= 0; k-- {
				if logA[k].Term == logB[k].Term {
					matchedIdx = k
					break
				}
			}
			for k := 0; k <= matchedIdx; k++ {
				if logA[k].Term != logB[k].Term || logA[k].Type != logB[k].Type || !bytes.Equal(logA[k].Data, logB[k].Data) {
					return fmt.Errorf("sim(seed=%d,tick=%d): Log Matching violated between nodes %d and %d at index %d (matched at %d)",
						c.cfg.Seed, c.tick, idA, idB, k+1, matchedIdx+1)
				}
			}
		}
	}

	// 3. Leader Completeness.
	for _, id := range c.peers {
		if c.crashed[id] {
			continue
		}
		st := c.nodes[id].Status()
		if st.Role != raft.RoleLeader {
			continue
		}
		leaderLog := logs[id]
		for idx, rec := range c.committed {
			if st.Term < rec.commitTerm {
				continue
			}
			if int(idx) > len(leaderLog) {
				return fmt.Errorf("sim(seed=%d,tick=%d): Leader Completeness violated: leader %d (term %d) missing entry %d committed in term %d",
					c.cfg.Seed, c.tick, id, st.Term, idx, rec.commitTerm)
			}
			got := leaderLog[idx-1]
			if got.Term != rec.entry.Term || got.Type != rec.entry.Type || !bytes.Equal(got.Data, rec.entry.Data) {
				return fmt.Errorf("sim(seed=%d,tick=%d): Leader Completeness violated: leader %d (term %d) has mismatched entry at %d",
					c.cfg.Seed, c.tick, id, st.Term, idx)
			}
		}
	}

	return nil
}
