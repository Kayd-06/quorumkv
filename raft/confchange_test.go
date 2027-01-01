package raft

import (
	"errors"
	"testing"
)

func drainCluster(nodes map[NodeID]*RawNode, storages map[NodeID]*MemoryStorage, steps int) {
	for range steps {
		var msgs []Message
		for id, rn := range nodes {
			if rn.HasReady() {
				rd := rn.Ready()
				if !rd.Snapshot.IsEmpty() {
					_ = storages[id].ApplySnapshot(rd.Snapshot)
				}
				if !rd.HardState.IsEmpty() {
					_ = storages[id].SetHardState(rd.HardState)
				}
				if len(rd.Entries) > 0 {
					_ = storages[id].Append(rd.Entries)
				}
				msgs = append(msgs, rd.Messages...)
				rn.Advance(rd)
			}
		}
		if len(msgs) == 0 {
			break
		}
		for _, m := range msgs {
			if dst, ok := nodes[m.To]; ok {
				dst.Step(m)
			}
		}
	}
}

func makeTestCluster(t *testing.T, ids []NodeID) (map[NodeID]*RawNode, map[NodeID]*MemoryStorage, NodeID) {
	t.Helper()
	nodes := make(map[NodeID]*RawNode, len(ids))
	storages := make(map[NodeID]*MemoryStorage, len(ids))
	for _, id := range ids {
		st := NewMemoryStorage()
		rn, err := NewRawNode(Config{
			ID:            id,
			Peers:         ids,
			ElectionTick:  5,
			HeartbeatTick: 1,
			PreVote:       true,
			Storage:       st,
		})
		if err != nil {
			t.Fatalf("NewRawNode(%d): %v", id, err)
		}
		nodes[id] = rn
		storages[id] = st
	}
	// Elect a leader.
	var leader NodeID
	for range 40 {
		for _, id := range ids {
			nodes[id].Tick()
		}
		drainCluster(nodes, storages, 10)
		for _, id := range ids {
			if nodes[id].Status().Role == RoleLeader && nodes[id].CommittedInCurrentTerm() {
				leader = id
				break
			}
		}
		if leader != 0 {
			break
		}
	}
	if leader == 0 {
		t.Fatal("failed to elect initial leader")
	}
	return nodes, storages, leader
}

func TestConfChangeRejectsBeforeCurrentTermCommit(t *testing.T) {
	st := NewMemoryStorage()
	rn, err := NewRawNode(Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  5,
		HeartbeatTick: 1,
		PreVote:       false,
		Storage:       st,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Force election and grant votes from 2 so node 1 becomes leader,
	// BEFORE its current-term no-op entry has committed.
	rn.raft.becomeCandidate()
	rn.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: rn.Status().Term, Granted: true})
	if rn.Status().Role != RoleLeader {
		t.Fatalf("expected leader, got %v", rn.Status().Role)
	}
	if rn.CommittedInCurrentTerm() {
		t.Fatal("expected leader NOT to have committed in current term yet")
	}

	_, _, err = rn.ProposeConfChange(ConfChange{Type: ConfChangeAddLearner, NodeID: 4})
	if !errors.Is(err, ErrNotCommittedInTerm) {
		t.Fatalf("expected ErrNotCommittedInTerm, got %v", err)
	}
}

func TestConfChangeRejectsSecondPendingChange(t *testing.T) {
	nodes, storages, leader := makeTestCluster(t, []NodeID{1, 2, 3})
	rn := nodes[leader]

	// Propose first config change WITHOUT draining messages so it stays uncommitted.
	idx, _, err := rn.ProposeConfChange(ConfChange{Type: ConfChangeAddLearner, NodeID: 4})
	if err != nil {
		t.Fatalf("first conf change failed: %v", err)
	}
	if rn.Status().CommitIndex >= idx {
		t.Fatalf("expected conf change at %d to be uncommitted (commit=%d)", idx, rn.Status().CommitIndex)
	}

	// Second concurrent config change must be rejected.
	_, _, err = rn.ProposeConfChange(ConfChange{Type: ConfChangeAddLearner, NodeID: 5})
	if !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("expected ErrConfChangePending, got %v", err)
	}

	// After committing the first change, a second change succeeds.
	drainCluster(nodes, storages, 10)
	if _, _, err := rn.ProposeConfChange(ConfChange{Type: ConfChangeAddLearner, NodeID: 5}); err != nil {
		t.Fatalf("second conf change after commit should succeed, got %v", err)
	}
}

func TestLearnerDoesNotVoteOrCountTowardQuorum(t *testing.T) {
	nodes, storages, leader := makeTestCluster(t, []NodeID{1, 2, 3})

	// Add node 4 as learner.
	if _, _, err := nodes[leader].ProposeConfChange(ConfChange{Type: ConfChangeAddLearner, NodeID: 4}); err != nil {
		t.Fatal(err)
	}
	// Create joining learner node 4.
	st4 := NewMemoryStorage()
	rn4, err := NewRawNode(Config{
		ID:            4,
		Join:          true,
		ElectionTick:  5,
		HeartbeatTick: 1,
		PreVote:       true,
		Storage:       st4,
	})
	if err != nil {
		t.Fatal(err)
	}
	nodes[4] = rn4
	storages[4] = st4
	drainCluster(nodes, storages, 15)

	// Learner must catch up on log entries.
	if rn4.Status().CommitIndex == 0 {
		t.Fatalf("expected learner 4 to replicate and commit log, got commit=%d", rn4.Status().CommitIndex)
	}

	// Ticking learner 4 many times must never start an election.
	for range 50 {
		rn4.Tick()
	}
	if rn4.Status().Role != RoleFollower {
		t.Fatalf("learner must remain Follower, got %v", rn4.Status().Role)
	}

	// Learner must NOT count toward quorum: remove nodes 2 and 3 from message delivery
	// so only leader + learner 4 can communicate; a new proposal must NOT commit!
	beforeCommit := nodes[leader].Status().CommitIndex
	if err := nodes[leader].Propose([]byte("needs-voter-quorum")); err != nil {
		t.Fatal(err)
	}
	subNodes := map[NodeID]*RawNode{leader: nodes[leader], 4: rn4}
	subStorages := map[NodeID]*MemoryStorage{leader: storages[leader], 4: st4}
	drainCluster(subNodes, subStorages, 10)
	if nodes[leader].Status().CommitIndex != beforeCommit {
		t.Fatalf("learner counted toward quorum! commit advanced from %d to %d with only 1 voter + 1 learner",
			beforeCommit, nodes[leader].Status().CommitIndex)
	}

	// Promote learner 4 to voter once all nodes reconnect.
	drainCluster(nodes, storages, 10)
	if _, _, err := nodes[leader].ProposeConfChange(ConfChange{Type: ConfChangeAddNode, NodeID: 4}); err != nil {
		t.Fatalf("promote learner 4: %v", err)
	}
	drainCluster(nodes, storages, 10)
	cs := nodes[leader].ConfState()
	if len(cs.Voters) != 4 || len(cs.Learners) != 0 {
		t.Fatalf("expected 4 voters and 0 learners, got voters=%v learners=%v", cs.Voters, cs.Learners)
	}
}

func TestRemovedLeaderStepsDownAndCannotDisruptCluster(t *testing.T) {
	nodes, storages, leader := makeTestCluster(t, []NodeID{1, 2, 3})

	// Remove the current leader.
	if _, _, err := nodes[leader].ProposeConfChange(ConfChange{Type: ConfChangeRemoveNode, NodeID: leader}); err != nil {
		t.Fatalf("remove leader %d: %v", leader, err)
	}
	drainCluster(nodes, storages, 15)

	if !nodes[leader].Removed() {
		t.Fatalf("expected removed leader %d to report Removed() == true", leader)
	}
	if nodes[leader].Status().Role == RoleLeader {
		t.Fatalf("expected removed leader %d to step down, still RoleLeader", leader)
	}

	// Remaining two voters must elect a new leader and continue committing.
	var newLeader NodeID
	for range 40 {
		for id, rn := range nodes {
			if id == leader {
				continue
			}
			rn.Tick()
		}
		drainCluster(nodes, storages, 10)
		for id, rn := range nodes {
			if id != leader && rn.Status().Role == RoleLeader && rn.CommittedInCurrentTerm() {
				newLeader = id
				break
			}
		}
		if newLeader != 0 {
			break
		}
	}
	if newLeader == 0 {
		t.Fatal("remaining voters failed to elect a new leader")
	}

	// Simulate a rogue RequestVote with higher term from the removed node:
	// surviving nodes must ignore it and preserve term & leader.
	termBefore := nodes[newLeader].Status().Term
	nodes[newLeader].Step(Message{
		Type:     MsgRequestVote,
		From:     leader,
		To:       newLeader,
		Term:     termBefore + 50,
		LogIndex: 999,
		LogTerm:  termBefore + 50,
	})
	if nodes[newLeader].Status().Role != RoleLeader || nodes[newLeader].Status().Term != termBefore {
		t.Fatalf("removed node disrupted active leader! role=%v term=%d (want Leader term=%d)",
			nodes[newLeader].Status().Role, nodes[newLeader].Status().Term, termBefore)
	}
}

func TestLeadershipTransferTimeoutNow(t *testing.T) {
	nodes, storages, leader := makeTestCluster(t, []NodeID{1, 2, 3})

	var target NodeID
	for id := range nodes {
		if id != leader {
			target = id
			break
		}
	}
	if err := nodes[leader].TransferLeader(target); err != nil {
		t.Fatalf("TransferLeader(%d): %v", target, err)
	}
	// While transfer is active, proposals are rejected with ErrTransferInProgress.
	if err := nodes[leader].Propose([]byte("blocked")); !errors.Is(err, ErrTransferInProgress) {
		t.Fatalf("expected ErrTransferInProgress, got %v", err)
	}

	drainCluster(nodes, storages, 15)

	if nodes[target].Status().Role != RoleLeader {
		t.Fatalf("expected target %d to become leader via TimeoutNow, got %v", target, nodes[target].Status().Role)
	}
	if nodes[leader].Status().Role == RoleLeader {
		t.Fatalf("expected old leader %d to step down", leader)
	}
}
