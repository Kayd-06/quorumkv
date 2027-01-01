package raft

import (
	"context"
	"sync"
)

// Node wraps a RawNode with a single background loop that persists Ready state
// to Storage, delivers outbound messages via Transport, and publishes committed
// normal entries and installed snapshots to an ApplyCh channel.
type Node struct {
	rn        *RawNode
	storage   Storage
	transport Transport

	proposeCh chan proposeReq
	stepCh    chan Message
	tickCh    chan struct{}
	statusCh  chan chan Status
	applyCh   chan ApplyMsg
	stopCh    chan struct{}
	doneCh    chan struct{}
	stopOnce  sync.Once
}

type proposeReq struct {
	data []byte
	err  chan error
}

// StartNode creates and starts a Node backed by cfg.Storage and transport.
// Call Stop to shut down the background goroutine and close ApplyCh.
func StartNode(cfg Config, transport Transport) (*Node, error) {
	rn, err := NewRawNode(cfg)
	if err != nil {
		return nil, err
	}
	n := &Node{
		rn:        rn,
		storage:   cfg.Storage,
		transport: transport,
		proposeCh: make(chan proposeReq),
		stepCh:    make(chan Message, 64),
		tickCh:    make(chan struct{}, 16),
		statusCh:  make(chan chan Status),
		applyCh:   make(chan ApplyMsg, 64),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	}
	go n.run()
	return n, nil
}

// ApplyCh returns the channel on which committed client commands and installed
// snapshots are delivered in exact log order. The channel is closed when the
// Node stops.
func (n *Node) ApplyCh() <-chan ApplyMsg {
	return n.applyCh
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	select {
	case n.tickCh <- struct{}{}:
	case <-n.doneCh:
	}
}

// Step feeds an incoming Raft RPC message to the node.
func (n *Node) Step(ctx context.Context, m Message) error {
	select {
	case n.stepCh <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.doneCh:
		return ErrStopped
	}
}

// Propose submits a client command to the Raft log.
func (n *Node) Propose(ctx context.Context, data []byte) error {
	req := proposeReq{
		data: data,
		err:  make(chan error, 1),
	}
	select {
	case n.proposeCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.doneCh:
		return ErrStopped
	}
	select {
	case err := <-req.err:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.doneCh:
		return ErrStopped
	}
}

// Status returns a point-in-time snapshot of the node's state.
func (n *Node) Status(ctx context.Context) (Status, error) {
	ch := make(chan Status, 1)
	select {
	case n.statusCh <- ch:
	case <-ctx.Done():
		return Status{}, ctx.Err()
	case <-n.doneCh:
		return Status{}, ErrStopped
	}
	select {
	case st := <-ch:
		return st, nil
	case <-ctx.Done():
		return Status{}, ctx.Err()
	case <-n.doneCh:
		return Status{}, ErrStopped
	}
}

// Stop halts the node's background loop and waits for it to exit.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
	})
	<-n.doneCh
}

func (n *Node) run() {
	defer close(n.doneCh)
	defer close(n.applyCh)

	for {
		if n.rn.HasReady() {
			if !n.processReady() {
				return
			}
		}

		select {
		case <-n.stopCh:
			return
		case <-n.tickCh:
			n.rn.Tick()
		case m := <-n.stepCh:
			n.rn.Step(m)
		case req := <-n.proposeCh:
			req.err <- n.rn.Propose(req.data)
		case ch := <-n.statusCh:
			ch <- n.rn.Status()
		}
	}
}

func (n *Node) processReady() bool {
	rd := n.rn.Ready()

	if !rd.Snapshot.IsEmpty() {
		if err := n.storage.ApplySnapshot(rd.Snapshot); err != nil && err != ErrSnapOutOfDate {
			panic(err)
		}
	}

	if rd.MustSync && (!rd.HardState.IsEmpty() || len(rd.Entries) > 0) {
		if err := n.storage.Save(rd.HardState, rd.Entries); err != nil {
			panic(err)
		}
	}

	if len(rd.Messages) > 0 && n.transport != nil {
		n.transport.Send(rd.Messages)
	}

	if !rd.Snapshot.IsEmpty() {
		msg := ApplyMsg{
			SnapshotValid: true,
			Snapshot:      rd.Snapshot.Data,
			SnapshotTerm:  rd.Snapshot.Metadata.Term,
			SnapshotIndex: rd.Snapshot.Metadata.Index,
		}
		select {
		case n.applyCh <- msg:
		case <-n.stopCh:
			return false
		}
	}

	for _, e := range rd.CommittedEntries {
		if e.Type != EntryNormal {
			continue
		}
		msg := ApplyMsg{
			Index:        e.Index,
			Term:         e.Term,
			Command:      e.Data,
			CommandValid: true,
		}
		select {
		case n.applyCh <- msg:
		case <-n.stopCh:
			return false
		}
	}

	n.rn.Advance(rd)
	return true
}
