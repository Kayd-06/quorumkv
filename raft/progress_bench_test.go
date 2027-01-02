package raft

import (
	"math/rand"
	"testing"
)

func BenchmarkInflightsAddFree(b *testing.B) {
	in := NewInflights(256, 8<<20)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if in.Full() {
			in.FreeLE(uint64(i))
		}
		in.Add(uint64(i+1), 128)
	}
}

func BenchmarkPipelinedProposeAndAck(b *testing.B) {
	r, err := newRaftCore(Config{
		ID:               1,
		Peers:            []NodeID{1, 2, 3},
		ElectionTick:     10,
		HeartbeatTick:    1,
		MaxEntriesPerMsg: 64,
		MaxSizePerMsg:    1 << 20,
		MaxInflightMsgs:  256,
		MaxInflightBytes: 8 << 20,
		Storage:          NewMemoryStorage(),
		Rand:             rand.New(rand.NewSource(1)),
	})
	if err != nil {
		b.Fatal(err)
	}
	r.term = 1
	r.becomeLeader()
	r.msgs = nil
	for _, peer := range []NodeID{2, 3} {
		r.step(Message{Type: MsgAppendEntriesResp, From: peer, To: 1, Term: 1, Success: true, MatchIndex: 1})
	}
	r.msgs = nil
	payload := make([]byte, 64)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := r.propose(payload); err != nil {
			b.Fatal(err)
		}
		// Ack every 16 pipelined proposals so the inflight window stays active.
		if (i+1)%16 == 0 {
			last := r.log.lastIndex()
			for _, peer := range []NodeID{2, 3} {
				r.step(Message{Type: MsgAppendEntriesResp, From: peer, To: 1, Term: 1, Success: true, MatchIndex: last})
			}
			r.msgs = r.msgs[:0]
		}
	}
}
