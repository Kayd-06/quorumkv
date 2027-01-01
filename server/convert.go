package server

import (
	pb "github.com/Kayd-06/quorumkv/proto"
	"github.com/Kayd-06/quorumkv/raft"
)

func toProtoMessage(m raft.Message) *pb.RaftMessage {
	pm := &pb.RaftMessage{
		Type:          pb.RaftMessageType(m.Type),
		From:          uint64(m.From),
		To:            uint64(m.To),
		Term:          m.Term,
		LogTerm:       m.LogTerm,
		LogIndex:      m.LogIndex,
		LeaderCommit:  m.LeaderCommit,
		Granted:       m.Granted,
		Success:       m.Success,
		MatchIndex:    m.MatchIndex,
		ConflictTerm:  m.ConflictTerm,
		ConflictIndex: m.ConflictIndex,
		ReadReqId:     m.ReadReqID,
	}
	if len(m.Entries) > 0 {
		pm.Entries = make([]*pb.RaftEntry, len(m.Entries))
		for i, e := range m.Entries {
			pm.Entries[i] = &pb.RaftEntry{
				Term:  e.Term,
				Index: e.Index,
				Type:  pb.RaftEntryType(e.Type),
				Data:  e.Data,
			}
		}
	}
	if m.Snapshot != nil && !m.Snapshot.IsEmpty() {
		cs := m.Snapshot.Metadata.ConfState
		voters := make([]uint64, len(cs.Voters))
		for i, v := range cs.Voters {
			voters[i] = uint64(v)
		}
		learners := make([]uint64, len(cs.Learners))
		for i, l := range cs.Learners {
			learners[i] = uint64(l)
		}
		var addrs map[uint64]string
		if len(cs.Addresses) > 0 {
			addrs = make(map[uint64]string, len(cs.Addresses))
			for id, a := range cs.Addresses {
				addrs[uint64(id)] = a
			}
		}
		pm.Snapshot = &pb.RaftSnapshot{
			Metadata: &pb.RaftSnapshotMetadata{
				Index:     m.Snapshot.Metadata.Index,
				Term:      m.Snapshot.Metadata.Term,
				Voters:    voters,
				Learners:  learners,
				Addresses: addrs,
			},
			Data: m.Snapshot.Data,
		}
	}
	return pm
}

func fromProtoMessage(pm *pb.RaftMessage) raft.Message {
	m := raft.Message{
		Type:          raft.MessageType(pm.Type),
		From:          raft.NodeID(pm.From),
		To:            raft.NodeID(pm.To),
		Term:          pm.Term,
		LogTerm:       pm.LogTerm,
		LogIndex:      pm.LogIndex,
		LeaderCommit:  pm.LeaderCommit,
		Granted:       pm.Granted,
		Success:       pm.Success,
		MatchIndex:    pm.MatchIndex,
		ConflictTerm:  pm.ConflictTerm,
		ConflictIndex: pm.ConflictIndex,
		ReadReqID:     pm.ReadReqId,
	}
	if len(pm.Entries) > 0 {
		m.Entries = make([]raft.Entry, len(pm.Entries))
		for i, e := range pm.Entries {
			m.Entries[i] = raft.Entry{
				Term:  e.Term,
				Index: e.Index,
				Type:  raft.EntryType(e.Type),
				Data:  e.Data,
			}
		}
	}
	if pm.Snapshot != nil && pm.Snapshot.Metadata != nil {
		md := pm.Snapshot.Metadata
		voters := make([]raft.NodeID, len(md.Voters))
		for i, v := range md.Voters {
			voters[i] = raft.NodeID(v)
		}
		var learners []raft.NodeID
		if len(md.Learners) > 0 {
			learners = make([]raft.NodeID, len(md.Learners))
			for i, l := range md.Learners {
				learners[i] = raft.NodeID(l)
			}
		}
		var addrs map[raft.NodeID]string
		if len(md.Addresses) > 0 {
			addrs = make(map[raft.NodeID]string, len(md.Addresses))
			for id, a := range md.Addresses {
				addrs[raft.NodeID(id)] = a
			}
		}
		snap := raft.Snapshot{
			Metadata: raft.SnapshotMetadata{
				Index: md.Index,
				Term:  md.Term,
				ConfState: raft.ConfState{
					Voters:    voters,
					Learners:  learners,
					Addresses: addrs,
				},
			},
			Data: pm.Snapshot.Data,
		}
		m.Snapshot = &snap
	}
	return m
}
