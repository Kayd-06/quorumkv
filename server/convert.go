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
		voters := make([]uint64, len(m.Snapshot.Metadata.ConfState.Voters))
		for i, v := range m.Snapshot.Metadata.ConfState.Voters {
			voters[i] = uint64(v)
		}
		pm.Snapshot = &pb.RaftSnapshot{
			Metadata: &pb.RaftSnapshotMetadata{
				Index:  m.Snapshot.Metadata.Index,
				Term:   m.Snapshot.Metadata.Term,
				Voters: voters,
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
		voters := make([]raft.NodeID, len(pm.Snapshot.Metadata.Voters))
		for i, v := range pm.Snapshot.Metadata.Voters {
			voters[i] = raft.NodeID(v)
		}
		snap := raft.Snapshot{
			Metadata: raft.SnapshotMetadata{
				Index:     pm.Snapshot.Metadata.Index,
				Term:      pm.Snapshot.Metadata.Term,
				ConfState: raft.ConfState{Voters: voters},
			},
			Data: pm.Snapshot.Data,
		}
		m.Snapshot = &snap
	}
	return m
}
