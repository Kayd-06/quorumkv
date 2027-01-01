package raft

// Transport delivers outbound Raft messages to peer nodes.
type Transport interface {
	Send(msgs []Message)
}
