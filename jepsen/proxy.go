package jepsen

import (
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"time"
)

type linkKey struct {
	from uint64
	to   uint64
}

type linkPolicy struct {
	drop   bool
	delay  time.Duration
	jitter time.Duration // uniform extra delay in [0, jitter)
}

type proxiedConn struct {
	key linkKey
	a   net.Conn
	b   net.Conn
}

// ProxyMesh is a zero-root, zero-iptables per-link TCP proxy mesh for
// localhost multi-process fault injection.
type ProxyMesh struct {
	mu       sync.RWMutex
	ipToNode map[string]uint64
	targets  map[uint64]string
	lns      map[uint64]net.Listener
	addrs    map[uint64]string
	policies map[linkKey]linkPolicy
	conns    map[*proxiedConn]struct{}
	closed   bool
	wg       sync.WaitGroup
}

func NewProxyMesh() *ProxyMesh {
	return &ProxyMesh{
		ipToNode: make(map[string]uint64),
		targets:  make(map[uint64]string),
		lns:      make(map[uint64]net.Listener),
		addrs:    make(map[uint64]string),
		policies: make(map[linkKey]linkPolicy),
		conns:    make(map[*proxiedConn]struct{}),
	}
}

func (m *ProxyMesh) RegisterNode(nodeID uint64, nodeIP, targetAddr string) (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("proxy listen node %d: %w", nodeID, err)
	}
	proxyAddr := ln.Addr().String()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = ln.Close()
		return "", fmt.Errorf("proxy register node %d: mesh closed", nodeID)
	}
	if previous, ok := m.lns[nodeID]; ok {
		_ = previous.Close()
	}
	m.ipToNode[nodeIP] = nodeID
	m.targets[nodeID] = targetAddr
	m.lns[nodeID] = ln
	m.addrs[nodeID] = proxyAddr
	m.wg.Add(1)
	m.mu.Unlock()

	go m.acceptLoop(nodeID, ln)
	return proxyAddr, nil
}

func (m *ProxyMesh) ProxyAddr(nodeID uint64) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.addrs[nodeID]
}

func (m *ProxyMesh) Heal() {
	m.mu.Lock()
	m.policies = make(map[linkKey]linkPolicy)
	m.mu.Unlock()
}

func (m *ProxyMesh) SetLink(from, to uint64, drop bool, delay time.Duration) {
	key := linkKey{from: from, to: to}
	m.mu.Lock()
	if !drop && delay == 0 {
		delete(m.policies, key)
	} else {
		m.policies[key] = linkPolicy{drop: drop, delay: delay}
	}
	var toClose []*proxiedConn
	if drop {
		for pc := range m.conns {
			if pc.key == key {
				toClose = append(toClose, pc)
			}
		}
	}
	m.mu.Unlock()
	for _, pc := range toClose {
		_ = pc.a.Close()
		_ = pc.b.Close()
	}
}

func (m *ProxyMesh) CutBidirectional(a, b uint64) {
	m.SetLink(a, b, true, 0)
	m.SetLink(b, a, true, 0)
}

func (m *ProxyMesh) PartitionGroups(groups ...[]uint64) {
	m.Heal()
	for i := 0; i < len(groups); i++ {
		for j := i + 1; j < len(groups); j++ {
			for _, a := range groups[i] {
				for _, b := range groups[j] {
					m.CutBidirectional(a, b)
				}
			}
		}
	}
}

func (m *ProxyMesh) PartitionBridge(left, bridge, right []uint64) {
	m.Heal()
	for _, a := range left {
		for _, b := range right {
			m.CutBidirectional(a, b)
		}
	}
}

func (m *ProxyMesh) IsolateNode(target uint64, allNodes []uint64) {
	m.Heal()
	for _, other := range allNodes {
		if other != target {
			m.CutBidirectional(target, other)
		}
	}
}

func (m *ProxyMesh) SetAllDelay(allNodes []uint64, delay time.Duration) {
	m.Heal()
	for _, a := range allNodes {
		for _, b := range allNodes {
			if a != b {
				m.SetLink(a, b, false, delay)
			}
		}
	}
}

// SetLinkDelay sets a one-way delay on the directed link from -> to, plus a
// uniform random jitter in [0, jitter) sampled independently for every relayed chunk.
func (m *ProxyMesh) SetLinkDelay(from, to uint64, delay, jitter time.Duration) {
	key := linkKey{from: from, to: to}
	m.mu.Lock()
	defer m.mu.Unlock()
	if delay == 0 && jitter == 0 {
		delete(m.policies, key)
		return
	}
	m.policies[key] = linkPolicy{delay: delay, jitter: jitter}
}

func (m *ProxyMesh) policyFor(key linkKey) linkPolicy {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.policies[key]
}

func (m *ProxyMesh) acceptLoop(toNode uint64, ln net.Listener) {
	defer m.wg.Done()
	for {
		srcConn, err := ln.Accept()
		if err != nil {
			return
		}
		m.wg.Add(1)
		go m.handleConn(toNode, srcConn)
	}
}

func (m *ProxyMesh) handleConn(toNode uint64, srcConn net.Conn) {
	defer m.wg.Done()
	defer func() { _ = srcConn.Close() }()

	host, _, _ := net.SplitHostPort(srcConn.RemoteAddr().String())
	m.mu.RLock()
	fromNode := m.ipToNode[host]
	target := m.targets[toNode]
	m.mu.RUnlock()

	key := linkKey{from: fromNode, to: toNode}
	if fromNode != 0 && m.policyFor(key).drop {
		return
	}

	dstConn, err := net.DialTimeout("tcp", target, 2*time.Second)
	if err != nil {
		return
	}
	defer func() { _ = dstConn.Close() }()

	pc := &proxiedConn{key: key, a: srcConn, b: dstConn}
	m.mu.Lock()
	if m.closed || (fromNode != 0 && m.policies[key].drop) {
		m.mu.Unlock()
		return
	}
	m.conns[pc] = struct{}{}
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.conns, pc)
		m.mu.Unlock()
	}()

	var copyWG sync.WaitGroup
	copyWG.Add(2)
	go func() {
		defer copyWG.Done()
		m.relay(key, dstConn, srcConn)
		_ = dstConn.Close()
	}()
	go func() {
		defer copyWG.Done()
		revKey := linkKey{from: toNode, to: fromNode}
		m.relay(revKey, srcConn, dstConn)
		_ = srcConn.Close()
	}()
	copyWG.Wait()
}

func (m *ProxyMesh) relay(key linkKey, dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if key.from != 0 && key.to != 0 {
				pol := m.policyFor(key)
				if pol.drop {
					return
				}
				d := pol.delay
				if pol.jitter > 0 {
					d += time.Duration(rand.Int64N(int64(pol.jitter)))
				}
				if d > 0 {
					time.Sleep(d)
					if m.policyFor(key).drop {
						return
					}
				}
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				return
			}
			return
		}
	}
}

func (m *ProxyMesh) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	for _, ln := range m.lns {
		_ = ln.Close()
	}
	for pc := range m.conns {
		_ = pc.a.Close()
		_ = pc.b.Close()
	}
	m.mu.Unlock()
	m.wg.Wait()
}
