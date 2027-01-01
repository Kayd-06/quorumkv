package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
)

var (
	snapMagic      = [4]byte{'Q', 'K', 'V', '1'}
	ErrBadSnapshot = errors.New("kv: corrupt state machine snapshot")
)

type sessionEntry struct {
	LastSeq uint64
	Result  Result
}

// Store is the deterministic, in-memory KV state machine with replicated
// client-session deduplication for exactly-once writes and full snapshot/restore
// support. It is safe for concurrent reads while Apply is driven sequentially
// by the Raft apply loop.
//
// Note: Key TTL/leases are intentionally omitted in PR #3 to keep the state
// machine strictly deterministic without clock dependencies.
type Store struct {
	mu       sync.RWMutex
	data     map[string][]byte
	sessions map[uint64]sessionEntry
}

// NewStore creates an empty KV Store.
func NewStore() *Store {
	return &Store{
		data:     make(map[string][]byte),
		sessions: make(map[uint64]sessionEntry),
	}
}

// Len returns the number of keys currently stored.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Apply executes a decoded Command deterministically, enforcing exactly-once
// semantics via the replicated (ClientID, SeqNum) session table when
// cmd.ClientID != 0.
func (s *Store) Apply(cmd Command) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	if cmd.ClientID != 0 {
		if sess, ok := s.sessions[cmd.ClientID]; ok {
			if cmd.SeqNum == sess.LastSeq {
				res := sess.Result.Clone()
				res.Duplicate = true
				return res
			}
			if cmd.SeqNum < sess.LastSeq {
				return Result{Duplicate: true, Stale: true}
			}
		}
	}

	var res Result
	switch cmd.Op {
	case OpPut:
		cp := make([]byte, len(cmd.Value))
		copy(cp, cmd.Value)
		s.data[cmd.Key] = cp

	case OpDelete:
		if _, ok := s.data[cmd.Key]; ok {
			delete(s.data, cmd.Key)
			res.Deleted = true
		}

	case OpCAS:
		cur, exists := s.data[cmd.Key]
		matched := exists == cmd.ExpectedExists && (!exists || bytes.Equal(cur, cmd.ExpectedValue))
		if matched {
			cp := make([]byte, len(cmd.Value))
			copy(cp, cmd.Value)
			s.data[cmd.Key] = cp
			res.Swapped = true
			res.CurrentExists = true
			res.CurrentValue = append([]byte(nil), cp...)
		} else {
			res.Swapped = false
			res.CurrentExists = exists
			if exists {
				res.CurrentValue = append([]byte(nil), cur...)
			}
		}
	}

	if cmd.ClientID != 0 {
		s.sessions[cmd.ClientID] = sessionEntry{
			LastSeq: cmd.SeqNum,
			Result:  res.Clone(),
		}
	}
	return res
}

// ApplyBytes decodes and applies a binary Command from a Raft log entry.
func (s *Store) ApplyBytes(raw []byte) (Result, error) {
	cmd, err := DecodeCommand(raw)
	if err != nil {
		return Result{}, err
	}
	return s.Apply(cmd), nil
}

// Get returns a copy of the value for key, or (nil, false) if absent.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	if !ok {
		return nil, false
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return cp, true
}

// Scan returns key-value pairs in lexicographical key order matching optional
// prefix and half-open range [startKey, endKey), capped at limit (0 = unlimited).
func (s *Store) Scan(prefix, startKey, endKey string, limit int) []Item {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		if startKey != "" && k < startKey {
			continue
		}
		if endKey != "" && k >= endKey {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}

	items := make([]Item, len(keys))
	for i, k := range keys {
		v := s.data[k]
		cp := make([]byte, len(v))
		copy(cp, v)
		items[i] = Item{Key: k, Value: cp}
	}
	return items
}

// Snapshot serializes both the KV map and the client-session dedup table into
// a deterministic binary snapshot image.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	clientIDs := make([]uint64, 0, len(s.sessions))
	for cid := range s.sessions {
		clientIDs = append(clientIDs, cid)
	}
	slices.Sort(clientIDs)

	var buf []byte
	buf = append(buf, snapMagic[:]...)

	var u32 [4]byte
	var u64 [8]byte

	// 1. KV pairs.
	binary.BigEndian.PutUint32(u32[:], uint32(len(keys)))
	buf = append(buf, u32[:]...)
	for _, k := range keys {
		v := s.data[k]
		binary.BigEndian.PutUint32(u32[:], uint32(len(k)))
		buf = append(buf, u32[:]...)
		buf = append(buf, k...)
		binary.BigEndian.PutUint32(u32[:], uint32(len(v)))
		buf = append(buf, u32[:]...)
		buf = append(buf, v...)
	}

	// 2. Client session dedup table.
	binary.BigEndian.PutUint32(u32[:], uint32(len(clientIDs)))
	buf = append(buf, u32[:]...)
	for _, cid := range clientIDs {
		se := s.sessions[cid]
		binary.BigEndian.PutUint64(u64[:], cid)
		buf = append(buf, u64[:]...)
		binary.BigEndian.PutUint64(u64[:], se.LastSeq)
		buf = append(buf, u64[:]...)
		var flags byte
		if se.Result.Swapped {
			flags |= 1 << 0
		}
		if se.Result.Deleted {
			flags |= 1 << 1
		}
		if se.Result.CurrentExists {
			flags |= 1 << 2
		}
		buf = append(buf, flags)
		binary.BigEndian.PutUint32(u32[:], uint32(len(se.Result.CurrentValue)))
		buf = append(buf, u32[:]...)
		buf = append(buf, se.Result.CurrentValue...)
	}

	return buf, nil
}

// Restore atomically replaces the store's KV map and session dedup table from
// a snapshot produced by Snapshot().
func (s *Store) Restore(raw []byte) error {
	if len(raw) < 8 || raw[0] != snapMagic[0] || raw[1] != snapMagic[1] || raw[2] != snapMagic[2] || raw[3] != snapMagic[3] {
		return fmt.Errorf("%w: bad magic", ErrBadSnapshot)
	}
	off := 4
	readU32 := func() (uint32, error) {
		if off+4 > len(raw) {
			return 0, fmt.Errorf("%w: truncated u32", ErrBadSnapshot)
		}
		v := binary.BigEndian.Uint32(raw[off : off+4])
		off += 4
		return v, nil
	}
	readU64 := func() (uint64, error) {
		if off+8 > len(raw) {
			return 0, fmt.Errorf("%w: truncated u64", ErrBadSnapshot)
		}
		v := binary.BigEndian.Uint64(raw[off : off+8])
		off += 8
		return v, nil
	}
	readBytes := func() ([]byte, error) {
		n, err := readU32()
		if err != nil {
			return nil, err
		}
		if off+int(n) > len(raw) {
			return nil, fmt.Errorf("%w: truncated bytes", ErrBadSnapshot)
		}
		var out []byte
		if n > 0 {
			out = make([]byte, n)
			copy(out, raw[off:off+int(n)])
		}
		off += int(n)
		return out, nil
	}

	numKeys, err := readU32()
	if err != nil {
		return err
	}
	newData := make(map[string][]byte, numKeys)
	for range numKeys {
		kb, err := readBytes()
		if err != nil {
			return err
		}
		vb, err := readBytes()
		if err != nil {
			return err
		}
		if vb == nil {
			vb = []byte{}
		}
		newData[string(kb)] = vb
	}

	numSess, err := readU32()
	if err != nil {
		return err
	}
	newSess := make(map[uint64]sessionEntry, numSess)
	for range numSess {
		cid, err := readU64()
		if err != nil {
			return err
		}
		seq, err := readU64()
		if err != nil {
			return err
		}
		if off+1 > len(raw) {
			return fmt.Errorf("%w: truncated session flags", ErrBadSnapshot)
		}
		flags := raw[off]
		off++
		curVal, err := readBytes()
		if err != nil {
			return err
		}
		newSess[cid] = sessionEntry{
			LastSeq: seq,
			Result: Result{
				Swapped:       flags&(1<<0) != 0,
				Deleted:       flags&(1<<1) != 0,
				CurrentExists: flags&(1<<2) != 0,
				CurrentValue:  curVal,
			},
		}
	}
	if off != len(raw) {
		return fmt.Errorf("%w: trailing bytes", ErrBadSnapshot)
	}

	s.mu.Lock()
	s.data = newData
	s.sessions = newSess
	s.mu.Unlock()
	return nil
}
