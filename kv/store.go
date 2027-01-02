package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
)

var (
	snapMagicV1       = [4]byte{'Q', 'K', 'V', '1'}
	snapMagicV2       = [4]byte{'Q', 'K', 'V', '2'}
	snapMagicV3       = [4]byte{'Q', 'K', 'V', '3'}
	ErrBadSnapshot    = errors.New("kv: corrupt state machine snapshot")
	ErrCompacted      = errors.New("kv: requested revision has been compacted")
	ErrFutureRevision = errors.New("kv: requested revision is in the future")
)

type sessionEntry struct {
	LastSeq uint64
	Result  Result
}

type keyHistory struct {
	versions []KeyVersion // strictly ascending by ModRev, always non-empty while present in Store.history
}

// latest returns the most recent KeyVersion for this key.
func (h *keyHistory) latest() KeyVersion {
	return h.versions[len(h.versions)-1]
}

// at returns the KeyVersion in effect at rev, or (zero, false) if the key had
// no version at or before rev.
func (h *keyHistory) at(rev uint64) (KeyVersion, bool) {
	n := len(h.versions)
	if n == 0 {
		return KeyVersion{}, false
	}
	// Fast path: reading at or past the newest modification.
	if h.versions[n-1].ModRev <= rev {
		return h.versions[n-1], true
	}
	if h.versions[0].ModRev > rev {
		return KeyVersion{}, false
	}
	// Binary search for the largest index i with versions[i].ModRev <= rev.
	idx := sort.Search(n, func(i int) bool {
		return h.versions[i].ModRev > rev
	}) - 1
	if idx < 0 {
		return KeyVersion{}, false
	}
	return h.versions[idx], true
}

// Store is the deterministic, in-memory MVCC KV state machine with a global
// monotonic revision counter, per-key revision history, replicated client-session
// deduplication for exactly-once writes, deterministic MVCC compaction, and
// versioned snapshot/restore support (QKV2 with backward-compatible QKV1 restore).
//
// It is safe for concurrent reads while Apply is driven sequentially by the
// Raft apply loop.
type Store struct {
	mu           sync.RWMutex
	rev          uint64
	compactedRev uint64
	liveCount    int
	history      map[string]*keyHistory
	sessions     map[uint64]sessionEntry
}

// NewStore creates an empty MVCC KV Store at revision 0.
func NewStore() *Store {
	return &Store{
		history:  make(map[string]*keyHistory),
		sessions: make(map[uint64]sessionEntry),
	}
}

// Len returns the number of live (non-deleted) keys at the current revision.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.liveCount
}

// Revision returns the current global MVCC revision.
func (s *Store) Revision() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rev
}

// CompactedRevision returns the highest revision up to which superseded MVCC
// history has been compacted. Reads at rev < CompactedRevision return ErrCompacted.
func (s *Store) CompactedRevision() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.compactedRev
}

// putLocked records a new live version for key at a freshly incremented revision.
// Caller must hold s.mu.Lock().
func (s *Store) putLocked(key string, val []byte) ([]byte, uint64) {
	s.rev++
	cp := make([]byte, len(val))
	copy(cp, val)

	h, ok := s.history[key]
	if !ok {
		s.history[key] = &keyHistory{
			versions: []KeyVersion{{
				CreateRev: s.rev,
				ModRev:    s.rev,
				Version:   1,
				Value:     cp,
			}},
		}
		s.liveCount++
		return cp, s.rev
	}

	prev := h.latest()
	if prev.Tombstone {
		h.versions = append(h.versions, KeyVersion{
			CreateRev: s.rev,
			ModRev:    s.rev,
			Version:   1,
			Value:     cp,
		})
		s.liveCount++
	} else {
		h.versions = append(h.versions, KeyVersion{
			CreateRev: prev.CreateRev,
			ModRev:    s.rev,
			Version:   prev.Version + 1,
			Value:     cp,
		})
	}
	return cp, s.rev
}

// deleteLocked appends a tombstone for key if it is currently live.
// Returns (true, newRev) if deleted, or (false, currentRev) if already absent.
// Caller must hold s.mu.Lock().
func (s *Store) deleteLocked(key string) (bool, uint64) {
	h, ok := s.history[key]
	if !ok {
		return false, s.rev
	}
	if h.latest().Tombstone {
		return false, s.rev
	}
	s.rev++
	h.versions = append(h.versions, KeyVersion{
		ModRev:    s.rev,
		Tombstone: true,
	})
	s.liveCount--
	return true, s.rev
}

// compactLocked discards MVCC history superseded strictly before targetRev.
// Caller must hold s.mu.Lock().
func (s *Store) compactLocked(targetRev uint64) error {
	if targetRev > s.rev {
		return fmt.Errorf("%w: %d > %d", ErrFutureRevision, targetRev, s.rev)
	}
	if targetRev < s.compactedRev {
		return fmt.Errorf("%w: %d < %d", ErrCompacted, targetRev, s.compactedRev)
	}
	if targetRev == s.compactedRev {
		return nil
	}

	s.compactedRev = targetRev
	for k, h := range s.history {
		n := len(h.versions)
		// Find largest index keepIdx with ModRev <= targetRev.
		keepIdx := sort.Search(n, func(i int) bool {
			return h.versions[i].ModRev > targetRev
		}) - 1
		if keepIdx < 0 {
			// All versions were created strictly after targetRev.
			continue
		}
		start := keepIdx
		if h.versions[keepIdx].Tombstone {
			// Tombstone at or before targetRev is no longer observable at any rev >= targetRev.
			start = keepIdx + 1
		}
		if start == 0 {
			continue
		}
		if start >= n {
			delete(s.history, k)
			continue
		}
		// Copy into a fresh slice so superseded values are eligible for GC.
		rem := make([]KeyVersion, n-start)
		copy(rem, h.versions[start:])
		h.versions = rem
	}
	return nil
}

// Compact discards MVCC history superseded strictly before targetRev.
// It is safe to call alongside Raft log compaction: Raft snapshots serialize
// the full uncompacted MVCC history and compactedRev, while MVCC compaction
// independently bounds historical key versions. For replicated clusters,
// prefer proposing OpCompact through Raft so all replicas compact at the same
// logical point.
func (s *Store) Compact(targetRev uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compactLocked(targetRev)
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
				return Result{Duplicate: true, Stale: true, Revision: s.rev, CompactedRev: s.compactedRev}
			}
		}
	}

	var res Result
	switch cmd.Op {
	case OpPut:
		_, rev := s.putLocked(cmd.Key, cmd.Value)
		res.Revision = rev

	case OpDelete:
		deleted, rev := s.deleteLocked(cmd.Key)
		res.Deleted = deleted
		res.Revision = rev

	case OpCAS:
		var cur []byte
		var exists bool
		if h, ok := s.history[cmd.Key]; ok {
			latest := h.latest()
			if !latest.Tombstone {
				exists = true
				cur = latest.Value
			}
		}
		matched := exists == cmd.ExpectedExists && (!exists || bytes.Equal(cur, cmd.ExpectedValue))
		if matched {
			cp, rev := s.putLocked(cmd.Key, cmd.Value)
			res.Swapped = true
			res.CurrentExists = true
			res.CurrentValue = append([]byte(nil), cp...)
			res.Revision = rev
		} else {
			res.Swapped = false
			res.CurrentExists = exists
			if exists {
				res.CurrentValue = append([]byte(nil), cur...)
			}
			res.Revision = s.rev
		}

	case OpCompact:
		if err := s.compactLocked(cmd.CompactRev); err == nil {
			res.Compacted = true
		}
		res.Revision = s.rev
		res.CompactedRev = s.compactedRev

	case OpTxn:
		tr := s.applyTxnLocked(cmd.Txn)
		res.Txn = tr
		res.Revision = tr.Revision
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

// Get returns a copy of the latest value for key, or (nil, false) if absent.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.history[key]
	if !ok {
		return nil, false
	}
	latest := h.latest()
	if latest.Tombstone {
		return nil, false
	}
	cp := make([]byte, len(latest.Value))
	copy(cp, latest.Value)
	return cp, true
}

// GetAt returns the KeyVersion of key at revision rev. A rev of 0 reads at the
// current latest revision. Returns ErrCompacted if rev < CompactedRevision(),
// or ErrFutureRevision if rev > Revision().
func (s *Store) GetAt(key string, rev uint64) (KeyVersion, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	target := rev
	if target == 0 {
		target = s.rev
	} else {
		if target > s.rev {
			return KeyVersion{}, false, fmt.Errorf("%w: %d > %d", ErrFutureRevision, target, s.rev)
		}
		if target < s.compactedRev {
			return KeyVersion{}, false, fmt.Errorf("%w: %d < %d", ErrCompacted, target, s.compactedRev)
		}
	}

	h, ok := s.history[key]
	if !ok {
		return KeyVersion{}, false, nil
	}
	kv, found := h.at(target)
	if !found || kv.Tombstone {
		return KeyVersion{}, false, nil
	}
	return kv.Clone(), true, nil
}

// Scan returns live key-value pairs at the latest revision in lexicographical
// key order matching optional prefix and half-open range [startKey, endKey),
// capped at limit (0 = unlimited).
func (s *Store) Scan(prefix, startKey, endKey string, limit int) []Item {
	items, _, _ := s.ScanAt(prefix, startKey, endKey, limit, 0)
	return items
}

// ScanAt returns live key-value pairs as of revision rev (0 = latest) in
// lexicographical key order matching optional prefix and half-open range
// [startKey, endKey), capped at limit (0 = unlimited). Also returns the exact
// revision read. Returns ErrCompacted if rev < CompactedRevision(), or
// ErrFutureRevision if rev > Revision().
func (s *Store) ScanAt(prefix, startKey, endKey string, limit int, rev uint64) ([]Item, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	target := rev
	if target == 0 {
		target = s.rev
	} else {
		if target > s.rev {
			return nil, 0, fmt.Errorf("%w: %d > %d", ErrFutureRevision, target, s.rev)
		}
		if target < s.compactedRev {
			return nil, 0, fmt.Errorf("%w: %d < %d", ErrCompacted, target, s.compactedRev)
		}
	}

	return s.scanAtLocked(prefix, startKey, endKey, limit, target), target, nil
}

// scanAtLocked performs a sorted range/prefix scan at target revision.
// Caller must hold s.mu.RLock() or s.mu.Lock().
func (s *Store) scanAtLocked(prefix, startKey, endKey string, limit int, target uint64) []Item {
	type matched struct {
		key string
		kv  KeyVersion
	}
	matches := make([]matched, 0, len(s.history))
	for k, h := range s.history {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		if startKey != "" && k < startKey {
			continue
		}
		if endKey != "" && k >= endKey {
			continue
		}
		kv, found := h.at(target)
		if !found || kv.Tombstone {
			continue
		}
		matches = append(matches, matched{key: k, kv: kv})
	}
	slices.SortFunc(matches, func(a, b matched) int {
		return strings.Compare(a.key, b.key)
	})
	if limit > 0 && len(matches) > limit {
		matches = matches[:limit]
	}

	items := make([]Item, len(matches))
	for i, m := range matches {
		cp := make([]byte, len(m.kv.Value))
		copy(cp, m.kv.Value)
		items[i] = Item{
			Key:       m.key,
			Value:     cp,
			CreateRev: m.kv.CreateRev,
			ModRev:    m.kv.ModRev,
			Version:   m.kv.Version,
		}
	}
	return items
}

// Snapshot serializes the MVCC keyspace (global revision, compacted revision,
// per-key version histories) and the client-session dedup table into a
// deterministic QKV2 binary snapshot image.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.history))
	for k := range s.history {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	clientIDs := make([]uint64, 0, len(s.sessions))
	for cid := range s.sessions {
		clientIDs = append(clientIDs, cid)
	}
	slices.Sort(clientIDs)

	var buf []byte
	buf = append(buf, snapMagicV3[:]...)

	var u32 [4]byte
	var u64 [8]byte

	// Header: global revision and compacted revision.
	binary.BigEndian.PutUint64(u64[:], s.rev)
	buf = append(buf, u64[:]...)
	binary.BigEndian.PutUint64(u64[:], s.compactedRev)
	buf = append(buf, u64[:]...)

	// 1. MVCC key histories.
	binary.BigEndian.PutUint32(u32[:], uint32(len(keys)))
	buf = append(buf, u32[:]...)
	for _, k := range keys {
		h := s.history[k]
		binary.BigEndian.PutUint32(u32[:], uint32(len(k)))
		buf = append(buf, u32[:]...)
		buf = append(buf, k...)

		binary.BigEndian.PutUint32(u32[:], uint32(len(h.versions)))
		buf = append(buf, u32[:]...)
		for _, v := range h.versions {
			binary.BigEndian.PutUint64(u64[:], v.CreateRev)
			buf = append(buf, u64[:]...)
			binary.BigEndian.PutUint64(u64[:], v.ModRev)
			buf = append(buf, u64[:]...)
			binary.BigEndian.PutUint64(u64[:], v.Version)
			buf = append(buf, u64[:]...)
			var vflags byte
			if v.Tombstone {
				vflags |= 1 << 0
			}
			buf = append(buf, vflags)
			binary.BigEndian.PutUint32(u32[:], uint32(len(v.Value)))
			buf = append(buf, u32[:]...)
			buf = append(buf, v.Value...)
		}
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
		if se.Result.Compacted {
			flags |= 1 << 3
		}
		if se.Result.Txn != nil {
			flags |= 1 << 4
		}
		buf = append(buf, flags)
		binary.BigEndian.PutUint64(u64[:], se.Result.Revision)
		buf = append(buf, u64[:]...)
		binary.BigEndian.PutUint64(u64[:], se.Result.CompactedRev)
		buf = append(buf, u64[:]...)
		binary.BigEndian.PutUint32(u32[:], uint32(len(se.Result.CurrentValue)))
		buf = append(buf, u32[:]...)
		buf = append(buf, se.Result.CurrentValue...)
		if se.Result.Txn != nil {
			buf = encodeTxnResult(buf, se.Result.Txn)
		}
	}

	return buf, nil
}

// Restore atomically replaces the store's MVCC keyspace and session dedup table
// from a QKV2 snapshot or transparently migrates a legacy QKV1 snapshot.
func (s *Store) Restore(raw []byte) error {
	if len(raw) < 8 {
		return fmt.Errorf("%w: too short", ErrBadSnapshot)
	}
	magic := [4]byte{raw[0], raw[1], raw[2], raw[3]}
	switch magic {
	case snapMagicV3:
		return s.restoreV2OrV3(raw, true)
	case snapMagicV2:
		return s.restoreV2OrV3(raw, false)
	case snapMagicV1:
		return s.restoreV1(raw)
	default:
		return fmt.Errorf("%w: bad magic", ErrBadSnapshot)
	}
}

func (s *Store) restoreV2OrV3(raw []byte, isV3 bool) error {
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

	newRev, err := readU64()
	if err != nil {
		return err
	}
	newCompactedRev, err := readU64()
	if err != nil {
		return err
	}
	if newCompactedRev > newRev {
		return fmt.Errorf("%w: compactedRev %d > rev %d", ErrBadSnapshot, newCompactedRev, newRev)
	}

	numKeys, err := readU32()
	if err != nil {
		return err
	}
	newHistory := make(map[string]*keyHistory, numKeys)
	newLive := 0
	for range numKeys {
		kb, err := readBytes()
		if err != nil {
			return err
		}
		numVers, err := readU32()
		if err != nil {
			return err
		}
		if numVers == 0 {
			return fmt.Errorf("%w: empty version history for key", ErrBadSnapshot)
		}
		vers := make([]KeyVersion, numVers)
		var prevMod uint64
		for i := range numVers {
			cRev, err := readU64()
			if err != nil {
				return err
			}
			mRev, err := readU64()
			if err != nil {
				return err
			}
			ver, err := readU64()
			if err != nil {
				return err
			}
			if off+1 > len(raw) {
				return fmt.Errorf("%w: truncated version flags", ErrBadSnapshot)
			}
			vflags := raw[off]
			off++
			val, err := readBytes()
			if err != nil {
				return err
			}
			tombstone := vflags&(1<<0) != 0
			if !tombstone && val == nil {
				val = []byte{}
			}
			if i > 0 && mRev <= prevMod {
				return fmt.Errorf("%w: non-monotonic ModRev (%d <= %d)", ErrBadSnapshot, mRev, prevMod)
			}
			if mRev > newRev {
				return fmt.Errorf("%w: ModRev %d > rev %d", ErrBadSnapshot, mRev, newRev)
			}
			prevMod = mRev
			vers[i] = KeyVersion{
				CreateRev: cRev,
				ModRev:    mRev,
				Version:   ver,
				Value:     val,
				Tombstone: tombstone,
			}
		}
		if !vers[len(vers)-1].Tombstone {
			newLive++
		}
		newHistory[string(kb)] = &keyHistory{versions: vers}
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
		resRev, err := readU64()
		if err != nil {
			return err
		}
		resCompRev, err := readU64()
		if err != nil {
			return err
		}
		curVal, err := readBytes()
		if err != nil {
			return err
		}
		var txnRes *TxnResult
		if isV3 && flags&(1<<4) != 0 {
			txnRes, off, err = decodeTxnResult(raw, off)
			if err != nil {
				return err
			}
		}
		newSess[cid] = sessionEntry{
			LastSeq: seq,
			Result: Result{
				Swapped:       flags&(1<<0) != 0,
				Deleted:       flags&(1<<1) != 0,
				CurrentExists: flags&(1<<2) != 0,
				Compacted:     flags&(1<<3) != 0,
				Revision:      resRev,
				CompactedRev:  resCompRev,
				CurrentValue:  curVal,
				Txn:           txnRes,
			},
		}
	}
	if off != len(raw) {
		return fmt.Errorf("%w: trailing bytes", ErrBadSnapshot)
	}

	s.mu.Lock()
	s.rev = newRev
	s.compactedRev = newCompactedRev
	s.liveCount = newLive
	s.history = newHistory
	s.sessions = newSess
	s.mu.Unlock()
	return nil
}

// restoreV1 migrates a legacy QKV1 flat snapshot into the MVCC keyspace.
// If the snapshot contains keys, they are placed at revision 1 (CreateRev=1,
// ModRev=1, Version=1) with compactedRev=0; an empty QKV1 snapshot restores at
// revision 0.
func (s *Store) restoreV1(raw []byte) error {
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
	var newRev uint64
	if numKeys > 0 {
		newRev = 1
	}
	newHistory := make(map[string]*keyHistory, numKeys)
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
		newHistory[string(kb)] = &keyHistory{
			versions: []KeyVersion{{
				CreateRev: 1,
				ModRev:    1,
				Version:   1,
				Value:     vb,
			}},
		}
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
	s.rev = newRev
	s.compactedRev = 0
	s.liveCount = len(newHistory)
	s.history = newHistory
	s.sessions = newSess
	s.mu.Unlock()
	return nil
}
