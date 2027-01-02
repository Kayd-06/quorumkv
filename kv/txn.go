package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// CompareTarget selects which field of a key's current KeyVersion a Compare
// predicate inspects.
type CompareTarget uint8

const (
	CompareVersion   CompareTarget = 1
	CompareCreateRev CompareTarget = 2
	CompareModRev    CompareTarget = 3
	CompareValue     CompareTarget = 4
	CompareExists    CompareTarget = 5
)

// CompareOp is the relational operator used by a Compare predicate.
type CompareOp uint8

const (
	CompareEqual    CompareOp = 1
	CompareNotEqual CompareOp = 2
	CompareLess     CompareOp = 3
	CompareGreater  CompareOp = 4
)

// Compare is a single predicate evaluated against a key's state at the
// transaction's entry revision.
//
// Semantics for absent (non-existent or tombstoned) keys:
//   - CompareVersion / CompareCreateRev / CompareModRev treat the key's value as 0.
//   - CompareExists treats existence as false.
//   - CompareValue treats an absent key as never equal/less/greater than any
//     BytesValue, and only matching CompareNotEqual.
type Compare struct {
	Key        string
	Target     CompareTarget
	Op         CompareOp
	IntValue   uint64
	BytesValue []byte
	Exists     bool
}

// TxnOpType identifies an operation inside a transaction's Then or Else branch.
//
// Nested transactions are intentionally not supported: flat Compare/Then/Else
// transactions cover multi-key atomic conditional writes and batch reads with
// bounded single-pass O(N) execution, a single global revision increment, and
// recursion-free deterministic wire/snapshot encoding.
type TxnOpType uint8

const (
	TxnOpGet    TxnOpType = 1
	TxnOpRange  TxnOpType = 2
	TxnOpPut    TxnOpType = 3
	TxnOpDelete TxnOpType = 4
)

// TxnOp is one operation in a transaction's Then or Else branch.
type TxnOp struct {
	Type     TxnOpType
	Key      string
	Value    []byte
	Prefix   string
	StartKey string
	EndKey   string
	Limit    int
}

// Txn is an atomic etcd-style conditional transaction replicated as a single
// OpTxn Raft entry. All Compare predicates are evaluated against the current
// keyspace revision; if all hold, Then executes, otherwise Else executes.
// All mutations in the chosen branch share at most one global revision bump.
type Txn struct {
	Compare []Compare
	Then    []TxnOp
	Else    []TxnOp
}

// TxnOpResult is the deterministic outcome of executing a single TxnOp.
type TxnOpResult struct {
	Type    TxnOpType
	Found   bool
	Key     string
	Version KeyVersion
	Items   []Item
	Deleted bool
}

// Clone returns a deep copy of TxnOpResult.
func (r TxnOpResult) Clone() TxnOpResult {
	cp := r
	cp.Version = r.Version.Clone()
	if r.Items != nil {
		cp.Items = make([]Item, len(r.Items))
		for i, it := range r.Items {
			cp.Items[i] = Item{
				Key:       it.Key,
				Value:     append([]byte(nil), it.Value...),
				CreateRev: it.CreateRev,
				ModRev:    it.ModRev,
				Version:   it.Version,
			}
		}
	}
	return cp
}

// TxnResult is the deterministic outcome of executing a Txn or ReadTxn.
type TxnResult struct {
	Succeeded bool
	Revision  uint64
	Responses []TxnOpResult
}

// Clone returns a deep copy of TxnResult.
func (r *TxnResult) Clone() *TxnResult {
	if r == nil {
		return nil
	}
	cp := &TxnResult{
		Succeeded: r.Succeeded,
		Revision:  r.Revision,
	}
	if r.Responses != nil {
		cp.Responses = make([]TxnOpResult, len(r.Responses))
		for i, resp := range r.Responses {
			cp.Responses[i] = resp.Clone()
		}
	}
	return cp
}

var ErrReadOnlyTxn = errors.New("kv: write operation not permitted in read-only transaction")

func evalCompareU64(actual, target uint64, op CompareOp) bool {
	switch op {
	case CompareEqual:
		return actual == target
	case CompareNotEqual:
		return actual != target
	case CompareLess:
		return actual < target
	case CompareGreater:
		return actual > target
	default:
		return false
	}
}

func (s *Store) evalCompareLocked(c Compare) bool {
	var exists bool
	var cur KeyVersion
	if h, ok := s.history[c.Key]; ok {
		latest := h.latest()
		if !latest.Tombstone {
			exists = true
			cur = latest
		}
	}

	switch c.Target {
	case CompareVersion:
		var v uint64
		if exists {
			v = cur.Version
		}
		return evalCompareU64(v, c.IntValue, c.Op)
	case CompareCreateRev:
		var v uint64
		if exists {
			v = cur.CreateRev
		}
		return evalCompareU64(v, c.IntValue, c.Op)
	case CompareModRev:
		var v uint64
		if exists {
			v = cur.ModRev
		}
		return evalCompareU64(v, c.IntValue, c.Op)
	case CompareExists:
		switch c.Op {
		case CompareEqual:
			return exists == c.Exists
		case CompareNotEqual:
			return exists != c.Exists
		default:
			return false
		}
	case CompareValue:
		if !exists {
			return c.Op == CompareNotEqual
		}
		cmp := bytes.Compare(cur.Value, c.BytesValue)
		switch c.Op {
		case CompareEqual:
			return cmp == 0
		case CompareNotEqual:
			return cmp != 0
		case CompareLess:
			return cmp < 0
		case CompareGreater:
			return cmp > 0
		default:
			return false
		}
	default:
		return false
	}
}

// putAtRevLocked writes key=val at an explicit revision rev (which is either
// strictly greater than any existing ModRev or equal to the latest ModRev when
// the same key is mutated multiple times within one atomic Txn).
// Caller must hold s.mu.Lock().
func (s *Store) putAtRevLocked(key string, val []byte, rev uint64) []byte {
	cp := make([]byte, len(val))
	copy(cp, val)

	h, ok := s.history[key]
	if !ok {
		s.history[key] = &keyHistory{
			versions: []KeyVersion{{
				CreateRev: rev,
				ModRev:    rev,
				Version:   1,
				Value:     cp,
			}},
		}
		s.liveCount++
		return cp
	}

	lastIdx := len(h.versions) - 1
	prev := h.versions[lastIdx]
	if prev.ModRev == rev {
		// Same-transaction repeated mutation on the same key: update in place
		// so h.versions remains strictly ascending by ModRev.
		if prev.Tombstone {
			h.versions[lastIdx] = KeyVersion{
				CreateRev: rev,
				ModRev:    rev,
				Version:   1,
				Value:     cp,
			}
			s.liveCount++
		} else {
			h.versions[lastIdx] = KeyVersion{
				CreateRev: prev.CreateRev,
				ModRev:    rev,
				Version:   prev.Version + 1,
				Value:     cp,
			}
		}
		return cp
	}

	if prev.Tombstone {
		h.versions = append(h.versions, KeyVersion{
			CreateRev: rev,
			ModRev:    rev,
			Version:   1,
			Value:     cp,
		})
		s.liveCount++
	} else {
		h.versions = append(h.versions, KeyVersion{
			CreateRev: prev.CreateRev,
			ModRev:    rev,
			Version:   prev.Version + 1,
			Value:     cp,
		})
	}
	return cp
}

// deleteAtRevLocked deletes key at revision rev if currently live.
// Returns true if key was live and deleted. Caller must hold s.mu.Lock().
func (s *Store) deleteAtRevLocked(key string, rev uint64) bool {
	h, ok := s.history[key]
	if !ok {
		return false
	}
	lastIdx := len(h.versions) - 1
	if h.versions[lastIdx].Tombstone {
		return false
	}
	if h.versions[lastIdx].ModRev == rev {
		// Key was written earlier in this same transaction; convert to tombstone
		// at rev so ModRev stays strictly ascending.
		h.versions[lastIdx] = KeyVersion{
			ModRev:    rev,
			Tombstone: true,
		}
		s.liveCount--
		return true
	}
	h.versions = append(h.versions, KeyVersion{
		ModRev:    rev,
		Tombstone: true,
	})
	s.liveCount--
	return true
}

// applyTxnLocked executes an atomic Txn under s.mu.Lock().
func (s *Store) applyTxnLocked(txn *Txn) *TxnResult {
	if txn == nil {
		return &TxnResult{Succeeded: true, Revision: s.rev}
	}
	succeeded := true
	for _, c := range txn.Compare {
		if !s.evalCompareLocked(c) {
			succeeded = false
			break
		}
	}

	ops := txn.Then
	if !succeeded {
		ops = txn.Else
	}

	bumped := false
	txnRev := s.rev
	ensureRev := func() uint64 {
		if !bumped {
			s.rev++
			txnRev = s.rev
			bumped = true
		}
		return txnRev
	}

	responses := make([]TxnOpResult, len(ops))
	for i, op := range ops {
		switch op.Type {
		case TxnOpPut:
			r := ensureRev()
			s.putAtRevLocked(op.Key, op.Value, r)
			responses[i] = TxnOpResult{Type: TxnOpPut, Key: op.Key}

		case TxnOpDelete:
			// Only bump revision if key is currently live.
			if h, ok := s.history[op.Key]; ok && !h.latest().Tombstone {
				r := ensureRev()
				s.deleteAtRevLocked(op.Key, r)
				responses[i] = TxnOpResult{Type: TxnOpDelete, Key: op.Key, Deleted: true}
			} else {
				responses[i] = TxnOpResult{Type: TxnOpDelete, Key: op.Key, Deleted: false}
			}

		case TxnOpGet:
			resp := TxnOpResult{Type: TxnOpGet, Key: op.Key}
			if h, ok := s.history[op.Key]; ok {
				if kv, found := h.at(txnRev); found && !kv.Tombstone {
					resp.Found = true
					resp.Version = kv.Clone()
				}
			}
			responses[i] = resp

		case TxnOpRange:
			items := s.scanAtLocked(op.Prefix, op.StartKey, op.EndKey, op.Limit, txnRev)
			responses[i] = TxnOpResult{Type: TxnOpRange, Items: items}
		}
	}

	return &TxnResult{
		Succeeded: succeeded,
		Revision:  s.rev,
		Responses: responses,
	}
}

// ReadTxn executes a batch of read-only operations (TxnOpGet, TxnOpRange)
// atomically under a single read lock at a pinned revision rev (0 = latest).
// Every operation observes the exact same MVCC snapshot (snapshot isolation).
func (s *Store) ReadTxn(rev uint64, ops []TxnOp) (TxnResult, error) {
	for _, op := range ops {
		if op.Type != TxnOpGet && op.Type != TxnOpRange {
			return TxnResult{}, fmt.Errorf("%w: op type %d", ErrReadOnlyTxn, op.Type)
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	target := rev
	if target == 0 {
		target = s.rev
	} else {
		if target > s.rev {
			return TxnResult{}, fmt.Errorf("%w: %d > %d", ErrFutureRevision, target, s.rev)
		}
		if target < s.compactedRev {
			return TxnResult{}, fmt.Errorf("%w: %d < %d", ErrCompacted, target, s.compactedRev)
		}
	}

	responses := make([]TxnOpResult, len(ops))
	for i, op := range ops {
		switch op.Type {
		case TxnOpGet:
			resp := TxnOpResult{Type: TxnOpGet, Key: op.Key}
			if h, ok := s.history[op.Key]; ok {
				if kv, found := h.at(target); found && !kv.Tombstone {
					resp.Found = true
					resp.Version = kv.Clone()
				}
			}
			responses[i] = resp
		case TxnOpRange:
			items := s.scanAtLocked(op.Prefix, op.StartKey, op.EndKey, op.Limit, target)
			responses[i] = TxnOpResult{Type: TxnOpRange, Items: items}
		}
	}

	return TxnResult{
		Succeeded: true,
		Revision:  target,
		Responses: responses,
	}, nil
}

// ReadTx is a snapshot-isolated read-only transaction handle pinned to a
// specific MVCC revision. It holds no lock between calls; if MVCC compaction
// later advances past its pinned revision, subsequent reads return ErrCompacted.
type ReadTx struct {
	store *Store
	rev   uint64
}

// BeginRead opens a snapshot-isolated read-only transaction pinned at rev
// (0 = current latest revision). Returns ErrCompacted or ErrFutureRevision if
// rev is out of range.
func (s *Store) BeginRead(rev uint64) (*ReadTx, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	target := rev
	if target == 0 {
		target = s.rev
	} else {
		if target > s.rev {
			return nil, fmt.Errorf("%w: %d > %d", ErrFutureRevision, target, s.rev)
		}
		if target < s.compactedRev {
			return nil, fmt.Errorf("%w: %d < %d", ErrCompacted, target, s.compactedRev)
		}
	}
	return &ReadTx{store: s, rev: target}, nil
}

// Rev returns the revision this ReadTx is pinned to.
func (tx *ReadTx) Rev() uint64 { return tx.rev }

// Get reads key at the ReadTx's pinned revision.
func (tx *ReadTx) Get(key string) (KeyVersion, bool, error) {
	if tx.rev == 0 {
		// Store was at revision 0 when BeginRead(0) was called: keyspace is empty.
		return KeyVersion{}, false, nil
	}
	return tx.store.GetAt(key, tx.rev)
}

// Scan scans keys at the ReadTx's pinned revision.
func (tx *ReadTx) Scan(prefix, startKey, endKey string, limit int) ([]Item, error) {
	if tx.rev == 0 {
		return nil, nil
	}
	items, _, err := tx.store.ScanAt(prefix, startKey, endKey, limit, tx.rev)
	return items, err
}

// --- Binary encoding/decoding helpers for Txn and TxnResult ---

func appendU32(buf []byte, v uint32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return append(buf, b[:]...)
}

func appendU64(buf []byte, v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return append(buf, b[:]...)
}

func appendBytes(buf []byte, data []byte) []byte {
	buf = appendU32(buf, uint32(len(data)))
	return append(buf, data...)
}

func appendString(buf []byte, s string) []byte {
	buf = appendU32(buf, uint32(len(s)))
	return append(buf, s...)
}

func encodeTxn(buf []byte, txn *Txn) []byte {
	if txn == nil {
		buf = appendU32(buf, 0)
		buf = appendU32(buf, 0)
		buf = appendU32(buf, 0)
		return buf
	}
	buf = appendU32(buf, uint32(len(txn.Compare)))
	for _, c := range txn.Compare {
		buf = appendString(buf, c.Key)
		buf = append(buf, byte(c.Target), byte(c.Op))
		buf = appendU64(buf, c.IntValue)
		buf = appendBytes(buf, c.BytesValue)
		if c.Exists {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	}
	encodeOps := func(ops []TxnOp) {
		buf = appendU32(buf, uint32(len(ops)))
		for _, op := range ops {
			buf = append(buf, byte(op.Type))
			buf = appendString(buf, op.Key)
			buf = appendBytes(buf, op.Value)
			buf = appendString(buf, op.Prefix)
			buf = appendString(buf, op.StartKey)
			buf = appendString(buf, op.EndKey)
			buf = appendU32(buf, uint32(op.Limit))
		}
	}
	encodeOps(txn.Then)
	encodeOps(txn.Else)
	return buf
}

func decodeTxn(buf []byte, off int) (*Txn, int, error) {
	readU32 := func() (uint32, error) {
		if off+4 > len(buf) {
			return 0, fmt.Errorf("%w: truncated txn u32", ErrInvalidCommand)
		}
		v := binary.BigEndian.Uint32(buf[off : off+4])
		off += 4
		return v, nil
	}
	readU64 := func() (uint64, error) {
		if off+8 > len(buf) {
			return 0, fmt.Errorf("%w: truncated txn u64", ErrInvalidCommand)
		}
		v := binary.BigEndian.Uint64(buf[off : off+8])
		off += 8
		return v, nil
	}
	readBytes := func() ([]byte, error) {
		n, err := readU32()
		if err != nil {
			return nil, err
		}
		if off+int(n) > len(buf) {
			return nil, fmt.Errorf("%w: truncated txn bytes", ErrInvalidCommand)
		}
		var out []byte
		if n > 0 {
			out = make([]byte, n)
			copy(out, buf[off:off+int(n)])
		}
		off += int(n)
		return out, nil
	}

	numCmp, err := readU32()
	if err != nil {
		return nil, off, err
	}
	cmps := make([]Compare, numCmp)
	for i := range numCmp {
		kb, err := readBytes()
		if err != nil {
			return nil, off, err
		}
		if off+2 > len(buf) {
			return nil, off, fmt.Errorf("%w: truncated compare header", ErrInvalidCommand)
		}
		target := CompareTarget(buf[off])
		op := CompareOp(buf[off+1])
		off += 2
		if target < CompareVersion || target > CompareExists {
			return nil, off, fmt.Errorf("%w: unknown compare target %d", ErrInvalidCommand, target)
		}
		if op < CompareEqual || op > CompareGreater {
			return nil, off, fmt.Errorf("%w: unknown compare op %d", ErrInvalidCommand, op)
		}
		intVal, err := readU64()
		if err != nil {
			return nil, off, err
		}
		bytesVal, err := readBytes()
		if err != nil {
			return nil, off, err
		}
		if off+1 > len(buf) {
			return nil, off, fmt.Errorf("%w: truncated compare exists", ErrInvalidCommand)
		}
		exists := buf[off] != 0
		off++
		cmps[i] = Compare{
			Key:        string(kb),
			Target:     target,
			Op:         op,
			IntValue:   intVal,
			BytesValue: bytesVal,
			Exists:     exists,
		}
	}

	decodeOps := func() ([]TxnOp, error) {
		n, err := readU32()
		if err != nil {
			return nil, err
		}
		ops := make([]TxnOp, n)
		for i := range n {
			if off+1 > len(buf) {
				return nil, fmt.Errorf("%w: truncated txn op type", ErrInvalidCommand)
			}
			typ := TxnOpType(buf[off])
			off++
			if typ < TxnOpGet || typ > TxnOpDelete {
				return nil, fmt.Errorf("%w: unknown txn op type %d", ErrInvalidCommand, typ)
			}
			kb, err := readBytes()
			if err != nil {
				return nil, err
			}
			vb, err := readBytes()
			if err != nil {
				return nil, err
			}
			pb, err := readBytes()
			if err != nil {
				return nil, err
			}
			sb, err := readBytes()
			if err != nil {
				return nil, err
			}
			eb, err := readBytes()
			if err != nil {
				return nil, err
			}
			lim, err := readU32()
			if err != nil {
				return nil, err
			}
			ops[i] = TxnOp{
				Type:     typ,
				Key:      string(kb),
				Value:    vb,
				Prefix:   string(pb),
				StartKey: string(sb),
				EndKey:   string(eb),
				Limit:    int(lim),
			}
		}
		return ops, nil
	}

	thenOps, err := decodeOps()
	if err != nil {
		return nil, off, err
	}
	elseOps, err := decodeOps()
	if err != nil {
		return nil, off, err
	}
	return &Txn{Compare: cmps, Then: thenOps, Else: elseOps}, off, nil
}

func encodeTxnResult(buf []byte, tr *TxnResult) []byte {
	if tr.Succeeded {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = appendU64(buf, tr.Revision)
	buf = appendU32(buf, uint32(len(tr.Responses)))
	for _, resp := range tr.Responses {
		buf = append(buf, byte(resp.Type))
		var rflags byte
		if resp.Found {
			rflags |= 1 << 0
		}
		if resp.Deleted {
			rflags |= 1 << 1
		}
		if resp.Version.Tombstone {
			rflags |= 1 << 2
		}
		buf = append(buf, rflags)
		buf = appendString(buf, resp.Key)
		buf = appendU64(buf, resp.Version.CreateRev)
		buf = appendU64(buf, resp.Version.ModRev)
		buf = appendU64(buf, resp.Version.Version)
		buf = appendBytes(buf, resp.Version.Value)
		buf = appendU32(buf, uint32(len(resp.Items)))
		for _, it := range resp.Items {
			buf = appendString(buf, it.Key)
			buf = appendBytes(buf, it.Value)
			buf = appendU64(buf, it.CreateRev)
			buf = appendU64(buf, it.ModRev)
			buf = appendU64(buf, it.Version)
		}
	}
	return buf
}

func decodeTxnResult(raw []byte, off int) (*TxnResult, int, error) {
	readU32 := func() (uint32, error) {
		if off+4 > len(raw) {
			return 0, fmt.Errorf("%w: truncated txn result u32", ErrBadSnapshot)
		}
		v := binary.BigEndian.Uint32(raw[off : off+4])
		off += 4
		return v, nil
	}
	readU64 := func() (uint64, error) {
		if off+8 > len(raw) {
			return 0, fmt.Errorf("%w: truncated txn result u64", ErrBadSnapshot)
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
			return nil, fmt.Errorf("%w: truncated txn result bytes", ErrBadSnapshot)
		}
		var out []byte
		if n > 0 {
			out = make([]byte, n)
			copy(out, raw[off:off+int(n)])
		}
		off += int(n)
		return out, nil
	}

	if off+1 > len(raw) {
		return nil, off, fmt.Errorf("%w: truncated txn result succeeded", ErrBadSnapshot)
	}
	succeeded := raw[off] != 0
	off++
	rev, err := readU64()
	if err != nil {
		return nil, off, err
	}
	numResp, err := readU32()
	if err != nil {
		return nil, off, err
	}
	responses := make([]TxnOpResult, numResp)
	for i := range numResp {
		if off+2 > len(raw) {
			return nil, off, fmt.Errorf("%w: truncated txn op result header", ErrBadSnapshot)
		}
		typ := TxnOpType(raw[off])
		rflags := raw[off+1]
		off += 2
		kb, err := readBytes()
		if err != nil {
			return nil, off, err
		}
		cRev, err := readU64()
		if err != nil {
			return nil, off, err
		}
		mRev, err := readU64()
		if err != nil {
			return nil, off, err
		}
		ver, err := readU64()
		if err != nil {
			return nil, off, err
		}
		vb, err := readBytes()
		if err != nil {
			return nil, off, err
		}
		numItems, err := readU32()
		if err != nil {
			return nil, off, err
		}
		var items []Item
		if numItems > 0 {
			items = make([]Item, numItems)
			for j := range numItems {
				ik, err := readBytes()
				if err != nil {
					return nil, off, err
				}
				iv, err := readBytes()
				if err != nil {
					return nil, off, err
				}
				if iv == nil {
					iv = []byte{}
				}
				icr, err := readU64()
				if err != nil {
					return nil, off, err
				}
				imr, err := readU64()
				if err != nil {
					return nil, off, err
				}
				iver, err := readU64()
				if err != nil {
					return nil, off, err
				}
				items[j] = Item{
					Key:       string(ik),
					Value:     iv,
					CreateRev: icr,
					ModRev:    imr,
					Version:   iver,
				}
			}
		}
		found := rflags&(1<<0) != 0
		if found && vb == nil {
			vb = []byte{}
		}
		responses[i] = TxnOpResult{
			Type:    typ,
			Found:   found,
			Deleted: rflags&(1<<1) != 0,
			Key:     string(kb),
			Version: KeyVersion{
				CreateRev: cRev,
				ModRev:    mRev,
				Version:   ver,
				Value:     vb,
				Tombstone: rflags&(1<<2) != 0,
			},
			Items: items,
		}
	}

	return &TxnResult{
		Succeeded: succeeded,
		Revision:  rev,
		Responses: responses,
	}, off, nil
}
