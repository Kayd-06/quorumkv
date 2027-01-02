package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// OpType identifies a mutating KV command replicated through Raft.
type OpType uint8

const (
	OpPut     OpType = 1
	OpDelete  OpType = 2
	OpCAS     OpType = 3
	OpCompact OpType = 4
	OpTxn     OpType = 5
)

// Command is a deterministic state-machine mutation replicated in the Raft log.
type Command struct {
	Op             OpType
	ClientID       uint64
	SeqNum         uint64
	Key            string
	Value          []byte
	ExpectedExists bool
	ExpectedValue  []byte
	CompactRev     uint64
	Txn            *Txn
}

// Result is the deterministic outcome of applying a Command.
type Result struct {
	Swapped       bool
	Deleted       bool
	CurrentExists bool
	CurrentValue  []byte
	Duplicate     bool
	Stale         bool
	Revision      uint64
	Compacted     bool
	CompactedRev  uint64
	Txn           *TxnResult
}

// Clone returns a deep copy of Result.
func (r Result) Clone() Result {
	cp := r
	if r.CurrentValue != nil {
		cp.CurrentValue = make([]byte, len(r.CurrentValue))
		copy(cp.CurrentValue, r.CurrentValue)
	}
	if r.Txn != nil {
		cp.Txn = r.Txn.Clone()
	}
	return cp
}

// KeyVersion represents a single revision of a key in the MVCC keyspace.
type KeyVersion struct {
	CreateRev uint64
	ModRev    uint64
	Version   uint64
	Value     []byte
	Tombstone bool
}

// Clone returns a deep copy of KeyVersion.
func (kv KeyVersion) Clone() KeyVersion {
	cp := kv
	if kv.Value != nil {
		cp.Value = make([]byte, len(kv.Value))
		copy(cp.Value, kv.Value)
	}
	return cp
}

// Item is a key-value pair returned by Scan and ScanAt.
type Item struct {
	Key       string
	Value     []byte
	CreateRev uint64
	ModRev    uint64
	Version   uint64
}

var ErrInvalidCommand = errors.New("kv: invalid encoded command")

// EncodeCommand serializes cmd into a compact deterministic binary format.
// For OpPut, OpDelete, and OpCAS the wire format is unchanged:
//
//	[1B op][8B clientID][8B seqNum][1B expectedExists][4B keyLen][key][4B valLen][val][4B expLen][exp]
//
// For OpCompact an 8-byte big-endian CompactRev follows the header fields.
func EncodeCommand(cmd Command) []byte {
	keyLen := len(cmd.Key)
	valLen := len(cmd.Value)
	expLen := len(cmd.ExpectedValue)
	extra := 0
	if cmd.Op == OpCompact {
		extra = 8
	}
	buf := make([]byte, 1+8+8+1+4+keyLen+4+valLen+4+expLen+extra)
	buf[0] = byte(cmd.Op)
	binary.BigEndian.PutUint64(buf[1:9], cmd.ClientID)
	binary.BigEndian.PutUint64(buf[9:17], cmd.SeqNum)
	if cmd.ExpectedExists {
		buf[17] = 1
	}
	off := 18
	binary.BigEndian.PutUint32(buf[off:off+4], uint32(keyLen))
	off += 4
	copy(buf[off:off+keyLen], cmd.Key)
	off += keyLen
	binary.BigEndian.PutUint32(buf[off:off+4], uint32(valLen))
	off += 4
	copy(buf[off:off+valLen], cmd.Value)
	off += valLen
	binary.BigEndian.PutUint32(buf[off:off+4], uint32(expLen))
	off += 4
	copy(buf[off:off+expLen], cmd.ExpectedValue)
	off += expLen
	if cmd.Op == OpCompact {
		binary.BigEndian.PutUint64(buf[off:off+8], cmd.CompactRev)
	} else if cmd.Op == OpTxn {
		buf = encodeTxn(buf, cmd.Txn)
	}
	return buf
}

// DecodeCommand deserializes a binary Command produced by EncodeCommand.
func DecodeCommand(buf []byte) (Command, error) {
	if len(buf) < 18+12 {
		return Command{}, fmt.Errorf("%w: buffer too short (%d)", ErrInvalidCommand, len(buf))
	}
	cmd := Command{
		Op:             OpType(buf[0]),
		ClientID:       binary.BigEndian.Uint64(buf[1:9]),
		SeqNum:         binary.BigEndian.Uint64(buf[9:17]),
		ExpectedExists: buf[17] != 0,
	}
	if cmd.Op != OpPut && cmd.Op != OpDelete && cmd.Op != OpCAS && cmd.Op != OpCompact && cmd.Op != OpTxn {
		return Command{}, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, cmd.Op)
	}
	off := 18

	readBytes := func() ([]byte, error) {
		if off+4 > len(buf) {
			return nil, fmt.Errorf("%w: truncated length", ErrInvalidCommand)
		}
		n := int(binary.BigEndian.Uint32(buf[off : off+4]))
		off += 4
		if n < 0 || off+n > len(buf) {
			return nil, fmt.Errorf("%w: truncated payload", ErrInvalidCommand)
		}
		var out []byte
		if n > 0 {
			out = make([]byte, n)
			copy(out, buf[off:off+n])
		}
		off += n
		return out, nil
	}

	keyBytes, err := readBytes()
	if err != nil {
		return Command{}, err
	}
	cmd.Key = string(keyBytes)

	cmd.Value, err = readBytes()
	if err != nil {
		return Command{}, err
	}
	cmd.ExpectedValue, err = readBytes()
	if err != nil {
		return Command{}, err
	}
	if cmd.Op == OpCompact {
		if off+8 > len(buf) {
			return Command{}, fmt.Errorf("%w: truncated compact rev", ErrInvalidCommand)
		}
		cmd.CompactRev = binary.BigEndian.Uint64(buf[off : off+8])
		off += 8
	} else if cmd.Op == OpTxn {
		var err error
		cmd.Txn, off, err = decodeTxn(buf, off)
		if err != nil {
			return Command{}, err
		}
	}
	if off != len(buf) {
		return Command{}, fmt.Errorf("%w: trailing bytes (%d)", ErrInvalidCommand, len(buf)-off)
	}
	return cmd, nil
}
