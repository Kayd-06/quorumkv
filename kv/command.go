package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// OpType identifies a mutating KV command replicated through Raft.
type OpType uint8

const (
	OpPut    OpType = 1
	OpDelete OpType = 2
	OpCAS    OpType = 3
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
}

// Result is the deterministic outcome of applying a Command.
type Result struct {
	Swapped       bool
	Deleted       bool
	CurrentExists bool
	CurrentValue  []byte
	Duplicate     bool
	Stale         bool
}

// Clone returns a deep copy of Result.
func (r Result) Clone() Result {
	cp := r
	if r.CurrentValue != nil {
		cp.CurrentValue = make([]byte, len(r.CurrentValue))
		copy(cp.CurrentValue, r.CurrentValue)
	}
	return cp
}

// Item is a key-value pair returned by Scan.
type Item struct {
	Key   string
	Value []byte
}

var ErrInvalidCommand = errors.New("kv: invalid encoded command")

// EncodeCommand serializes cmd into a compact deterministic binary format.
func EncodeCommand(cmd Command) []byte {
	keyLen := len(cmd.Key)
	valLen := len(cmd.Value)
	expLen := len(cmd.ExpectedValue)
	// [1B op][8B clientID][8B seqNum][1B expectedExists][4B keyLen][key][4B valLen][val][4B expLen][exp]
	buf := make([]byte, 1+8+8+1+4+keyLen+4+valLen+4+expLen)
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
	return buf
}

// DecodeCommand deserializes a binary Command produced by EncodeCommand.
func DecodeCommand(buf []byte) (Command, error) {
	if len(buf) < 18+12 {
		return Command{}, fmt.Errorf("%w: too short (%d bytes)", ErrInvalidCommand, len(buf))
	}
	var cmd Command
	cmd.Op = OpType(buf[0])
	if cmd.Op < OpPut || cmd.Op > OpCAS {
		return Command{}, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, cmd.Op)
	}
	cmd.ClientID = binary.BigEndian.Uint64(buf[1:9])
	cmd.SeqNum = binary.BigEndian.Uint64(buf[9:17])
	cmd.ExpectedExists = buf[17] != 0

	off := 18
	readBytes := func() ([]byte, error) {
		if off+4 > len(buf) {
			return nil, fmt.Errorf("%w: truncated length", ErrInvalidCommand)
		}
		n := int(binary.BigEndian.Uint32(buf[off : off+4]))
		off += 4
		if n < 0 || off+n > len(buf) {
			return nil, fmt.Errorf("%w: truncated field", ErrInvalidCommand)
		}
		var out []byte
		if n > 0 {
			out = make([]byte, n)
			copy(out, buf[off:off+n])
		}
		off += n
		return out, nil
	}

	kb, err := readBytes()
	if err != nil {
		return Command{}, err
	}
	cmd.Key = string(kb)
	cmd.Value, err = readBytes()
	if err != nil {
		return Command{}, err
	}
	cmd.ExpectedValue, err = readBytes()
	if err != nil {
		return Command{}, err
	}
	if off != len(buf) {
		return Command{}, fmt.Errorf("%w: trailing bytes", ErrInvalidCommand)
	}
	return cmd, nil
}
