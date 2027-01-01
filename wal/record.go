package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/Kayd-06/quorumkv/raft"
)

// RecordType identifies the payload kind stored in a WAL frame.
type RecordType uint8

const (
	RecHardState RecordType = 1
	RecEntry     RecordType = 2
	RecCompact   RecordType = 3
)

const (
	// frameHeaderSize is 4 bytes payload length + 4 bytes CRC32C checksum.
	frameHeaderSize = 8
	// maxRecordSize caps a single WAL record at 64 MiB to reject corrupt length
	// fields before allocating memory.
	maxRecordSize = 64 * 1024 * 1024
)

var (
	crc32cTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrCorrupted is returned when a WAL segment or snapshot fails integrity
	// verification (CRC mismatch, invalid framing, or mid-log truncation).
	ErrCorrupted = errors.New("wal: data corrupted")
	// ErrTruncated is returned when a record is cut off at EOF (torn write).
	ErrTruncated = errors.New("wal: record truncated")
)

// Record is a decoded WAL record.
type Record struct {
	Type         RecordType
	HardState    raft.HardState
	Entry        raft.Entry
	CompactIndex uint64
	CompactTerm  uint64
}

// EncodeRecord appends the framed, CRC32C-protected binary representation of
// rec to dst and returns the extended slice.
//
// Frame layout (big-endian):
//
//	[0..4)  uint32  payload length (bytes)
//	[4..8)  uint32  CRC32C(payload)
//	[8..)   []byte  payload: [type:1B][body...]
func EncodeRecord(dst []byte, rec Record) ([]byte, error) {
	var payloadLen int
	switch rec.Type {
	case RecHardState:
		payloadLen = 1 + 24
	case RecEntry:
		payloadLen = 1 + 8 + 8 + 1 + 4 + len(rec.Entry.Data)
	case RecCompact:
		payloadLen = 1 + 16
	default:
		return nil, fmt.Errorf("wal: unknown record type %d", rec.Type)
	}
	if payloadLen > maxRecordSize {
		return nil, fmt.Errorf("wal: record size %d exceeds max %d", payloadLen, maxRecordSize)
	}

	start := len(dst)
	dst = append(dst, make([]byte, frameHeaderSize+payloadLen)...)
	payload := dst[start+frameHeaderSize:]
	payload[0] = byte(rec.Type)

	switch rec.Type {
	case RecHardState:
		binary.BigEndian.PutUint64(payload[1:9], rec.HardState.Term)
		binary.BigEndian.PutUint64(payload[9:17], uint64(rec.HardState.Vote))
		binary.BigEndian.PutUint64(payload[17:25], rec.HardState.Commit)
	case RecEntry:
		binary.BigEndian.PutUint64(payload[1:9], rec.Entry.Term)
		binary.BigEndian.PutUint64(payload[9:17], rec.Entry.Index)
		payload[17] = byte(rec.Entry.Type)
		binary.BigEndian.PutUint32(payload[18:22], uint32(len(rec.Entry.Data)))
		copy(payload[22:], rec.Entry.Data)
	case RecCompact:
		binary.BigEndian.PutUint64(payload[1:9], rec.CompactIndex)
		binary.BigEndian.PutUint64(payload[9:17], rec.CompactTerm)
	}

	binary.BigEndian.PutUint32(dst[start:start+4], uint32(payloadLen))
	binary.BigEndian.PutUint32(dst[start+4:start+8], crc32.Checksum(payload, crc32cTable))
	return dst, nil
}

// DecodeRecord decodes a single framed record from buf, returning the Record,
// total bytes consumed, or ErrTruncated / ErrCorrupted.
func DecodeRecord(buf []byte) (Record, int, error) {
	if len(buf) == 0 {
		return Record{}, 0, io.EOF
	}
	if len(buf) < frameHeaderSize {
		return Record{}, 0, ErrTruncated
	}
	payloadLen := binary.BigEndian.Uint32(buf[0:4])
	wantCRC := binary.BigEndian.Uint32(buf[4:8])
	if payloadLen == 0 || payloadLen > maxRecordSize {
		return Record{}, 0, fmt.Errorf("%w: invalid payload length %d", ErrCorrupted, payloadLen)
	}
	total := frameHeaderSize + int(payloadLen)
	if len(buf) < total {
		return Record{}, 0, ErrTruncated
	}
	payload := buf[frameHeaderSize:total]
	gotCRC := crc32.Checksum(payload, crc32cTable)
	if gotCRC != wantCRC {
		return Record{}, 0, fmt.Errorf("%w: crc32c mismatch (got %#08x, want %#08x)", ErrCorrupted, gotCRC, wantCRC)
	}
	rec, err := decodePayload(payload)
	if err != nil {
		return Record{}, 0, err
	}
	return rec, total, nil
}

// ReadNextRecord reads and validates the next framed record from r.
// Returns io.EOF at a clean boundary, ErrTruncated if EOF occurs mid-record,
// or ErrCorrupted if CRC or payload structure is invalid.
func ReadNextRecord(r io.Reader) (Record, int, error) {
	var hdr [frameHeaderSize]byte
	n, err := io.ReadFull(r, hdr[:])
	if err == io.EOF {
		return Record{}, 0, io.EOF
	}
	if err == io.ErrUnexpectedEOF {
		return Record{}, n, ErrTruncated
	}
	if err != nil {
		return Record{}, n, err
	}

	payloadLen := binary.BigEndian.Uint32(hdr[0:4])
	wantCRC := binary.BigEndian.Uint32(hdr[4:8])
	if payloadLen == 0 || payloadLen > maxRecordSize {
		return Record{}, frameHeaderSize, fmt.Errorf("%w: invalid payload length %d", ErrCorrupted, payloadLen)
	}

	payload := make([]byte, payloadLen)
	pn, err := io.ReadFull(r, payload)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return Record{}, frameHeaderSize + pn, ErrTruncated
	}
	if err != nil {
		return Record{}, frameHeaderSize + pn, err
	}

	gotCRC := crc32.Checksum(payload, crc32cTable)
	if gotCRC != wantCRC {
		return Record{}, frameHeaderSize + pn, fmt.Errorf("%w: crc32c mismatch (got %#08x, want %#08x)", ErrCorrupted, gotCRC, wantCRC)
	}

	rec, err := decodePayload(payload)
	if err != nil {
		return Record{}, frameHeaderSize + pn, err
	}
	return rec, frameHeaderSize + pn, nil
}

func decodePayload(payload []byte) (Record, error) {
	if len(payload) < 1 {
		return Record{}, fmt.Errorf("%w: empty payload", ErrCorrupted)
	}
	rt := RecordType(payload[0])
	switch rt {
	case RecHardState:
		if len(payload) != 25 {
			return Record{}, fmt.Errorf("%w: bad HardState length %d", ErrCorrupted, len(payload))
		}
		return Record{
			Type: RecHardState,
			HardState: raft.HardState{
				Term:   binary.BigEndian.Uint64(payload[1:9]),
				Vote:   raft.NodeID(binary.BigEndian.Uint64(payload[9:17])),
				Commit: binary.BigEndian.Uint64(payload[17:25]),
			},
		}, nil

	case RecEntry:
		if len(payload) < 22 {
			return Record{}, fmt.Errorf("%w: short Entry payload %d", ErrCorrupted, len(payload))
		}
		dataLen := binary.BigEndian.Uint32(payload[18:22])
		if uint64(len(payload)) != 22+uint64(dataLen) {
			return Record{}, fmt.Errorf("%w: entry data length mismatch (hdr=%d, actual=%d)", ErrCorrupted, dataLen, len(payload)-22)
		}
		var data []byte
		if dataLen > 0 {
			data = make([]byte, dataLen)
			copy(data, payload[22:])
		}
		return Record{
			Type: RecEntry,
			Entry: raft.Entry{
				Term:  binary.BigEndian.Uint64(payload[1:9]),
				Index: binary.BigEndian.Uint64(payload[9:17]),
				Type:  raft.EntryType(payload[17]),
				Data:  data,
			},
		}, nil

	case RecCompact:
		if len(payload) != 17 {
			return Record{}, fmt.Errorf("%w: bad Compact length %d", ErrCorrupted, len(payload))
		}
		return Record{
			Type:         RecCompact,
			CompactIndex: binary.BigEndian.Uint64(payload[1:9]),
			CompactTerm:  binary.BigEndian.Uint64(payload[9:17]),
		}, nil

	default:
		return Record{}, fmt.Errorf("%w: unknown record type %d", ErrCorrupted, rt)
	}
}
