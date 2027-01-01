package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Kayd-06/quorumkv/raft"
)

var (
	snapMagicV1 = [4]byte{'Q', 'S', 'N', '1'}
	snapMagicV2 = [4]byte{'Q', 'S', 'N', '2'}
)

const snapHeaderSize = 8 // 4B magic + 4B CRC32C

func encodeSnapshot(snap raft.Snapshot) []byte {
	voters := snap.Metadata.ConfState.Voters
	learners := snap.Metadata.ConfState.Learners

	// Deterministic sorted address entries.
	type addrKV struct {
		id   raft.NodeID
		addr string
	}
	var addrs []addrKV
	if len(snap.Metadata.ConfState.Addresses) > 0 {
		addrs = make([]addrKV, 0, len(snap.Metadata.ConfState.Addresses))
		for id, a := range snap.Metadata.ConfState.Addresses {
			addrs = append(addrs, addrKV{id: id, addr: a})
		}
		slices.SortFunc(addrs, func(a, b addrKV) int {
			if a.id < b.id {
				return -1
			}
			if a.id > b.id {
				return 1
			}
			return 0
		})
	}

	addrBytes := 0
	for _, a := range addrs {
		addrBytes += 8 + 4 + len(a.addr)
	}

	bodyLen := 8 + 8 + 4 + len(voters)*8 + 4 + len(learners)*8 + 4 + addrBytes + 4 + len(snap.Data)
	buf := make([]byte, snapHeaderSize+bodyLen)
	copy(buf[0:4], snapMagicV2[:])

	body := buf[snapHeaderSize:]
	binary.BigEndian.PutUint64(body[0:8], snap.Metadata.Index)
	binary.BigEndian.PutUint64(body[8:16], snap.Metadata.Term)

	off := 16
	binary.BigEndian.PutUint32(body[off:off+4], uint32(len(voters)))
	off += 4
	for _, v := range voters {
		binary.BigEndian.PutUint64(body[off:off+8], uint64(v))
		off += 8
	}

	binary.BigEndian.PutUint32(body[off:off+4], uint32(len(learners)))
	off += 4
	for _, l := range learners {
		binary.BigEndian.PutUint64(body[off:off+8], uint64(l))
		off += 8
	}

	binary.BigEndian.PutUint32(body[off:off+4], uint32(len(addrs)))
	off += 4
	for _, a := range addrs {
		binary.BigEndian.PutUint64(body[off:off+8], uint64(a.id))
		off += 8
		binary.BigEndian.PutUint32(body[off:off+4], uint32(len(a.addr)))
		off += 4
		copy(body[off:off+len(a.addr)], a.addr)
		off += len(a.addr)
	}

	binary.BigEndian.PutUint32(body[off:off+4], uint32(len(snap.Data)))
	off += 4
	copy(body[off:], snap.Data)

	binary.BigEndian.PutUint32(buf[4:8], crc32.Checksum(body, crc32cTable))
	return buf
}

func decodeSnapshot(buf []byte) (raft.Snapshot, error) {
	if len(buf) < snapHeaderSize+24 {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot too short (%d bytes)", ErrCorrupted, len(buf))
	}
	isV1 := buf[0] == snapMagicV1[0] && buf[1] == snapMagicV1[1] && buf[2] == snapMagicV1[2] && buf[3] == snapMagicV1[3]
	isV2 := buf[0] == snapMagicV2[0] && buf[1] == snapMagicV2[1] && buf[2] == snapMagicV2[2] && buf[3] == snapMagicV2[3]
	if !isV1 && !isV2 {
		return raft.Snapshot{}, fmt.Errorf("%w: invalid snapshot magic", ErrCorrupted)
	}
	wantCRC := binary.BigEndian.Uint32(buf[4:8])
	body := buf[snapHeaderSize:]
	gotCRC := crc32.Checksum(body, crc32cTable)
	if gotCRC != wantCRC {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot crc32c mismatch (got %#08x, want %#08x)", ErrCorrupted, gotCRC, wantCRC)
	}

	idx := binary.BigEndian.Uint64(body[0:8])
	term := binary.BigEndian.Uint64(body[8:16])
	numVoters := binary.BigEndian.Uint32(body[16:20])
	off := uint64(20)
	if off+uint64(numVoters)*8+4 > uint64(len(body)) {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot voter count out of bounds", ErrCorrupted)
	}
	var voters []raft.NodeID
	if numVoters > 0 {
		voters = make([]raft.NodeID, numVoters)
		for i := range numVoters {
			voters[i] = raft.NodeID(binary.BigEndian.Uint64(body[off : off+8]))
			off += 8
		}
	}

	var learners []raft.NodeID
	var addrs map[raft.NodeID]string
	if isV2 {
		if off+4 > uint64(len(body)) {
			return raft.Snapshot{}, fmt.Errorf("%w: snapshot truncated at learners", ErrCorrupted)
		}
		numLearners := binary.BigEndian.Uint32(body[off : off+4])
		off += 4
		if off+uint64(numLearners)*8+4 > uint64(len(body)) {
			return raft.Snapshot{}, fmt.Errorf("%w: snapshot learner count out of bounds", ErrCorrupted)
		}
		if numLearners > 0 {
			learners = make([]raft.NodeID, numLearners)
			for i := range numLearners {
				learners[i] = raft.NodeID(binary.BigEndian.Uint64(body[off : off+8]))
				off += 8
			}
		}

		numAddrs := binary.BigEndian.Uint32(body[off : off+4])
		off += 4
		if numAddrs > 0 {
			addrs = make(map[raft.NodeID]string, numAddrs)
			for range numAddrs {
				if off+12 > uint64(len(body)) {
					return raft.Snapshot{}, fmt.Errorf("%w: snapshot truncated at addr header", ErrCorrupted)
				}
				nid := raft.NodeID(binary.BigEndian.Uint64(body[off : off+8]))
				off += 8
				alen := binary.BigEndian.Uint32(body[off : off+4])
				off += 4
				if off+uint64(alen) > uint64(len(body)) {
					return raft.Snapshot{}, fmt.Errorf("%w: snapshot addr length out of bounds", ErrCorrupted)
				}
				addrs[nid] = string(body[off : off+uint64(alen)])
				off += uint64(alen)
			}
		}
	}

	if off+4 > uint64(len(body)) {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot truncated at data length", ErrCorrupted)
	}
	dataLen := binary.BigEndian.Uint32(body[off : off+4])
	off += 4
	if off+uint64(dataLen) != uint64(len(body)) {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot data length mismatch", ErrCorrupted)
	}
	var data []byte
	if dataLen > 0 {
		data = make([]byte, dataLen)
		copy(data, body[off:])
	}

	return raft.Snapshot{
		Metadata: raft.SnapshotMetadata{
			Index: idx,
			Term:  term,
			ConfState: raft.ConfState{
				Voters:    voters,
				Learners:  learners,
				Addresses: addrs,
			},
		},
		Data: data,
	}, nil
}

// writeSnapshotAtomic durably writes snap using the standard crash-safe
// sequence: write temp file -> fsync temp file -> close -> atomic rename ->
// fsync parent directory. Older snapshot files are removed after the new one
// is durable.
func writeSnapshotAtomic(snapDir string, snap raft.Snapshot, sync bool) error {
	baseName := fmt.Sprintf("%016d-%016d.snap", snap.Metadata.Term, snap.Metadata.Index)
	finalPath := filepath.Join(snapDir, baseName)
	tmpPath := finalPath + ".tmp"

	data := encodeSnapshot(snap)
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("wal: create temp snapshot: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal: write temp snapshot: %w", err)
	}
	if sync {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return fmt.Errorf("wal: fsync temp snapshot: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal: close temp snapshot: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal: rename snapshot: %w", err)
	}
	if sync {
		if err := syncDir(snapDir); err != nil {
			return fmt.Errorf("wal: fsync snapshot dir: %w", err)
		}
	}

	// Remove superseded snapshot files.
	entries, err := os.ReadDir(snapDir)
	if err == nil {
		for _, de := range entries {
			name := de.Name()
			if strings.HasSuffix(name, ".snap") && name != baseName {
				_ = os.Remove(filepath.Join(snapDir, name))
			}
		}
	}
	return nil
}

// loadLatestSnapshot cleans up leftover .tmp files and loads the newest valid
// .snap file by (Index, Term). Returns ErrCorrupted if a .snap file is corrupt.
func loadLatestSnapshot(snapDir string) (raft.Snapshot, error) {
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return raft.Snapshot{}, err
	}
	type snapFile struct {
		name  string
		term  uint64
		index uint64
	}
	var snaps []snapFile
	for _, de := range entries {
		name := de.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(snapDir, name))
			continue
		}
		if !strings.HasSuffix(name, ".snap") {
			continue
		}
		var term, idx uint64
		if _, err := fmt.Sscanf(name, "%016d-%016d.snap", &term, &idx); err != nil {
			return raft.Snapshot{}, fmt.Errorf("%w: unexpected snapshot filename %q", ErrCorrupted, name)
		}
		snaps = append(snaps, snapFile{name: name, term: term, index: idx})
	}
	if len(snaps) == 0 {
		return raft.Snapshot{}, nil
	}
	slices.SortFunc(snaps, func(a, b snapFile) int {
		if a.index != b.index {
			if a.index > b.index {
				return -1
			}
			return 1
		}
		if a.term > b.term {
			return -1
		}
		if a.term < b.term {
			return 1
		}
		return 0
	})

	raw, err := os.ReadFile(filepath.Join(snapDir, snaps[0].name))
	if err != nil {
		return raft.Snapshot{}, err
	}
	return decodeSnapshot(raw)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	closeErr := d.Close()
	if err != nil {
		return err
	}
	return closeErr
}
