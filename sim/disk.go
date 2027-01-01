package sim

import (
	"sync"

	"github.com/Kayd-06/quorumkv/raft"
)

// SimulatedDisk implements raft.Storage with separate volatile (page cache)
// and durable (fsync'd) states so the simulator can inject "lose unsynced
// writes" crash faults without real filesystem I/O overhead.
type SimulatedDisk struct {
	mu       sync.RWMutex
	durable  *raft.MemoryStorage
	volatile *raft.MemoryStorage
}

// NewSimulatedDisk returns an empty SimulatedDisk.
func NewSimulatedDisk() *SimulatedDisk {
	return &SimulatedDisk{
		durable:  raft.NewMemoryStorage(),
		volatile: raft.NewMemoryStorage(),
	}
}

// Sync atomically flushes all volatile writes to the durable layer.
func (d *SimulatedDisk) Sync() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.durable = d.volatile.Clone()
}

// DropUnsynced simulates power loss / crash before fsync by discarding all
// volatile writes and reverting to the last Sync'd durable state.
func (d *SimulatedDisk) DropUnsynced() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.volatile = d.durable.Clone()
}

// SaveUnsynced writes HardState and entries to the volatile layer only.
func (d *SimulatedDisk) SaveUnsynced(st raft.HardState, entries []raft.Entry) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.volatile.Save(st, entries)
}

// AllEntries returns all non-compacted entries currently in the volatile layer.
func (d *SimulatedDisk) AllEntries() []raft.Entry {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.volatile.AllEntries()
}

// InitialState implements raft.Storage.
func (d *SimulatedDisk) InitialState() (raft.HardState, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.volatile.InitialState()
}

// SetHardState implements raft.Storage.
func (d *SimulatedDisk) SetHardState(st raft.HardState) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.volatile.SetHardState(st); err != nil {
		return err
	}
	return d.durable.SetHardState(st)
}

// Save implements raft.Storage (writes to both volatile and durable layers).
func (d *SimulatedDisk) Save(st raft.HardState, entries []raft.Entry) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.volatile.Save(st, entries); err != nil {
		return err
	}
	return d.durable.Save(st, entries)
}

// Entries implements raft.Storage.
func (d *SimulatedDisk) Entries(lo, hi uint64) ([]raft.Entry, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.volatile.Entries(lo, hi)
}

// Term implements raft.Storage.
func (d *SimulatedDisk) Term(i uint64) (uint64, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.volatile.Term(i)
}

// FirstIndex implements raft.Storage.
func (d *SimulatedDisk) FirstIndex() (uint64, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.volatile.FirstIndex()
}

// LastIndex implements raft.Storage.
func (d *SimulatedDisk) LastIndex() (uint64, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.volatile.LastIndex()
}

// Append implements raft.Storage (writes to both volatile and durable layers).
func (d *SimulatedDisk) Append(entries []raft.Entry) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.volatile.Append(entries); err != nil {
		return err
	}
	return d.durable.Append(entries)
}

// Snapshot implements raft.Storage.
func (d *SimulatedDisk) Snapshot() (raft.Snapshot, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.volatile.Snapshot()
}

// SaveSnapshot implements raft.Storage.
func (d *SimulatedDisk) SaveSnapshot(snap raft.Snapshot) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.volatile.SaveSnapshot(snap); err != nil {
		return err
	}
	return d.durable.SaveSnapshot(snap)
}

// ApplySnapshot implements raft.Storage.
func (d *SimulatedDisk) ApplySnapshot(snap raft.Snapshot) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.volatile.ApplySnapshot(snap); err != nil {
		return err
	}
	return d.durable.ApplySnapshot(snap)
}

// Compact implements raft.Storage.
func (d *SimulatedDisk) Compact(compactIndex uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.volatile.Compact(compactIndex); err != nil {
		return err
	}
	return d.durable.Compact(compactIndex)
}
