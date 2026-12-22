package check

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/history"
)

// State is a state of the State Machine, as its digest shows it.
type State struct {
	// LSN is the LSN of the last entry in the state.
	LSN logentry.LSN
	// Digest is the state digest.
	Digest statemachine.Digest
}

func (s State) String() string { return fmt.Sprintf("LSN %d, digest %s", s.LSN, s.Digest) }

// StateOf returns the state of m.
func StateOf(m *statemachine.Machine) (State, error) {
	d, err := m.Digest()
	if err != nil {
		return State{}, err
	}
	return State{LSN: m.AppliedLSN(), Digest: d}, nil
}

// Machine is a Machine with its two layers, so that the harness can read
// the layers without the Machine, and the directory dir of disk that holds
// it.
type Machine struct {
	*statemachine.Machine
	Tables  kv.Store
	Streams *stream.Store
	disk    vfs.FS
	dir     string
}

// NewMachine returns a Machine on new empty layers in memory. The checkers
// compare the states of Machines by their digests and by the content of
// their layers, so the layers need no disk, and the faults of a run do not
// reach them.
func NewMachine() (*Machine, error) {
	return OpenMachine(vfs.NewMem(), "state", nil)
}

// OpenMachine opens the Machine in the directory dir on disk with
// statemachine.Open, so that its state starts at its last checkpoint, and
// keeps its two layers. The Table / State layer calls onBroken when it
// breaks. onBroken can be nil.
func OpenMachine(disk vfs.FS, dir string, onBroken func(err error)) (*Machine, error) {
	m, err := statemachine.Open(disk, dir, statemachine.Options{
		Tables:  kv.Options{OnBroken: onBroken, Clock: clock.Real{}, Timeline: kv.InspectMode{}},
		Streams: stream.Options{Timeline: stream.InspectMode{}},
	})
	if err != nil {
		return nil, err
	}
	tables, streams := m.Layers()
	return &Machine{Machine: m, Tables: tables, Streams: streams, disk: disk, dir: dir}, nil
}

// Model returns the content of the layers of m.
func (m *Machine) Model() (history.Model, error) { return ReadMachine(m.Machine) }
