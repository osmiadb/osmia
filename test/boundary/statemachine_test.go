package boundary_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
)

// stateFile is the file of a snapshot of a stateMachine.
const stateFile = "state"

// stateMachine stands in for a State Machine that keeps a state: the data of
// each entry that it applied. It takes and installs snapshots of the state.
// It records each call, and each call that breaks a promise of the Journal.
type stateMachine struct {
	// stale makes InstallSnapshot keep the state from before the snapshot,
	// and only move the applied LSN: a State Machine with a bug.
	stale bool

	mu  sync.Mutex
	log journal.Log
	// hold makes Apply of the entry at this LSN wait until release closes,
	// when it is not 0. held closes when it waits.
	hold    logentry.LSN
	held    chan struct{}
	release chan struct{}
	// state holds the data of the entries at LSN 1 to the applied LSN.
	state      [][]byte
	calls      []string
	installs   int
	violations []string
}

func newStateMachine(l journal.Log) *stateMachine { return &stateMachine{log: l} }

// holdAt makes Apply of the entry at lsn wait until release.
func (m *stateMachine) holdAt(lsn logentry.LSN) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hold, m.held, m.release = lsn, make(chan struct{}), make(chan struct{})
}

// setLog sets the Journal whose committed LSN Apply checks, after a restart.
func (m *stateMachine) setLog(l journal.Log) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.log = l
}

func (m *stateMachine) violatef(format string, args ...any) {
	m.violations = append(m.violations, fmt.Sprintf(format, args...))
}

func (m *stateMachine) AppliedLSN() logentry.LSN {
	m.mu.Lock()
	defer m.mu.Unlock()
	return logentry.LSN(len(m.state))
}

func (m *stateMachine) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	m.mu.Lock()
	l, hold := m.log, m.hold
	m.mu.Unlock()
	if lsn == hold {
		close(m.held)
		<-m.release
	}
	committed := l.CommittedLSN()
	m.mu.Lock()
	defer m.mu.Unlock()
	if lsn == m.hold {
		m.hold = 0
	}
	m.calls = append(m.calls, fmt.Sprintf("apply %d", lsn))
	if applied := logentry.LSN(len(m.state)); lsn != applied+1 {
		m.violatef("the log layer passed the entry at LSN %d after the state at LSN %d", lsn, applied)
		return nil
	}
	if lsn > committed {
		m.violatef("the log layer passed the entry at LSN %d, and the last committed LSN is %d", lsn, committed)
	}
	m.state = append(m.state, bytes.Clone(data))
	return nil
}

func (m *stateMachine) TakeSnapshot() (journal.Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var b []byte
	for _, d := range m.state {
		b = binary.AppendUvarint(b, uint64(len(d)))
		b = append(b, d...)
	}
	return journaltest.NewSnapshot(logentry.LSN(len(m.state)), map[string][]byte{stateFile: b}), nil
}

func (m *stateMachine) InstallSnapshot(snap journal.Snapshot) error {
	files, err := journaltest.ReadSnapshot(snap)
	if err != nil {
		return err
	}
	var state [][]byte
	for b := files[stateFile]; len(b) > 0; {
		n, k := binary.Uvarint(b)
		if k <= 0 || uint64(len(b)-k) < n {
			return errors.New("the snapshot of the state machine of the test is not valid")
		}
		state = append(state, b[k:k+int(n)])
		b = b[k+int(n):]
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, fmt.Sprintf("install %d", snap.LSN()))
	m.installs++
	if applied := logentry.LSN(len(m.state)); snap.LSN() <= applied {
		m.violatef("the log layer passed the snapshot at LSN %d to the state at LSN %d", snap.LSN(), applied)
	}
	if logentry.LSN(len(state)) != snap.LSN() {
		return fmt.Errorf("the snapshot at LSN %d holds %d entries", snap.LSN(), len(state))
	}
	if m.stale {
		for len(m.state) < len(state) {
			m.state = append(m.state, nil)
		}
		return nil
	}
	m.state = state
	return nil
}

// err returns the calls that broke a promise, or nil.
func (m *stateMachine) err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.violations) == 0 {
		return nil
	}
	return fmt.Errorf("%s; the calls were %s", strings.Join(m.violations, "; "), strings.Join(m.calls, ", "))
}

// snapshots returns the number of snapshots that the state machine
// installed.
func (m *stateMachine) snapshots() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.installs
}

// checkState returns an error when the state is not want.
func (m *stateMachine) checkState(want [][]byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.state) != len(want) {
		return fmt.Errorf("the state machine has the entries up to LSN %d, want up to LSN %d; the calls were %s", len(m.state), len(want), strings.Join(m.calls, ", "))
	}
	for i := range want {
		if !bytes.Equal(m.state[i], want[i]) {
			return fmt.Errorf("the state machine has %q at LSN %d, want %q; the calls were %s", m.state[i], i+1, want[i], strings.Join(m.calls, ", "))
		}
	}
	return nil
}

// stateCopy returns the state.
func (m *stateMachine) stateCopy() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]byte(nil), m.state...)
}
