// Package bothready has a wait for a State Machine in which both cases of a
// select can be ready. The wait is in the test file.
package bothready

import (
	"context"
	"errors"
	"sync"
)

var errPastTarget = errors.New("the entry is after the target of the run")

// tracked is a State Machine that closes reached when it has the entries up
// to target, and refuses each entry after target.
type tracked struct {
	mu      sync.Mutex
	target  int
	applied int
	reached chan struct{}
}

func (s *tracked) Apply(lsn int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lsn > s.target {
		return errPastTarget
	}
	s.applied = lsn
	if s.reached != nil && s.applied >= s.target {
		close(s.reached)
		s.reached = nil
	}
	return nil
}

// log is a Journal that passes its committed entries without a look at its
// context, and returns the error of the first entry that the State Machine
// refuses.
type log struct{ committed int }

func (l *log) Run(_ context.Context, s *tracked) error {
	for lsn := 1; lsn <= l.committed; lsn++ {
		if err := s.Apply(lsn); err != nil {
			return err
		}
	}
	return nil
}
