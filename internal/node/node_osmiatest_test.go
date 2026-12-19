//go:build osmiatest

package node

import (
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

func TestApplySamplesPendingBytesBeforeWakingViewWaiters(t *testing.T) {
	h, _, codes := testHalter()
	entries, size := sizedEntries(t, 6)
	s, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop, CheckpointAmount: 4 * size}))
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	paused3 := make(chan struct{})
	resume3 := make(chan struct{})
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(resume3) }) }
	defer resume()

	hook := func(lsn logentry.LSN) {
		if lsn == 3 {
			close(paused3)
			<-resume3
		}
	}
	s.hooks.afterApply.Store(&hook)

	applyEach(t, s, entries[:3])
	<-paused3

	ticket4, err := s.global.log.Append(t.Context(), entries[3])
	if err != nil {
		t.Fatalf("append entry 4: %v", err)
	}
	if err := s.global.log.WaitCommitted(t.Context(), ticket4); err != nil {
		t.Fatalf("wait for the commit of LSN %d: %v", ticket4.LSN(), err)
	}
	resume()
	<-s.global.machine.Views().Wait(ticket4.LSN())
	applyEach(t, s, entries[4:])

	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the storage: %v", err)
	}
	if s.global.saved != 4 {
		t.Errorf("the last checkpoint is at LSN %d, want LSN 4", s.global.saved)
	}
	if len(*codes) != 0 {
		t.Errorf("the process stopped with the exit codes %v", *codes)
	}
}
