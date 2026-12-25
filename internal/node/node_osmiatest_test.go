//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The apply of an entry reads the pending bytes before the State Machine
// wakes the readers that wait for the entry. So an entry that a client
// commits after such a read does not count for the apply before it, and the
// node makes no checkpoint that leaves that entry out.
func TestApplySamplesPendingBytesBeforeWakingViewWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		entries, size := sizedEntries(t, 6)
		s, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.NewVirtual(clock.Real{}), Stop: h.Stop, CheckpointAmount: 4 * size}))
		if err != nil {
			t.Fatalf("open the storage: %v", err)
		}
		applyEach(t, s, entries[:2])
		s.o.Executor.RunUntilQuiet()

		// The apply of entry 3 waits after its State Machine, and the one of
		// entry 4 before it.
		resume3, resume4 := make(chan struct{}), make(chan struct{})
		after := func(lsn logentry.LSN) {
			if lsn == 3 {
				<-resume3
			}
		}
		before := func(sh *shardUnit, lsn logentry.LSN) {
			if sh == s.global && lsn == 4 {
				<-resume4
			}
		}
		s.hooks.afterApply.Store(&after)
		s.hooks.beforeApply.Store(&before)
		applyEach(t, s, entries[2:3])
		ticket4, err := s.global.log.Append(t.Context(), entries[3])
		if err != nil {
			t.Fatalf("append entry 4: %v", err)
		}
		if err := s.global.log.WaitCommitted(t.Context(), ticket4); err != nil {
			t.Fatalf("wait for the commit of LSN %d: %v", ticket4.LSN(), err)
		}
		close(resume3)
		synctest.Wait()
		saved := func() logentry.LSN {
			s.global.applyMu.Lock()
			defer s.global.applyMu.Unlock()
			return s.global.saved
		}
		// RunUntilQuiet runs each step that is ready, and then waits for the
		// apply of entry 4.
		quiet := testworkers.Start(1, func(int) error {
			s.o.Executor.RunUntilQuiet()
			return nil
		})
		synctest.Wait()
		early := saved()
		close(resume4)
		if err := quiet.Wait(); err != nil {
			t.Fatal(err)
		}
		if early != 0 {
			t.Errorf("a checkpoint ran at LSN %d while entry 4 waited for its apply, want none", early)
		}
		if got := saved(); got != 4 {
			t.Errorf("the checkpoint after the apply of entry 4 is at LSN %d, want LSN 4", got)
		}
		applyEach(t, s, entries[4:])
		if err := s.Close(t.Context(), true); err != nil {
			t.Fatalf("close the storage: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the process stopped with the exit codes %v", *codes)
		}
	})
}

// On the first apply after startup or after a checkpoint (when no deadline is
// armed yet), arming the deadline must not bypass pendingBefore and checkpoint
// an entry while a later committed entry waits to apply.
func TestFirstApplyAfterCheckpointSamplesPendingBytesBeforeWakingViewWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		entries, size := sizedEntries(t, 4)
		s, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.NewVirtual(clock.Real{}), Stop: h.Stop, CheckpointAmount: 2 * size}))
		if err != nil {
			t.Fatalf("open the storage: %v", err)
		}

		resume1, resume2 := make(chan struct{}), make(chan struct{})
		after := func(lsn logentry.LSN) {
			if lsn == 1 {
				<-resume1
			}
		}
		before := func(sh *shardUnit, lsn logentry.LSN) {
			if sh == s.global && lsn == 2 {
				<-resume2
			}
		}
		s.hooks.afterApply.Store(&after)
		s.hooks.beforeApply.Store(&before)
		applyEach(t, s, entries[:1])
		ticket2, err := s.global.log.Append(t.Context(), entries[1])
		if err != nil {
			t.Fatalf("append entry 2: %v", err)
		}
		if err := s.global.log.WaitCommitted(t.Context(), ticket2); err != nil {
			t.Fatalf("wait for the commit of LSN %d: %v", ticket2.LSN(), err)
		}
		close(resume1)
		synctest.Wait()
		saved := func() logentry.LSN {
			s.global.applyMu.Lock()
			defer s.global.applyMu.Unlock()
			return s.global.saved
		}
		quiet := testworkers.Start(1, func(int) error {
			s.o.Executor.RunUntilQuiet()
			return nil
		})
		synctest.Wait()
		early := saved()
		close(resume2)
		if err := quiet.Wait(); err != nil {
			t.Fatal(err)
		}
		if early != 0 {
			t.Errorf("a checkpoint ran at LSN %d while entry 2 waited for its apply, want none", early)
		}
		<-s.global.machine.Views().Wait(ticket2.LSN())
		synctest.Wait()
		s.o.Executor.RunUntilQuiet()
		if got := saved(); got != 2 {
			t.Errorf("the checkpoint after the apply of entry 2 is at LSN %d, want LSN 2", got)
		}
		if err := s.Close(t.Context(), true); err != nil {
			t.Fatalf("close the storage: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the process stopped with the exit codes %v", *codes)
		}
	})
}
