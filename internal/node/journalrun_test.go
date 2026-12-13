package node

import (
	"context"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// isClosed reports whether ch is closed, without a wait.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// The run of the Journal of each shard is a stage of the executor of the
// node. The executor is not quiet while a committed entry waits for its
// Apply, also after the State Machine published the entry and before Apply
// returned, and it is quiet once Apply returned for every committed entry.
func TestQuietWaitsForTheApplyOfTheCommittedEntries(t *testing.T) {
	h, _, codes := testHalter()
	ex := backgroundtest.New(t, clock.Real{})
	n, err := Open(Options{FS: vfs.NewMem(), Dir: "data", Clock: clock.Real{}, Stop: h.Stop, Executor: ex})
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	// Apply holds the entries at LSN 1 and 2 after the State Machine
	// published them.
	var entered, release [2]chan struct{}
	var freed [2]sync.Once
	for i := range entered {
		entered[i], release[i] = make(chan struct{}), make(chan struct{})
	}
	free := func(i int) { freed[i].Do(func() { close(release[i]) }) }
	hook := func(lsn logentry.LSN) {
		if i := int(lsn) - 1; i < len(entered) {
			close(entered[i])
			<-release[i]
		}
	}
	n.afterApply.Store(&hook)
	t.Cleanup(func() {
		for i := range release {
			free(i)
		}
		if err := n.Close(context.Background(), false); err != nil {
			t.Errorf("close the node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the process stopped with the exit codes %v", *codes)
		}
	})
	if quiet, _ := ex.Quiet(); !quiet {
		t.Fatal("Quiet() = false after the start, with no entry")
	}

	entries, _ := sizedEntries(t, 2)
	commit := func(data []byte) logentry.LSN {
		ticket, err := n.global.log.Append(t.Context(), data)
		if err != nil {
			t.Fatalf("append an entry: %v", err)
		}
		if err := n.global.log.WaitCommitted(t.Context(), ticket); err != nil {
			t.Fatalf("wait for the commit of LSN %d: %v", ticket.LSN(), err)
		}
		return ticket.LSN()
	}
	first := commit(entries[0])
	<-entered[0]
	second := commit(entries[1])
	caughtUp := n.global.run.caughtUp()
	if quiet, _ := ex.Quiet(); quiet {
		t.Fatalf("Quiet() = true while the Apply of LSN %d runs", first)
	}

	free(0)
	<-entered[1]
	if !isClosed(n.global.machine.Views().Wait(second)) {
		t.Fatalf("the State Machine did not publish LSN %d before the hook after its apply", second)
	}
	if isClosed(caughtUp) {
		t.Fatalf("the channel of caughtUp closed while the Apply of LSN %d runs, which was committed at the call", second)
	}
	if quiet, _ := ex.Quiet(); quiet {
		t.Fatalf("Quiet() = true after the State Machine published LSN %d, while its Apply runs", second)
	}

	free(1)
	ex.RunUntilQuiet()
	if !isClosed(caughtUp) {
		t.Fatalf("the channel of caughtUp is open after the Apply of LSN %d returned", second)
	}
	if quiet, _ := ex.Quiet(); !quiet {
		t.Fatal("Quiet() = false after Apply returned for every committed entry")
	}
}
