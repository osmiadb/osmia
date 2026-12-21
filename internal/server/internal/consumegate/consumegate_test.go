package consumegate

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// TestStartReaderRefusedAfterWait waits for the readers of credits, and then
// starts one: it does not run, and StartReader reports false, so that the
// handler of the stream ends it.
func TestStartReaderRefusedAfterWait(t *testing.T) {
	g := New(0)
	if g.max != defaultMaxConsumeStreams {
		t.Fatalf("New(0).max = %d, want %d", g.max, defaultMaxConsumeStreams)
	}
	g.WaitReaders()
	ran := false
	if g.StartReader(func() { ran = true }) {
		t.Error("StartReader after WaitReaders reported true, want false")
	}
	g.WaitReaders()
	if ran {
		t.Error("StartReader after WaitReaders ran the reader")
	}
}

// TestWaitReadersWaitsForActiveReader proves WaitReaders blocks until every
// started reader returns and refuses new readers while waiting.
func TestWaitReadersWaitsForActiveReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := New(4)
		started := make(chan struct{})
		release := make(chan struct{})
		readerDone := make(chan struct{})
		if !g.StartReader(func() {
			close(started)
			<-release
			close(readerDone)
		}) {
			t.Fatal("StartReader before WaitReaders = false, want true")
		}
		<-started

		waitDone := make(chan struct{})
		go func() {
			g.WaitReaders()
			close(waitDone)
		}()
		synctest.Wait()
		select {
		case <-waitDone:
			t.Fatal("WaitReaders returned while active credit reader was still running")
		default:
		}
		lateRan := false
		if g.StartReader(func() { lateRan = true }) {
			t.Error("StartReader while WaitReaders is blocked = true, want false")
		}
		if lateRan {
			t.Error("late reader ran after WaitReaders started")
		}

		close(release)
		<-waitDone
		select {
		case <-readerDone:
		default:
			t.Fatal("WaitReaders returned before readerDone closed")
		}
	})
}

func TestOpenLimitReturnsServerBusyAndCloseReleases(t *testing.T) {
	g := New(2)
	s1, err := g.Open()
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	s2, err := g.Open()
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	if got := g.OpenCount(); got != 2 {
		t.Fatalf("OpenCount = %d, want 2", got)
	}
	_, err = g.Open()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.ServerBusy {
		t.Fatalf("third Open = %v, want SERVER_BUSY", err)
	}
	if meta := dberrtest.Metadata(t, err); meta[reasons.MetadataLimit.Name()] != "consume_streams_in_progress" {
		t.Fatalf("SERVER_BUSY metadata = %v, want limit=consume_streams_in_progress", meta)
	}
	if got := g.OpenCount(); got != 2 {
		t.Fatalf("OpenCount after rejected Open = %d, want 2", got)
	}

	s1.Close()
	if got := g.OpenCount(); got != 1 {
		t.Fatalf("OpenCount after Close = %d, want 1", got)
	}
	// Closing the same Slot again must not release another stream's slot.
	s1.Close()
	if got := g.OpenCount(); got != 1 {
		t.Fatalf("OpenCount after duplicate Close = %d, want 1", got)
	}
	s3, err := g.Open()
	if err != nil {
		t.Fatalf("Open after Close: %v", err)
	}
	s2.Close()
	s3.Close()
	if got := g.OpenCount(); got != 0 {
		t.Fatalf("OpenCount after closing all = %d, want 0", got)
	}
}
