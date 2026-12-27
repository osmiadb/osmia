package gate_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type fakeMemory struct {
	mu      sync.Mutex
	used    int64
	limit   int64
	onFreed []func()
	makeFn  func(waiting int64) bool
}

func newFakeMemory(limit, used int64) *fakeMemory {
	return &fakeMemory{limit: limit, used: used}
}

func (m *fakeMemory) HasRoom(waiting int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.used < m.limit && waiting < m.limit-m.used
}

func (m *fakeMemory) MakeRoom(waiting int64) bool {
	m.mu.Lock()
	fn := m.makeFn
	m.mu.Unlock()
	if fn != nil {
		return fn(waiting)
	}
	return m.HasRoom(waiting)
}

func (m *fakeMemory) OnFreed(fn func()) {
	m.mu.Lock()
	m.onFreed = append(m.onFreed, fn)
	m.mu.Unlock()
}

func (m *fakeMemory) setUsed(used int64) {
	m.mu.Lock()
	m.used = used
	m.mu.Unlock()
}

func (m *fakeMemory) setLimit(limit int64) {
	m.mu.Lock()
	m.limit = limit
	m.mu.Unlock()
}

func (m *fakeMemory) fireFreed() {
	m.mu.Lock()
	cbs := make([]func(), len(m.onFreed))
	copy(cbs, m.onFreed)
	m.mu.Unlock()
	for _, fn := range cbs {
		fn()
	}
}

// Wake-up 1: OnFreed after flush completion closes Opened when WAL has room
// and either memory has room or unapplied is 0; it keeps Opened open while
// memory is still full and unapplied > 0.
func TestMemoryGateWakeOnFreed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := newFakeMemory(100, 60)
		g := gate.New(gate.Config{WALLimit: opt.Some[int64](1000), Memory: mem})
		defer g.Close()

		// Take 40: used(60) + unapplied(0) < 100 succeeds, now unapplied = 40.
		if g.Take(40).IsSome() {
			t.Fatal("initial Take rejected")
		}
		// Now used(60) + unapplied(40) == 100 -> Full.
		full, ok := g.Take(1).Get()
		if !ok || isClosed(full.Opened) {
			t.Fatalf("Take at limit = (%+v, %t), want open Full", full, ok)
		}
		// Flushing down to 60 leaves used(60) + unapplied(40) == 100 (still full, unapplied > 0).
		mem.fireFreed()
		if isClosed(full.Opened) {
			t.Fatal("OnFreed closed Opened while !memHasRoom && unapplied > 0")
		}
		// Flushing down to 59 opens the memory half.
		mem.setUsed(59)
		mem.fireFreed()
		if !isClosed(full.Opened) {
			t.Fatal("OnFreed did not close Opened once memHasRoom became true")
		}

		// With unapplied == 0 and mem still full, OnFreed wakes once so the
		// waiter can call Press to freeze the next active memtable.
		g.Applied(40)
		mem.setUsed(100)
		full2, ok := g.Take(1).Get()
		if !ok || isClosed(full2.Opened) {
			t.Fatalf("Take with unapplied=0 and used=limit got (%+v, %t), want open Full", full2, ok)
		}
		mem.fireFreed()
		if !isClosed(full2.Opened) {
			t.Fatal("OnFreed did not close Opened when walHasRoom && unapplied == 0")
		}
	})
}

// Wake-up 2: Applied closes Opened when unapplied drains enough for memory
// room or hits 0, and keeps Opened open while !memHasRoom && unapplied > 0.
func TestMemoryGateWakeOnApplied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := newFakeMemory(100, 60)
		g := gate.New(gate.Config{WALLimit: opt.Some[int64](1000), Memory: mem})
		defer g.Close()

		if g.Take(50).IsSome() {
			t.Fatal("initial Take rejected")
		}
		full, ok := g.Take(1).Get()
		if !ok || isClosed(full.Opened) {
			t.Fatalf("Take at 60+50 >= 100 got (%+v, %t), want open Full", full, ok)
		}
		// Drain 10 -> unapplied=40, used(60)+unapplied(40) == 100 (still full, unapplied > 0).
		g.Applied(10)
		if isClosed(full.Opened) {
			t.Fatal("Applied closed Opened while !memHasRoom && unapplied > 0")
		}
		// Drain 1 -> unapplied=39, used(60)+unapplied(39) < 100 -> opens.
		g.Applied(1)
		if !isClosed(full.Opened) {
			t.Fatal("Applied did not close Opened when memHasRoom became true")
		}

		// When mem itself is full (100 >= 100), Applied stays open while
		// unapplied > 0 and closes once when unapplied drains to 0.
		mem.setUsed(100)
		full2, ok := g.Take(1).Get()
		if !ok || isClosed(full2.Opened) {
			t.Fatalf("second Take got (%+v, %t), want open Full", full2, ok)
		}
		g.Applied(19)
		if isClosed(full2.Opened) {
			t.Fatal("Applied closed Opened while used>=limit && unapplied>0")
		}
		g.Applied(20)
		if !isClosed(full2.Opened) {
			t.Fatal("Applied did not close Opened when unapplied reached 0")
		}
	})
}

// Wake-up 3: Free clears the WAL half and closes Opened only when memory
// already has room (or unapplied is 0).
func TestMemoryGateWakeOnFree(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := newFakeMemory(100, 0)
		g := gate.New(gate.Config{WALLimit: opt.Some[int64](50), Memory: mem})
		defer g.Close()

		if g.Take(50).IsSome() {
			t.Fatal("initial Take rejected")
		}
		// Both WAL (50 >= 50) and mem (60+50 >= 100) are full.
		mem.setUsed(60)
		full, ok := g.Take(1).Get()
		if !ok || isClosed(full.Opened) {
			t.Fatalf("Take got (%+v, %t), want open Full", full, ok)
		}
		// Clearing WAL while mem is still full and unapplied > 0 must NOT open.
		g.Free(50)
		if isClosed(full.Opened) {
			t.Fatal("Free closed Opened while !memHasRoom && unapplied > 0")
		}
		// Draining unapplied to 0 with WAL clear opens the gate.
		g.Applied(50)
		if !isClosed(full.Opened) {
			t.Fatal("Applied(50) did not close Opened when WAL was already clear and unapplied reached 0")
		}
		// Re-fill WAL and restore mem room so Free opens a fresh channel.
		if g.Take(50).IsSome() {
			t.Fatal("Take after reset rejected")
		}
		mem.setUsed(10)
		full2, ok := g.Take(1).Get()
		if !ok || isClosed(full2.Opened) || full2.Opened == full.Opened {
			t.Fatalf("Take with WAL full got (%+v, %t), want fresh open Full", full2, ok)
		}
		g.Free(1)
		if !isClosed(full2.Opened) {
			t.Fatal("Free did not close Opened when WAL cleared and memory had room")
		}
	})
}

// Wake-up 4: Press closes Opened only when MakeRoom reports room and both WAL
// and memory have room under Gate.mu. It never closes Opened while
// !memHasRoom (even when unapplied == 0).
func TestMemoryGateWakeOnPressRaisedLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := newFakeMemory(100, 100)
		g := gate.New(gate.Config{WALLimit: opt.Some[int64](1000), Memory: mem})
		defer g.Close()

		full, ok := g.Take(1).Get()
		if !ok || isClosed(full.Opened) {
			t.Fatalf("Take got (%+v, %t), want open Full", full, ok)
		}
		// MakeRoom returns false -> Press must keep Opened open even with unapplied == 0.
		g.Press()
		if isClosed(full.Opened) {
			t.Fatal("Press closed Opened while MakeRoom returned false")
		}
		// Even if a test hook forces MakeRoom to return true while HasRoom is
		// still false, Press must re-check under Gate.mu and keep Opened open.
		mem.makeFn = func(int64) bool { return true }
		g.Press()
		if isClosed(full.Opened) {
			t.Fatal("Press closed Opened while HasRoom was still false")
		}
		mem.makeFn = nil

		// Raising the limit causes MakeRoom and HasRoom to return true -> Press closes Opened.
		mem.setLimit(200)
		g.Press()
		if !isClosed(full.Opened) {
			t.Fatal("Press did not close Opened after pool limit rose")
		}
	})
}

func TestReplayBoundsAndCutoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := newFakeMemory(100, 100)
		var makeCalls atomic.Int32
		mem.makeFn = func(int64) bool {
			makeCalls.Add(1)
			return false
		}
		r := gate.NewReplay(mem, 5)
		defer r.Close()

		done := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			done <- r.Wait(t.Context(), 5, nil)
			return nil
		})
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("Replay.Wait returned while memory was full")
		}
		if makeCalls.Load() != 1 {
			t.Fatalf("MakeRoom calls = %d, want 1", makeCalls.Load())
		}
		mem.setUsed(50)
		mem.fireFreed()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatalf("Replay.Wait: %v", err)
		}

		// Store error aborts Wait immediately.
		mem.setUsed(100)
		wantErr := errors.New("store broke")
		if err := r.Wait(t.Context(), 5, func() error { return wantErr }); !errors.Is(err, wantErr) {
			t.Fatalf("Replay.Wait storeErr = %v, want %v", err, wantErr)
		}

		// Context cancel wakes Wait promptly.
		ctx, cancel := context.WithCancel(t.Context())
		cancelDone := make(chan error, 1)
		cw := testworkers.Start(1, func(int) error {
			cancelDone <- r.Wait(ctx, 5, nil)
			return nil
		})
		synctest.Wait()
		cancel()
		if err := cw.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-cancelDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("Replay.Wait cancel = %v, want context.Canceled", err)
		}

		// Once lsn > cutoff, Replay becomes a no-op even when memory is full.
		before := makeCalls.Load()
		if err := r.Wait(t.Context(), logentry.LSN(6), nil); err != nil {
			t.Fatalf("Replay.Wait past cutoff: %v", err)
		}
		if err := r.Wait(t.Context(), logentry.LSN(1), nil); err != nil {
			t.Fatalf("Replay.Wait after done: %v", err)
		}
		if makeCalls.Load() != before {
			t.Fatal("Replay called MakeRoom after passing cutoff")
		}
	})
}

func TestGateClosings(t *testing.T) {
	check := func(name string, got, want uint64) {
		t.Helper()
		if got != want {
			t.Fatalf("%s: Closings() = %d, want %d", name, got, want)
		}
	}

	// Close without any waiter does not increment Closings, nor does a second Close.
	idle := gate.New(gate.Config{WALLimit: opt.Some[int64](100)})
	check("initial idle", idle.Closings(), 0)
	idle.Close()
	check("close without waiter", idle.Closings(), 0)
	idle.Close()
	check("second close without waiter", idle.Closings(), 0)

	mem := newFakeMemory(100, 0)
	g := gate.New(gate.Config{WALLimit: opt.Some[int64](50), Memory: mem})
	check("initial", g.Closings(), 0)

	// Applied closes Opened when WAL has room and unapplied hits 0.
	if g.Take(50).IsSome() {
		t.Fatal("initial Take rejected")
	}
	mem.setUsed(60)
	full, ok := g.Take(1).Get()
	if !ok || isClosed(full.Opened) {
		t.Fatalf("Take while full got (%+v, %t), want open Full", full, ok)
	}
	check("after rejection", g.Closings(), 0)
	g.Free(50)
	if isClosed(full.Opened) {
		t.Fatal("Free closed Opened while mem full and unapplied > 0")
	}
	check("free while still blocked", g.Closings(), 0)
	g.Applied(50)
	if !isClosed(full.Opened) {
		t.Fatal("Applied did not close Opened")
	}
	check("after Applied close", g.Closings(), 1)
	g.Applied(0)
	check("Applied with no waiter", g.Closings(), 1)

	// Free closes Opened when WAL drops below limit and memory has room.
	if g.Take(50).IsSome() {
		t.Fatal("Take after Applied rejected")
	}
	mem.setUsed(10)
	full2, ok := g.Take(1).Get()
	if !ok || isClosed(full2.Opened) {
		t.Fatalf("Take with WAL full got (%+v, %t), want open Full", full2, ok)
	}
	g.Free(1)
	if !isClosed(full2.Opened) {
		t.Fatal("Free did not close Opened")
	}
	check("after Free close", g.Closings(), 2)
	g.Free(0)
	check("Free with no waiter", g.Closings(), 2)

	// memoryFreed closes Opened when memory opens and WAL has room.
	mem.setUsed(100)
	full3, ok := g.Take(1).Get()
	if !ok || isClosed(full3.Opened) {
		t.Fatalf("Take with mem full got (%+v, %t), want open Full", full3, ok)
	}
	mem.fireFreed()
	if isClosed(full3.Opened) {
		t.Fatal("memoryFreed closed Opened while mem full and unapplied > 0")
	}
	check("memoryFreed while still blocked", g.Closings(), 2)
	mem.setUsed(40)
	mem.fireFreed()
	if !isClosed(full3.Opened) {
		t.Fatal("memoryFreed did not close Opened")
	}
	check("after memoryFreed close", g.Closings(), 3)
	mem.fireFreed()
	check("memoryFreed with no waiter", g.Closings(), 3)

	// Press closes Opened only when MakeRoom reports room and HasRoom is true.
	g.Applied(50)
	mem.setUsed(100)
	full4, ok := g.Take(1).Get()
	if !ok || isClosed(full4.Opened) {
		t.Fatalf("Take before Press got (%+v, %t), want open Full", full4, ok)
	}
	g.Press()
	check("Press without room", g.Closings(), 3)
	mem.makeFn = func(int64) bool { return true }
	g.Press()
	check("Press while HasRoom still false", g.Closings(), 3)
	mem.makeFn = nil
	mem.setLimit(200)
	g.Press()
	if !isClosed(full4.Opened) {
		t.Fatal("Press did not close Opened after limit rose")
	}
	check("after Press close", g.Closings(), 4)
	g.Press()
	check("Press with no waiter", g.Closings(), 4)

	// Close with an active waiter increments Closings once; a second Close does not.
	mem.setUsed(200)
	full5, ok := g.Take(1).Get()
	if !ok || isClosed(full5.Opened) {
		t.Fatalf("Take before Close got (%+v, %t), want open Full", full5, ok)
	}
	g.Close()
	if !isClosed(full5.Opened) {
		t.Fatal("Close did not close Opened")
	}
	check("after Close with waiter", g.Closings(), 5)
	g.Close()
	check("after second Close", g.Closings(), 5)
}
