//go:build osmiatest

package refkv

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// TestStoreWaitWakesAfterHistoryAdd verifies that Wait(lsn) stays blocked
// until Store.apply has recorded the entry's write ranges in s.history, so a
// woken waiter never observes a clean gap before history.Add executes.
func TestStoreWaitWakesAfterHistoryAdd(t *testing.T) {
	budget := memlimit.NewBudget(0)
	store, err := Open(vfs.NewMem(), Dir, kv.Options{Clock: clock.Real{}}, fakeGlobal{lsn: 5, catalog: 1}, budget.Reservation())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if cerr := store.Close(); cerr != nil {
			t.Error(cerr)
		}
	})

	descKey := append(keys.Descriptor.Tag(), 0, 0, 0, 0, 0, 0, 0, 42)
	wait6 := store.Wait(6)
	hookCalled := false
	store.SetBeforeHistoryAddHook(func(lsn logentry.LSN) {
		if lsn != 6 {
			t.Errorf("onBeforeHistoryAdd got LSN %d, want 6", lsn)
		}
		hookCalled = true
		select {
		case <-wait6:
			t.Error("Wait(6) closed before history.Add recorded LSN 6 writes")
		default:
		}
	})
	t.Cleanup(func() { store.SetBeforeHistoryAddHook(nil) })

	c := change{
		mutations: []logentry.Mutation{logentry.TablePut{Key: descKey, Value: []byte{}}},
		writes:    []commitrequest.Range{commitrequest.Point(descKey)},
		catalog:   true,
	}
	if _, err := store.apply(6, logentry.Entry{Mutations: c.mutations}, c); err != nil {
		t.Fatalf("apply(6): %v", err)
	}
	if !hookCalled {
		t.Fatal("onBeforeHistoryAdd was not invoked during apply(6)")
	}
	select {
	case <-wait6:
	default:
		t.Fatal("Wait(6) did not close after apply(6) recorded history")
	}
	if r, _, ok := store.history.Check(5, []commitrequest.Range{commitrequest.Point(descKey)}); !ok || r != commitrequest.Conflict {
		t.Fatalf("history.Check after Wait(6) woke = (%v, %v), want Conflict", r, ok)
	}
}
