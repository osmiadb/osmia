//go:build osmiatest

package engine

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// checkSwitchPoints flushes a memtable, makes a snapshot at each point of
// the switch, and returns the first snapshot that does not read the whole
// state, as an error. It returns the number of the points at which it made
// a snapshot.
func checkSwitchPoints(t *testing.T) (int, error) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	want := map[string]string{}
	for i := range 20 {
		k := fmt.Sprintf("old%02d", i)
		mustWrite(t, e, "", set(k, "1"))
		want[k] = "1"
	}
	mustFlush(t, e)
	for i := range 20 {
		k := fmt.Sprintf("new%02d", i)
		mustWrite(t, e, "", set(k, "2"), del(fmt.Sprintf("old%02d", i)))
		want[k] = "2"
		delete(want, fmt.Sprintf("old%02d", i))
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	var errs []error
	points := 0
	setHook(t, &onSwap, func(p swapPoint) {
		points++
		snap, err := e.View()
		if err != nil {
			errs = append(errs, err)
			return
		}
		if err := checkContents(snap, want); err != nil {
			errs = append(errs, fmt.Errorf("a snapshot at the point %d of the switch: %w", p, err))
		}
		errs = append(errs, snap.Close())
	})
	mustSteps(t, e)
	onSwap.Store(nil)
	mustContain(t, e, want)
	return points, errors.Join(errs...)
}

// TestASnapshotAtEachPointOfTheSwitchReadsTheWholeState makes a snapshot
// right before the change of the state in memory and of the memtables, and
// right after it. The new manifest is durable at both points. Each snapshot
// holds either the old state and the flushed memtable, or the new state
// without it, so each reads every batch (SE-2).
func TestASnapshotAtEachPointOfTheSwitchReadsTheWholeState(t *testing.T) {
	points, err := checkSwitchPoints(t)
	if err != nil {
		t.Fatal(err)
	}
	if points != 2 {
		t.Fatalf("the switch ran the hook at %d points, want 2", points)
	}
}

// TestASwitchInTwoChangesLosesTheBatchesOfTheMemtable splits the change in
// two: the flushed memtable leaves the list first, and the state changes in
// a second change. A snapshot between the two holds the old state without
// the memtable, and misses its batches.
func TestASwitchInTwoChangesLosesTheBatchesOfTheMemtable(t *testing.T) {
	splitSwap = true
	t.Cleanup(func() { splitSwap = false })
	points, err := checkSwitchPoints(t)
	if err == nil || points != 3 {
		t.Fatalf("a snapshot between the two changes at %d points passed the check: %v", points, err)
	}
}
