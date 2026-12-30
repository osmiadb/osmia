package statemachine_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// tenEvents makes a segment of the Stream layer hold ten events of two
// bytes.
const tenEvents = 32 + 10*18

// compactionHistory emits 25 events of two bytes to stream 1, in segments of
// ten, and then deletes them out of the order of their positions: the
// second segment retires, and the first one keeps fewer than half of its
// events live. The last deletion comes after a View at LSN 3 takes the
// state.
func compactionHistory() (before, after []entry) {
	var evs []string
	for i := range 25 {
		evs = append(evs, fmt.Sprintf("%02d", i))
	}
	before = []entry{
		{at: t0, mutations: []logentry.Mutation{put("a", "1"), emit(1, 0, evs...)}},
		{at: t0.Add(time.Second), mutations: []logentry.Mutation{deleteEvents(1, 0, 6, 10, 20)}},
		{at: t0.Add(time.Second + time.Microsecond), mutations: []logentry.Mutation{put("b", "2")}},
	}
	after = []entry{
		{at: t0.Add(2 * time.Second), mutations: []logentry.Mutation{deleteEvents(1, 6, 7)}},
	}
	return before, after
}

// TestTheDigestDoesNotDependOnCompactionOrRemoval applies the history to a
// Machine with checkpoints, whose Stream layer compacts the first segment
// and removes the second, and to a Machine without them. The digests agree
// before and after the compaction and the removal, and after the Machine
// opens again from the compacted files. A View that took the state before
// the last deletion reads the deleted event from the file before the
// compaction, which stays until the View closes.
func TestTheDigestDoesNotDependOnCompactionOrRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		before, after := compactionHistory()
		plain, _ := openMachine(t, vfs.NewMem(), tenEvents)
		applyAll(t, plain, append(slices.Clone(before), after...)...)
		want := digest(t, plain)

		fsys := vfs.NewMem()
		m, ex := openMachine(t, fsys, tenEvents)
		applyAll(t, m, before...)
		v := view(t, m)
		applyAll(t, m, after...)
		if got := digest(t, m); got != want {
			t.Fatalf("before the compaction, the digest is %x, want %x", got, want)
		}
		checkpointAndWait(t, ex, m)
		files := segmentFiles(t, fsys)[fmt.Sprintf("%020d", 1)]
		compacted := []string{"00000000000000000000-00000000.seg", "00000000000000000000-00000001.seg", "00000000000000000020-00000000.seg"}
		if !slices.Equal(files, compacted) {
			t.Fatalf("after the checkpoint, stream 1 has the files %q, want %q", files, compacted)
		}
		if got := digest(t, m); got != want {
			t.Fatalf("after the compaction, the digest is %x, want %x", got, want)
		}
		if ev, err := v.StreamEvent(1, 6); err != nil || string(ev) != "06" {
			t.Errorf("the View before the deletion read %q, %v at position 6, want 06", ev, err)
		}
		closeView(t, v)
		ex.RunUntilQuiet()
		files = segmentFiles(t, fsys)[fmt.Sprintf("%020d", 1)]
		compacted = compacted[1:]
		if !slices.Equal(files, compacted) {
			t.Fatalf("after the View closed, stream 1 has the files %q, want %q", files, compacted)
		}
		now := view(t, m)
		if _, err := now.StreamEvent(1, 6); !errors.Is(err, statemachine.ErrNoEvent) {
			t.Errorf("a View after the deletion read position 6 with the error %v, want %v", err, statemachine.ErrNoEvent)
		}
		if ev, err := now.StreamEvent(1, 7); err != nil || string(ev) != "07" {
			t.Errorf("a View read %q, %v at position 7, want 07", ev, err)
		}
		closeView(t, now)
		if got := digest(t, m); got != want {
			t.Fatalf("after the removal of the file before the compaction, the digest is %x, want %x", got, want)
		}
		if err := m.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		again, _ := openMachine(t, fsys, tenEvents)
		if got := digest(t, again); got != want {
			t.Fatalf("after the Machine opened again, the digest is %x, want %x", got, want)
		}
	})
}
