package harness

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
)

func TestRecorderDiskSpaceWindows(t *testing.T) {
	var r recorder
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	r.add(history.Event{Op: 1})
	idx := r.recordSpaceSet(2, history.DiskSpaceMark{
		ServerTime: t0,
		SpaceGen:   1,
		StopBytes:  100,
		AvailBytes: 50,
	})
	r.add(history.Event{Op: 1})
	r.recordSpaceAck(idx, history.DiskSpaceMark{
		ServerTime: t0,
		SpaceGen:   2,
		StopBytes:  100,
		AvailBytes: 50,
	})
	r.add(history.Event{Op: 2})
	r.recordSpaceClear(idx, history.DiskSpaceMark{
		ServerTime: t0.Add(time.Second),
		SpaceGen:   3,
		StopBytes:  100,
		AvailBytes: 200,
	})
	r.add(history.Event{Op: 2})
	r.recordSpaceClearAck(idx, history.DiskSpaceMark{
		ServerTime: t0.Add(2 * time.Second),
		SpaceGen:   4,
		StopBytes:  100,
		AvailBytes: 200,
	})

	ws := r.diskSpaceWindows()
	if len(ws) != 1 {
		t.Fatalf("len(diskSpaceWindows) = %d, want 1", len(ws))
	}
	w := ws[0]
	if w.Life != 2 {
		t.Fatalf("Life = %d, want 2", w.Life)
	}
	set, ok := w.SetMark.Get()
	if !ok || set.At != 1 || set.SpaceGen != 1 || set.AvailBytes != 50 {
		t.Fatalf("SetMark = (%+v, %v), want At=1 SpaceGen=1 AvailBytes=50", set, ok)
	}
	ack, ok := w.AckMark.Get()
	if !ok || ack.At != 2 || ack.SpaceGen != 2 {
		t.Fatalf("AckMark = (%+v, %v), want At=2 SpaceGen=2", ack, ok)
	}
	clr, ok := w.ClearMark.Get()
	if !ok || clr.At != 3 || clr.SpaceGen != 3 || clr.AvailBytes != 200 {
		t.Fatalf("ClearMark = (%+v, %v), want At=3 SpaceGen=3 AvailBytes=200", clr, ok)
	}
	clrAck, ok := w.ClearAckMark.Get()
	if !ok || clrAck.At != 4 || clrAck.SpaceGen != 4 {
		t.Fatalf("ClearAckMark = (%+v, %v), want At=4 SpaceGen=4", clrAck, ok)
	}
	// Mutating the returned slice must not mutate the recorder's copy.
	ws[0] = history.DiskSpaceWindow{}
	if got := r.diskSpaceWindows(); !got[0].SetMark.IsSome() {
		t.Fatal("diskSpaceWindows returned aliased slice")
	}
}
