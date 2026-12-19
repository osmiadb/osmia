package checkcore

import (
	"math"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// States of a Consumer, Queue, or Schedule in its view.
const (
	StatePaused = "PAUSED"
	StateActive = "ACTIVE"
)

// PauseWindow is a paused window of target opened by the PAUSE of record From
// in life Life. FromAt is the history event count at that record. To and ToAt
// are the consume record index and history event count when the following
// RESUME was sent, or math.MaxInt when no RESUME closed the window.
type PauseWindow struct {
	Target           string
	Life             int
	From, FromAt     int
	To, ToAt         int
	PausedAt         *history.Value
	PausedAtReadFrom int
}

// Holds reports whether consume record index k lies inside w.
func (w *PauseWindow) Holds(k int) bool { return k > w.From && k < w.To }

// SettledSpan is a span of the history in which a target has a known pause
// state: a state read starting at or after From and ending before To observes
// Paused, within Window when paused.
type SettledSpan struct {
	From, To int
	Paused   bool
	Window   *PauseWindow
}

// CheckControls checks the answers of PAUSE and RESUME records recs of target
// in record order, reporting violations against inv in f. It returns the open
// paused windows, the spans with a known state, and the count of answers with
// changed=false that the rules expect.
func CheckControls(f *Findings, inv, target string, recs []history.ConsumeRecord) (windows []*PauseWindow, spans []SettledSpan, unchanged uint64) {
	known, paused := true, false
	var open *PauseWindow
	first := SettledSpan{To: math.MaxInt}
	for _, rc := range recs {
		first.To = min(first.To, rc.Control.Invoked)
	}
	spans = []SettledSpan{first}
	for k, rc := range recs {
		r := rc.Control
		overlaps := false
		for j, o := range recs {
			overlaps = overlaps || j != k && o.Control.Before < rc.Index && o.Index > r.Before
		}
		pause := r.Action == workload.ActionPause
		switch r.Outcome {
		case history.OK:
			if r.Count != 0 {
				f.AddViolation(inv, "record %d of the Consumers is %s %s %s, which succeeded with the count %d, and a statement that changes a state has the count 0", rc.Index, r.Action, r.Kind, target, r.Count)
			}
			if known && !overlaps {
				if want := paused != pause; r.Changed != want {
					f.AddViolation(inv, "record %d of the Consumers is %s %s %s, which succeeded with changed %t, and the target was %s before it", rc.Index, r.Action, r.Kind, target, r.Changed, DescribePause(paused))
				} else if !r.Changed {
					unchanged++
				}
			}
			known, paused = !overlaps, pause
		case history.Fail:
		case history.Unknown:
			known = false
		}
		switch {
		case pause && r.Outcome == history.OK && open == nil:
			w := &PauseWindow{Target: target, Life: rc.Life, From: rc.Index, FromAt: rc.At, To: math.MaxInt, ToAt: math.MaxInt}
			for _, o := range recs[k+1:] {
				if o.Control.Action == workload.ActionResume && o.Control.Outcome != history.Fail {
					w.To, w.ToAt = min(w.To, o.Control.Before), min(w.ToAt, o.Control.Invoked)
				}
			}
			if w.To > w.From {
				open = w
				windows = append(windows, w)
			}
		case !pause && r.Outcome != history.Fail:
			open = nil
		}
		if known {
			s := SettledSpan{From: rc.At, To: math.MaxInt, Paused: paused}
			if k+1 < len(recs) {
				s.To = recs[k+1].Control.Invoked
			}
			if paused {
				s.Window = open
			}
			spans = append(spans, s)
		}
	}
	return windows, spans, unchanged
}

// DescribePause returns StatePaused when paused is true and StateActive
// otherwise.
func DescribePause(paused bool) string {
	if paused {
		return StatePaused
	}
	return StateActive
}

// DescribeValue formats a state-read value for diagnostic messages.
func DescribeValue(v history.Value) string {
	switch {
	case v.Null:
		return "NULL"
	case v.String != nil:
		return *v.String
	case v.Timestamp != nil:
		return *v.Timestamp
	}
	return history.RowText([]history.Value{v})
}

// SameTimestamp reports whether a and b represent the same instant across
// differing timestamp encodings.
func SameTimestamp(a, b history.Value) bool {
	if a.Timestamp == nil || b.Timestamp == nil {
		return a.Null == b.Null && a.Timestamp == nil && b.Timestamp == nil
	}
	ta, errA := time.Parse(time.RFC3339Nano, *a.Timestamp)
	tb, errB := time.Parse(time.RFC3339Nano, *b.Timestamp)
	if errA != nil || errB != nil {
		return *a.Timestamp == *b.Timestamp
	}
	return ta.Equal(tb)
}
