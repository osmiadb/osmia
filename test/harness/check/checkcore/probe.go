package checkcore

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// BoundPlace is where the place of a page_token is, from Key of its
// PageBoundary, in the direction of the token.
type BoundPlace uint8

const (
	// PlaceAt is a place at Key.
	PlaceAt BoundPlace = iota
	// PlaceAtOrPast is a place at Key or further in the direction of the
	// token: a page that read rows up to Key stopped at the limit of its
	// scan, past rows that WHERE excluded. A read of the token can pass
	// over the rows of WHERE that follow Key.
	PlaceAtOrPast
	// PlaceAtOrBefore is a place at Key or before it in the direction of
	// the token: the token back of a page with no row that read from a
	// PlaceAtOrPast token. A read of the token can give the rows of WHERE
	// before Key.
	PlaceAtOrBefore
	// PlaceUnknown is a place that the rows of the history do not bound.
	PlaceUnknown
)

// Reversed returns the place of a token back, against the direction of the
// token of p, from the same place.
func (p BoundPlace) Reversed() BoundPlace {
	switch p {
	case PlaceAtOrPast:
		return PlaceAtOrBefore
	case PlaceAtOrBefore:
		return PlaceAtOrPast
	case PlaceAt, PlaceUnknown:
	}
	return p
}

// Ahead returns the place of the token ahead of a page with no row that
// read from a token at p, and stopped at the limit of its scan: further in
// the direction of the read than p.
func (p BoundPlace) Ahead() BoundPlace {
	if p == PlaceAt || p == PlaceAtOrPast {
		return PlaceAtOrPast
	}
	return PlaceUnknown
}

// PageBoundary is the logical cursor boundary carried by an opaque page_token,
// derived independently from the rows observed in the history.
type PageBoundary struct {
	SQL       string
	Params    []history.Value
	Tenant    string
	Key       []history.Value
	IsPrev    bool
	Inclusive bool
	Place     BoundPlace
}

// EntryReadCheck holds a read or RETURNING result produced by re-executing
// Step of Op at LSN against the model before LSN, checked against the client
// response after all commits and multi-commit assignments are resolved.
type EntryReadCheck struct {
	LSN  logentry.LSN
	Op   int
	Step int
	What string
	Res  *sqlmodel.Result
	// Rows is what the model gives for the input rows of a statement whose
	// input rows have positions, or nil.
	Rows *sqlmodel.RowOutcomes
}

// EntryPageCheck holds a paginated read produced by re-executing Step of Op at
// LSN against the model before LSN, checked against the client response after
// token boundaries and multi-commit assignments are resolved.
type EntryPageCheck struct {
	LSN      logentry.LSN
	Op       int
	Step     int
	StepSpec history.Step
	PS       *sqlmodel.Paged
}

// SharedSnap identifies a matched cross-shard snapshot for a tenanted read
// that touched a SHARED table.
type SharedSnap struct {
	Meta   logentry.LSN
	Tenant logentry.LSN
	Shard0 logentry.LSN
}

// ProbeOutcome holds the findings of one candidate execution of a commit
// check without mutating checker state.
type ProbeOutcome struct {
	violations []history.Violation
	reads      []EntryReadCheck
	pages      []EntryPageCheck
	scenes     Scenes
	nowOrigins []history.Value
}

// AddViolation appends a CheckNameHistory violation to o.
func (o *ProbeOutcome) AddViolation(invariant, format string, args ...any) {
	o.violations = append(o.violations, history.Violation{
		Check:     history.CheckNameHistory,
		Invariant: invariant,
		Message:   fmt.Sprintf(format, args...),
	})
}

// Clean reports whether o recorded no violations.
func (o ProbeOutcome) Clean() bool {
	return len(o.violations) == 0
}

// AddScene adds delta to scene name. A zero delta is a no-op.
func (o *ProbeOutcome) AddScene(name string, delta uint64) {
	if delta == 0 {
		return
	}
	if o.scenes == nil {
		o.scenes = Scenes{}
	}
	o.scenes[name] += delta
}

// AddNowOrigin appends a NOW() origin default value observed during the probe.
func (o *ProbeOutcome) AddNowOrigin(v history.Value) {
	o.nowOrigins = append(o.nowOrigins, v)
}

// AddRead appends a recorded entry read check.
func (o *ProbeOutcome) AddRead(rc EntryReadCheck) {
	o.reads = append(o.reads, rc)
}

// AddPage appends a recorded entry page check.
func (o *ProbeOutcome) AddPage(pc EntryPageCheck) {
	o.pages = append(o.pages, pc)
}

// Violations returns the violations recorded in o.
func (o ProbeOutcome) Violations() []history.Violation { return o.violations }

// Reads returns the entry read checks recorded in o.
func (o ProbeOutcome) Reads() []EntryReadCheck { return o.reads }

// Pages returns the entry page checks recorded in o.
func (o ProbeOutcome) Pages() []EntryPageCheck { return o.pages }

// Scenes returns the scene counts recorded in o.
func (o ProbeOutcome) Scenes() Scenes { return o.scenes }

// NowOrigins returns the NOW() origin default values recorded in o.
func (o ProbeOutcome) NowOrigins() []history.Value { return o.nowOrigins }
