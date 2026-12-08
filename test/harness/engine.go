package harness

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"regexp"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// The checks of the invariants of the storage engine of the Table / State
// layer.
//
//   - The test-only build of the storage engine checks SE-3, SE-4, SE-5,
//     SE-7, and SE-11 itself, at each step and at each open. A violation
//     breaks the engine with an error that names the invariant, and the DB
//     stops with bug_detected. CheckStop reports such a stop as a violation
//     of that invariant.
//   - CheckOpened checks SE-1 on the Table / State layer that a start opens
//     after a crash, before the State Machine applies an entry. It also
//     checks that the Stream layer holds the events of the entries up to the
//     same LSN, and no more: the Table / State layer is the root of the
//     durable state, and every layer starts at its LSN. A stream that holds
//     another number of events breaks TX-2 at the unit of an entry.
//   - CheckViews checks SE-2 on the views of the state that a life held
//     while the State Machine applied later entries.
//   - A run of a fault on a server checks SE-6 after a changed byte of a
//     committed file of the storage engine, and SE-10 after a failed write
//     to such a file.
//
// SE-8 and SE-9 need a clock that moves a day, and two runs of the same
// calls, which a load at the same time as faults does not make. The scale
// check of the dropped tables and a test of the storage engine check them.

// CheckNameEngine is the name of the checks of the storage engine.
const CheckNameEngine = "engine"

// The names of the storage engine in the data directory of the State
// Machine: the directory of the Table / State layer.
const engineDir = "kv"

// engineInvariant finds the name of an invariant of the storage engine, in
// parentheses, in the text of a failure that the engine found.
var engineInvariant = regexp.MustCompile(`\((SE-[0-9]+)\)`)

// TableState is the Table / State layer at the LSN of one entry: what a
// start opens after a crash, or what a view reads.
type TableState struct {
	// LSN is the LSN of the entry whose writes the layer holds last.
	LSN logentry.LSN `json:"lsn"`
	// Tables maps each key of the layer to its value.
	Tables map[string]string `json:"tables"`
	// Streams holds the events of each stream of the Stream layer that a
	// start opened or that a view read through StreamRoot/StreamEvent, that
	// are not deleted.
	Streams map[logentry.StreamID][]StreamEvent `json:"streams,omitempty"`
	// StreamError records any StreamRoot/StreamEvent error or missing
	// ErrNoEvent on deleted/unborn/dropped stream endpoints seen by a view.
	StreamError string `json:"stream_error,omitempty"`
	// Columnar holds the rows of each table of the Columnar Store that a
	// view read: none for a start. ColumnarError says why a view did not
	// read them.
	Columnar      map[uint64][]columnar.Row `json:"columnar,omitempty"`
	ColumnarError string                    `json:"columnar_error,omitempty"`
	// CatalogVersion, HasDigest, Digest, and DigestError capture the pinned
	// catalog version and 4-domain View.Digest() of a view.
	CatalogVersion logentry.LSN        `json:"catalog_version,omitzero"`
	HasDigest      bool                `json:"has_digest,omitzero"`
	Digest         statemachine.Digest `json:"digest,omitzero"`
	DigestError    string              `json:"digest_error,omitempty"`
}

// readOpened returns the LSN of the applied record of tables, its keys and
// values, and the events of streams: the two layers as a start opened them.
func readOpened(tables kv.Store, streams *stream.Store) (TableState, error) {
	record, err := tables.Applied()
	if err != nil {
		return TableState{}, fmt.Errorf("read the applied record of the table / state layer: %w", err)
	}
	var lsn logentry.LSN
	if record != nil {
		var r internalv1.AppliedRecord
		if err := proto.Unmarshal(record, &r); err != nil {
			return TableState{}, fmt.Errorf("decode the applied record of the table / state layer: %w", err)
		}
		lsn = logentry.LSN(r.GetLsn())
	}
	ts := TableState{LSN: lsn, Tables: map[string]string{}}
	if err := tables.Scan(nil, nil, func(key, value []byte) error {
		ts.Tables[string(key)] = string(value)
		return nil
	}); err != nil {
		return TableState{}, fmt.Errorf("read the table / state layer: %w", err)
	}
	m, err := ReadLayers(tables, streams)
	if err != nil {
		return TableState{}, err
	}
	ts.Streams = m.Streams
	return ts, nil
}

// CheckOpened checks SE-1 on opened, the Table / State layer that a start
// opened after a crash: it holds exactly the writes of the committed entries
// up to the LSN of its applied record. It checks TX-2 on the Stream layer
// that the start opened: it holds exactly the events of the same entries.
// commits are the committed entries in LSN order.
func CheckOpened(commits []Commit, opened TableState) []Violation {
	vs := checkTables("SE-1", "the table / state layer that the start opened", commits, opened)
	if opened.Streams == nil || len(vs) > 0 {
		return vs
	}
	m, err := ModelOf(commits, opened.LSN)
	if err != nil {
		return vs
	}
	for _, id := range slices.Sorted(maps.Keys(m.Streams)) {
		if got, want := len(opened.Streams[id]), len(m.Streams[id]); got != want || !slices.Equal(opened.Streams[id], m.Streams[id]) {
			vs = append(vs, Violation{Check: CheckNameEngine, Invariant: "TX-2", Message: fmt.Sprintf("stream %d that the start opened has %d events, and the committed entries up to LSN %d, the LSN of the table / state layer, leave %d", id, got, opened.LSN, want)})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(opened.Streams)) {
		if _, ok := m.Streams[id]; !ok {
			vs = append(vs, Violation{Check: CheckNameEngine, Invariant: "TX-2", Message: fmt.Sprintf("stream %d that the start opened has %d events, and the committed entries up to LSN %d, the LSN of the table / state layer, leave none", id, len(opened.Streams[id]), opened.LSN)})
		}
	}
	return vs
}

// CheckViews checks SE-2 on views, the reads of views that a life held while
// the State Machine applied later entries: each read the writes of the
// committed entries up to its LSN, and none of a later entry, including
// StreamRoot/StreamEvent pinning, CatalogVersion, and View.Digest(). It also
// checks CL-2 on the rows of the Columnar Store that each view read, while
// the State Machine flushed its MemParts, and merged and rewrote its parts.
func CheckViews(commits []Commit, views []TableState) []Violation {
	var vs []Violation
	wantDigests, wantCatalogs := expectedViewMetadata(commits, views)
	for _, v := range views {
		vs = append(vs, checkTables("SE-2", fmt.Sprintf("the view at LSN %d", v.LSN), commits, v)...)
		vs = append(vs, checkViewRows(commits, v)...)
		vs = append(vs, checkViewStreams(commits, v)...)
		if v.HasDigest {
			if wantCat, ok := wantCatalogs[v.LSN]; ok && v.CatalogVersion != wantCat {
				vs = append(vs, Violation{
					Check:     CheckNameEngine,
					Invariant: "SE-2",
					Message:   fmt.Sprintf("the view at LSN %d reported catalog version %d, want %d", v.LSN, v.CatalogVersion, wantCat),
				})
			}
			switch {
			case v.DigestError != "":
				vs = append(vs, Violation{
					Check:     CheckNameEngine,
					Invariant: "SE-2",
					Message:   fmt.Sprintf("the view at LSN %d failed Digest(): %s", v.LSN, v.DigestError),
				})
			default:
				if wantDig, ok := wantDigests[v.LSN]; ok && v.Digest != wantDig {
					vs = append(vs, Violation{
						Check:     CheckNameEngine,
						Invariant: "SE-2",
						Message:   fmt.Sprintf("the view at LSN %d computed digest %s, want %s", v.LSN, v.Digest, wantDig),
					})
				}
			}
		}
	}
	return vs
}

// checkViewStreams checks SE-2 on the StreamRoot and StreamEvent reads of a
// view against ModelOf(commits, v.LSN).
func checkViewStreams(commits []Commit, v TableState) []Violation {
	var vs []Violation
	if v.StreamError != "" {
		return []Violation{{
			Check:     CheckNameEngine,
			Invariant: "SE-2",
			Message:   fmt.Sprintf("the view at LSN %d stream check failed: %s", v.LSN, v.StreamError),
		}}
	}
	if v.Streams == nil {
		return nil
	}
	m, err := ModelOf(commits, v.LSN)
	if err != nil {
		return nil
	}
	for _, id := range slices.Sorted(maps.Keys(m.Streams)) {
		if got, want := v.Streams[id], m.Streams[id]; len(got) != len(want) || !slices.Equal(got, want) {
			vs = append(vs, Violation{
				Check:     CheckNameEngine,
				Invariant: "SE-2",
				Message:   fmt.Sprintf("stream %d of the view at LSN %d has %d events, and the committed entries up to LSN %d leave %d", id, v.LSN, len(got), v.LSN, len(want)),
			})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(v.Streams)) {
		if _, ok := m.Streams[id]; !ok {
			vs = append(vs, Violation{
				Check:     CheckNameEngine,
				Invariant: "SE-2",
				Message:   fmt.Sprintf("stream %d of the view at LSN %d has %d events, and the committed entries up to LSN %d leave none", id, v.LSN, len(v.Streams[id]), v.LSN),
			})
		}
	}
	return vs
}

// expectedViewMetadata replays commits once through a fresh State Machine to
// compute the reference Machine.Digest() and catalog version for every unique
// LSN requested by views with HasDigest set.
func expectedViewMetadata(commits []Commit, views []TableState) (map[logentry.LSN]statemachine.Digest, map[logentry.LSN]logentry.LSN) {
	need := map[logentry.LSN]bool{}
	var maxNeed logentry.LSN
	for _, v := range views {
		if v.HasDigest {
			need[v.LSN] = true
			maxNeed = max(maxNeed, v.LSN)
		}
	}
	if len(need) == 0 {
		return nil, nil
	}
	digests := make(map[logentry.LSN]statemachine.Digest, len(need))
	catalogs := make(map[logentry.LSN]logentry.LSN, len(need))
	m, err := newMachine()
	if err != nil {
		return nil, nil
	}
	defer func() { _ = m.Close() }()
	var cat logentry.LSN
	if need[0] {
		if d, derr := m.Digest(); derr == nil {
			digests[0] = d
			catalogs[0] = 0
		}
	}
	for _, c := range commits {
		if c.LSN > maxNeed {
			break
		}
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			break
		}
		if e.CatalogVersion > 0 {
			cat = e.CatalogVersion
		} else if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
			cat = c.LSN
		}
		if err := m.Apply(c.LSN, c.Data); err != nil {
			break
		}
		if need[c.LSN] {
			if d, derr := m.Digest(); derr == nil {
				digests[c.LSN] = d
				catalogs[c.LSN] = cat
			}
		}
	}
	return digests, catalogs
}

// checkTables returns the violations of invariant when the keys and the
// values of got, which what names, are not those that the committed entries
// up to the LSN of got write. It leaves out the keys of the kinds
// columnar_part and columnar_tombstone, which the State Machine writes for
// the files of the Columnar Store and the model does not build. The
// messages name the keys, and not the values.
func checkTables(invariant, what string, commits []Commit, got TableState) []Violation {
	var vs []Violation
	add := func(format string, args ...any) {
		vs = append(vs, Violation{Check: CheckNameEngine, Invariant: invariant, Message: fmt.Sprintf(format, args...)})
	}
	want := map[string]string{}
	if got.LSN > 0 {
		m, err := ModelOf(commits, got.LSN)
		if err != nil {
			add("%s holds the writes up to LSN %d, and the committed entries build no model at that LSN: %v", what, got.LSN, err)
			return vs
		}
		want = m.Tables
	}
	keys := slices.Sorted(maps.Keys(want))
	for k := range got.Tables {
		if _, ok := want[k]; !ok && !columnarKey([]byte(k)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		w, inModel := want[k]
		g, inLayer := got.Tables[k]
		switch {
		case !inLayer:
			add("%s, at LSN %d, has no value at key %q, and the committed entries up to that LSN put one there", what, got.LSN, k)
		case !inModel:
			add("%s, at LSN %d, has a value at key %q, and the committed entries up to that LSN leave no value there", what, got.LSN, k)
		case g != w:
			add("%s, at LSN %d, has a value of %d bytes at key %q, which is not the value of %d bytes that the committed entries up to that LSN put there", what, got.LSN, len(g), k, len(w))
		}
	}
	return vs
}

// engineFailure returns the violation of an invariant of the storage engine
// that err names: the storage engine of the test-only build in this process
// found it while the harness read a state. ok is false when err names no
// such invariant.
func engineFailure(err error) (_ Violation, ok bool) {
	if err == nil {
		return Violation{}, false
	}
	m := engineInvariant.FindStringSubmatch(err.Error())
	if m == nil {
		return Violation{}, false
	}
	return Violation{Check: CheckNameEngine, Invariant: m[1], Message: fmt.Sprintf("the storage engine of the harness found a violation of %s while it read a state of the run: %v", m[1], err)}, true
}

// jsonTableState is a TableState as JSON holds it: its tables in
// hexadecimal, as in a Model.
type jsonTableState struct {
	LSN            logentry.LSN                        `json:"lsn"`
	Tables         map[string]string                   `json:"tables"`
	Streams        map[logentry.StreamID][]StreamEvent `json:"streams,omitempty"`
	StreamError    string                              `json:"stream_error,omitempty"`
	Columnar       map[uint64][]columnar.Row           `json:"columnar,omitempty"`
	ColumnarError  string                              `json:"columnar_error,omitempty"`
	CatalogVersion logentry.LSN                        `json:"catalog_version,omitzero"`
	HasDigest      bool                                `json:"has_digest,omitzero"`
	Digest         statemachine.Digest                 `json:"digest,omitzero"`
	DigestError    string                              `json:"digest_error,omitempty"`
}

// MarshalJSON writes s with the keys and the values of its tables in
// hexadecimal.
func (s TableState) MarshalJSON() ([]byte, error) {
	return json.Marshal(jsonTableState{
		LSN: s.LSN, Tables: hexTables(s.Tables), Streams: s.Streams, StreamError: s.StreamError,
		Columnar: s.Columnar, ColumnarError: s.ColumnarError,
		CatalogVersion: s.CatalogVersion, HasDigest: s.HasDigest, Digest: s.Digest, DigestError: s.DigestError,
	})
}

// UnmarshalJSON reads a TableState that MarshalJSON wrote.
func (s *TableState) UnmarshalJSON(b []byte) error {
	var j jsonTableState
	if err := json.Unmarshal(b, &j); err != nil {
		return err
	}
	tables, err := unhexTables(j.Tables)
	if err != nil {
		return err
	}
	s.LSN, s.Tables, s.Streams, s.StreamError = j.LSN, tables, j.Streams, j.StreamError
	s.Columnar, s.ColumnarError = j.Columnar, j.ColumnarError
	s.CatalogVersion, s.HasDigest, s.Digest, s.DigestError = j.CatalogVersion, j.HasDigest, j.Digest, j.DigestError
	return nil
}
