package tablecheck

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The checks run ALTER TABLE, as the other statements, on the state before
// its entry. A statement changes the shape of its table (sqlmodel.TableShape), and
// the entry must write the definition of that shape, the name of RENAME TO,
// and the deletes of the ranges of the keys that the change takes away. The
// change writes no row: a write of a row in the entry is no write of its
// statements, which is a violation of TX-2, and of OP-1 (opcheck.go).
//
// After the entry, the model projects the rows of the table onto the new
// definition (projectRows): by the IDs of the columns and of the fields of
// each Struct. A column that ADD COLUMN added holds the value of the rows
// from before it, which the checks compare with the DEFAULT of the
// statement.
//
// A transaction that ran across RENAME TO or RENAME COLUMN of a table, or of
// a Stream or a Queue of the changes, commits with the names of its
// snapshot: the server builds its writes and its events again with the
// definitions of the commit, which keep the IDs. So when the statements of a
// committed transaction do not run on the state before its entry, the checks
// bind them against the catalog of the state before each rename after the
// start of the transaction (RenameSnapshots), run them by the IDs of that
// binding in the canonical text of the names of the state before the entry,
// which keeps the names of the columns of the results by AS
// (RenamedSteps), and take the first that runs as the entry says
// (checkEntry). An EMIT, or a read of the events of a Stream or a Queue,
// that names an object or a column that the state before the entry does
// not have does not run on that state (MissingNameAt), so a transaction
// whose only statement across the rename is one of those runs in the names
// of its snapshot too. The serial run sends those statements
// (serialValues), and the checks of the Streams compare the events of
// their EMIT statements (CommitStatements).

// CheckAlters checks the table definitions written for ALTER TABLE statements
// of ddl against their expected shapes, returning the dropped-key delete ranges.
// commitStamp is the entry's monotonic commit stamp, which upper-bounds
// DEFAULT NOW() even when the wall clock stepped backward before commit.
// Without it, DEFAULT NOW() has no upper bound.
func CheckAlters(ddl *sqlmodel.DDLBatch, tables map[catalog.ObjectID]*catalog.Table, names map[string]catalog.ObjectID, commitStamp opt.Val[ids.Stamp], add func(invariant, format string, args ...any), addOrigin func(history.Value)) []logentry.TableDeleteRange {
	var ranges []logentry.TableDeleteRange
	altered := ddl.Altered()
	for _, id := range slices.Sorted(maps.Keys(altered)) {
		a := altered[id]
		def := tables[id]
		if def == nil {
			add("TX-2", "does not write the definition of the table %d of its ALTER TABLE statements", id)
			continue
		}
		got, err := checkcore.ShapeOf(def)
		if err != nil {
			add("TX-2", "writes the definition of the table %d, whose columns do not decode: %v", id, err)
			continue
		}
		want := a.Shape.Clone()
		want.Unlink(ddl.UnlinkedIncoming(id, tables))
		want.Link(ddl.AddedIncoming(id, tables, names))
		for _, w := range want.NowColumns() {
			pos, ok := def.ColumnIndex(w.ID)
			if !ok {
				continue
			}
			origin, _ := got.Origin(w.ID)
			v, err := checkcore.OriginValue(def.Columns[pos])
			var at time.Time
			if err == nil && v.Timestamp != nil {
				at, err = history.ParseTimestamp(*v.Timestamp)
			}
			if err != nil || v.Timestamp == nil {
				add("TX-3", "gives the column %s, which ADD COLUMN added with the DEFAULT NOW(), the value %s in the rows from before it, which is no time", w.Name, origin)
				continue
			}
			if stamp, ok := commitStamp.Get(); ok && at.After(stamp.Time().Truncate(time.Microsecond).Add(time.Microsecond-1)) {
				add("TX-7", "gives the column %s, which ADD COLUMN added with the DEFAULT NOW(), the time %s in the rows from before it, after the commit stamp %s of the entry", w.Name, *v.Timestamp, stamp.Time())
			}
			want.SetOrigin(w.ID, origin)
			addOrigin(v)
		}
		if d := sqlmodel.DiffShapes(want, got); d != "" {
			add("TX-2", "writes a definition of the table %d that its ALTER TABLE statements do not give: %s", id, d)
			continue
		}
		spans, err := catalog.DroppedSpans(a.Before, def)
		if err != nil {
			add("TX-2", "writes a definition of the table %d whose dropped keys have no ranges: %v", id, err)
			continue
		}
		for _, s := range spans {
			ranges = append(ranges, logentry.TableDeleteRange{Lower: s.Start, Upper: s.End})
		}
	}
	return ranges
}

// CheckUnlinked checks the definition after of a table whose incoming links
// changed or whose target table was renamed.
func CheckUnlinked(before, after *catalog.Table, unlinked, added []catalog.IncomingTableLink, add func(invariant, format string, args ...any)) {
	verb := "take away"
	switch {
	case len(added) > 0:
		verb = "change"
	case len(unlinked) == 0:
		verb = "rename the tables of"
	}
	if before == nil {
		add("TX-2", "writes the definition of the table %d, whose links the statements of the batch %s, and which the state before the entry does not have", after.ID, verb)
		return
	}
	want, err := checkcore.ShapeOf(before)
	if err != nil {
		add("TX-2", "writes the definition of the table %d, whose columns before the entry do not decode: %v", after.ID, err)
		return
	}
	got, err := checkcore.ShapeOf(after)
	if err != nil {
		add("TX-2", "writes the definition of the table %d, whose columns do not decode: %v", after.ID, err)
		return
	}
	want.Unlink(unlinked)
	want.Link(added)
	if d := sqlmodel.DiffShapes(want, got); d != "" {
		add("TX-2", "writes a definition of the table %d, whose links the statements of the batch %s, that they do not give: %s", after.ID, verb, d)
	}
}

// RenameSnapshots returns the snapshot LSNs before renames occurring between
// operation i's causal lower bound and its commit lsn, newest first.
func RenameSnapshots(h *checkcore.HistoryIndex, model checkcore.ModelView, i int, lsn logentry.LSN) []logentry.LSN {
	lower := h.LowerOf(i)
	renames := model.Renames()
	var out []logentry.LSN
	for k := len(renames) - 1; k >= 0; k-- {
		r := renames[k]
		if r.LSN > lower && r.LSN < lsn && !slices.Contains(out, r.LSN-1) {
			out = append(out, r.LSN-1)
		}
	}
	return out
}

// RenamedSteps binds operation i's statements at snapshot at and unparses them
// into the names of the current model catalog.
func RenamedSteps(h *checkcore.HistoryIndex, model checkcore.ModelView, events checkcore.EventSchemaView, i int, at logentry.LSN) (steps []history.Step, stmts []syntax.Statement, ok bool, err error) {
	tables, err := model.CatalogAt(at)
	if err != nil {
		return nil, nil, false, err
	}
	snap, err := events.EventsCatalog(tables, at)
	if err != nil {
		return nil, nil, false, err
	}
	now, err := events.EventsCatalog(model.CatalogClone(), checkcore.LatestLSN)
	if err != nil {
		return nil, nil, false, err
	}
	steps = slices.Clone(h.Ops[i].Request.Steps())
	for j, st := range steps {
		p, perr := syntax.Parse(st.SQL)
		if perr != nil {
			return nil, nil, false, fmt.Errorf("statement %d of operation %d: %w", j, h.Ops[i].ID, perr)
		}
		if Bindable(p.Statement) {
			var text string
			var err error
			if len(st.StepParams) > 0 {
				params := slices.Clone(st.Params)
				for _, key := range slices.Sorted(maps.Keys(st.StepParams)) {
					if slot, ok := sqlmodel.ParamIndex(key, len(params)); ok && params[slot].IsOmitted() {
						params[slot] = history.NullValue()
					}
				}
				text, err = sqlmodel.UnparseRenamed(snap, now, p.Statement, params)
			} else {
				var b *sqlmodel.Bound
				if b, err = sqlmodel.Bind(snap, p.Statement, st.Params); err == nil {
					text, err = sqlmodel.Unparse(b, now)
				}
			}
			if sqlmodel.MissingName(err) {
				return nil, nil, false, nil
			}
			if err != nil {
				return nil, nil, false, fmt.Errorf("statement %d of operation %d at LSN %d: %w", j, h.Ops[i].ID, at, err)
			}
			steps[j].SQL = text
			if p, perr = syntax.Parse(text); perr != nil {
				return nil, nil, false, fmt.Errorf("the text %q of statement %d of operation %d: %w", text, j, h.Ops[i].ID, perr)
			}
		}
		stmt := p.Statement
		if len(st.StepParams) == 0 {
			var err error
			stmt, err = sqlmodel.Resolve(p.Statement, st.Params)
			if err != nil {
				return nil, nil, false, fmt.Errorf("statement %d of operation %d: %w", j, h.Ops[i].ID, err)
			}
		}
		stmts = append(stmts, stmt)
	}
	return steps, stmts, true, nil
}

// CommitStatements returns the steps and statements of operation i as its last
// commit ran them (rebound across renames when present in h.BoundSteps).
func CommitStatements(h *checkcore.HistoryIndex, i int) ([]history.Step, []syntax.Statement, error) {
	own := h.Ops[i].Request.Steps()
	lsns := h.Committed[i]
	if len(lsns) == 0 {
		return own, h.Statements[i], nil
	}
	steps, ok := h.BoundSteps[lsns[len(lsns)-1]]
	if !ok {
		return own, h.Statements[i], nil
	}
	out := make([]syntax.Statement, len(steps))
	for j, st := range steps {
		p, perr := syntax.Parse(st.SQL)
		if perr != nil {
			return nil, nil, fmt.Errorf("statement %d of operation %d: %w", j, h.Ops[i].ID, perr)
		}
		stmt := p.Statement
		if len(st.StepParams) == 0 {
			var err error
			stmt, err = sqlmodel.Resolve(p.Statement, st.Params)
			if err != nil {
				return nil, nil, fmt.Errorf("statement %d of operation %d: %w", j, h.Ops[i].ID, err)
			}
		}
		out[j] = stmt
	}
	return steps, out, nil
}

// Bindable reports whether sqlmodel.Bind binds s against a catalog of tables,
// Streams, and Queues.
func Bindable(s syntax.Statement) bool {
	switch s := s.(type) {
	case *syntax.Query:
		_, consumers := checkcore.ConsumerRead(s)
		return !consumers
	case *syntax.Insert:
		return s.Table != nil
	case *syntax.Update, *syntax.Emit:
		return true
	case *syntax.Delete:
		return s.Table != nil
	}
	return false
}
