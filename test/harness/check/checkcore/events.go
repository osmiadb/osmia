package checkcore

import (
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// WantEvent is an event that a batch emits, as its statements and its
// EmitMutations give it. Step is the statement of an EMIT, or -1 for an
// EmitMutation. Vis is its visibility, and DLQTarget the Consumer or the
// Queue whose DLQ an INSERT INTO dead_letters() puts the event in, or "":
// neither is a part of the content of the event.
type WantEvent struct {
	Stream      string
	Typ         string
	HasKey      bool
	OrderingKey string
	HasName     bool
	Name        string
	Headers     string
	Payload     string
	// Cols is the text of the values of the columns of the event
	// (EventValuesText), or "" for an event of an object of the changes.
	Cols string
	// Tick is the trigger of a tick of a Schedule (TickTrigger), or "" for
	// an event of a Stream or a Queue.
	Tick      string
	Step      int
	Vis       WantVis
	DLQTarget string
}

// Content returns w without its step, its visibility, and its DLQ, as the
// checks compare the content of an event.
func (w WantEvent) Content() WantEvent {
	w.Step, w.Vis, w.DLQTarget = 0, WantVis{}, ""
	return w
}

// WantVis is the visibility of an event that a batch emits: VISIBLE AFTER
// after, or VISIBLE AT at, in microseconds, or neither. Ignore says ON
// CONFLICT IGNORE, Receipt RETURNING receipt, and Committed RETURNING seq,
// emitted_at, visible_at, receipt.
type WantVis struct {
	After, At bool
	Micros    int64
	Ignore    bool
	Receipt   bool
	Committed bool
	// Skips says that the EMIT has ON ROW ERROR SKIP, and Row is the input
	// row of the event.
	Skips bool
	Row   int
}

// Given reports whether the event has VISIBLE AT or VISIBLE AFTER, which give
// it a receipt.
func (v WantVis) Given() bool { return v.After || v.At }

// VisibleAt returns the visible_at of an event with v emitted at emitted.
func (v WantVis) VisibleAt(emitted int64) int64 {
	switch {
	case v.After && v.Micros > 0:
		return emitted + v.Micros
	case v.At && v.Micros > emitted:
		return v.Micros
	}
	return emitted
}

// EmitRows returns the column values of t for each row of EMIT s with params
// in a batch of tenant ref tn, returning *sqlmodel.FailError when a row fails.
func EmitRows(m ModelView, t *catalog.Table, s *syntax.Emit, params []history.Value, tn string) ([][]history.Value, error) {
	rows, err := EmitRowOutcomes(m, t, s, params, tn)
	if err != nil {
		return nil, err
	}
	out := make([][]history.Value, 0, len(rows))
	for _, r := range rows {
		if r.Failed {
			return nil, &sqlmodel.FailError{Fails: r.Fails, What: "a row of the EMIT"}
		}
		out = append(out, r.Values)
	}
	return out, nil
}

// EmitRowOutcomes returns each row outcome of EMIT s with params in a batch of
// tenant ref tn into the object whose events have shape t.
func EmitRowOutcomes(m ModelView, t *catalog.Table, s *syntax.Emit, params []history.Value, tn string) ([]sqlmodel.EmitRow, error) {
	cat := m.CatalogClone()
	if err := cat.PutTable(s.Stream.Name.Name, t); err != nil {
		return nil, err
	}
	b, err := sqlmodel.Bind(cat, s, params)
	if err != nil {
		return nil, err
	}
	return sqlmodel.NewTx(sqlmodel.NewState(cat), tn, m.TenantLayout(), sqlmodel.TxOptions{}).Emit(b)
}

// MapHeaders renders a Map of header entries into a canonical string.
func MapHeaders(entries []history.MapEntry) (string, error) {
	m := make(map[string]string, len(entries))
	for _, en := range entries {
		if en.Key.String == nil || en.Value.String == nil {
			return "", errors.New("a header is not a STRING with a STRING value")
		}
		m[*en.Key.String] = *en.Value.String
	}
	return HeadersText(m), nil
}

// HeadersText renders headers m in a deterministic canonical form.
func HeadersText(m map[string]string) string {
	var b strings.Builder
	for _, name := range slices.Sorted(maps.Keys(m)) {
		fmt.Fprintf(&b, "%q=%q;", name, m[name])
	}
	return b.String()
}

// RowEvent returns w populated with the type, payload, and column text from row.
func RowEvent(t *catalog.Table, w WantEvent, row []history.Value) WantEvent {
	if k, ok := t.ColumnIndexByName("type"); ok && row[k].String != nil {
		w.Typ = *row[k].String
	}
	if k, ok := t.ColumnIndexByName("payload"); ok && row[k].Bytes != nil {
		b, err := hex.DecodeString(*row[k].Bytes)
		if err != nil {
			b = []byte("<a payload that does not decode>")
		}
		w.Payload = string(b)
	}
	w.Cols = EventValuesText(t.Columns, row)
	return w
}

// OnlyStreamReads reports whether stmts is non-empty and every statement reads
// a Stream or a Consumer DLQ.
func OnlyStreamReads(stmts []syntax.Statement) bool {
	for _, s := range stmts {
		_, consumers := ConsumerRead(s)
		if _, _, ok := StreamRead(s); !ok && !consumers {
			return false
		}
	}
	return len(stmts) > 0
}

// SelectsAll reports whether q is SELECT *.
func SelectsAll(q *syntax.Query) bool {
	items := q.Selects[0].Items
	return len(items) == 1 && items[0].Star && items[0].Table == nil
}

// StripEmitHeaders returns a shallow copy of a VALUES EMIT statement with any
// writable _headers column and matching tuple elements removed, plus the removed
// column index when present.
func StripEmitHeaders(s *syntax.Emit) (*syntax.Emit, opt.Val[int]) {
	if s == nil || s.From != nil || s.Query != nil {
		return s, opt.None[int]()
	}
	colIdx := slices.IndexFunc(s.Columns, func(id *syntax.Ident) bool { return id.Name == "_headers" })
	if colIdx < 0 {
		return s, opt.None[int]()
	}
	vals := make([][]syntax.Expr, len(s.Values))
	for r, tuple := range s.Values {
		if colIdx >= len(tuple) {
			return s, opt.None[int]()
		}
		row := make([]syntax.Expr, 0, len(tuple)-1)
		row = append(row, tuple[:colIdx]...)
		row = append(row, tuple[colIdx+1:]...)
		vals[r] = row
	}
	clone := *s
	cols := make([]*syntax.Ident, 0, len(s.Columns)-1)
	cols = append(cols, s.Columns[:colIdx]...)
	cols = append(cols, s.Columns[colIdx+1:]...)
	clone.Columns = cols
	clone.Values = vals
	return &clone, opt.Some(colIdx)
}

// WholeRead reports whether q reads every event of its Stream in a single page.
func WholeRead(q *syntax.Query, step history.Step) bool {
	return q.Selects[0].Where == nil && q.Limit == nil && len(step.Params) == 0 && step.PageSize == 0
}

// CrossTenantRead reports whether s is a CROSS TENANT query.
func CrossTenantRead(s syntax.Statement) bool {
	q, ok := s.(*syntax.Query)
	return ok && q.CrossTenant
}

// ScheduleQueue returns the synthetic Queue definition that delivers the ticks
// of Schedule d.
func ScheduleQueue(d *catalog.Schedule) *catalog.Queue {
	return &catalog.Queue{
		ID:             d.ID,
		MaxSize:        opt.Some(d.MaxSizeBytes),
		DeliveryPolicy: d.DeliveryPolicy,
	}
}
