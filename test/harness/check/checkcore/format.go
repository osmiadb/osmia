package checkcore

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// LatestLSN is an LSN after every commit: the definitions of the objects of
// the changes at it are their last ones.
const LatestLSN = logentry.LSN(math.MaxUint64 - 1)

func errNoTable(name string) error {
	return fmt.Errorf("%w %s", sqlmodel.ErrNoTable, name)
}

// AltEventsPrefix begins the name of each Stream and each Queue of the
// changes, and of no other object.
const AltEventsPrefix = "alt_ev_"

// IsAlterEventsName reports whether name is the name of a Stream or a Queue
// of the changes.
func IsAlterEventsName(name string) bool { return strings.HasPrefix(name, AltEventsPrefix) }

// EventIDText returns the event ID id in the standard form of a UUID.
func EventIDText(id [16]byte) string {
	h := hex.EncodeToString(id[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// DescribeTenant returns the tenant of an event for a message.
func DescribeTenant(has bool, tn string) string {
	if !has {
		return "of no tenant"
	}
	return "of the tenant " + tn
}

// TickTag returns the tag of the tick with the event ID id, as the checks
// name a tick, which has no payload.
func TickTag(id string) string { return "<the tick " + id + ">" }

// IsCronTick reports whether an event is a tick that the automatic firing of
// a Schedule appended.
func IsCronTick(tick opt.Val[logentry.TickTrigger]) bool {
	trigger, ok := tick.Get()
	return ok && trigger == logentry.TickCron
}

// EventText returns the type and the payload of the event e of the load,
// which the bytes of its columns hold, or a description of bytes that are
// not such columns in place of each.
func EventText(e logentry.StreamEvent) (typ, payload string) {
	typ, payload, err := workload.EventColumns(e.Payload.Bytes())
	if err != nil {
		bad := fmt.Sprintf("<columns of %d bytes that do not decode: %v>", e.Payload.Len(), err)
		return bad, bad
	}
	return typ, payload
}

// PayloadTag returns the tag at the start of a payload of the load, or a
// description of a payload without one.
func PayloadTag(p []byte) string {
	if i := bytes.IndexByte(p, ';'); i > 0 && i < 32 {
		return string(p[:i])
	}
	return fmt.Sprintf("<a payload of %d bytes without a tag>", len(p))
}

// EventSize returns the size of the event e that the limits of a Stream
// count: the bytes of its columns, and of the name and the value of each of
// its headers, and at least 64 bytes.
func EventSize(e logentry.StreamEvent) uint64 {
	n := uint64(e.Payload.Len())
	for _, h := range e.Headers {
		n += uint64(len(h.Name) + h.Value.Len())
	}
	return max(n, 64)
}

// GroupRef returns the tenant ref of tn under layout, or "" for no tenant.
func GroupRef(layout sqlmodel.TenantLayout, tn keyspace.Tenant) string {
	id, has := tn.ID()
	if !has {
		return ""
	}
	return layout.Ref(tn.TypeID(), id)
}

// TickTrigger returns the value of _trigger of a tick with the trigger t.
func TickTrigger(t logentry.TickTrigger) string {
	switch t {
	case logentry.TickCron:
		return "cron"
	case logentry.TickManual:
		return "manual"
	}
	return fmt.Sprintf("<the trigger %d>", t)
}

// MicrosText returns the text of a time in microseconds since the Unix
// epoch.
func MicrosText(us int64) string { return time.UnixMicro(us).UTC().Format(time.RFC3339Nano) }

// FormatCandidateLSNs renders candidate commit LSNs for diagnostic messages.
func FormatCandidateLSNs(lsns []logentry.LSN) string {
	var b strings.Builder
	for k, lsn := range lsns {
		if k > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", lsn)
	}
	return b.String()
}

// StreamRead returns the name of the Stream that the statement s reads, and
// whether it is a read of a Stream of the load: of its visible events, or of
// its scheduled events with scheduled_events(), which scheduled says.
func StreamRead(s syntax.Statement) (name string, scheduled, ok bool) {
	q, ok := s.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || q.Selects[0].From == nil {
		return "", false, false
	}
	if f, isFunc := q.Selects[0].From.First.(*syntax.TableFunc); isFunc {
		if f.Name.Name != "scheduled_events" || len(f.Args) != 1 {
			return "", false, false
		}
		c, isCol := f.Args[0].(*syntax.ColumnRef)
		if !isCol || len(c.Parts) != 1 || !workload.IsStreamName(c.Parts[0].Name) && !IsAlterEventsName(c.Parts[0].Name) {
			return "", false, false
		}
		return c.Parts[0].Name, true, true
	}
	name, _, err := FromName(q.Selects[0].From.First)
	if err != nil || !workload.IsStreamName(name) && !IsAlterEventsName(name) {
		return "", false, false
	}
	return name, false, true
}

// ConsumerRead returns the Consumer whose DLQ the statement s reads with
// dead_letters(), or "" with ok for a read of a view of the namespace
// system, whose rows the check does not model.
func ConsumerRead(s syntax.Statement) (consumer string, ok bool) {
	q, isQuery := s.(*syntax.Query)
	if !isQuery || len(q.Selects) != 1 || q.Selects[0].From == nil {
		return "", false
	}
	if f, isFunc := q.Selects[0].From.First.(*syntax.TableFunc); isFunc {
		if (f.Name.Name == "unsettled_events" || f.Name.Name == "completed_events") && len(f.Args) == 1 {
			return "", true
		}
		if f.Name.Name != "dead_letters" || len(f.Args) != 1 {
			return "", false
		}
		col, isCol := f.Args[0].(*syntax.ColumnRef)
		if !isCol || len(col.Parts) != 1 {
			return "", false
		}
		return col.Parts[0].Name, true
	}
	t, isTable := q.Selects[0].From.First.(*syntax.TableName)
	if !isTable || t.Name.Schema == nil || t.Name.Schema.Name != "system" {
		return "", false
	}
	return "", true
}

// EventAlters reports whether steps are ALTER STREAM and ALTER QUEUE
// statements of the objects of the changes.
func EventAlters(steps []history.Step) bool {
	if len(steps) == 0 {
		return false
	}
	for _, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		switch s := p.Statement.(type) {
		case *syntax.AlterStream:
			if !IsAlterEventsName(s.Name.Name.Name) {
				return false
			}
		case *syntax.AlterQueue:
			if !IsAlterEventsName(s.Name.Name.Name) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// DecodeEventValues returns the values of the columns cols of the event
// whose columns are the bytes data.
func DecodeEventValues(cols []catalog.Column, data []byte) ([]history.Value, error) {
	typed := make([]types.Value, len(cols))
	if err := codec.DecodeEventColumnsInto(cols, nil, data, typed); err != nil {
		return nil, err
	}
	out := make([]history.Value, len(cols))
	for k, col := range cols {
		var err error
		if out[k], err = sqlmodel.ValueOf(typed[k], col.Type); err != nil {
			return nil, fmt.Errorf("the column %s: %w", col.Name, err)
		}
	}
	return out, nil
}

// EventValuesText returns the text of the values of the columns cols, by
// their IDs, which the checks of the Streams compare as the payload.
func EventValuesText(cols []catalog.Column, values []history.Value) string {
	var b strings.Builder
	for k, col := range cols {
		fmt.Fprintf(&b, "%d=%s;", col.ID, history.RowText([]history.Value{values[k]}))
	}
	return b.String()
}

// Replayed reports whether op got the first response of its key replayed.
func Replayed(op history.Op) bool { return op.Response != nil && op.Response.Replayed }

// Results returns the results that the client of op got for its statements,
// in their order: of a batch or a Query that succeeded, and of a
// Transaction whatever its outcome.
func Results(op history.Op) []history.StepResult {
	if op.Response == nil || Replayed(op) || op.Outcome != history.OK && op.Request.Method() != history.MethodTransaction {
		return nil
	}
	return op.Response.Results
}

// DescribeError returns the reason or the code of the error of op, or how
// a Transaction without either ended.
func DescribeError(op history.Op) string {
	switch {
	case op.Reason != "":
		return op.Reason
	case op.Code != "":
		return "the code " + op.Code
	case op.Finish == history.FinishRollback:
		return "its RollbackTx"
	case op.Cut:
		return "a cut of its connection before CommitTx"
	}
	return op.Error
}

// DescribeRowDiff says which rows of the sorted lists of rows a and b only
// one of them has, in a form for a message. aName and bName name the lists.
func DescribeRowDiff(aName string, a []string, bName string, b []string) string {
	var onlyA, onlyB []string
	for i, j := 0, 0; i < len(a) || j < len(b); {
		switch {
		case j == len(b) || i < len(a) && a[i] < b[j]:
			onlyA = append(onlyA, a[i])
			i++
		case i == len(a) || b[j] < a[i]:
			onlyB = append(onlyB, b[j])
			j++
		default:
			i++
			j++
		}
	}
	describe := func(rows []string) string {
		if len(rows) == 0 {
			return "0"
		}
		return fmt.Sprintf("%d, such as %s", len(rows), rows[0])
	}
	return fmt.Sprintf("rows only in %s: %s; rows only in %s: %s", aName, describe(onlyA), bName, describe(onlyB))
}

// DiffResponses says how got, the answer of the serial run, differs from
// want, the answer of the run, as the end of a sentence about the request.
func DiffResponses(want, got *history.Response, steps []history.Step) string {
	if len(want.Results) != len(got.Results) {
		return fmt.Sprintf("has %d results, and %d in the serial run", len(want.Results), len(got.Results))
	}
	for j, w := range want.Results {
		g := got.Results[j]
		if j < len(steps) && steps[j].PageSize > 0 {
			if !slices.Equal(w.Columns, g.Columns) {
				return fmt.Sprintf("gives the columns %v for statement %d, and %v in the serial run", w.Columns, j, g.Columns)
			}
			if d := diffPage(w, g, steps[j], j); d != "" {
				return d
			}
			continue
		}
		if w.MatchedCount != g.MatchedCount {
			return fmt.Sprintf("gives matched_count %d for statement %d, and %d in the serial run", w.MatchedCount, j, g.MatchedCount)
		}
		if w.ChangedCount != g.ChangedCount {
			return fmt.Sprintf("gives changed_count %d for statement %d, and %d in the serial run", w.ChangedCount, j, g.ChangedCount)
		}
		if !slices.Equal(w.Columns, g.Columns) {
			return fmt.Sprintf("gives the columns %v for statement %d, and %v in the serial run", w.Columns, j, g.Columns)
		}
		if j < len(steps) && anyRows(steps[j].SQL) {
			if len(w.Rows) != len(g.Rows) {
				return fmt.Sprintf("gives %d rows for statement %d, with LIMIT and without ORDER BY, and %d in the serial run", len(w.Rows), j, len(g.Rows))
			}
			continue
		}
		if a, b := history.RowSet(w.Rows), history.RowSet(g.Rows); !slices.Equal(a, b) {
			return fmt.Sprintf("gives other rows for statement %d than the serial run: %s", j, DescribeRowDiff("the run", a, "the serial run", b))
		}
	}
	if len(want.Emits) != len(got.Emits) {
		return fmt.Sprintf("gives %d emits, and %d in the serial run", len(want.Emits), len(got.Emits))
	}
	for k, w := range want.Emits {
		g := got.Emits[k]
		if w.Ignored != g.Ignored {
			return fmt.Sprintf("gives ignored=%t for emit %d, and %t in the serial run", w.Ignored, k, g.Ignored)
		}
		if w.Seq != g.Seq {
			return fmt.Sprintf("gives seq %d for emit %d, and %d in the serial run", w.Seq, k, g.Seq)
		}
		if w.EventID != g.EventID {
			return fmt.Sprintf("gives event_id %q for emit %d, and %q in the serial run", w.EventID, k, g.EventID)
		}
		if w.Receipt != g.Receipt {
			return fmt.Sprintf("gives receipt %q for emit %d, and %q in the serial run", w.Receipt, k, g.Receipt)
		}
	}
	return ""
}

func diffPage(w, g history.StepResult, step history.Step, j int) string {
	aheadName, backName := "next_page_token", "prev_page_token"
	ahead := func(r history.StepResult) bool { return r.NextPageToken != "" }
	back := func(r history.StepResult) bool { return r.PrevPageToken != "" }
	backward := step.PageDir == history.PageBackward
	if backward {
		aheadName, backName = backName, aheadName
		ahead, back = back, ahead
	}
	if back(w) != back(g) {
		return fmt.Sprintf("gives %s=%t for paginated statement %d, and %t in the serial run", backName, back(w), j, back(g))
	}
	if len(w.Rows) == len(g.Rows) && w.MatchedCount != g.MatchedCount || len(w.Rows) != len(g.Rows) && (w.MatchedCount != uint64(len(w.Rows)) || g.MatchedCount != uint64(len(g.Rows))) {
		return fmt.Sprintf("gives matched_count %d for statement %d, and %d in the serial run", w.MatchedCount, j, g.MatchedCount)
	}
	if w.ChangedCount != g.ChangedCount {
		return fmt.Sprintf("gives changed_count %d for statement %d, and %d in the serial run", w.ChangedCount, j, g.ChangedCount)
	}
	short, long := w.Rows, g.Rows
	cut := ahead(w) && len(w.Rows) < int(step.PageSize)
	if len(g.Rows) < len(w.Rows) {
		short, long = g.Rows, w.Rows
		cut = ahead(g) && len(g.Rows) < int(step.PageSize)
	}
	if len(short) < len(long) && len(long) > int(step.PageSize) {
		return fmt.Sprintf("gives %d rows for paginated statement %d, and %d in the serial run, and page_size is %d", len(w.Rows), j, len(g.Rows), step.PageSize)
	}
	if len(short) < len(long) && !cut {
		return fmt.Sprintf("gives %d rows for paginated statement %d, and %d in the serial run, and the page with fewer rows did not stop at the limit of its scan", len(w.Rows), j, len(g.Rows))
	}
	off := 0
	if backward {
		off = len(long) - len(short)
	}
	for r := range short {
		if a, b := history.RowText(short[r]), history.RowText(long[off+r]); a != b {
			wr, gr := r, off+r
			if len(g.Rows) < len(w.Rows) {
				wr, gr, a, b = off+r, r, b, a
			}
			return fmt.Sprintf("gives row %d %s for paginated statement %d, and row %d %s in the serial run", wr, a, j, gr, b)
		}
	}
	if len(w.Rows) == len(g.Rows) && len(w.Rows) >= int(step.PageSize) && ahead(w) != ahead(g) {
		return fmt.Sprintf("gives %s=%t for paginated statement %d, and %t in the serial run", aheadName, ahead(w), j, ahead(g))
	}
	return ""
}

func anyRows(sql string) bool {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false
	}
	q, ok := p.Statement.(*syntax.Query)
	return ok && q.Limit != nil && len(q.OrderBy) == 0
}

// CountMismatch reports whether got, the result of a statement of a request
// of method, has different counts than res, and returns the expected counts.
func CountMismatch(method string, got history.StepResult, res *sqlmodel.Result) (wantMatched, wantChanged uint64, mismatch bool) {
	if method == history.MethodQuery {
		return 0, 0, false
	}
	wantMatched, _ = res.MatchedCount.Get()
	wantChanged, _ = res.ChangedCount.Get()
	return wantMatched, wantChanged, got.MatchedCount != wantMatched || got.ChangedCount != wantChanged
}

// ModelCount returns the counts that the statement whose result on the model
// is res, with the outcomes rows of its input rows, has, and false when the
// model does not give them.
func ModelCount(res *sqlmodel.Result, rows *sqlmodel.RowOutcomes) (matched, changed opt.Val[uint64], ok bool) {
	if rows != nil {
		return rows.MatchedCount, rows.ChangedCount, true
	}
	if res == nil {
		return opt.None[uint64](), opt.None[uint64](), false
	}
	return res.MatchedCount, res.ChangedCount, true
}

// EntryReadDiff says how got, the result of the statement of rc in a request
// of method, differs from what the model gives for it on the state before the
// entry, or "".
func EntryReadDiff(method string, rc EntryReadCheck, got history.StepResult) string {
	if rc.Rows != nil {
		if why := rc.Rows.Diff(got); why != "" {
			return "which " + why + " before the entry"
		}
	}
	if rc.Res != nil {
		if seen := sqlmodel.ResultSet(got.Rows); !rc.Res.Gives(seen) {
			return "which returned other rows than the state before the entry has: " + DescribeRowDiff("the "+rc.What, seen, "the state", history.RowSet(rc.Res.Rows))
		}
		if wm, wc, bad := CountMismatch(method, got, rc.Res); bad {
			return fmt.Sprintf("which returned (matched_count=%d, changed_count=%d), and the state before the entry gives (matched_count=%d, changed_count=%d)", got.MatchedCount, got.ChangedCount, wm, wc)
		}
	}
	return ""
}

// ReadSpec is a query of the load, with what the checks need to compare the
// rows that it returned, from its text alone.
//
//exhaustruct:enforce
type ReadSpec struct {
	Q      *syntax.Query
	Tables []string
	Whole  string
	Order  ReadOrder
}

// ReadOrder describes the ORDER BY shape of a ReadSpec.
type ReadOrder interface {
	readOrder()
}

// NoOrder marks a query without an ORDER BY clause.
type NoOrder struct{}

// ColumnOrder holds column or path ORDER BY keys.
//
//exhaustruct:enforce
type ColumnOrder struct {
	Columns []SortColumn
}

// ExprOrder marks a query whose ORDER BY includes an expression that is not a
// column or path reference.
type ExprOrder struct{}

func (NoOrder) readOrder()     {}
func (ColumnOrder) readOrder() {}
func (ExprOrder) readOrder()   {}

// SortColumn is a column of ORDER BY: the name of a column of the result,
// its column/path expression, whether it sorts in the descending order, and
// whether NULL comes first.
type SortColumn struct {
	Name       string
	Ref        *syntax.ColumnRef
	Desc       bool
	NullsFirst bool
}

// ReadOf returns the query q of the load. It returns an error that
// sqlmodel.NotRun reports for a query of a form that the checks do not run.
func ReadOf(q *syntax.Query) (ReadSpec, error) {
	tables, err := sqlmodel.QueryNames(q)
	if err != nil {
		return ReadSpec{Q: nil, Tables: nil, Whole: "", Order: NoOrder{}}, err
	}
	spec := ReadSpec{Q: q, Tables: tables, Whole: "", Order: NoOrder{}}
	var cols []SortColumn
	for _, o := range q.OrderBy {
		ref, ok := o.Expr.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) == 0 {
			spec.Order = ExprOrder{}
			cols = nil
			break
		}
		nullsFirst := o.Desc
		switch o.Nulls {
		case syntax.NullsFirst:
			nullsFirst = true
		case syntax.NullsLast:
			nullsFirst = false
		}
		cols = append(cols, SortColumn{Name: ref.Parts[len(ref.Parts)-1].Name, Ref: ref, Desc: o.Desc, NullsFirst: nullsFirst})
	}
	if len(cols) > 0 {
		spec.Order = ColumnOrder{Columns: cols}
	}
	s := q.Selects[0]
	if len(q.Selects) == 1 && len(q.With) == 0 && q.Limit == nil && s.From != nil && s.From.Unnest == nil &&
		len(spec.Tables) == 1 && s.Where == nil && !s.Distinct && len(s.GroupBy) == 0 && s.Having == nil && len(s.Items) == 1 && s.Items[0].Star && s.Items[0].Table == nil {
		if _, ok := s.From.First.(*syntax.TableName); ok {
			spec.Whole = spec.Tables[0]
		}
	}
	return spec, nil
}

// Fromless reports whether the query reads no table.
func (spec ReadSpec) Fromless() bool { return len(spec.Tables) == 0 }

// RowsOf returns the table of a query whose rows are rows of one table, with
// each of its columns, or "" for another query.
func (spec ReadSpec) RowsOf() string {
	q := spec.Q
	if len(q.With) > 0 || len(q.Selects) != 1 {
		return ""
	}
	s := q.Selects[0]
	if s.From == nil || s.From.Unnest != nil || len(s.Items) != 1 || !s.Items[0].Star || s.Items[0].Table != nil {
		return ""
	}
	t, ok := s.From.First.(*syntax.TableName)
	if !ok || t.Name.Schema != nil {
		return ""
	}
	return t.Name.Name.Name
}

// Source gives the tables of a state to a read.
type Source func(name string) (*catalog.Table, []sqlmodel.Row, error)

// AcceptState reports whether the state whose tables srcOf gives passes a
// check that the matches of the observations do not make.
type AcceptState func(srcOf func(tn string) Source) (bool, error)

// ProjectSerialSteps removes steps matched by leftOut except those needed
// transitively by retained steps via step_params, and returns a cloned slice
// whose StepRef.Step indices are remapped to the compacted positions.
func ProjectSerialSteps(steps []history.Step, leftOut func(sql string) bool) ([]history.Step, []bool) {
	keep := make([]bool, len(steps))
	for j, st := range steps {
		keep[j] = !leftOut(st.SQL)
	}
	for j := len(steps) - 1; j >= 0; j-- {
		if !keep[j] || len(steps[j].StepParams) == 0 {
			continue
		}
		for _, k := range slices.Sorted(maps.Keys(steps[j].StepParams)) {
			if int(steps[j].StepParams[k].Step) < j {
				keep[int(steps[j].StepParams[k].Step)] = true
			}
		}
	}
	oldToNew := make([]int, len(steps))
	for j := range oldToNew {
		oldToNew[j] = -1
	}
	kept := make([]history.Step, 0, len(steps))
	for j, st := range steps {
		if !keep[j] {
			continue
		}
		oldToNew[j] = len(kept)
		cp := st
		if len(st.StepParams) > 0 {
			cp.StepParams = make(map[string]history.StepRef, len(st.StepParams))
			for _, k := range slices.Sorted(maps.Keys(st.StepParams)) {
				ref := st.StepParams[k]
				mapped := ref
				if int(ref.Step) < len(oldToNew) && oldToNew[int(ref.Step)] >= 0 {
					mapped.Step = uint32(oldToNew[int(ref.Step)])
				}
				cp.StepParams[k] = mapped
			}
		}
		kept = append(kept, cp)
	}
	return kept, keep
}

// CloseStepDependencies returns the sorted unique original step indices
// containing selected plus every earlier step referenced transitively via
// step_params.
func CloseStepDependencies(steps []history.Step, selected []int) []int {
	if len(selected) == 0 {
		return nil
	}
	keep := make(map[int]bool, len(selected))
	for _, j := range selected {
		if j >= 0 && j < len(steps) {
			keep[j] = true
		}
	}
	for j := len(steps) - 1; j >= 0; j-- {
		if !keep[j] || len(steps[j].StepParams) == 0 {
			continue
		}
		for _, k := range slices.Sorted(maps.Keys(steps[j].StepParams)) {
			prod := int(steps[j].StepParams[k].Step)
			if prod >= 0 && prod < j {
				keep[prod] = true
			}
		}
	}
	out := make([]int, 0, len(keep))
	for j := range len(steps) {
		if keep[j] {
			out = append(out, j)
		}
	}
	return out
}

// ExpectedStepIndex returns the expected ErrorInfo stepIndex metadata for a
// failure at 0-based statement index j of req: j for ExecuteTx, and None for
// Query or Transaction.
func ExpectedStepIndex(req *history.Request, j int) opt.Val[uint32] {
	if req == nil || j < 0 {
		return opt.None[uint32]()
	}
	if _, ok := req.ExecuteTx(); ok {
		return opt.Some(uint32(j))
	}
	return opt.None[uint32]()
}

// Observation is one read statement and the result it returned.
type Observation struct {
	Spec    ReadSpec
	Tenant  string
	Params  []history.Value
	Exists  bool
	Rows    []string
	Step    history.Step
	StepIdx int
	Parsed  *syntax.Parsed
	Method  string
	Result  history.StepResult
}

// StateOf builds the sqlmodel.Tables state for names (and linked tables) from src.
func StateOf(m ModelView, src Source, names []string) (*SourceState, error) {
	st := &SourceState{cat: sqlmodel.NewCatalog(m.TenantLayout()), rows: map[catalog.ObjectID][]sqlmodel.Row{}}
	for name := range m.TypeNames() {
		if nt, ok := m.TypeByName(name); ok {
			st.cat.PutType(name, &nt)
		}
	}
	for _, name := range m.Linked(names) {
		t, rows, err := src(name)
		if sqlmodel.MissingName(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if old, ok := st.cat.Table(name); ok && old.ID != t.ID {
			continue
		}
		if err := st.cat.PutTable(name, t); err != nil {
			return nil, err
		}
		st.rows[t.ID] = rows
	}
	return st, nil
}

// SourceState implements sqlmodel.Tables over a Source snapshot.
type SourceState struct {
	cat  *sqlmodel.Catalog
	rows map[catalog.ObjectID][]sqlmodel.Row
}

// Catalog returns the catalog backing st.
func (st *SourceState) Catalog() *sqlmodel.Catalog { return st.cat }

// Def returns the definition of table id.
func (st *SourceState) Def(id catalog.ObjectID) (*catalog.Table, bool) {
	t, _, ok := st.cat.TableByID(id)
	return t, ok
}

// Rows returns the rows of table id.
func (st *SourceState) Rows(id catalog.ObjectID, _ string) ([]sqlmodel.Row, error) {
	if _, ok := st.Def(id); !ok {
		return nil, fmt.Errorf("%w: the state has no table %d", sqlmodel.ErrNoTable, id)
	}
	return st.rows[id], nil
}

// Row returns the row of table id whose text of its key is key.
func (st *SourceState) Row(id catalog.ObjectID, key string) ([]history.Value, bool, error) {
	rows := st.rows[id]
	k, found := slices.BinarySearchFunc(rows, key, func(r sqlmodel.Row, key string) int { return strings.Compare(r.Key, key) })
	if !found {
		return nil, false, nil
	}
	return rows[k].Values, true, nil
}

// Run runs the query with params for tenant tn on src.
func (spec ReadSpec) Run(m ModelView, src Source, tn string, params []history.Value) (*sqlmodel.Result, error) {
	st, err := StateOf(m, src, spec.Tables)
	if err != nil {
		return nil, err
	}
	b, err := sqlmodel.Bind(st.cat, spec.Q, params)
	if err != nil {
		return nil, err
	}
	return sqlmodel.NewTx(st, tn, m.TenantLayout(), sqlmodel.TxOptions{}).Run(b)
}

// Page runs the paginated query with params for tenant tn on src.
func (spec ReadSpec) Page(m ModelView, src Source, tn string, params []history.Value) (*sqlmodel.Paged, error) {
	st, err := StateOf(m, src, spec.Tables)
	if err != nil {
		return nil, err
	}
	b, err := sqlmodel.Bind(st.cat, spec.Q, params)
	if err != nil {
		return nil, err
	}
	return sqlmodel.NewTx(st, tn, m.TenantLayout(), sqlmodel.TxOptions{}).Page(b)
}

// QueryTables calls add with the name of each table that q reads.
func QueryTables(q *syntax.Query, add func(string)) error {
	names, err := sqlmodel.QueryNames(q)
	for _, name := range names {
		add(name)
	}
	return err
}

// FromName returns the name of the FROM item ref and its alias or name.
func FromName(ref syntax.TableRef) (name, as string, err error) {
	t, ok := ref.(*syntax.TableName)
	if !ok || t.Name.Schema != nil {
		return "", "", sqlmodel.NotRunForm("the FROM item %T", ref)
	}
	name, as = t.Name.Name.Name, t.Name.Name.Name
	if t.Alias != nil {
		as = t.Alias.Name
	}
	return name, as, nil
}

// ExprQueries calls fn with the query of each subquery in e, which may be nil.
func ExprQueries(e syntax.Expr, fn func(*syntax.Query) error) error {
	return sqlmodel.WalkExpr(e, func(x syntax.Expr) error {
		switch x := x.(type) {
		case *syntax.In:
			if x.Query != nil {
				return fn(x.Query)
			}
		case *syntax.Exists:
			return fn(x.Query)
		case *syntax.Subquery:
			return fn(x.Query)
		case *syntax.ArrayQuery:
			return fn(x.Query)
		}
		return nil
	})
}

// RowTable extracts the table object ID from a table row key.
func RowTable(key []byte) (catalog.ObjectID, error) {
	id, _, _, err := tablekey.DecodeTableRowPrefix(key, 0)
	if err != nil {
		return 0, fmt.Errorf("decode the key of a row: %w", err)
	}
	return catalog.ObjectID(id), nil
}

// DecodeRowIDCounterTableID extracts the table ID from a row_id_counter key.
func DecodeRowIDCounterTableID(key []byte) (catalog.ObjectID, error) {
	kind, id, ok := keyspace.GroupID(key)
	if !ok || kind != keys.RowIdCounter {
		return 0, fmt.Errorf("the key %x is no row_id_counter key", key)
	}
	return catalog.ObjectID(id), nil
}

// IsCatalogKey reports whether key belongs to a catalog kind that lives on
// Meta and is replicated to Data Shards.
func IsCatalogKey(key []byte) bool {
	for _, k := range keys.Kinds() {
		if k.Catalog() && bytes.HasPrefix(key, k.Tag()) {
			return true
		}
	}
	return false
}

// CounterKey returns the key of the counter of the AUTO_INCREMENT column at
// pos of t for the tenant ref tn under layout, or for the table when t has no
// tenant column.
func CounterKey(layout sqlmodel.TenantLayout, t *catalog.Table, pos int, tn string) (string, error) {
	kt := keyspace.NoTenant()
	if t.HasTenant() {
		kt = layout.Keyspace(tn)
	}
	key, err := tablekey.AutoIncrementKey(t.ID, t.Columns[pos].ID, kt)
	return string(key), err
}

// BatchPurgedTenant returns the tenant ID that PURGE TENANT purges in a batch
// with tenant ID batch.
func BatchPurgedTenant(batch string) (string, error) {
	if batch == "" {
		return "", errors.New("PURGE TENANT is in a batch without a tenant ID")
	}
	return batch, nil
}

// MarkerOf returns the marker that statement s with params inserts into a
// marker table, or false otherwise.
func MarkerOf(s syntax.Statement, params []history.Value) (int64, bool, error) {
	ins, ok := s.(*syntax.Insert)
	if !ok || ins.Table == nil {
		return 0, false, nil
	}
	name := ins.Table.Name.Name
	if !workload.IsMarkerTable(name) {
		return 0, false, nil
	}
	colIdx := 0
	if name != workload.MarkerTable && len(ins.Columns) == 2 {
		colIdx = 1
	}
	if len(ins.Values) != 1 || len(ins.Values[0]) <= colIdx {
		return 0, false, errors.New("the insert of a marker has not the marker value")
	}
	p, ok := ins.Values[0][colIdx].(*syntax.Param)
	var v history.Value
	if ok {
		v, ok = sqlmodel.ParamOf(params, p)
	}
	if !ok || v.Int64 == nil || *v.Int64 <= 0 {
		return 0, false, errors.New("the insert of a marker has no parameter with a positive INT64")
	}
	return *v.Int64, true, nil
}

// Nullable returns a copy of t in which each column that can allow NULL allows
// NULL, so that a row with NULL in a non-nullable column still decodes.
func Nullable(t *catalog.Table) *catalog.Table {
	c := *t
	c.Columns = slices.Clone(t.Columns)
	for i := range c.Columns {
		if n, err := types.NullableOf(c.Columns[i].Type); err == nil {
			c.Columns[i].Type = n
		}
	}
	return &c
}

// DecodeRowValues decodes the key text, column values, and internal row ID of
// a row of t, materializing only the columns selected by need using lookup.
// Columns outside need that are not part of the row key hold zero history.Value.
func DecodeRowValues(t *catalog.Table, key, value []byte, lookup codec.Lookup, need codec.Need) (string, []history.Value, uint64, error) {
	nt := Nullable(t)
	tbl := codec.Table{TableRef: catalog.TableRef{Def: nt}}
	st, err := tbl.DecodeStored(key, value)
	if err != nil {
		return "", nil, 0, err
	}
	kv, err := st.Row(lookup, need)
	if err != nil {
		return "", nil, 0, err
	}
	typed, rowID := kv.Values(), kv.RowID()
	row := make([]history.Value, len(typed))
	for i, v := range typed {
		if need.Level(i) == codec.NeedNone && !inKeyColumn(t, t.Columns[i].ID) {
			continue
		}
		if row[i], err = sqlmodel.ValueOf(v, t.Columns[i].Type); err != nil {
			return "", nil, 0, fmt.Errorf("the column %s: %w", t.Columns[i].Name, err)
		}
	}
	text, err := sqlmodel.RowKey(t, row)
	if err != nil {
		return "", nil, 0, err
	}
	return text, row, uint64(rowID), nil
}

func inKeyColumn(t *catalog.Table, id catalog.ColumnID) bool {
	return (t.HasTenant() && id == t.TenantColumn) || slices.Contains(t.PrimaryKey.Columns, id)
}

// OriginValue returns the value that the rows from before the column c, which
// ADD COLUMN added, hold in it.
func OriginValue(c catalog.Column) (history.Value, error) {
	if !c.HasOriginDefault {
		return history.Value{}, errors.New("the column has no value of the rows from before it")
	}
	keyName, err := types.ParseName("column", "_key")
	if err != nil {
		return history.Value{}, err
	}
	key := catalog.NewColumn(c.ID+1, keyName, types.Of(types.Int64))
	if c.ID == 1<<32-1 {
		key.ID = c.ID - 1
	}
	def := &catalog.Table{
		ID: 1,
		ColumnSchema: catalog.ColumnSchema{
			Columns:     []catalog.Column{key, c},
			MaxColumnID: max(key.ID, c.ID),
		},
		PrimaryKey: catalog.NewPrimaryKey([]catalog.ColumnID{key.ID}),
		KeyVersion: catalog.NewTableKeyVersion,
	}
	k, err := codec.Table{Def: def}.RowKey([]types.Value{types.Int64Value(0)})
	if err != nil {
		return history.Value{}, err
	}
	_, values, _, err := DecodeRowValues(def, k, nil, nil, codec.NewNeed(2).Value(1).Build())
	if err != nil {
		return history.Value{}, err
	}
	return values[1], nil
}

// ShapeOf returns the shape of definition t with origin default values.
func ShapeOf(t *catalog.Table) (*sqlmodel.TableShape, error) {
	return sqlmodel.ShapeOf(t, OriginValue)
}

// ProjectKeyed projects rows of definition before onto definition after.
func ProjectKeyed(before, after *catalog.Table, rows []sqlmodel.Row) ([]sqlmodel.Row, error) {
	proj, err := sqlmodel.NewRowProjector(before, after, OriginValue)
	if err != nil {
		return nil, err
	}
	out := make([]sqlmodel.Row, len(rows))
	for i, r := range rows {
		out[i] = sqlmodel.Row{Key: r.Key, Values: proj.Project(r.Values)}
	}
	return out, nil
}

// ImmediateAlters reports whether steps are non-empty ALTER TABLE statements.
func ImmediateAlters(steps []history.Step) bool {
	if len(steps) == 0 {
		return false
	}
	for _, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		if _, ok := p.Statement.(*syntax.AlterTable); !ok {
			return false
		}
	}
	return true
}

// StraddleCommitted is how a Transaction that committed ends, for Expect and Got.
const StraddleCommitted = "a commit"

// StraddleRun is a Transaction of the load that ran across a change of a
// definition, with the change that its client sent between its statements.
type StraddleRun struct {
	Tx, Change history.Op
}

// StraddleOf returns ops[i] with its change when ops[i] is a Transaction
// across a committed immediate ALTER TABLE change.
func StraddleOf(ops []history.Op, i int) (StraddleRun, bool) {
	tx := ops[i]
	if tx.Request == nil || tx.Outcome == history.Unknown || tx.Ended < 0 || tx.Cut {
		return StraddleRun{}, false
	}
	txBody, ok := tx.Request.Transaction()
	if !ok || !txBody.Straddle.IsSome() {
		return StraddleRun{}, false
	}
	for _, op := range ops {
		if op.Worker != tx.Worker || op.Invoked <= tx.Invoked || op.Invoked >= tx.Ended || op.Request == nil || op.Request.Method() == history.MethodTransaction || !ImmediateAlters(op.Request.Steps()) {
			continue
		}
		return StraddleRun{Tx: tx, Change: op}, op.Outcome == history.OK
	}
	return StraddleRun{}, false
}

// Expect returns how the Transaction of st ends under the online change rules.
func (st StraddleRun) Expect() string {
	txBody, _ := st.Tx.Request.Transaction()
	straddle, _ := txBody.Straddle.Get()
	switch straddle {
	case workload.StraddleWriteDropped:
		return reasons.ObjectNotFound.Reason()
	case workload.StraddleReadDroppedWrite, workload.StraddleUsedPartWrite, workload.StraddleIndexScannedWrite:
		return reasons.TxConflict.Reason()
	}
	return StraddleCommitted
}

// Got returns how the Transaction of st ended.
func (st StraddleRun) Got() string {
	if st.Tx.Outcome == history.OK {
		return StraddleCommitted
	}
	return st.Tx.Reason
}

// CounterAt is the value of an AUTO_INCREMENT counter after the committed
// entry at LSN.
type CounterAt struct {
	LSN   logentry.LSN
	Value uint64
}

// CounterUint64 returns the non-negative integer value of v, if any.
func CounterUint64(v history.Value) (uint64, bool) {
	if v.Uint64 != nil {
		return *v.Uint64, true
	}
	if v.Int64 != nil && *v.Int64 >= 0 {
		return uint64(*v.Int64), true
	}
	return 0, false
}

// NumberText returns the decimal literal of AUTO_INCREMENT number v.
func NumberText(v history.Value) string {
	if v.Uint64 != nil {
		return strconv.FormatUint(*v.Uint64, 10)
	}
	return strconv.FormatInt(*v.Int64, 10)
}
