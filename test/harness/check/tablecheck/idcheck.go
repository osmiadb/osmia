package tablecheck

import (
	"cmp"
	"fmt"
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// GenRow is a row of genTable that a committed entry writes.
type GenRow = checkcore.GenRow

// GenRows returns the rows of genTable written by a committed entry, sorted by I.
func GenRows(model checkcore.ModelView, rows iter.Seq2[*catalog.Table, []history.Value]) []GenRow {
	id, ok := model.TableID(workload.GenTable)
	if !ok {
		return nil
	}
	var out []GenRow
	for tbl, values := range rows {
		if tbl == nil || tbl.ID != id || len(values) != 4 || values[2].Int64 == nil {
			continue
		}
		out = append(out, GenRow{I: *values[2].Int64, U: values[0], T: values[3]})
	}
	slices.SortFunc(out, func(a, b GenRow) int { return cmp.Compare(a.I, b.I) })
	return out
}

// Recorded gives the values of uuidv7() and NOW() that a committed entry wrote.
type Recorded struct {
	Rows  []GenRow
	Calls map[types.Kind]int
}

// Next returns the next recorded value for kind (sqlmodel.Volatile).
func (r *Recorded) Next(kind types.Kind) history.Value {
	k := r.Calls[kind]
	r.Calls[kind]++
	if k >= len(r.Rows) {
		return sqlmodel.AnyVolatile{}.Next(kind)
	}
	if kind == types.UUID {
		return r.Rows[k].U
	}
	return r.Rows[k].T
}

// IDValues are the values of uuidv7() and NOW() that one request got.
type IDValues struct {
	Op      int
	LSN     logentry.LSN
	Life    int
	Invoked int
	Ended   int
	Us, Ts  []history.Value
}

// IDOrder returns the values of uuidv7() and NOW() of the history.
func IDOrder(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, genRows map[logentry.LSN][]GenRow) []IDValues {
	var out []IDValues
	for _, lsn := range h.LSNs {
		rows := genRows[lsn]
		i, ok := h.CommitOp[lsn]
		if len(rows) == 0 || !ok {
			continue
		}
		v := IDValues{Op: i, LSN: lsn, Life: h.Ops[i].Request.Life, Invoked: h.Ops[i].Invoked, Ended: -1}
		for _, j := range idx.Sends(h.Ops, i) {
			op := h.Ops[j]
			v.Invoked = min(v.Invoked, op.Invoked)
			if op.Outcome == history.OK && (v.Ended < 0 || op.Ended < v.Ended) {
				v.Ended = op.Ended
			}
		}
		for _, r := range rows {
			v.Us, v.Ts = append(v.Us, r.U), append(v.Ts, r.T)
		}
		out = append(out, v)
	}
	for i, op := range h.Ops {
		res := checkcore.Results(op)
		if op.Request.Method() != history.MethodQuery || len(res) != 1 || len(res[0].Rows) != 1 || len(res[0].Rows[0]) != 2 || !IsIDQuery(h.Statements[i][0]) {
			continue
		}
		row := res[0].Rows[0]
		out = append(out, IDValues{Op: i, Life: op.Request.Life, Invoked: op.Invoked, Ended: op.Ended, Us: []history.Value{row[0]}, Ts: []history.Value{row[1]}})
	}
	return out
}

// IsIDQuery reports whether s is the Query of uuidv7() and NOW().
func IsIDQuery(s syntax.Statement) bool {
	q, ok := s.(*syntax.Query)
	if !ok {
		return false
	}
	spec, err := checkcore.ReadOf(q)
	return err == nil && spec.Fromless() && len(q.Selects) == 1 && len(q.Selects[0].Items) == 2
}

// CheckIDs checks the values of uuidv7() and NOW() of the history.
func CheckIDs(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, genRows map[logentry.LSN][]GenRow, f *checkcore.Findings) {
	vals := IDOrder(h, idx, genRows)
	addID := func(format string, args ...any) {
		f.AddViolation("", format, args...)
	}
	for _, v := range vals {
		checkOneTransaction(h, f, v, addID)
	}
	for _, b := range vals {
		for _, a := range vals {
			checkGenerationOrder(h, f, a, b, addID)
		}
	}
}

func checkOneTransaction(h *checkcore.HistoryIndex, f *checkcore.Findings, v IDValues, addID func(format string, args ...any)) {
	op := h.Ops[v.Op].ID
	for k, u := range v.Us {
		if u.UUID == nil {
			addID("operation %d got %s for a value of uuidv7(), which is a UUID", op, history.RowText([]history.Value{u}))
			continue
		}
		id, err := uuidvalue.Parse(*u.UUID)
		if err != nil || id[6]>>4 != 7 || id[8]>>6 != 2 {
			addID("operation %d got the value %s of uuidv7(), which is not a UUID of the version 7 and of the variant of RFC 9562", op, *u.UUID)
		}
		if k > 0 && v.Us[k-1].UUID != nil {
			if order, err := sqlmodel.CompareValues(v.Us[k-1], u); err == nil && order >= 0 {
				addID("operation %d got the values %s and then %s of uuidv7() in one transaction, and the values of uuidv7() grow in the order of their generation", op, *v.Us[k-1].UUID, *u.UUID)
			}
		}
	}
	if v.LSN == 0 {
		return
	}
	for k, t := range v.Ts {
		if k > 0 && !sqlmodel.SameValue(v.Ts[0], t) {
			f.AddViolation("TX-7", "the transaction of operation %d, committed at LSN %d, wrote the values %s and %s of NOW(), which is the same in one transaction", op, v.LSN, history.RowText([]history.Value{v.Ts[0]}), history.RowText([]history.Value{t}))
		}
	}
	if len(v.Ts) > 0 && v.Ts[0].Timestamp != nil {
		now, err := history.ParseTimestamp(*v.Ts[0].Timestamp)
		commit := h.LeaderTime[v.LSN]
		if err == nil && now.After(commit.Truncate(time.Microsecond).Add(time.Microsecond-1)) {
			f.AddViolation("TX-7", "the transaction of operation %d wrote the value %s of NOW(), which is after its commit time %s at LSN %d", op, *v.Ts[0].Timestamp, commit.Format(time.RFC3339Nano), v.LSN)
		}
	}
}

func checkGenerationOrder(h *checkcore.HistoryIndex, f *checkcore.Findings, a, b IDValues, addID func(format string, args ...any)) {
	before := a.Ended >= 0 && a.Ended < b.Invoked && a.Life == b.Life || a.LSN != 0 && a.Life < b.Life
	if !before {
		return
	}
	how := fmt.Sprintf("operation %d started after operation %d ended", h.Ops[b.Op].ID, h.Ops[a.Op].ID)
	if a.Life != b.Life {
		how = fmt.Sprintf("operation %d started after a restart, and the transaction of operation %d committed before it at LSN %d", h.Ops[b.Op].ID, h.Ops[a.Op].ID, a.LSN)
	}
	if hi, lo := maxValue(a.Us), minValue(b.Us); hi.UUID != nil && lo.UUID != nil {
		if order, err := sqlmodel.CompareValues(hi, lo); err == nil && order >= 0 {
			addID("%s, and got the value %s of uuidv7(), which is not greater than the value %s that operation %d got: the values of uuidv7() grow in the order of their generation", how, *lo.UUID, *hi.UUID, h.Ops[a.Op].ID)
		}
	}
	hi, lo := maxValue(a.Ts), minValue(b.Ts)
	if hi.Timestamp == nil || lo.Timestamp == nil {
		return
	}
	if order, err := sqlmodel.CompareValues(hi, lo); err == nil && order > 0 {
		f.AddViolation("TX-7", "%s, and got the value %s of NOW(), which is before the value %s of NOW() of operation %d: the time of the leader does not go back", how, *lo.Timestamp, *hi.Timestamp, h.Ops[a.Op].ID)
	}
	if a.LSN == 0 {
		return
	}
	commit := h.LeaderTime[a.LSN]
	if now, err := history.ParseTimestamp(*lo.Timestamp); err == nil && now.Before(commit.Truncate(time.Microsecond)) {
		f.AddViolation("TX-7", "%s, and got the value %s of NOW(), which is before the commit time %s of operation %d: the time of the leader does not go back", how, *lo.Timestamp, commit.Format(time.RFC3339Nano), h.Ops[a.Op].ID)
	}
}

func maxValue(vs []history.Value) history.Value { return extreme(vs, 1) }
func minValue(vs []history.Value) history.Value { return extreme(vs, -1) }

func extreme(vs []history.Value, sign int) history.Value {
	out := history.NullValue()
	for _, v := range vs {
		if out.IsNull() {
			out = v
			continue
		}
		if k, err := sqlmodel.CompareValues(v, out); err == nil && k*sign > 0 {
			out = v
		}
	}
	return out
}

// SerialInputs supplies the recorded values needed to materialize a serial request.
type SerialInputs struct {
	History    *checkcore.HistoryIndex
	Model      checkcore.ModelView
	EntryReads []checkcore.EntryReadCheck
	NowOrigins map[logentry.LSN][]history.Value
	NumbersAt  func(logentry.LSN) map[string][]history.Value
	GenRowsAt  func(logentry.LSN) []GenRow
	LeftOut    func(sql string) bool
}

// SerialRequest returns the request sent by the serial run for operation opIdx
// with recorded uuidv7(), NOW(), and AUTO_INCREMENT values substituted.
func SerialRequest(in SerialInputs, opIdx int, commit logentry.LSN) history.Request {
	req := serialValues(in, opIdx, commit)
	steps := RenameAfterCancel(req.Steps())
	req.Body = req.Match(history.RequestBodyCases[history.RequestBody]{
		ExecuteTx: func(b history.ExecuteTxRequest) history.RequestBody {
			kept, _ := checkcore.ProjectSerialSteps(steps, in.LeftOut)
			b.Steps = kept
			b.Settlements = nil
			return b
		},
		Query: func(b history.QueryRequest) history.RequestBody {
			if len(steps) == 1 {
				b.Step = steps[0]
			}
			return b
		},
		Transaction: func(b history.TransactionRequest) history.RequestBody {
			tail := len(steps) - min(b.CommitSteps, len(steps))
			kept, _ := checkcore.ProjectSerialSteps(steps[tail:], in.LeftOut)
			b.CommitSteps = len(kept)
			prelude := slices.DeleteFunc(slices.Clone(steps[:tail]), func(st history.Step) bool { return in.LeftOut(st.SQL) })
			b.Steps = append(prelude, kept...)
			return b
		},
	})
	return req
}

const serialSuffix = ".serial"

// RenameAfterCancel returns steps with each named EMIT after a CANCEL suffixed
// with ".serial".
func RenameAfterCancel(steps []history.Step) []history.Step {
	canceled, cloned := false, false
	out := steps
	for j, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			continue
		}
		switch s := p.Statement.(type) {
		case *syntax.Cancel:
			canceled = true
		case *syntax.Emit:
			if !canceled || s.Visibility == nil || s.Visibility.Named == nil {
				continue
			}
			np, ok := s.Visibility.Named.(*syntax.Param)
			if !ok {
				continue
			}
			k, ok := sqlmodel.ParamIndex(np.Name, len(st.Params))
			if !ok || st.Params[k].String == nil {
				continue
			}
			if !cloned {
				out, cloned = slices.Clone(steps), true
			}
			params := slices.Clone(st.Params)
			params[k] = history.StringValue(*st.Params[k].String + serialSuffix)
			out[j].Params = params
		}
	}
	return out
}

// ReplaceSteps returns req with its statements replaced by steps.
func ReplaceSteps(req history.Request, steps []history.Step) history.Request {
	out, err := req.WithSteps(steps)
	if err != nil {
		panic(err)
	}
	return out
}

func serialValues(in SerialInputs, opIdx int, commit logentry.LSN) history.Request {
	req := *in.History.Ops[opIdx].Request
	if steps, ok := in.History.BoundSteps[commit]; commit != 0 && ok {
		req = ReplaceSteps(req, steps)
	}
	if origins := in.NowOrigins[commit]; commit != 0 && len(origins) > 0 {
		return ReplaceSteps(req, PinNow(req.Steps(), origins))
	}
	if commit != 0 && in.NumbersAt != nil {
		if numbers := in.NumbersAt(commit); len(numbers) > 0 {
			req = ReplaceSteps(req, SerialNumbers(in.Model, in.History.Statements[opIdx], in.EntryReads, commit, req, numbers))
		}
	}
	var rows []GenRow
	if commit != 0 && in.GenRowsAt != nil {
		rows = in.GenRowsAt(commit)
	}
	if len(rows) == 0 {
		return req
	}
	rec := &Recorded{Rows: rows, Calls: map[types.Kind]int{}}
	outSteps := slices.Clone(req.Steps())
	for j, st := range outSteps {
		var b strings.Builder
		rest := st.SQL
		for {
			u, t := strings.Index(rest, "uuidv7()"), strings.Index(rest, "NOW()")
			if u < 0 && t < 0 {
				break
			}
			if u >= 0 && (t < 0 || u < t) {
				b.WriteString(rest[:u])
				v := rec.Next(types.UUID)
				fmt.Fprintf(&b, "UUID '%s'", *v.UUID)
				rest = rest[u+len("uuidv7()"):]
				continue
			}
			b.WriteString(rest[:t])
			v := rec.Next(types.Timestamp)
			fmt.Fprintf(&b, "TIMESTAMP '%s'", *v.Timestamp)
			rest = rest[t+len("NOW()"):]
		}
		b.WriteString(rest)
		outSteps[j].SQL = b.String()
	}
	return ReplaceSteps(req, outSteps)
}

// PinNow replaces calls of NOW() in steps with origins in order.
func PinNow(steps []history.Step, origins []history.Value) []history.Step {
	out := slices.Clone(steps)
	k := 0
	for j, st := range out {
		var b strings.Builder
		rest := st.SQL
		for k < len(origins) {
			t := strings.Index(rest, "NOW()")
			if t < 0 {
				break
			}
			fmt.Fprintf(&b, "%sTIMESTAMP '%s'", rest[:t], *origins[k].Timestamp)
			rest = rest[t+len("NOW()"):]
			k++
		}
		b.WriteString(rest)
		out[j].SQL = b.String()
	}
	return out
}
