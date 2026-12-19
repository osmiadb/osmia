package check

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checker cannot compute the values of uuidv7() and NOW(): the server
// decides them when it runs a statement. The load writes them into
// genTable, and reads them with a Query without FROM. checkIDs checks the
// promises of their order on the values that the history and the committed
// entries hold:
//
//   - The values of uuidv7() grow in the order of their generation: in one
//     transaction, in the order in which it evaluates its calls; and from a
//     request to a request that starts after it succeeded. After a restart,
//     a new value is greater than each value that a committed transaction
//     wrote. Each value is a UUID of the version 7. The promises name no
//     invariant.
//   - NOW() is the same in one transaction, and not later than its commit
//     time. NOW() of a request that starts after another succeeded is not
//     before the NOW() of the other, and not before its commit time; after a
//     restart, not before a value that a committed transaction wrote, nor
//     before its commit time. These are promises of the time of the leader,
//     whose invariant is TX-7. A value of TIMESTAMP holds microseconds, so the
//     check compares the commit times in whole microseconds.
//
// A value that only reached a client is not in the promise after a restart.
// A request whose outcome is unknown orders nothing after its end: the
// server can run it after the client gave up on it.
//
// For the checks of the statements, the k-th call of uuidv7() and of NOW()
// in a committed transaction gives the value that the entry wrote in the row
// k of genTable (recorded). The serial run sends these values in place of the
// calls (serialRequest).

// genRow is a row of genTable that a committed entry writes: the number of
// the row in its transaction, and the values of uuidv7() and NOW().
type genRow struct {
	i    int64
	u, t history.Value
}

// genRows returns the rows of genTable that the entry with the changes ch
// writes on the state of m, in the order of their numbers.
func genRows(m *txModel, ch *entryChanges) []genRow {
	id, ok := m.names[workload.GenTable]
	if !ok {
		return nil
	}
	var out []genRow
	for key, r := range ch.stored {
		if t := ch.rowTables[key]; t == nil || t.ID != id || len(r.values) != 4 || r.values[2].Int64 == nil {
			continue
		}
		out = append(out, genRow{i: *r.values[2].Int64, u: r.values[0], t: r.values[3]})
	}
	slices.SortFunc(out, func(a, b genRow) int { return cmp.Compare(a.i, b.i) })
	return out
}

// recorded gives the values of uuidv7() and NOW() that a committed entry
// wrote: the k-th call of each gives the value of the row k. A call after
// the last row gives any value.
type recorded struct {
	rows  []genRow
	calls map[types.Kind]int
}

// Next returns the value of the next call of the function of the kind
// kind (sqlmodel.Volatile).
func (r *recorded) Next(kind types.Kind) history.Value {
	k := r.calls[kind]
	r.calls[kind]++
	if k >= len(r.rows) {
		return sqlmodel.AnyVolatile{}.Next(kind)
	}
	if kind == types.UUID {
		return r.rows[k].u
	}
	return r.rows[k].t
}

// idValues are the values of uuidv7() and NOW() that one request got: the
// rows of genTable of a committed entry, or the row of a Query without FROM.
type idValues struct {
	// op is the operation, and lsn the LSN of the commit, or 0 for values
	// that only reached the client.
	op  int
	lsn logentry.LSN
	// life is the life of the server of the request, and invoked and ended
	// the indexes in the history of its start and its end: of the sends of
	// an idempotency key, the first start, and the first end of a send that
	// succeeded. ended is -1 when no send succeeded: a send whose outcome is
	// unknown can run after its end.
	life, invoked, ended int
	// us and ts are the values, in the order of their generation.
	us, ts []history.Value
}

// idOrder returns the values of uuidv7() and NOW() of the history: of each
// committed entry with rows of genTable, and of each Query without FROM that
// succeeded.
func (c *TxChecker) idOrder() []idValues {
	var out []idValues
	for _, lsn := range c.lsns {
		rows := c.genRows[lsn]
		i, ok := c.commitOp[lsn]
		if len(rows) == 0 || !ok {
			continue
		}
		v := idValues{op: i, lsn: lsn, life: c.ops[i].Request.Life, invoked: c.ops[i].Invoked, ended: -1}
		for _, j := range c.sends(i) {
			op := c.ops[j]
			v.invoked = min(v.invoked, op.Invoked)
			if op.Outcome == history.OK && (v.ended < 0 || op.Ended < v.ended) {
				v.ended = op.Ended
			}
		}
		for _, r := range rows {
			v.us, v.ts = append(v.us, r.u), append(v.ts, r.t)
		}
		out = append(out, v)
	}
	for i, op := range c.ops {
		res := results(op)
		if op.Request.Method() != history.MethodQuery || len(res) != 1 || len(res[0].Rows) != 1 || len(res[0].Rows[0]) != 2 || !isIDQuery(c.statements[i][0]) {
			continue
		}
		row := res[0].Rows[0]
		out = append(out, idValues{op: i, life: op.Request.Life, invoked: op.Invoked, ended: op.Ended, us: []history.Value{row[0]}, ts: []history.Value{row[1]}})
	}
	return out
}

// isIDQuery reports whether s is the Query of uuidv7() and NOW().
func isIDQuery(s syntax.Statement) bool {
	q, ok := s.(*syntax.Query)
	if !ok {
		return false
	}
	spec, err := readOf(q)
	return err == nil && spec.fromless() && len(q.Selects) == 1 && len(q.Selects[0].Items) == 2
}

// checkIDs checks the values of uuidv7() and NOW() of the history.
func (c *TxChecker) checkIDs() {
	vals := c.idOrder()
	addID := func(format string, args ...any) {
		c.violations = append(c.violations, history.Violation{Check: history.CheckNameHistory, Message: fmt.Sprintf(format, args...)})
	}
	for _, v := range vals {
		c.checkOneTransaction(v, addID)
	}
	for _, b := range vals {
		for _, a := range vals {
			c.checkGenerationOrder(a, b, addID)
		}
	}
}

// checkOneTransaction checks the values of uuidv7() and NOW() of one
// request: each UUID is of the version 7 and greater than the one before
// it, and in a committed entry, NOW() is the same in each row and not
// later than the commit time.
func (c *TxChecker) checkOneTransaction(v idValues, addID func(format string, args ...any)) {
	op := c.ops[v.op].ID
	for k, u := range v.us {
		if u.UUID == nil {
			addID("operation %d got %s for a value of uuidv7(), which is a UUID", op, history.RowText([]history.Value{u}))
			continue
		}
		id, err := uuidvalue.Parse(*u.UUID)
		if err != nil || id[6]>>4 != 7 || id[8]>>6 != 2 {
			addID("operation %d got the value %s of uuidv7(), which is not a UUID of the version 7 and of the variant of RFC 9562", op, *u.UUID)
		}
		if k > 0 && v.us[k-1].UUID != nil {
			if order, err := sqlmodel.CompareValues(v.us[k-1], u); err == nil && order >= 0 {
				addID("operation %d got the values %s and then %s of uuidv7() in one transaction, and the values of uuidv7() grow in the order of their generation", op, *v.us[k-1].UUID, *u.UUID)
			}
		}
	}
	if v.lsn == 0 {
		return
	}
	for k, t := range v.ts {
		if k > 0 && !sqlmodel.SameValue(v.ts[0], t) {
			c.add("TX-7", "the transaction of operation %d, committed at LSN %d, wrote the values %s and %s of NOW(), which is the same in one transaction", op, v.lsn, history.RowText([]history.Value{v.ts[0]}), history.RowText([]history.Value{t}))
		}
	}
	if len(v.ts) > 0 && v.ts[0].Timestamp != nil {
		now, err := history.ParseTimestamp(*v.ts[0].Timestamp)
		commit := c.leaderTime[v.lsn]
		if err == nil && now.After(commit.Truncate(time.Microsecond).Add(time.Microsecond-1)) {
			c.add("TX-7", "the transaction of operation %d wrote the value %s of NOW(), which is after its commit time %s at LSN %d", op, *v.ts[0].Timestamp, commit.Format(time.RFC3339Nano), v.lsn)
		}
	}
}

// checkGenerationOrder checks the values of b against those of a, when the
// promises order them: when a succeeded before b started in the same life,
// or when a committed in a life before that of b. Then each value of
// uuidv7() of b is greater than each of a, and each NOW() of b is not before
// each NOW() of a and not before the commit time of a.
func (c *TxChecker) checkGenerationOrder(a, b idValues, addID func(format string, args ...any)) {
	before := a.ended >= 0 && a.ended < b.invoked && a.life == b.life || a.lsn != 0 && a.life < b.life
	if !before {
		return
	}
	how := fmt.Sprintf("operation %d started after operation %d ended", c.ops[b.op].ID, c.ops[a.op].ID)
	if a.life != b.life {
		how = fmt.Sprintf("operation %d started after a restart, and the transaction of operation %d committed before it at LSN %d", c.ops[b.op].ID, c.ops[a.op].ID, a.lsn)
	}
	if hi, lo := maxValue(a.us), minValue(b.us); hi.UUID != nil && lo.UUID != nil {
		if order, err := sqlmodel.CompareValues(hi, lo); err == nil && order >= 0 {
			addID("%s, and got the value %s of uuidv7(), which is not greater than the value %s that operation %d got: the values of uuidv7() grow in the order of their generation", how, *lo.UUID, *hi.UUID, c.ops[a.op].ID)
		}
	}
	hi, lo := maxValue(a.ts), minValue(b.ts)
	if hi.Timestamp == nil || lo.Timestamp == nil {
		return
	}
	if order, err := sqlmodel.CompareValues(hi, lo); err == nil && order > 0 {
		c.add("TX-7", "%s, and got the value %s of NOW(), which is before the value %s of NOW() of operation %d: the time of the leader does not go back", how, *lo.Timestamp, *hi.Timestamp, c.ops[a.op].ID)
	}
	if a.lsn == 0 {
		return
	}
	commit := c.leaderTime[a.lsn]
	if now, err := history.ParseTimestamp(*lo.Timestamp); err == nil && now.Before(commit.Truncate(time.Microsecond)) {
		c.add("TX-7", "%s, and got the value %s of NOW(), which is before the commit time %s of operation %d: the time of the leader does not go back", how, *lo.Timestamp, commit.Format(time.RFC3339Nano), c.ops[a.op].ID)
	}
}

// maxValue and minValue return the greatest and the least of the values of
// one kind with an order, or NULL for none.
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

// SerialRequest returns the request that the serial run sends for the
// operation of the step: its request, in which each call of uuidv7() and of
// NOW() of a committed transaction is the value that its entry wrote, as a
// typed literal, so that the serial run writes the same rows.
func (c *TxChecker) SerialRequest(s SerialStep) history.Request {
	req := c.serialValues(s)
	steps := renameAfterCancel(req.Steps())
	// The statements of CommitTx.steps that the serial run keeps go there
	// too: some can go nowhere else.
	req.Body = req.Match(history.RequestBodyCases[history.RequestBody]{
		ExecuteTx: func(b history.ExecuteTxRequest) history.RequestBody {
			b.Steps = slices.DeleteFunc(slices.Clone(steps), func(st history.Step) bool { return serialLeftOut(st.SQL) })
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
			kept := slices.DeleteFunc(slices.Clone(steps[tail:]), func(st history.Step) bool { return serialLeftOut(st.SQL) })
			b.CommitSteps = len(kept)
			b.Steps = append(slices.DeleteFunc(slices.Clone(steps[:tail]), func(st history.Step) bool { return serialLeftOut(st.SQL) }), kept...)
			return b
		},
	})
	return req
}

// serialSuffix is what the serial run adds to the name of an EMIT after a
// CANCEL (renameAfterCancel).
const serialSuffix = ".serial"

// renameAfterCancel returns steps in which each EMIT with a name after a
// CANCEL has the name with serialSuffix. The serial run leaves out the
// CANCEL, whose event then holds the name that the EMIT takes in the run.
// With a name of its own, the EMIT emits its event in the serial run too,
// so that the later events of its Stream get the sequence numbers of the
// run.
func renameAfterCancel(steps []history.Step) []history.Step {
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

// replaceSteps returns req with its statements replaced by steps. A failure
// means a Query was given a number of statements other than 1, which is a
// defect in the checker.
func replaceSteps(req history.Request, steps []history.Step) history.Request {
	out, err := req.WithSteps(steps)
	if err != nil {
		panic(err)
	}
	return out
}

// serialValues returns the request of the step s of a serial run with the
// values of the run, before the serial run leaves out statements.
func (c *TxChecker) serialValues(s SerialStep) history.Request {
	req := *c.ops[s.Op].Request
	if steps, ok := c.boundSteps[s.Commit]; s.Commit != 0 && ok {
		// The transaction ran across a rename: it sends the names of the
		// state before its entry.
		req = replaceSteps(req, steps)
	}
	if origins := c.nowOrigins[s.Commit]; s.Commit != 0 && len(origins) > 0 {
		return replaceSteps(req, pinNow(req.Steps(), origins))
	}
	if numbers := c.numbers[s.Commit]; s.Commit != 0 && len(numbers) > 0 {
		req = replaceSteps(req, c.serialNumbers(s.Op, s.Commit, req, numbers))
	}
	rows := c.genRows[s.Commit]
	if s.Commit == 0 || len(rows) == 0 {
		return req
	}
	rec := &recorded{rows: rows, calls: map[types.Kind]int{}}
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
	return replaceSteps(req, outSteps)
}

// pinNow returns the statements steps of a DDL with the values origins in
// place of the calls of NOW(), in their order: the values that the rows from
// before each column that ADD COLUMN added with the DEFAULT NOW() hold in
// the run.
func pinNow(steps []history.Step, origins []history.Value) []history.Step {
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
