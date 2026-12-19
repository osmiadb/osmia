package check

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The serial run of a run on a server sends the batches of the run again,
// one at a time, to a new server on a new data directory, each through the
// entry point that the run used. It sends an interactive transaction again
// as a Transaction with the statements that its client sent, and commits
// it. It sends each committed batch in the commit
// order. Between them, it sends each batch that succeeded and only read, on
// each state of the run that the batch can have read. A batch that only
// reads has no entry, so the commit order does not place it. A key commits
// more than once when PURGE TENANT or the end of its TTL removes its record
// between two sends. When the history does not tell which send made which
// commit, the checks look for the match from the results.
//
// The server decides some values when it runs a statement: the object ID of
// a new table, the id_counter, the LSN of an entry, and the leader time. The
// serial run gets other such values than the run. So the checks compare the
// tables by their names and the rows by their values, and leave out those
// values, and the state digests, which hold them.
//
// The events of the serial run have other IDs, receipts, and times than
// those of the run, and become visible at other times, and its Consumers
// deliver nothing. So the serial run leaves out each CANCEL, ACK, NAK, and
// TERM, and each structured Settlement, whose receipt names an event of the
// run, each REDRIVE, delete from a DLQ, and SEEK, each EMIT to a Queue of the
// load, whose limits count the events that its deliveries did not settle,
// and each read of a Stream
// or of the Consumers, and the checks do not compare the result of an EMIT
// with RETURNING. A CANCEL of the load cancels only an event without a name,
// or an event with a name of its own of its transaction, which then emits
// another event with the name and RETURNING, and which the serial run sends
// with another name (renameAfterCancel), and an event with a name stays
// scheduled for an hour or more, so each other EMIT with a name gives the
// result of the run.

// SerialStep is one request of a serial run, with the answer of its server.
type SerialStep struct {
	// Op is the operation of the history whose request the step sends
	// again.
	Op int `json:"op"`
	// Commit is the LSN of the commit of the batch of the operation in the
	// run, or 0 for a batch that only reads.
	Commit logentry.LSN `json:"commit,omitzero"`
	// State is the LSN of the state of the run on which a batch that only
	// reads runs: the serial run sends it after the batches that the run
	// committed up to that LSN, and before the others.
	State logentry.LSN `json:"state,omitzero"`
	// Sends are the operations of the sends of a key that committed more
	// than once that can have made the commit, when the history does not
	// tell which send made it. Op is one of the sends, which all have the
	// same statements.
	Sends []int `json:"sends,omitempty"`
	// Response is the answer of the server to a request that succeeded.
	Response *history.Response `json:"response,omitempty"`
	// Code, Reason, and Error are the code, the reason, and the text of the
	// error that ended a request that did not succeed.
	Code   string `json:"code,omitempty"`
	Reason string `json:"reason,omitempty"`
	Error  string `json:"error,omitempty"`
}

// SerialViolation returns a violation of TX-3 that the check of a serial
// run found.
func SerialViolation(format string, args ...any) history.Violation {
	return history.Violation{Check: history.CheckNameSerial, Invariant: "TX-3", Message: fmt.Sprintf(format, args...)}
}

// CheckSerial checks TX-3 on the answers of a serial run. ops is the
// history of the run, and steps are the steps of the serial run with the
// answers of its server.
//
//   - Each committed batch succeeds in the serial run. A committed batch that
//     succeeded in the run gives the same result for each statement in the
//     serial run.
//   - For a key whose commits have Sends, some match of its sends to its
//     commits (matchSends) gives each send that succeeded a commit whose
//     serial run gives the same results.
//   - A batch that succeeded and only read gives the same results in the
//     serial run on at least one of the states of the run that it can have
//     read.
//
// Two results are the same when they have the same count, the same columns,
// and the same rows in any order, because the order of the rows of a
// statement without ORDER BY is not decided. A query with LIMIT and without
// ORDER BY returns any of its rows, so its two results are the same when
// they have the same number of rows. Two pages of a paginated statement are
// the same as diffPage says.
func CheckSerial(ops []history.Op, steps []SerialStep) []history.Violation {
	var vs []history.Violation
	reads := map[int][]SerialStep{}
	// keyed holds the steps of the commits with Sends of each key, by its
	// tenant and its key, in the commit order.
	keyed := map[[2]string][]SerialStep{}
	var keyOrder [][2]string
	for _, s := range steps {
		op := ops[s.Op]
		if s.Commit == 0 {
			reads[s.Op] = append(reads[s.Op], s)
			continue
		}
		if len(s.Sends) > 0 {
			tn, _ := op.Request.Tenant.Get()
			key, _ := op.Request.Key().Get()
			id := [2]string{tn, key}
			if _, ok := keyed[id]; !ok {
				keyOrder = append(keyOrder, id)
			}
			keyed[id] = append(keyed[id], s)
		}
		if s.Response == nil {
			vs = append(vs, SerialViolation("the transaction of operation %d, committed at LSN %d, fails in the serial run with %s", op.ID, s.Commit, describeSerialError(s)))
			continue
		}
		if op.Outcome != history.OK || len(s.Sends) > 0 {
			continue
		}
		if d := diffSerial(op.Response, s.Response, op.Request.Steps()); d != "" {
			vs = append(vs, SerialViolation("the transaction of operation %d, committed at LSN %d, %s", op.ID, s.Commit, d))
		}
	}
	for _, id := range keyOrder {
		vs = append(vs, checkSerialSends(ops, keyed[id])...)
	}
	for _, id := range slices.Sorted(maps.Keys(reads)) {
		op, rs := ops[id], reads[id]
		var diffs []string
		for _, s := range rs {
			d := "fails with " + describeSerialError(s)
			if s.Response != nil {
				if d = diffSerial(op.Response, s.Response, op.Request.Steps()); d == "" {
					break
				}
			}
			diffs = append(diffs, fmt.Sprintf("on the state at LSN %d, it %s", s.State, d))
		}
		if len(diffs) == len(rs) {
			vs = append(vs, SerialViolation("the transaction of operation %d, which only reads, gives its results in the serial run on no state of the run from LSN %d to LSN %d: %s", op.ID, rs[0].State, rs[len(rs)-1].State, strings.Join(diffs, "; ")))
		}
	}
	return vs
}

// checkSerialSends checks the steps of the commits of one key, in the commit
// order, whose sends the history does not match to them. It looks for a match
// of the sends to the commits (matchSends) in which each send that succeeded
// gives the same results as the serial run of its commit.
func checkSerialSends(ops []history.Op, steps []SerialStep) []history.Violation {
	candidates := make([][]int, len(steps))
	succeeded := map[int]bool{}
	for k, s := range steps {
		candidates[k] = s.Sends
		for _, i := range s.Sends {
			if ops[i].Outcome == history.OK {
				succeeded[i] = true
			}
		}
	}
	diff := func(k, i int) string {
		if steps[k].Response == nil {
			return "fails in the serial run"
		}
		return diffSerial(ops[i].Response, steps[k].Response, ops[i].Request.Steps())
	}
	if _, ok := matchSends(ops, candidates, succeeded, func(k, i int) bool { return !succeeded[i] || diff(k, i) == "" }); ok {
		return nil
	}
	var lsns []logentry.LSN
	var diffs []string
	for k, s := range steps {
		lsns = append(lsns, s.Commit)
		for _, i := range s.Sends {
			if !succeeded[i] {
				continue
			}
			if d := diff(k, i); d != "" {
				diffs = append(diffs, fmt.Sprintf("operation %d on the commit at LSN %d %s", ops[i].ID, s.Commit, d))
			}
		}
	}
	req := ops[steps[0].Op].Request
	reqKey, _ := req.Key().Get()
	reqTn, _ := req.Tenant.Get()
	return []history.Violation{SerialViolation("the sends of the key %q of the tenant %q, committed at the LSNs %v, give the results of the serial run in no match of the sends to the commits: %s", reqKey, reqTn, lsns, strings.Join(diffs, "; "))}
}

// describeSerialError returns the error of the step s in a form for a
// message.
func describeSerialError(s SerialStep) string {
	if s.Reason != "" {
		return fmt.Sprintf("the error %s: %s", s.Reason, s.Error)
	}
	return fmt.Sprintf("an error with the code %q: %s", s.Code, s.Error)
}

// serialLeftOut reports whether the serial run leaves out the statement sql:
// a CANCEL, an ACK, a NAK, or a TERM, whose receipt names an event of the
// run, a REDRIVE, a delete from a DLQ, or a SEEK, whose results depend on
// the deliveries of the run, or a read of a Stream or of the Consumers.
func serialLeftOut(sql string) bool {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false
	}
	switch s := p.Statement.(type) {
	case *syntax.Cancel, *syntax.Settle, *syntax.Redrive, *syntax.SeekConsumer:
		return true
	case *syntax.Delete:
		return s.DeadLetters != nil
	case *syntax.Emit:
		// The Queues of the serial run deliver nothing, so their events
		// stay, and their limits do not hold as in the run.
		return workload.IsQueueName(s.Stream.Name.Name)
	}
	_, _, read := StreamRead(p.Statement)
	_, consumers := ConsumerRead(p.Statement)
	return read || consumers
}

// serialUncompared reports whether the checks do not compare the result of
// the statement sql in the serial run: an EMIT with RETURNING.
func serialUncompared(sql string) bool {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false
	}
	e, ok := p.Statement.(*syntax.Emit)
	return ok && len(e.Returning) > 0
}

// isValidUUIDv7 reports whether s parses as a version-7 RFC 9562 UUID.
func isValidUUIDv7(s string) bool {
	u, err := uuidvalue.Parse(s)
	return err == nil && u[6]>>4 == 7 && u[8]>>6 == 2
}

// checkSerialEmitForm checks that an EmitResult is well-formed: a non-ignored
// emit carries a valid UUIDv7 EventID, and an ignored emit carries no EventID,
// Seq, or Receipt.
func checkSerialEmitForm(e history.EmitResult, k int, where string) string {
	if e.Ignored {
		if e.EventID != "" {
			return fmt.Sprintf("gives non-empty event_id %q for ignored emit %d%s", e.EventID, k, where)
		}
		if e.Seq != 0 {
			return fmt.Sprintf("gives non-zero seq %d for ignored emit %d%s", e.Seq, k, where)
		}
		if e.Receipt != "" {
			return fmt.Sprintf("gives non-empty receipt %q for ignored emit %d%s", e.Receipt, k, where)
		}
		return ""
	}
	if !isValidUUIDv7(e.EventID) {
		return fmt.Sprintf("gives invalid UUIDv7 event_id %q for emit %d%s", e.EventID, k, where)
	}
	return ""
}

// diffSerial says how got, the answer of the serial run, differs from want,
// the answer of the run of the statements steps, as diffResponses does. It
// leaves out the results of the statements that the serial run leaves out,
// does not compare those that serialUncompared names, and normalizes only
// regenerated EventID and non-empty Receipt tokens of Emits after verifying
// their well-formedness and parity.
func diffSerial(want, got *history.Response, steps []history.Step) string {
	w := &history.Response{}
	var kept []history.Step
	for j, st := range steps {
		if serialLeftOut(st.SQL) || j >= len(want.Results) {
			continue
		}
		r := want.Results[j]
		if serialUncompared(st.SQL) {
			r = history.StepResult{}
		}
		w.Results = append(w.Results, r)
		kept = append(kept, st)
	}
	g := &history.Response{Results: slices.Clone(got.Results)}
	for k, st := range kept {
		if serialUncompared(st.SQL) && k < len(g.Results) {
			g.Results[k] = history.StepResult{}
		}
	}
	if len(want.Emits) != len(got.Emits) {
		return fmt.Sprintf("gives %d emits, and %d in the serial run", len(want.Emits), len(got.Emits))
	}
	if len(want.Emits) > 0 {
		w.Emits = make([]history.EmitResult, len(want.Emits))
		g.Emits = make([]history.EmitResult, len(got.Emits))
		for k := range want.Emits {
			we, ge := want.Emits[k], got.Emits[k]
			if d := checkSerialEmitForm(we, k, ""); d != "" {
				return d
			}
			if d := checkSerialEmitForm(ge, k, " in the serial run"); d != "" {
				return d
			}
			if we.Ignored != ge.Ignored {
				return fmt.Sprintf("gives ignored=%t for emit %d, and %t in the serial run", we.Ignored, k, ge.Ignored)
			}
			if (we.Receipt != "") != (ge.Receipt != "") {
				return fmt.Sprintf("gives receipt=%t for emit %d, and %t in the serial run", we.Receipt != "", k, ge.Receipt != "")
			}
			if !we.Ignored {
				we.EventID = "<uuidv7>"
				ge.EventID = "<uuidv7>"
			}
			if we.Receipt != "" {
				we.Receipt = "<receipt>"
				ge.Receipt = "<receipt>"
			}
			w.Emits[k], g.Emits[k] = we, ge
		}
	}
	return DiffResponses(w, g, kept)
}

// DiffResponses says how got, the answer of the serial run, differs from
// want, the answer of the run, as the end of a sentence about the request.
// It returns "" when the two answers have the same results, append counts,
// and emits. steps are the statements of the request, whose queries with
// LIMIT and without ORDER BY have the same results with the same number of
// rows, or nil to compare their rows too.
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
		if w.Count != g.Count {
			return fmt.Sprintf("gives the count %d for statement %d, and %d in the serial run", w.Count, j, g.Count)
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
			return fmt.Sprintf("gives other rows for statement %d than the serial run: %s", j, describeRowDiff("the run", a, "the serial run", b))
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

// diffPage says how g, the page of the serial run, differs from w, the page
// of the run, of the paginated statement j, which step sends, as the end of
// a sentence about the request. It returns "" when the two pages are the
// same.
//
// A read in the order of a key stops a page at the limit of its scan, with
// fewer rows than page_size and the token ahead, the token of the rows
// further in the direction of the read. The scan counts the bytes of the
// entries of the indexes, whose encoding depends on the row IDs. The serial
// run gives its rows other row IDs than the run: a transaction takes its row
// IDs outside its snapshot, and one that does not commit leaves a gap. So
// the pages of one state can stop at other rows. Each page holds the rows of
// the read nearest its boundary: the first rows of the page from the
// boundary on for a forward read, and its last rows, before the boundary,
// for a backward read. So the two pages are the same when the shorter page
// holds those rows of the longer one and stopped at the limit of its scan,
// and the longer page has no more than page_size rows.
// Two pages with the same number of rows hold the same rows. A page of
// page_size rows did not stop at the limit, so the two such pages have the
// same token ahead. The token back depends only on the request.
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
	if len(w.Rows) == len(g.Rows) && w.Count != g.Count || len(w.Rows) != len(g.Rows) && (w.Count != uint64(len(w.Rows)) || g.Count != uint64(len(g.Rows))) {
		return fmt.Sprintf("gives the count %d for statement %d, and %d in the serial run", w.Count, j, g.Count)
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
	// off is the place in long of the first row of short.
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

// anyRows reports whether the statement sql is a query with LIMIT and
// without ORDER BY, which returns any of the rows of the query, as many as
// LIMIT says.
func anyRows(sql string) bool {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false
	}
	q, ok := p.Statement.(*syntax.Query)
	return ok && q.Limit != nil && len(q.OrderBy) == 0
}

// describeRowDiff says which rows of the sorted lists of rows a and b only
// one of them has, in a form for a message. aName and bName name the lists.
func describeRowDiff(aName string, a []string, bName string, b []string) string {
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

// CheckSerialState checks TX-3 on the state after a serial run. state is the
// content of the Table / State layer of the run at its last stop, and serial
// that of the server of the serial run at its stop. The two states have the
// same tables in the namespace public, by their names, with the same
// definitions and the same rows, by their values, and the same Streams, by
// their names, with the same definitions. Each other key has the same value
// in both, except the id_counter, the keys of the events of the Streams,
// which hold the times of their commits, and the records of the idempotency
// keys: the serial run sends no key, and a record holds leader times.
func CheckSerialState(state, serial history.Model) []history.Violation {
	a, _ := decodeState(state)
	b, _ := decodeState(serial)
	var vs []history.Violation
	for _, name := range unionKeys(a.tables, b.tables) {
		ta, inRun := a.tables[name]
		tb, inSerial := b.tables[name]
		switch {
		case !inSerial:
			vs = append(vs, SerialViolation("the state of the run has the table %s, and the state after the serial run does not", name))
		case !inRun:
			vs = append(vs, SerialViolation("the state after the serial run has the table %s, and the state of the run does not", name))
		case ta.descriptor != tb.descriptor:
			vs = append(vs, SerialViolation("the table %s has another definition in the state of the run than in the state after the serial run", name))
		case !slices.Equal(ta.rows, tb.rows):
			vs = append(vs, SerialViolation("the table %s has other rows in the state of the run than in the state after the serial run: %s", name, describeRowDiff("the run", ta.rows, "the serial run", tb.rows)))
		}
	}
	for _, name := range unionKeys(a.types, b.types) {
		da, inRun := a.types[name]
		db, inSerial := b.types[name]
		switch {
		case !inSerial:
			vs = append(vs, SerialViolation("the state of the run has the nominal type %s, and the state after the serial run does not", name))
		case !inRun:
			vs = append(vs, SerialViolation("the state after the serial run has the nominal type %s, and the state of the run does not", name))
		case da != db:
			vs = append(vs, SerialViolation("the nominal type %s has another definition in the state of the run than in the state after the serial run", name))
		}
	}
	for _, name := range unionKeys(a.streams, b.streams) {
		da, inRun := a.streams[name]
		db, inSerial := b.streams[name]
		switch {
		case !inSerial:
			vs = append(vs, SerialViolation("the state of the run has the Stream %s, and the state after the serial run does not", name))
		case !inRun:
			vs = append(vs, SerialViolation("the state after the serial run has the Stream %s, and the state of the run does not", name))
		case da != db:
			vs = append(vs, SerialViolation("the Stream %s has another definition in the state of the run than in the state after the serial run", name))
		case (name == workload.KeepStream || name == workload.GlobalKeepStream) && !slices.Equal(a.streamEvents[name], b.streamEvents[name]):
			vs = append(vs, SerialViolation("the Stream %s has other events in the state of the run than in the state after the serial run: %s", name, describeRowDiff("the run", a.streamEvents[name], "the serial run", b.streamEvents[name])))
		}
	}
	for _, key := range unionKeys(a.other, b.other) {
		if strings.HasPrefix(key, string(keys.IdempotencyKey.Tag())) {
			continue
		}
		va, inRun := a.other[key]
		vb, inSerial := b.other[key]
		switch {
		case !inSerial:
			vs = append(vs, SerialViolation("the state of the run has the key %x, and the state after the serial run does not", key))
		case !inRun:
			vs = append(vs, SerialViolation("the state after the serial run has the key %x, and the state of the run does not", key))
		case va != vb:
			vs = append(vs, SerialViolation("the key %x has the value %x in the state of the run, and %x in the state after the serial run", key, va, vb))
		}
	}
	return vs
}

// unionKeys returns the keys of a and of b, sorted, each once.
func unionKeys[V any](a, b map[string]V) []string {
	out := slices.Collect(maps.Keys(a))
	for k := range b {
		if _, ok := a[k]; !ok {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// SerialPlan returns the steps of the serial run of the run whose history
// and commits c checked, without their answers (SerialSteps), or the
// violation that no serial order of the commits exists: their reads of the
// SHARED tables and their orders on the shards form a cycle.
func (c *TxChecker) SerialPlan() ([]SerialStep, []history.Violation, error) {
	steps, err := c.SerialSteps()
	if errors.Is(err, ErrSharedOrderCycle) {
		return nil, []history.Violation{SerialViolation("%v", err)}, nil
	}
	return steps, nil, err
}

// SerialSteps returns the steps of the serial run of the run whose history
// and commits c checked, without their answers.
func (c *TxChecker) SerialSteps() ([]SerialStep, error) {
	// commits are the LSNs of the commits of batches, in the commit order.
	var commits []logentry.LSN
	for _, lsn := range c.lsns {
		if _, ok := c.commitOp[lsn]; ok && !c.skipSerial[lsn] {
			commits = append(commits, lsn)
		}
	}
	reordered, ok := c.reorderSharedCommits(commits)
	if !ok {
		return nil, ErrSharedOrderCycle
	}
	commits = reordered
	// reads[p] holds the steps of the batches that only read, which the
	// serial run sends after the batches of the first p commits.
	reads := make([][]SerialStep, len(commits)+1)
	done := c.done()
	for i, op := range c.ops {
		ex, isExec := op.Request.ExecuteTx()
		if op.Request.Method() == history.MethodQuery || (isExec && ex.DryRun) || c.marker[i] != 0 || op.Outcome != history.OK || onlyStreamReads(c.statements[i]) {
			continue
		}
		obs, err := c.observations(i)
		if err != nil {
			return nil, err
		}
		if len(obs) != len(op.Request.Steps()) {
			return nil, fmt.Errorf("operation %d is a transaction without a marker that does not only read", op.ID)
		}
		if len(c.sharedLinearize) > 0 {
			for _, p := range c.reorderedReadSlots(i, obs, commits, done) {
				var stateLSN logentry.LSN
				if p > 0 {
					stateLSN = commits[p-1]
				}
				reads[p] = append(reads[p], SerialStep{Op: op.ID, State: stateLSN})
			}
			continue
		}
		lower, upper, _ := c.window(i, done)
		last := -1
		for _, lsn := range c.model.changes(obs, lower, upper) {
			p := sort.Search(len(commits), func(k int) bool { return commits[k] > lsn })
			if p == last {
				continue
			}
			last = p
			reads[p] = append(reads[p], SerialStep{Op: op.ID, State: lsn})
		}
	}
	var steps []SerialStep
	for p, lsn := range commits {
		steps = append(steps, reads[p]...)
		s := SerialStep{Op: c.ops[c.commitOp[lsn]].ID, Commit: lsn}
		for _, i := range c.sendsOf[lsn] {
			s.Sends = append(s.Sends, c.ops[i].ID)
		}
		steps = append(steps, s)
	}
	return append(steps, reads[len(commits)]...), nil
}
