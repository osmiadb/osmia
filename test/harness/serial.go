package harness

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"connectrpc.com/connect/v2"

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
// run, each REDRIVE, delete from a DLQ, and SEEK, and each read of a Stream
// or of the Consumers, and the checks do not compare the result of an EMIT
// with RETURNING. A CANCEL of the load cancels
// only an event without a name, and an event with a name stays scheduled for
// an hour or more, so each EMIT with a name gives the result of the run.

// CheckNameSerial is the name of the check of a serial run.
const CheckNameSerial = "serial"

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
	Response *Response `json:"response,omitempty"`
	// Code, Reason, and Error are the code, the reason, and the text of the
	// error that ended a request that did not succeed.
	Code   string `json:"code,omitempty"`
	Reason string `json:"reason,omitempty"`
	Error  string `json:"error,omitempty"`
}

// serialViolation returns a violation of TX-3 that the check of a serial
// run found.
func serialViolation(format string, args ...any) Violation {
	return Violation{Check: CheckNameSerial, Invariant: "TX-3", Message: fmt.Sprintf(format, args...)}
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
// they have the same number of rows.
func CheckSerial(ops []Op, steps []SerialStep) []Violation {
	var vs []Violation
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
			id := [2]string{op.Request.Tenant, op.Request.Key}
			if _, ok := keyed[id]; !ok {
				keyOrder = append(keyOrder, id)
			}
			keyed[id] = append(keyed[id], s)
		}
		if s.Response == nil {
			vs = append(vs, serialViolation("the transaction of operation %d, committed at LSN %d, fails in the serial run with %s", op.ID, s.Commit, describeSerialError(s)))
			continue
		}
		if op.Outcome != OK || len(s.Sends) > 0 {
			continue
		}
		if d := diffSerial(op.Response, s.Response, op.Request.Steps); d != "" {
			vs = append(vs, serialViolation("the transaction of operation %d, committed at LSN %d, %s", op.ID, s.Commit, d))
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
				if d = diffSerial(op.Response, s.Response, op.Request.Steps); d == "" {
					break
				}
			}
			diffs = append(diffs, fmt.Sprintf("on the state at LSN %d, it %s", s.State, d))
		}
		if len(diffs) == len(rs) {
			vs = append(vs, serialViolation("the transaction of operation %d, which only reads, gives its results in the serial run on no state of the run from LSN %d to LSN %d: %s", op.ID, rs[0].State, rs[len(rs)-1].State, strings.Join(diffs, "; ")))
		}
	}
	return vs
}

// checkSerialSends checks the steps of the commits of one key, in the commit
// order, whose sends the history does not match to them. It looks for a match
// of the sends to the commits (matchSends) in which each send that succeeded
// gives the same results as the serial run of its commit.
func checkSerialSends(ops []Op, steps []SerialStep) []Violation {
	candidates := make([][]int, len(steps))
	succeeded := map[int]bool{}
	for k, s := range steps {
		candidates[k] = s.Sends
		for _, i := range s.Sends {
			if ops[i].Outcome == OK {
				succeeded[i] = true
			}
		}
	}
	diff := func(k, i int) string {
		if steps[k].Response == nil {
			return "fails in the serial run"
		}
		return diffSerial(ops[i].Response, steps[k].Response, ops[i].Request.Steps)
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
	return []Violation{serialViolation("the sends of the key %q of the tenant %q, committed at the LSNs %v, give the results of the serial run in no match of the sends to the commits: %s", req.Key, req.Tenant, lsns, strings.Join(diffs, "; "))}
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
	case *syntax.Cancel, *syntax.Settle, *syntax.RedriveConsumer, *syntax.SeekConsumer:
		return true
	case *syntax.Delete:
		return s.DeadLetters != nil
	}
	_, _, read := streamRead(p.Statement)
	_, consumers := consumerRead(p.Statement)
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
func checkSerialEmitForm(e EmitResult, k int, where string) string {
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
func diffSerial(want, got *Response, steps []Step) string {
	w := &Response{AppendCounts: want.AppendCounts}
	var kept []Step
	for j, st := range steps {
		if serialLeftOut(st.SQL) || j >= len(want.Results) {
			continue
		}
		r := want.Results[j]
		if serialUncompared(st.SQL) {
			r = StepResult{}
		}
		w.Results = append(w.Results, r)
		kept = append(kept, st)
	}
	g := &Response{Results: slices.Clone(got.Results), AppendCounts: got.AppendCounts}
	for k, st := range kept {
		if serialUncompared(st.SQL) && k < len(g.Results) {
			g.Results[k] = StepResult{}
		}
	}
	if len(want.Emits) != len(got.Emits) {
		return fmt.Sprintf("gives %d emits, and %d in the serial run", len(want.Emits), len(got.Emits))
	}
	if len(want.Emits) > 0 {
		w.Emits = make([]EmitResult, len(want.Emits))
		g.Emits = make([]EmitResult, len(got.Emits))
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
	return diffResponses(w, g, kept)
}

// diffResponses says how got, the answer of the serial run, differs from
// want, the answer of the run, as the end of a sentence about the request.
// It returns "" when the two answers have the same results, append counts,
// and emits. steps are the statements of the request, whose queries with
// LIMIT and without ORDER BY have the same results with the same number of
// rows, or nil to compare their rows too.
func diffResponses(want, got *Response, steps []Step) string {
	if len(want.Results) != len(got.Results) {
		return fmt.Sprintf("has %d results, and %d in the serial run", len(want.Results), len(got.Results))
	}
	for j, w := range want.Results {
		g := got.Results[j]
		if w.Count != g.Count {
			return fmt.Sprintf("gives the count %d for statement %d, and %d in the serial run", w.Count, j, g.Count)
		}
		if !slices.Equal(w.Columns, g.Columns) {
			return fmt.Sprintf("gives the columns %v for statement %d, and %v in the serial run", w.Columns, j, g.Columns)
		}
		if j < len(steps) && steps[j].PageSize > 0 {
			if len(w.Rows) != len(g.Rows) {
				return fmt.Sprintf("gives %d rows for paginated statement %d, and %d in the serial run", len(w.Rows), j, len(g.Rows))
			}
			for r := range w.Rows {
				if a, b := rowText(w.Rows[r]), rowText(g.Rows[r]); a != b {
					return fmt.Sprintf("gives row %d %s for paginated statement %d, and %s in the serial run", r, a, j, b)
				}
			}
			if (w.NextPageToken != "") != (g.NextPageToken != "") {
				return fmt.Sprintf("gives next_page_token=%t for paginated statement %d, and %t in the serial run", w.NextPageToken != "", j, g.NextPageToken != "")
			}
			if (w.PrevPageToken != "") != (g.PrevPageToken != "") {
				return fmt.Sprintf("gives prev_page_token=%t for paginated statement %d, and %t in the serial run", w.PrevPageToken != "", j, g.PrevPageToken != "")
			}
			continue
		}
		if j < len(steps) && anyRows(steps[j].SQL) {
			if len(w.Rows) != len(g.Rows) {
				return fmt.Sprintf("gives %d rows for statement %d, with LIMIT and without ORDER BY, and %d in the serial run", len(w.Rows), j, len(g.Rows))
			}
			continue
		}
		if a, b := rowSet(w.Rows), rowSet(g.Rows); !slices.Equal(a, b) {
			return fmt.Sprintf("gives other rows for statement %d than the serial run: %s", j, describeRowDiff("the run", a, "the serial run", b))
		}
	}
	if !slices.Equal(want.AppendCounts, got.AppendCounts) {
		return fmt.Sprintf("gives the append counts %v, and %v in the serial run", want.AppendCounts, got.AppendCounts)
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
func CheckSerialState(state, serial Model) []Violation {
	a, _ := decodeState(state)
	b, _ := decodeState(serial)
	var vs []Violation
	for _, name := range unionKeys(a.tables, b.tables) {
		ta, inRun := a.tables[name]
		tb, inSerial := b.tables[name]
		switch {
		case !inSerial:
			vs = append(vs, serialViolation("the state of the run has the table %s, and the state after the serial run does not", name))
		case !inRun:
			vs = append(vs, serialViolation("the state after the serial run has the table %s, and the state of the run does not", name))
		case ta.descriptor != tb.descriptor:
			vs = append(vs, serialViolation("the table %s has another definition in the state of the run than in the state after the serial run", name))
		case !slices.Equal(ta.rows, tb.rows):
			vs = append(vs, serialViolation("the table %s has other rows in the state of the run than in the state after the serial run: %s", name, describeRowDiff("the run", ta.rows, "the serial run", tb.rows)))
		case !slices.Equal(ta.columnarRows, tb.columnarRows):
			vs = append(vs, serialViolation("the Append-Only table %s has other columnar rows in the state of the run than in the state after the serial run: %s", name, describeRowDiff("the run", ta.columnarRows, "the serial run", tb.columnarRows)))
		}
	}
	for _, name := range unionKeys(a.types, b.types) {
		da, inRun := a.types[name]
		db, inSerial := b.types[name]
		switch {
		case !inSerial:
			vs = append(vs, serialViolation("the state of the run has the nominal type %s, and the state after the serial run does not", name))
		case !inRun:
			vs = append(vs, serialViolation("the state after the serial run has the nominal type %s, and the state of the run does not", name))
		case da != db:
			vs = append(vs, serialViolation("the nominal type %s has another definition in the state of the run than in the state after the serial run", name))
		}
	}
	for _, name := range unionKeys(a.streams, b.streams) {
		da, inRun := a.streams[name]
		db, inSerial := b.streams[name]
		switch {
		case !inSerial:
			vs = append(vs, serialViolation("the state of the run has the Stream %s, and the state after the serial run does not", name))
		case !inRun:
			vs = append(vs, serialViolation("the state after the serial run has the Stream %s, and the state of the run does not", name))
		case da != db:
			vs = append(vs, serialViolation("the Stream %s has another definition in the state of the run than in the state after the serial run", name))
		case name == keepStream && !slices.Equal(a.streamEvents[name], b.streamEvents[name]):
			vs = append(vs, serialViolation("the Stream %s has other events in the state of the run than in the state after the serial run: %s", name, describeRowDiff("the run", a.streamEvents[name], "the serial run", b.streamEvents[name])))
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
			vs = append(vs, serialViolation("the state of the run has the key %x, and the state after the serial run does not", key))
		case !inRun:
			vs = append(vs, serialViolation("the state after the serial run has the key %x, and the state of the run does not", key))
		case va != vb:
			vs = append(vs, serialViolation("the key %x has the value %x in the state of the run, and %x in the state after the serial run", key, va, vb))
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

// serialSteps returns the steps of the serial run of the run whose history
// and commits c checked, without their answers.
func (c *txChecker) serialSteps() ([]SerialStep, error) {
	// commits are the LSNs of the commits of batches, in the commit order.
	var commits []logentry.LSN
	for _, lsn := range c.lsns {
		if _, ok := c.commitOp[lsn]; ok && !c.skipSerial[lsn] {
			commits = append(commits, lsn)
		}
	}
	reordered, ok := c.reorderSharedCommits(commits)
	if !ok {
		return nil, errSharedOrderCycle
	}
	commits = reordered
	// reads[p] holds the steps of the batches that only read, which the
	// serial run sends after the batches of the first p commits.
	reads := make([][]SerialStep, len(commits)+1)
	done := c.done()
	for i, op := range c.ops {
		if op.Request.Method == MethodQuery || c.marker[i] != 0 || op.Outcome != OK || onlyStreamReads(c.statements[i]) {
			continue
		}
		obs, err := c.observations(i)
		if err != nil {
			return nil, err
		}
		if len(obs) != len(op.Request.Steps) {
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

// The files of a serial run, in its directory, next to the data directory
// "data" and the output of its server.
const (
	// fileSerialSteps holds the steps of the serial run with the answers of
	// its server, one on each line.
	fileSerialSteps = "steps.jsonl"
)

// checkSerial runs the serial run of the run whose history and commits c
// checked, and checks it with CheckSerial and CheckSerialState. state is the
// content of the Table / State layer of the run at its last stop. The
// serial run keeps its data directory, its steps, and the output of its
// server in the new directory dir.
//
// checkSerial returns an error when it cannot run the serial run, which is a
// defect in the harness or in its environment.
func checkSerial(ctx context.Context, dir string, c *txChecker, state Model) ([]Violation, error) {
	steps, err := c.serialSteps()
	if errors.Is(err, errSharedOrderCycle) {
		return []Violation{serialViolation("%v", err)}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("plan the serial run: %w", err)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the serial run: %w", err)
	}
	dataDir := filepath.Join(dir, "data")
	stop, err := runServerLife(ctx, dir, 0, dataDir, func(addr string) error {
		return sendSerial(ctx, addr, c.serialRequest, steps)
	})
	if err != nil {
		return nil, fmt.Errorf("the serial run: %w", err)
	}
	if err := writeFile(filepath.Join(dir, fileSerialSteps), func(w *bufio.Writer) error {
		for _, s := range steps {
			b, err := json.Marshal(s)
			if err != nil {
				return fmt.Errorf("encode the step of operation %d: %w", s.Op, err)
			}
			if _, err := w.Write(append(b, '\n')); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	vs := CheckSerial(c.ops, steps)
	if sv := CheckStop(stop); len(sv) > 0 {
		// The server stopped by itself, so its state does not hold every
		// step.
		for k := range sv {
			sv[k].Message = "the server of the serial run: " + sv[k].Message
		}
		return append(vs, sv...), nil
	}
	_, serialByShard, err := openStopAll(dataDir, nil)
	if err != nil {
		return append(vs, Violation{Check: CheckNameSerial, Invariant: "TX-1", Message: fmt.Sprintf("the state that the server of the serial run kept at its stop does not open: %v", err)}), nil
	}
	serial, mergeVs := mergeShardLayers(serialByShard)
	vs = append(vs, mergeVs...)
	return append(vs, CheckSerialState(state, serial)...), nil
}

// sendSerial sends the request that request returns for each step to the
// server at addr, one after the other, through the entry point of the
// request, and keeps the answer in the step. It returns an error only when
// it cannot send a request, which is a defect in the harness.
func sendSerial(ctx context.Context, addr string, request func(SerialStep) Request, steps []SerialStep) error {
	clients := map[string]*serverClient{}
	defer func() {
		for _, c := range clients {
			c.close()
		}
	}()
	for k := range steps {
		// The serial run sends each transaction once, and so with no
		// idempotency key.
		req := request(steps[k])
		req.Key, req.TTLSeconds, req.MinCatalogVersion = "", 0, ""
		c, ok := clients[req.EntryPoint]
		if !ok {
			var err error
			if c, err = newServerClient(addr, req.EntryPoint); err != nil {
				return err
			}
			clients[req.EntryPoint] = c
		}
		res, err := c.send(ctx, &req)
		if err == nil {
			steps[k].Response = res
			continue
		}
		steps[k].Error = err.Error()
		if ce, ok := errors.AsType[*connect.Error](err); ok {
			steps[k].Code = ce.Code().String()
			if steps[k].Reason, err = reasonOf(ce); err != nil {
				return err
			}
		}
	}
	return nil
}
