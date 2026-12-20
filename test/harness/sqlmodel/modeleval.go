package sqlmodel

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Tx runs the bound statements of one transaction on a state, in their
// order, as the server runs them: each statement reads the state and the
// writes of the statements before it. It runs a query, and an INSERT, an
// UPDATE, or a DELETE of a table, with ON CONFLICT DO NOTHING or DO UPDATE,
// with ON ROW ERROR SKIP when the input rows have positions, and with
// RETURNING. A statement of a transaction with a tenant ID sees only the
// rows of that tenant of a table with a tenant column, and an insert into
// such a table that leaves out the tenant column gives it the tenant ID.
//
// The evaluation reads the names of nothing: each table, column, field,
// and link comes from the binding of the statement (Bind), by its IDs and
// its positions in the layout of the catalog of the binding. The state
// gives the rows of a table in the layout of its own definition, and the
// evaluation projects them by the IDs of the columns and of the fields
// (ProjectRow). So a statement bound against the catalog of its snapshot
// reads and writes the same columns on a state after RENAME TABLE or
// RENAME COLUMN.
//
// A statement fails on a state when the evaluation of an expression on a
// row that it needs fails, or when it writes a value that its column does
// not hold. The rules let a server leave out the rows that a range of the
// primary key, which a term of the condition gives, does not hold: the
// errors of the expressions on those rows can happen or not.
type Tx struct {
	src    Tables
	tenant string
	opts   TxOptions
	// writes holds the last write of the transaction to each row, and order
	// the rows in the order of their first writes.
	writes map[rowRef]*write
	order  []rowRef
	// inserted holds the last row that the statements added to each table,
	// which last_insert_value() reads.
	inserted map[catalog.ObjectID]write
	// fails holds the reasons of the errors that the statements that ran
	// can end with, and that the transaction did not end with.
	fails Failures
	// fresh is the number of the numbers that Tx gave beyond
	// TxOptions.Number.
	fresh int64
	// gaps holds what the statements know of the numbers of each counter.
	gaps map[Counter]*NumberGap
	// wrong holds what the numbers of TxOptions.Number break.
	wrong []string
	// writes holds the changes of the rows of the statement that runs, in
	// the order of the rules that it ran on them (Result.Writes).
	stmtWrites []Write
}

// TxOptions are the options of a Tx.
type TxOptions struct {
	// Volatile gives the values of NOW() and uuidv7(), or is nil for any
	// value of their types.
	Volatile Volatile
	// Number gives the number that the AUTO_INCREMENT column at pos of t
	// takes for the new row row, or false when the caller does not know
	// it; the Tx then gives a number that no row has.
	Number func(t *catalog.Table, pos int, row []Value) (Value, bool, error)
	// Unused, when it is not nil, takes back the number that Number gave
	// the AUTO_INCREMENT column at pos of t for the row row of a statement
	// with ON ROW ERROR SKIP or ON CONFLICT that then failed or conflicted:
	// no row has the number, so the next row takes the next number that the
	// caller knows.
	Unused func(t *catalog.Table, pos int, row []Value)
}

// rowRef names a row: its table, and the text of its key (RowKey).
type rowRef struct {
	table catalog.ObjectID
	key   string
}

// write is the last write of a transaction to one row: the row in the
// layout of def, or a delete.
type write struct {
	def     *catalog.Table
	row     []Value
	deleted bool
}

// Change is a write of a transaction to one row: the row in the layout of
// Def, or a delete.
type Change struct {
	Table   catalog.ObjectID
	Key     string
	Def     *catalog.Table
	Values  []Value
	Deleted bool
}

// Result is what a statement gives: the columns and the rows of a query or
// of RETURNING, or none, the rows of a query with ORDER BY in its order;
// Limit, the number of the rows that a query with
// LIMIT and without ORDER BY returns out of Rows, or -1; Fails, the reasons
// of the errors that the statement can end with instead; Outcomes, what
// a statement whose input rows have positions gave for each of them, or
// nil; and Writes, the changes of the rows that the statement made.
type Result struct {
	Columns      []catalog.Column
	Deferred     []bool
	Rows         [][]Value
	Limit        int
	MatchedCount opt.Val[uint64]
	ChangedCount opt.Val[uint64]
	Fails        Failures
	Outcomes     *RowOutcomes
	Writes       []Write
}

// IsDeferred reports whether column colIdx of Columns is populated at commit
// time rather than during statement execution.
func (r *Result) IsDeferred(colIdx int) bool {
	return r != nil && colIdx >= 0 && colIdx < len(r.Deferred) && r.Deferred[colIdx]
}

// Write is the change of one row by a statement, in the layout of Def, the
// definition of its table in the binding of the statement: the row before
// it and the row after it, Old nil for an insert and New nil for a delete.
// An UPDATE that moves the primary key of a row gives one Write with both.
// The Writes of a statement come in the order in which it decided them.
type Write struct {
	Table    catalog.ObjectID
	Def      *catalog.Table
	Old, New []Value
}

// Gives reports whether rows, the texts of the rows that a query returned,
// as ResultSet gives them, are rows that r can return.
func (r *Result) Gives(rows []string) bool {
	return relation{rows: r.Rows, limit: r.Limit}.gives(rows)
}

// Shown returns the number of the rows that a query or RETURNING with the
// result r returns: the rows, or the rows of its LIMIT.
func (r *Result) Shown() int { return relation{rows: r.Rows, limit: r.Limit}.shown() }

// Counter names a counter of an AUTO_INCREMENT column: its table, its
// column, and the tenant ref of its rows, or "" for a table without a tenant
// column.
type Counter struct {
	Table  catalog.ObjectID
	Column catalog.ColumnID
	Tenant string
}

// NumberGap is what a statement with ON ROW ERROR SKIP knows of the
// numbers of a counter: the last number that a row that it wrote took, and
// the number of the rows after that row that took a number and then failed,
// whose numbers no row has.
type NumberGap struct {
	Last    Value
	HasLast bool
	Gaps    int
}

// NewTx returns a Tx on the state src for the tenant ref tenant, or for
// every tenant when it is "".
func NewTx(src Tables, tenant string, opts TxOptions) *Tx {
	if opts.Volatile == nil {
		opts.Volatile = AnyVolatile{}
	}
	return &Tx{src: src, tenant: tenant, opts: opts, writes: map[rowRef]*write{}, inserted: map[catalog.ObjectID]write{}, gaps: map[Counter]*NumberGap{}}
}

// Changes returns the writes of the transaction, in the order of the rows
// of their first writes.
func (tx *Tx) Changes() []Change {
	out := make([]Change, 0, len(tx.order))
	for _, ref := range tx.order {
		w := tx.writes[ref]
		out = append(out, Change{Table: ref.table, Key: ref.key, Def: w.def, Values: w.row, Deleted: w.deleted})
	}
	return out
}

// Fails returns the reasons of the errors that the statements that ran can
// end with, and that the transaction did not end with.
func (tx *Tx) Fails() Failures { return tx.fails }

// Gaps returns what the statements with ON ROW ERROR SKIP know of the
// numbers of each counter.
func (tx *Tx) Gaps() map[Counter]NumberGap {
	out := make(map[Counter]NumberGap, len(tx.gaps))
	for k, g := range tx.gaps {
		out[k] = *g
	}
	return out
}

// Wrong returns what the numbers of TxOptions.Number break: a number of a
// row after the numbers that rows took and then left unused.
func (tx *Tx) Wrong() []string { return slices.Clone(tx.wrong) }

// Def returns the definition of the table id at the state of tx.
func (tx *Tx) Def(id catalog.ObjectID) (*catalog.Table, bool) { return tx.src.Def(id) }

// Rows returns the rows of the table id that a statement of the tenant tn
// sees on the state of tx: the rows of the state with the writes of the
// statements so far, in the layout of the definition of the state.
func (tx *Tx) Rows(id catalog.ObjectID, tn string) ([]Row, error) {
	def, ok := tx.src.Def(id)
	if !ok {
		return nil, fmt.Errorf("%w: the state has no table %d", ErrNoTable, id)
	}
	base, err := tx.src.Rows(id, "")
	if err != nil {
		return nil, err
	}
	all := make(map[string][]Value, len(base))
	for _, r := range base {
		all[r.Key] = r.Values
	}
	for ref, w := range tx.writes {
		switch {
		case ref.table != id:
		case w.deleted:
			delete(all, ref.key)
		default:
			all[ref.key] = ProjectRow(w.row, w.def, def)
		}
	}
	out := make([]Row, 0, len(all))
	for key, row := range all {
		if tn == "" || rowTenantIs(def, row, tn) {
			out = append(out, Row{Key: key, Values: row})
		}
	}
	sortRows(out)
	return out, nil
}

// Forget forgets the writes of the transaction for which covers holds, as a
// statement that deletes a range of keys, such as TRUNCATE TABLE, takes them
// away: Rows, Row, and Changes no longer give them. The rows of the range in
// the state are the caller's: its Tables no longer gives them.
func (tx *Tx) Forget(covers func(Change) bool) {
	tx.order = slices.DeleteFunc(tx.order, func(ref rowRef) bool {
		w := tx.writes[ref]
		if !covers(Change{Table: ref.table, Key: ref.key, Def: w.def, Values: w.row, Deleted: w.deleted}) {
			return false
		}
		delete(tx.writes, ref)
		return true
	})
}

// put notes the write w of the row ref.
func (tx *Tx) put(ref rowRef, w write) {
	if _, ok := tx.writes[ref]; !ok {
		tx.order = append(tx.order, ref)
	}
	tx.writes[ref] = &w
}

// Row returns the row of the table id whose text of its key is key on the
// state of tx, in the layout of the definition of the state.
func (tx *Tx) Row(id catalog.ObjectID, key string) ([]Value, bool, error) {
	if w, ok := tx.writes[rowRef{table: id, key: key}]; ok {
		if w.deleted {
			return nil, false, nil
		}
		def, ok := tx.src.Def(id)
		if !ok {
			return nil, false, fmt.Errorf("%w: the state has no table %d", ErrNoTable, id)
		}
		return ProjectRow(w.row, w.def, def), true, nil
	}
	return tx.src.Row(id, key)
}

// rowAt returns the row of the table t, in its layout, whose text of its key
// is key, on the state of tx.
func (tx *Tx) rowAt(t *catalog.Table, key string) ([]Value, bool, error) {
	at, ok := tx.src.Def(t.ID)
	if !ok {
		return nil, false, fmt.Errorf("%w: the state has no table %d", ErrNoTable, t.ID)
	}
	row, found, err := tx.Row(t.ID, key)
	if err != nil || !found {
		return nil, false, err
	}
	return ProjectRow(row, at, t), true, nil
}

// view returns the rows of the table t on the state of tx that the tenant
// tn sees, in the layout of t, a definition of the binding.
func (tx *Tx) view(t *catalog.Table, tn string) ([]Row, error) {
	at, ok := tx.src.Def(t.ID)
	if !ok {
		return nil, fmt.Errorf("%w: the state has no table %d", ErrNoTable, t.ID)
	}
	rows, err := tx.Rows(t.ID, tn)
	if err != nil {
		return nil, err
	}
	for i, r := range rows {
		rows[i].Values = ProjectRow(r.Values, at, t)
	}
	return rows, nil
}

// exists reports whether the table t has the row whose text of its key is
// key on the state of tx.
func (tx *Tx) exists(t *catalog.Table, key string) (bool, error) {
	_, ok, err := tx.rowAt(t, key)
	return ok, err
}

// Run runs the bound statement b on the state of tx, and returns what it
// gives. It returns a *FailError when the statement fails on the state, and
// an error that wraps ErrNoTable or ErrNoColumn (MissingName) when the
// state no longer has a table or a column of the binding.
func (tx *Tx) Run(b *Bound) (*Result, error) {
	tx.stmtWrites = nil
	before := tx.fails
	res, err := tx.run(b)
	if err != nil {
		return nil, err
	}
	res.Fails |= tx.fails &^ before
	res.Writes, tx.stmtWrites = tx.stmtWrites, nil
	return res, nil
}

// run runs the bound statement b, as Run says.
func (tx *Tx) run(b *Bound) (*Result, error) {
	qr := newQueryRun(b, tx, tx.tenant, evaluator{params: b.params, ids: tx.opts.Volatile, inserted: tx.lastInserted})
	if err := qr.readTables(); err != nil {
		return nil, err
	}
	switch s := b.stmt.(type) {
	case *syntax.Query:
		res, err := qr.query(s, nil, nil)
		if err != nil {
			return nil, err
		}
		if !res.ok {
			return nil, &FailError{Fails: res.fails, What: "the read"}
		}
		tx.fails |= res.fails
		r := &Result{Columns: res.cols, Rows: res.rows, Limit: res.limit, Fails: res.fails}
		r.MatchedCount = opt.Some(uint64(r.Shown()))
		return r, nil
	case *syntax.Insert:
		if s.OnConflict != nil || s.OnRowErrorSkip {
			n, indexed := RowInputs(s, b.params)
			if !indexed {
				return nil, NotRunForm("an INSERT with ON CONFLICT or ON ROW ERROR SKIP whose input rows have no positions")
			}
			return tx.insertRowwise(qr, s, n)
		}
		return tx.insert(qr, s)
	case *syntax.Update:
		return tx.update(qr, s)
	case *syntax.Delete:
		return tx.delete(qr, s)
	}
	return nil, NotRunForm("the statement %T", b.stmt)
}

// EmitRow is a row of an EMIT: the values of the columns of the table of
// its events, or the reasons of the error of the row when Failed, with the
// column whose NOT NULL the row breaks, or "".
type EmitRow struct {
	Values []Value
	Fails  Failures
	Failed bool
	Column string
}

// Emit returns the rows of the bound EMIT b on the state of tx, in the
// layout of the table of its events: the values that the EMIT gives, the
// DEFAULT of each column that it leaves out, the tenant ID in the tenant
// column that it leaves out, NULL in the others, and the values of the
// generated columns, for which the CHECK constraints hold. A row whose
// evaluation, values, or checks fail is a failed EmitRow. For an EMIT
// whose input rows have positions (RowInputs), each row fails alone; for
// another, a FailError of its FROM is the error of the statement. Emit
// writes nothing.
func (tx *Tx) Emit(b *Bound) ([]EmitRow, error) {
	s, ok := b.stmt.(*syntax.Emit)
	if !ok {
		return nil, NotRunForm("Emit of the statement %T", b.stmt)
	}
	if !emitRunsFrom(b.emit) {
		return nil, NotRunForm("an EMIT with FROM that reads a table")
	}
	qr := newQueryRun(b, tx, tx.tenant, evaluator{params: b.params, ids: tx.opts.Volatile, inserted: tx.lastInserted})
	var out []EmitRow
	row := func(values []tupleValue) error {
		r := tx.rowOfTuple(b, b.write, values)
		if fe, ok := errors.AsType[*FailError](r.err); ok {
			out = append(out, EmitRow{Fails: fe.Fails, Failed: true, Column: r.column})
			return nil
		}
		if r.err != nil {
			return r.err
		}
		out = append(out, EmitRow{Values: r.row, Fails: r.fails})
		return nil
	}
	if _, indexed := RowInputs(s, b.params); indexed {
		tuples, err := tx.inputTuples(qr, b.emit)
		if err != nil {
			return nil, err
		}
		for _, in := range tuples {
			if in.failed {
				out = append(out, EmitRow{Fails: in.fails, Failed: true})
				continue
			}
			if err := row(in.values); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	tuples, err := tx.insertTuples(qr, b.emit)
	if err != nil {
		return nil, err
	}
	for _, values := range tuples {
		if err := row(values); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// lastInserted returns the last row that the statements added to the table
// t, in the layout of t, or nil.
func (tx *Tx) lastInserted(t *catalog.Table) ([]Value, error) {
	w, ok := tx.inserted[t.ID]
	if !ok {
		return nil, nil
	}
	return ProjectRow(w.row, w.def, t), nil
}

// returning returns the result of RETURNING of the write of b with the rows
// rows of its table, or a result without rows for a write without
// RETURNING.
func (tx *Tx) returning(qr *queryRun, rows [][]Value) (*Result, error) {
	w := qr.b.write
	if w.returning == nil {
		return &Result{Limit: -1}, nil
	}
	sb := qr.b.selects[w.returning]
	out := newRelation(sb.cols)
	for _, row := range rows {
		if err := qr.project(w.returning, sb, qr.evaluator((*frame)(nil).one(w.def, row)), &out); err != nil {
			return nil, err
		}
	}
	if !out.ok {
		return nil, &FailError{Fails: out.fails, What: "the RETURNING of the table " + w.name}
	}
	tx.fails |= out.fails
	return &Result{Columns: out.cols, Deferred: slices.Clone(w.deferred), Rows: out.rows, Limit: -1, Fails: out.fails}, nil
}

// written returns the rows of the table t that the UPDATE or the DELETE
// of qr writes, from the rows all of its view: the rows that its WHERE
// passes, and of them the first rows of its ORDER BY that its LIMIT takes,
// in the order of ORDER BY. It also returns the reasons of the errors that
// the evaluation of WHERE and of ORDER BY can end with, and failed says
// that an evaluation that the statement needs fails. LIMIT 0 reads no row.
//
// The model runs only a LIMIT that decides the rows that it takes: one
// that takes no row, or every row, or whose ORDER BY puts the last row that
// it takes before the next. A statement with LIMIT whose WHERE fails on a
// row is a form that the model does not run either: the server can stop
// its read before that row.
func (tx *Tx) written(qr *queryRun, t *catalog.Table, where syntax.Expr, all []Row) ([]Row, Failures, bool, error) {
	w := qr.b.write
	n, err := qr.count(w.limit, -1)
	if err != nil || n == 0 {
		return nil, 0, false, err
	}
	ev := qr.ev
	rows, fails, failed, err := ev.pick(t, where, all, tx.tenant == "")
	if err != nil || failed {
		if failed && n > 0 {
			return nil, 0, false, NotRunForm("an UPDATE or a DELETE with LIMIT whose WHERE fails")
		}
		return rows, fails, failed, err
	}
	if len(w.order) > 0 {
		keys := make([][]Value, len(rows))
		for i, r := range rows {
			ev.frame = (*frame)(nil).one(t, r.Values)
			keys[i] = make([]Value, len(w.order))
			for k, key := range w.order {
				o, err := ev.eval(key.expr, types.Type{})
				if err != nil {
					return nil, 0, false, err
				}
				fails |= o.fails
				failed = failed || !o.ok
				keys[i][k] = o.v
			}
		}
		if failed {
			return rows, fails, true, nil
		}
		var cerr error
		order := func(a, b []Value) int {
			for k, key := range w.order {
				c, err := SortOrder(a[k], b[k], key.desc, key.nullsFirst)
				if err != nil {
					cerr = err
				}
				if c != 0 {
					return c
				}
			}
			return 0
		}
		idx := make([]int, len(rows))
		for i := range idx {
			idx[i] = i
		}
		slices.SortStableFunc(idx, func(a, b int) int { return order(keys[a], keys[b]) })
		if cerr != nil {
			return nil, 0, false, NotRunForm("ORDER BY of values without an order: %v", cerr)
		}
		if n > 0 && n < len(idx) && order(keys[idx[n-1]], keys[idx[n]]) == 0 {
			return nil, 0, false, NotRunForm("ORDER BY with equal values at the cut of LIMIT")
		}
		sorted := make([]Row, len(rows))
		for i, j := range idx {
			sorted[i] = rows[j]
		}
		rows = sorted
	} else if n > 0 && n < len(rows) {
		return nil, 0, false, NotRunForm("LIMIT without ORDER BY that leaves out rows")
	}
	if n > 0 && n < len(rows) {
		rows = rows[:n]
	}
	return rows, fails, false, nil
}

// delete runs the DELETE s.
func (tx *Tx) delete(qr *queryRun, s *syntax.Delete) (*Result, error) {
	w := qr.b.write
	t := w.def
	all, err := tx.view(t, tx.tenant)
	if err != nil {
		return nil, err
	}
	rows, fails, failed, err := tx.written(qr, t, s.Where, all)
	if err != nil {
		return nil, err
	}
	if failed {
		return nil, &FailError{Fails: fails, What: "the DELETE of the table " + w.name}
	}
	tx.fails |= fails
	deleted := make([][]Value, len(rows))
	changes := make([]rowChange, len(rows))
	for k, r := range rows {
		tx.put(rowRef{table: t.ID, key: r.Key}, write{def: t, row: r.Values, deleted: true})
		deleted[k] = r.Values
		changes[k] = rowChange{old: r.Values}
	}
	f, err := tx.applyRules(qr.b, w.rules, changes)
	if err != nil {
		return nil, err
	}
	if f != 0 {
		return nil, &FailError{Fails: f | tx.fails, What: "the DELETE of the table " + w.name}
	}
	res, err := tx.returning(qr, deleted)
	if err != nil {
		return nil, err
	}
	res.MatchedCount = opt.Some(uint64(len(rows)))
	res.ChangedCount = opt.Some(uint64(len(rows)))
	return res, nil
}

// update runs the UPDATE s. A column of SET that the table does not have
// fails the binding of the UPDATE, also when no row passes WHERE, as on the
// server.
func (tx *Tx) update(qr *queryRun, s *syntax.Update) (*Result, error) {
	w := qr.b.write
	t := w.def
	all, err := tx.view(t, tx.tenant)
	if err != nil {
		return nil, err
	}
	ev := qr.ev
	rows, fails, failed, err := tx.written(qr, t, s.Where, all)
	if err != nil {
		return nil, err
	}
	what := "the UPDATE of the table " + w.name
	if len(s.Set) == 0 {
		// Every item of SET was OPTIONAL, and the request left each out:
		// the UPDATE reads its rows, and writes nothing.
		if failed {
			return nil, &FailError{Fails: fails, What: what}
		}
		tx.fails |= fails
		matched := make([][]Value, len(rows))
		for k, r := range rows {
			matched[k] = r.Values
		}
		res, err := tx.returning(qr, matched)
		if err != nil {
			return nil, err
		}
		res.MatchedCount = opt.Some(uint64(len(rows)))
		res.ChangedCount = opt.Some[uint64](0)
		return res, nil
	}
	var next [][]Value
	for _, r := range rows {
		row := slices.Clone(r.Values)
		ev.frame = (*frame)(nil).one(t, r.Values)
		rowFailed := false
		for k, a := range s.Set {
			i := w.set[k]
			o, err := ev.eval(a.Value, t.Columns[i].Type)
			if err != nil {
				return nil, err
			}
			fails |= o.fails
			if !o.ok {
				rowFailed = true
				continue
			}
			v, err := StoreValue(o.v, t.Columns[i].Type)
			if se, ok := errors.AsType[*storeError](err); ok {
				fails, rowFailed = fails|se.fail, true
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("the column %s: %w", t.Columns[i].Name, err)
			}
			row[i] = v
		}
		if !rowFailed {
			f, ruleFailed, err := w.rules.complete(qr.b, row)
			if err != nil {
				return nil, err
			}
			fails, rowFailed = fails|f, ruleFailed
		}
		failed = failed || rowFailed
		next = append(next, row)
	}
	if failed {
		return nil, &FailError{Fails: fails, What: what}
	}
	tx.fails |= fails
	newKeys := make([]string, len(next))
	for k, row := range next {
		if newKeys[k], err = RowKey(t, row); err != nil {
			return nil, err
		}
	}
	// Remove the old keys that move first, so that rows can swap or shift
	// their primary keys.
	for k, key := range newKeys {
		if key != rows[k].Key {
			tx.put(rowRef{table: t.ID, key: rows[k].Key}, write{def: t, row: rows[k].Values, deleted: true})
		}
	}
	var changes []rowChange
	for k, row := range next {
		key := newKeys[k]
		if key == rows[k].Key && sameStoredValues(rows[k].Values, row) {
			continue
		}
		if key != rows[k].Key {
			taken, err := tx.exists(t, key)
			if err != nil {
				return nil, err
			}
			if taken {
				return nil, &FailError{Fails: FailUnique | tx.fails, What: what}
			}
		}
		tx.put(rowRef{table: t.ID, key: key}, write{def: t, row: row})
		changes = append(changes, rowChange{old: rows[k].Values, new: row})
	}
	if len(changes) > 0 {
		f, err := tx.applyRules(qr.b, w.rules, changes)
		if err != nil {
			return nil, err
		}
		if f != 0 {
			return nil, &FailError{Fails: f | tx.fails, What: what}
		}
	}
	res, err := tx.returning(qr, next)
	if err != nil {
		return nil, err
	}
	res.MatchedCount = opt.Some(uint64(len(rows)))
	res.ChangedCount = opt.Some(uint64(len(changes)))
	return res, nil
}

// insertRow is a row that an INSERT writes: the text of its key, its
// values, the error that ends its write, or nil, the reasons of the errors
// that its evaluation can end with, the column of a NOT_NULL_VIOLATION that
// the row breaks, or "", and numbered says that the row took a number of an
// AUTO_INCREMENT column before it failed.
type insertRow struct {
	key      string
	row      []Value
	err      error
	fails    Failures
	column   string
	numbered bool
}

// tupleValue gives the outcome of a value of an input row in a column of a
// type.
type tupleValue func(types.Type) (outcome, error)

// insert runs the INSERT s, which has neither ON CONFLICT nor ON ROW ERROR
// SKIP.
func (tx *Tx) insert(qr *queryRun, s *syntax.Insert) (*Result, error) {
	w := qr.b.write
	t := w.def
	tuples, err := tx.insertTuples(qr, s)
	if err != nil {
		return nil, err
	}
	var written [][]Value
	var changes []rowChange
	var fails Failures
	for _, tuple := range tuples {
		r := tx.rowOfTuple(qr.b, w, tuple)
		tx.fails |= r.fails
		var fe *FailError
		if errors.As(r.err, &fe) {
			fails |= fe.Fails
			continue
		}
		if r.err != nil {
			return nil, r.err
		}
		taken, err := tx.exists(t, r.key)
		if err != nil {
			return nil, err
		}
		if taken {
			fails |= FailUnique
			continue
		}
		tx.put(rowRef{table: t.ID, key: r.key}, write{def: t, row: r.row})
		written = append(written, r.row)
		changes = append(changes, rowChange{new: r.row})
	}
	f, err := tx.applyRules(qr.b, w.rules, changes)
	if err != nil {
		return nil, err
	}
	if fails |= f; fails != 0 {
		return nil, &FailError{Fails: fails | tx.fails, What: "the INSERT into the table " + w.name}
	}
	if len(written) > 0 {
		tx.inserted[t.ID] = write{def: t, row: written[len(written)-1]}
	}
	res, err := tx.returning(qr, written)
	if err != nil {
		return nil, err
	}
	res.ChangedCount = opt.Some(uint64(len(written)))
	if n, indexed := RowInputs(s, qr.b.params); indexed {
		res.Outcomes = NewRowOutcomes(n, s.Returning != nil)
		for i := range n {
			res.Outcomes.Wrote(i)
		}
	}
	return res, nil
}

// insertTuples returns the values of each input row of the INSERT s: the
// expressions of VALUES, or the values of the rows of its query, which it
// runs on the state. It returns a FailError when the query fails.
func (tx *Tx) insertTuples(qr *queryRun, s *syntax.Insert) ([][]tupleValue, error) {
	var out [][]tupleValue
	if s.Query == nil {
		ev := qr.ev
		for _, tuple := range s.Values {
			fs := make([]tupleValue, len(tuple))
			for k, e := range tuple {
				fs[k] = func(want types.Type) (outcome, error) { return ev.eval(e, want) }
			}
			out = append(out, fs)
		}
		return out, nil
	}
	res, err := qr.query(s.Query, nil, nil)
	if err != nil {
		return nil, err
	}
	if res.limit >= 0 {
		return nil, NotRunForm("INSERT ... SELECT with LIMIT and without ORDER BY")
	}
	if !res.ok {
		return nil, &FailError{Fails: res.fails, What: "the query of the INSERT"}
	}
	for _, row := range res.rows {
		fs := make([]tupleValue, len(row))
		for k, v := range row {
			fs[k] = func(want types.Type) (outcome, error) {
				o := give(v, want)
				o.fails = res.fails
				return o, nil
			}
		}
		out = append(out, fs)
	}
	return out, nil
}

// rowOfTuple returns the row that the write w writes with the tuple of its
// columns, or of every column. In a transaction with a tenant ID, a row of a
// table with a tenant column whose insert leaves out the tenant column gets
// the tenant ID, and a row of another tenant fails. A column that the
// insert leaves out takes its DEFAULT, an AUTO_INCREMENT column a number,
// and another column NULL; a generated column takes the value of its
// expression. Then the CHECK constraints run on the row. The row takes the
// numbers of its AUTO_INCREMENT columns after its values, its tenant, and
// its defaults, and before its checks: a row whose value fails takes no
// number.
func (tx *Tx) rowOfTuple(b *Bound, w *writeBind, tuple []tupleValue) insertRow {
	t, rules := w.def, w.rules
	r, err := insertRow{}, error(nil)
	r.row = make([]Value, len(t.Columns))
	given := make([]bool, len(t.Columns))
	for i := range r.row {
		r.row[i] = history.NullValue()
	}
	if w.fill >= 0 && tx.tenant != "" {
		r.row[w.fill], err = TenantValue(t.Columns[w.fill], tx.tenant)
		given[w.fill] = true
	}
	var failed Failures
	for k, e := range tuple {
		if err != nil {
			break
		}
		col := k
		if w.cols != nil {
			if k >= len(w.cols) {
				err = NotRunForm("an INSERT with more values than columns")
				break
			}
			col = w.cols[k]
		}
		if _, generated := rules.generated[col]; generated {
			err = NotRunForm("an INSERT of the generated column %s", t.Columns[col].Name)
			break
		}
		given[col] = true
		var o outcome
		if o, err = e(t.Columns[col].Type); err != nil {
			break
		}
		r.fails |= o.fails
		if !o.ok {
			failed |= o.fails
			continue
		}
		r.row[col] = o.v
	}
	for _, pos := range slices.Sorted(maps.Keys(rules.defaults)) {
		if err != nil || given[pos] {
			continue
		}
		// A column that the insert leaves out takes its DEFAULT, which the
		// statement evaluates as its own expressions.
		ev := evaluator{b: b, ids: tx.opts.Volatile}
		var o outcome
		if o, err = ev.eval(rules.defaults[pos], t.Columns[pos].Type); err != nil {
			break
		}
		r.fails |= o.fails
		if !o.ok {
			failed |= o.fails
			continue
		}
		r.row[pos] = o.v
	}
	for _, pos := range rules.auto {
		if err == nil && failed == 0 && !given[pos] {
			r.row[pos], err = tx.number(t, pos, r.row)
			r.numbered = true
		}
	}
	for i, c := range t.Columns {
		if _, generated := rules.generated[i]; err != nil || failed != 0 || generated {
			continue
		}
		var serr error
		r.row[i], serr = StoreValue(r.row[i], c.Type)
		if se, ok := errors.AsType[*storeError](serr); ok {
			r.fails |= se.fail
			failed |= se.fail
			if se.fail == FailNotNull {
				r.column = c.Name
			}
			continue
		}
		if serr != nil {
			err = fmt.Errorf("the column %s: %w", c.Name, serr)
		}
	}
	if err == nil && failed == 0 {
		f, ruleFailed, cerr := rules.complete(b, r.row)
		r.fails, err = r.fails|f, cerr
		if ruleFailed {
			failed |= f | FailCheck
		}
	}
	if err == nil && failed != 0 {
		err = &FailError{Fails: r.fails, What: fmt.Sprintf("a row of the insert into the table %d", t.ID)}
	}
	if err == nil && tx.tenant != "" && !w.anyTenant && !rowTenantIs(t, r.row, tx.tenant) {
		err = fmt.Errorf("a row of the table %d has another tenant than the transaction", t.ID)
	}
	if err == nil {
		r.key, err = RowKey(t, r.row)
	}
	r.err = err
	return r
}

// freshNumbers is the first number that the model gives to an
// AUTO_INCREMENT column where the caller does not know the number of the
// server: a number far above the numbers of a run, which no row has.
const freshNumbers = 1 << 40

// number returns the number that the AUTO_INCREMENT column at pos of t takes
// for the new row row: the number of TxOptions.Number, or a number that no
// row has.
func (tx *Tx) number(t *catalog.Table, pos int, row []Value) (Value, error) {
	if tx.opts.Number != nil {
		v, ok, err := tx.opts.Number(t, pos, row)
		if err != nil || ok {
			return v, err
		}
	}
	tx.fresh++
	n := int64(freshNumbers + tx.fresh)
	if t.Columns[pos].Type.Kind() == types.Uint64 {
		return history.Uint64Value(uint64(n)), nil
	}
	return history.Int64Value(n), nil
}

// counterOf returns the counter of the AUTO_INCREMENT column at pos of t for
// the row row.
func counterOf(t *catalog.Table, pos int, row []Value) Counter {
	tn, _ := RowTenant(t, row)
	return Counter{Table: t.ID, Column: t.Columns[pos].ID, Tenant: tn}
}

// CounterUint64 returns the number v of a counter as a UINT64.
func CounterUint64(v Value) (uint64, bool) {
	if v.Uint64 != nil {
		return *v.Uint64, true
	}
	if v.Int64 != nil && *v.Int64 >= 0 {
		return uint64(*v.Int64), true
	}
	return 0, false
}

// inputTuple is the values of one input row of an INSERT, which the
// statement evaluated before it wrote a row, or the reasons of the error of
// the evaluation of the row, when failed.
type inputTuple struct {
	values []tupleValue
	fails  Failures
	failed bool
}

// inputTuples returns the values of each input row of the INSERT s, whose
// input rows have positions: each tuple of VALUES, or the row of each
// element of the array of the standalone unnest of its query. It evaluates
// every value on the state before the statement, as the server does for a
// statement whose expressions read a subquery or a path; for another
// statement, a value reads no state, so the time of its evaluation does not
// change it.
func (tx *Tx) inputTuples(qr *queryRun, s *syntax.Insert) ([]inputTuple, error) {
	w := qr.b.write
	var colTypes []types.Type
	if w.cols != nil {
		for _, pos := range w.cols {
			colTypes = append(colTypes, w.def.Columns[pos].Type)
		}
	} else {
		for _, c := range w.def.Columns {
			colTypes = append(colTypes, c.Type)
		}
	}
	held := func(fs []tupleValue) (inputTuple, error) {
		in := inputTuple{values: make([]tupleValue, len(fs))}
		for k, f := range fs {
			if k >= len(colTypes) {
				return inputTuple{}, NotRunForm("an INSERT with more values than columns")
			}
			o, err := f(colTypes[k])
			if err != nil {
				return inputTuple{}, err
			}
			if !o.ok {
				in.failed, in.fails = true, in.fails|o.fails
			}
			in.values[k] = func(types.Type) (outcome, error) { return o, nil }
		}
		return in, nil
	}
	var out []inputTuple
	if s.Query == nil {
		tuples, err := tx.insertTuples(qr, s)
		if err != nil {
			return nil, err
		}
		for _, fs := range tuples {
			in, err := held(fs)
			if err != nil {
				return nil, err
			}
			out = append(out, in)
		}
		return out, nil
	}
	tf := s.Query.Selects[0].From.First.(*syntax.TableFunc)
	p := tf.Args[0].(*syntax.Param)
	params := qr.b.params
	k, ok := ParamIndex(p.Name, len(params))
	if !ok || params[k].Array == nil {
		return nil, NotRunForm("an INSERT ... SELECT from unnest of no array parameter")
	}
	for _, elem := range *params[k].Array {
		one := slices.Clone(params)
		one[k] = history.ArrayValue(elem)
		eq := newQueryRun(qr.b, tx, tx.tenant, evaluator{params: one, ids: tx.opts.Volatile, inserted: tx.lastInserted})
		tuples, err := tx.insertTuples(eq, s)
		var fe *FailError
		switch {
		case errors.As(err, &fe):
			out = append(out, inputTuple{fails: fe.Fails, failed: true})
			continue
		case err != nil:
			return nil, err
		case len(tuples) != 1:
			return nil, fmt.Errorf("an element of unnest gives %d rows", len(tuples))
		}
		in, err := held(tuples[0])
		if err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	return out, nil
}

// uniqueRow returns the text of the key of the row of t, other than the row
// whose key is self, that has the values of row in the columns pos of a
// unique constraint, in the tenant of row, on the state of tx, or "" for
// none. A NULL in the columns matches no row.
func (tx *Tx) uniqueRow(t *catalog.Table, pos []int, row []Value, self string) (string, error) {
	tn, _ := RowTenant(t, row)
	for _, i := range pos {
		if row[i].IsNull() {
			return "", nil
		}
	}
	rows, err := tx.view(t, "")
	if err != nil {
		return "", err
	}
	for _, kr := range rows {
		if kr.Key == self {
			continue
		}
		if other, _ := RowTenant(t, kr.Values); other != tn {
			continue
		}
		if !slices.ContainsFunc(pos, func(i int) bool { return !SameValue(kr.Values[i], row[i]) }) {
			return kr.Key, nil
		}
	}
	return "", nil
}

// conflictRow returns the text of the key of the row of the table of w that
// the row row of an INSERT ... ON CONFLICT conflicts with, and its values,
// on the state of tx: a row with the same values in the columns of ON
// CONFLICT, which are the primary key or the columns of a unique
// constraint. Without columns, ON CONFLICT takes the primary key and then
// each unique constraint, in their order, and the first row that one holds.
func (tx *Tx) conflictRow(w *writeBind, row []Value, key string) (string, []Value, bool, error) {
	t, cb := w.def, w.conflict
	byPK := func() (string, []Value, bool, error) {
		old, ok, err := tx.rowAt(t, key)
		return key, old, ok, err
	}
	byUnique := func(pos []int) (string, []Value, bool, error) {
		ref, err := tx.uniqueRow(t, pos, row, "")
		if err != nil || ref == "" {
			return "", nil, false, err
		}
		old, ok, err := tx.rowAt(t, ref)
		return ref, old, ok, err
	}
	switch {
	case cb.any:
		if ref, old, ok, err := byPK(); err != nil || ok {
			return ref, old, ok, err
		}
		for _, pos := range w.rules.uniques {
			if ref, old, ok, err := byUnique(pos); err != nil || ok {
				return ref, old, ok, err
			}
		}
		return "", nil, false, nil
	case cb.pk:
		return byPK()
	}
	return byUnique(w.rules.uniques[cb.unique])
}

// doUpdate returns the row that DO UPDATE of oc makes of the row old of the
// table of w, with the row excluded, and false when its WHERE does not
// hold. fails holds the reasons of the errors of the row when failed: of an
// expression of SET or of WHERE, of the value of a column, whose NOT NULL
// column names, or of a CHECK constraint.
func (tx *Tx) doUpdate(qr *queryRun, w *writeBind, oc *syntax.OnConflict, old, excluded []Value) (next []Value, keep bool, fails Failures, failed bool, column string, err error) {
	t := w.def
	ev := qr.ev
	ev.frame = &frame{items: []rowScope{{t: t, row: old}, {t: t, row: excluded}}}
	if oc.Where != nil {
		o, err := ev.eval(oc.Where, boolType)
		if err != nil {
			return nil, false, 0, false, "", err
		}
		if !o.ok {
			return nil, false, o.fails, true, "", nil
		}
		fails |= o.fails
		if !o.isTrue() {
			return nil, false, fails, false, "", nil
		}
	}
	next = slices.Clone(old)
	for k, a := range oc.Set {
		pos := w.conflict.set[k]
		o, err := ev.eval(a.Value, t.Columns[pos].Type)
		if err != nil {
			return nil, false, 0, false, "", err
		}
		if fails |= o.fails; !o.ok {
			return nil, false, fails, true, "", nil
		}
		v, err := StoreValue(o.v, t.Columns[pos].Type)
		if se, ok := errors.AsType[*storeError](err); ok {
			if se.fail == FailNotNull {
				column = t.Columns[pos].Name
			}
			return nil, false, fails | se.fail, true, column, nil
		}
		if err != nil {
			return nil, false, 0, false, "", err
		}
		next[pos] = v
	}
	f, ruleFailed, err := w.rules.complete(qr.b, next)
	if err != nil {
		return nil, false, 0, false, "", err
	}
	if fails |= f; ruleFailed {
		return nil, false, fails | FailCheck, true, "", nil
	}
	return next, true, fails, false, "", nil
}

// rowFails returns the reasons of the errors with which the change ch of a
// row of the table of w, whose key is key, fails at once, as a statement
// with ON ROW ERROR SKIP checks each row when it writes it, on the state of
// tx: a new row at a key that a row holds, a value of a unique constraint
// that another row of its tenant holds, a link that names no row of its
// target, and a key of the old row that a row still names after the change.
// The target can be the row itself. link is the name of the link that the
// row breaks.
func (tx *Tx) rowFails(b *Bound, w *writeBind, ch rowChange, key string) (Failures, string, error) {
	t := w.def
	if ch.old == nil {
		taken, err := tx.exists(t, key)
		if err != nil {
			return 0, "", err
		}
		if taken {
			return FailUnique, "", nil
		}
	}
	for _, pos := range w.rules.uniques {
		other, err := tx.uniqueRow(t, pos, ch.new, key)
		if err != nil {
			return 0, "", err
		}
		if other != "" {
			return FailUnique, "", nil
		}
	}
	for _, lr := range w.rules.links {
		changed := ch.old == nil
		for _, pos := range lr.pos {
			if ch.new[pos].IsNull() {
				changed = false
				break
			}
			if ch.old != nil && !SameValue(ch.old[pos], ch.new[pos]) {
				changed = true
			}
		}
		if !changed {
			continue
		}
		self, err := namesItself(t, lr, ch.new)
		if err != nil {
			return 0, "", err
		}
		if self {
			continue
		}
		found, err := tx.named(w.rules.t, lr, ch.new)
		if err != nil {
			return 0, "", err
		}
		if !found {
			return FailReference, lr.link.Name, nil
		}
	}
	if ch.old != nil {
		f, err := tx.dependents(b, t, ch.old, ch.new, true)
		if err != nil || f != 0 {
			return f, "", err
		}
	}
	return 0, "", nil
}

// linkVals returns the values of row at pos.
func linkVals(row []Value, pos []int) []Value {
	vals := make([]Value, len(pos))
	for i, p := range pos {
		vals[i] = row[p]
	}
	return vals
}

// insertRowwise runs the INSERT s, which has ON CONFLICT or ON ROW ERROR
// SKIP and whose n input rows have positions, as the server runs it: it
// evaluates the values of the input rows, and then decides each input row
// in their order, on the state after the rows before it. A row conflicts
// with a row of ON CONFLICT on that state; DO NOTHING leaves it, and DO
// UPDATE changes the row of the table, once in the statement, when its
// WHERE holds. With ON ROW ERROR SKIP, a row whose evaluation, values,
// constraints, or links fail is skipped and leaves no write: each row checks
// its unique constraints and its links when the statement writes it.
// Without it, the first such error fails the statement, which checks its
// links at its end. A row that took a number of an AUTO_INCREMENT column and
// then failed leaves the number unused: the rows after it take the numbers
// after it.
func (tx *Tx) insertRowwise(qr *queryRun, s *syntax.Insert, n int) (*Result, error) {
	w := qr.b.write
	t := w.def
	tuples, err := tx.inputTuples(qr, s)
	if err != nil {
		return nil, err
	}
	if len(tuples) != n {
		return nil, fmt.Errorf("the INSERT has %d input rows, and its tuples are %d", n, len(tuples))
	}
	out := NewRowOutcomes(len(tuples), s.Returning != nil)
	var matched, changed uint64
	what := "the INSERT into the table " + w.name
	var stmtFails Failures
	var written [][]Value
	var changes []rowChange
	var last []Value
	touched := map[string]bool{}
	gaps := map[Counter]*NumberGap{}
	numbers := func(row []Value, wrote bool) {
		for _, pos := range w.rules.auto {
			c := counterOf(t, pos, row)
			g := gaps[c]
			if g == nil {
				g = &NumberGap{}
				gaps[c] = g
			}
			if !wrote {
				g.Gaps++
				continue
			}
			if g.HasLast {
				a, _ := CounterUint64(g.Last)
				z, _ := CounterUint64(row[pos])
				if z < a+uint64(g.Gaps)+1 {
					tx.wrong = append(tx.wrong, fmt.Sprintf("gives the number %d to a row of %s after the number %d, and %d rows between them took numbers that no row has", z, what, a, g.Gaps))
				}
			}
			g.Last, g.HasLast, g.Gaps = row[pos], true, 0
		}
	}
	for i, in := range tuples {
		fail := func(f Failures, link, column string) {
			if s.OnRowErrorSkip {
				out.Skipped(i, f, link, column)
				return
			}
			stmtFails |= f
		}
		if in.failed {
			fail(in.fails, "", "")
			if !s.OnRowErrorSkip {
				break
			}
			continue
		}
		r := tx.rowOfTuple(qr.b, w, in.values)
		// unused notes the numbers that the row took, which no row has.
		unused := func() {
			if !r.numbered {
				return
			}
			numbers(r.row, false)
			if tx.opts.Unused != nil {
				for _, pos := range w.rules.auto {
					tx.opts.Unused(t, pos, r.row)
				}
			}
		}
		var fe *FailError
		if errors.As(r.err, &fe) {
			unused()
			fail(fe.Fails, "", r.column)
			if !s.OnRowErrorSkip {
				break
			}
			continue
		}
		if r.err != nil {
			return nil, r.err
		}
		if !s.OnRowErrorSkip {
			tx.fails |= r.fails
		}
		ch := rowChange{new: r.row}
		key := r.key
		if s.OnConflict != nil {
			ref, old, found, err := tx.conflictRow(w, r.row, r.key)
			if err != nil {
				return nil, err
			}
			if found {
				unused()
				if s.OnConflict.DoNothing {
					continue
				}
				if touched[ref] {
					if s.OnRowErrorSkip {
						fail(FailUnique, "", "")
						continue
					}
					stmtFails |= FailRequest
					break
				}
				next, keep, f, failed, column, err := tx.doUpdate(qr, w, s.OnConflict, old, r.row)
				if err != nil {
					return nil, err
				}
				if failed {
					fail(f, "", column)
					if !s.OnRowErrorSkip {
						break
					}
					continue
				}
				if !s.OnRowErrorSkip {
					tx.fails |= f
				}
				if !keep {
					continue
				}
				nextKey, err := RowKey(t, next)
				if err != nil {
					return nil, err
				}
				if nextKey != ref {
					return nil, NotRunForm("DO UPDATE that moves the key of a row")
				}
				ch, key = rowChange{old: old, new: next}, ref
			}
		}
		rowChanged := ch.old == nil || !sameStoredValues(ch.old, ch.new)
		if rowChanged {
			if s.OnRowErrorSkip {
				f, link, err := tx.rowFails(qr.b, w, ch, key)
				if err != nil {
					return nil, err
				}
				if f != 0 {
					if ch.old == nil {
						unused()
					}
					fail(f, link, "")
					continue
				}
			} else if ch.old == nil {
				taken, err := tx.exists(t, key)
				if err != nil {
					return nil, err
				}
				if taken {
					stmtFails |= FailUnique
					break
				}
			}
			tx.put(rowRef{table: t.ID, key: key}, write{def: t, row: ch.new})
			if s.OnRowErrorSkip {
				f, err := tx.applyRules(qr.b, w.rules, []rowChange{ch})
				if err != nil {
					return nil, err
				}
				if f != 0 {
					return nil, fmt.Errorf("the rules of the table %s fail a row that passed its checks: %s", w.name, f)
				}
			} else {
				changes = append(changes, ch)
			}
			changed++
		}
		if ch.old == nil {
			if r.numbered {
				numbers(ch.new, true)
			}
			last = ch.new
			if s.Query == nil {
				tx.inserted[t.ID] = write{def: t, row: ch.new}
			}
		} else {
			matched++
		}
		touched[key] = true
		written = append(written, ch.new)
		out.Wrote(i)
	}
	if stmtFails != 0 {
		return nil, &FailError{Fails: stmtFails | tx.fails, What: what}
	}
	if !s.OnRowErrorSkip && len(changes) > 0 {
		f, err := tx.applyRules(qr.b, w.rules, changes)
		if err != nil {
			return nil, err
		}
		if f != 0 {
			return nil, &FailError{Fails: f | tx.fails, What: what}
		}
	}
	for c, g := range gaps {
		tx.gaps[c] = g
	}
	if last != nil {
		tx.inserted[t.ID] = write{def: t, row: last}
	}
	res, err := tx.returning(qr, written)
	if err != nil {
		return nil, err
	}
	out.ChangedCount = opt.Some(changed)
	if s.OnConflict != nil && !s.OnConflict.DoNothing {
		out.MatchedCount = opt.Some(matched)
	}
	res.Outcomes = out
	res.MatchedCount, res.ChangedCount = out.MatchedCount, out.ChangedCount
	return res, nil
}

// applyRules runs the rules r of a table at the end of a statement that made
// the changes changes, after the statement wrote them: the unique
// constraints and the links of the rows that the statement wrote, and the
// links that name the rows that it deleted. It returns the reasons of the
// errors that the statement fails with, or 0.
func (tx *Tx) applyRules(b *Bound, r *tableRules, changes []rowChange) (Failures, error) {
	t := r.t
	for _, ch := range changes {
		tx.stmtWrites = append(tx.stmtWrites, Write{Table: t.ID, Def: t, Old: ch.old, New: ch.new})
	}
	var fails Failures
	if len(r.uniques) > 0 {
		f, err := tx.uniqueFails(r)
		if err != nil {
			return 0, err
		}
		fails |= f
	}
	for _, ch := range changes {
		if ch.new != nil {
			for _, lr := range r.links {
				anyNull := false
				unchanged := ch.old != nil
				for _, pos := range lr.pos {
					v := ch.new[pos]
					if v.IsNull() {
						anyNull = true
						break
					}
					if unchanged && !SameValue(ch.old[pos], v) {
						unchanged = false
					}
				}
				if anyNull || unchanged {
					continue
				}
				found, err := tx.named(t, lr, ch.new)
				if err != nil {
					return 0, err
				}
				if !found {
					fails |= FailReference
				}
			}
		}
		if ch.old != nil {
			f, err := tx.dependents(b, t, ch.old, ch.new, false)
			if err != nil {
				return 0, err
			}
			fails |= f
		}
	}
	return fails, nil
}

// uniqueFails returns FailUnique when two rows of the table of r of one
// tenant have the same values of a unique constraint of r, none of them
// NULL, on the state of tx.
func (tx *Tx) uniqueFails(r *tableRules) (Failures, error) {
	rows, err := tx.view(r.t, tx.tenant)
	if err != nil {
		return 0, err
	}
	for _, pos := range r.uniques {
		seen := map[string]bool{}
		for _, kr := range rows {
			vs := make([]Value, 0, len(pos)+1)
			tn, _ := RowTenant(r.t, kr.Values)
			vs = append(vs, history.StringValue(tn))
			null := false
			for _, i := range pos {
				null = null || kr.Values[i].IsNull()
				vs = append(vs, kr.Values[i])
			}
			if null {
				continue
			}
			text := history.RowText(vs)
			if seen[text] {
				return FailUnique, nil
			}
			seen[text] = true
		}
	}
	return 0, nil
}

// RowOutcomes is what a statement whose input rows have positions gave for
// each of them: the rows that it wrote, the rows that ON ROW ERROR SKIP
// skipped, and the input row of each row of RETURNING.
type RowOutcomes struct {
	// N is the number of the input rows.
	N int
	// MatchedCount is the number of conflicted rows that passed DO UPDATE
	// WHERE when present.
	MatchedCount opt.Val[uint64]
	// ChangedCount is the number of rows inserted or changed when present.
	ChangedCount opt.Val[uint64]
	// Failed holds the reasons of the errors with which each input row that
	// the statement skips can fail, by its position. Link and Column hold
	// the link of a REFERENCE_VIOLATION and the column of a
	// NOT_NULL_VIOLATION of a skipped row, where one rule decides it.
	Failed map[int]Failures
	Link   map[int]string
	Column map[int]string
	// Maybe holds the input rows that the statement can skip or write, with
	// the reasons with which it can skip each: a state that the model does
	// not hold, such as the names of the events of a Stream, decides them.
	Maybe map[int]Failures
	// Returned holds the input row of each row of RETURNING, or is nil for a
	// statement without RETURNING.
	Returned []uint32
}

// NewRowOutcomes returns the outcomes of a statement with n input rows,
// which skips no row yet.
func NewRowOutcomes(n int, returning bool) *RowOutcomes {
	o := &RowOutcomes{N: n, ChangedCount: opt.Some[uint64](0), Failed: map[int]Failures{}, Link: map[int]string{}, Column: map[int]string{}, Maybe: map[int]Failures{}}
	if returning {
		o.Returned = []uint32{}
	}
	return o
}

// Wrote notes that the statement wrote the input row i.
func (o *RowOutcomes) Wrote(i int) {
	n, _ := o.ChangedCount.Get()
	o.ChangedCount = opt.Some(n + 1)
	if o.Returned != nil {
		o.Returned = append(o.Returned, uint32(i))
	}
}

// Skipped notes that the statement skips the input row i, which fails with
// a reason of f, and the link or the column of the rule that it breaks.
func (o *RowOutcomes) Skipped(i int, f Failures, link, column string) {
	o.Failed[i] = f
	if link != "" {
		o.Link[i] = link
	}
	if column != "" {
		o.Column[i] = column
	}
}

// Diff says how got, the result of the statement, differs from what the
// model gives, or "".
func (o *RowOutcomes) Diff(got history.StepResult) string {
	seen := map[int]bool{}
	for _, re := range got.RowErrors {
		i := int(re.RowIndex)
		seen[i] = true
		f, failed := o.Failed[i]
		if !failed {
			f, failed = o.Maybe[i]
		}
		if !failed {
			return fmt.Sprintf("skips the input row %d with %s, and the input row passes on the state", i, re.Reason)
		}
		if RowFailureOf(re.Reason)&f == 0 {
			return fmt.Sprintf("skips the input row %d with %s, and the input row fails with %s on the state", i, re.Reason, f)
		}
		if link := o.Link[i]; link != "" && re.Reason == reasons.ReferenceViolation.Reason() && re.Metadata[reasons.MetadataLink.Name()] != link {
			return fmt.Sprintf("skips the input row %d with the link %q, and the input row breaks the link %s", i, re.Metadata[reasons.MetadataLink.Name()], link)
		}
		if column := o.Column[i]; column != "" && re.Reason == reasons.NotNullViolation.Reason() && re.Metadata[reasons.MetadataColumn.Name()] != column {
			return fmt.Sprintf("skips the input row %d with the column %q, and the input row has NULL in the column %s", i, re.Metadata[reasons.MetadataColumn.Name()], column)
		}
	}
	for _, i := range slices.Sorted(maps.Keys(o.Failed)) {
		if !seen[i] {
			return fmt.Sprintf("writes the input row %d, which fails with %s on the state", i, o.Failed[i])
		}
	}
	if len(o.Maybe) > 0 {
		return ""
	}
	if m, ok := o.MatchedCount.Get(); ok {
		if got.MatchedCount != m {
			return fmt.Sprintf("gives matched_count %d, and the state gives %d", got.MatchedCount, m)
		}
	} else if got.MatchedCount != 0 {
		return fmt.Sprintf("gives matched_count %d, and the statement has no matched_count", got.MatchedCount)
	}
	if ch, ok := o.ChangedCount.Get(); ok {
		if got.ChangedCount != ch {
			return fmt.Sprintf("gives changed_count %d, and the state gives %d", got.ChangedCount, ch)
		}
	} else if got.ChangedCount != 0 {
		return fmt.Sprintf("gives changed_count %d, and the statement has no changed_count", got.ChangedCount)
	}
	if o.Returned != nil && !slices.Equal(got.ReturnedRowIndices, o.Returned) {
		return fmt.Sprintf("returns the rows of the input rows %v, and the state gives %v", got.ReturnedRowIndices, o.Returned)
	}
	return ""
}

// RowInputs returns the number of the input rows of the statement s with
// the parameters params, and true when its input rows have positions: an
// INSERT, into a table or into dead_letters(), with VALUES or with a query
// that reads a standalone unnest of a parameter, and an EMIT with VALUES and
// no FROM, or whose FROM is a standalone unnest of a parameter, without
// WHERE and ORDER BY. The load sends no aggregate function in such a query.
func RowInputs(s syntax.Statement, params []Value) (int, bool) {
	unnestOf := func(from *syntax.From) (int, bool) {
		if from == nil || from.Unnest != nil {
			return 0, false
		}
		tf, ok := from.First.(*syntax.TableFunc)
		if !ok || !strings.EqualFold(tf.Name.Name, "unnest") || len(tf.Args) != 1 {
			return 0, false
		}
		p, ok := tf.Args[0].(*syntax.Param)
		if !ok {
			return 0, false
		}
		v, ok := ParamOf(params, p)
		if !ok || v.Array == nil {
			return 0, false
		}
		return len(*v.Array), true
	}
	switch s := s.(type) {
	case *syntax.Insert:
		if s.Query == nil {
			return len(s.Values), len(s.Values) > 0
		}
		q := s.Query
		if len(q.With) > 0 || len(q.Selects) != 1 || len(q.OrderBy) > 0 || q.OrderSwitch != nil || q.Limit != nil {
			return 0, false
		}
		sel := q.Selects[0]
		if sel.Distinct || sel.Where != nil || len(sel.GroupBy) > 0 || sel.Having != nil {
			return 0, false
		}
		return unnestOf(sel.From)
	case *syntax.Emit:
		if s.From == nil {
			return len(s.Values), len(s.Values) > 0
		}
		if s.Where != nil || len(s.OrderBy) > 0 || s.OrderSwitch != nil {
			return 0, false
		}
		return unnestOf(s.From)
	}
	return 0, false
}
