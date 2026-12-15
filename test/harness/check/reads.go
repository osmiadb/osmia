package check

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The checks of the reads run each query of the load on the states that it
// can have read with the model of SQL (sqlmodel): they bind it against the
// catalog of the state and run it on the rows of the state.

// readSpec is a query of the load, with what the checks need to compare
// the rows that it returned, from its text alone.
type readSpec struct {
	q *syntax.Query
	// tables are the names of the tables that the query reads, each once
	// (sqlmodel.QueryNames).
	tables []string
	// whole is the table of the query SELECT * FROM <table>, which returns
	// every row of the table as it is, or "".
	whole string
	// order holds the columns of ORDER BY, which name columns of the
	// result, in their order, or nil for a query without ORDER BY.
	order []SortColumn
}

// SortColumn is a column of ORDER BY: the name of a column of the result,
// its column/path expression, whether it sorts in the descending order, and
// whether NULL comes first.
type SortColumn struct {
	name       string
	ref        *syntax.ColumnRef
	desc       bool
	nullsFirst bool
}

// readOf returns the query q of the load. It returns an error that
// sqlmodel.NotRun reports for a query of a form that the checks do not run.
func readOf(q *syntax.Query) (readSpec, error) {
	tables, err := sqlmodel.QueryNames(q)
	if err != nil {
		return readSpec{}, err
	}
	spec := readSpec{q: q, tables: tables}
	for _, o := range q.OrderBy {
		ref, ok := o.Expr.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) == 0 {
			return readSpec{}, sqlmodel.NotRunForm("an item of ORDER BY that is not the name of a column or path of the result")
		}
		nullsFirst := o.Desc
		switch o.Nulls {
		case syntax.NullsFirst:
			nullsFirst = true
		case syntax.NullsLast:
			nullsFirst = false
		}
		spec.order = append(spec.order, SortColumn{name: ref.Parts[len(ref.Parts)-1].Name, ref: ref, desc: o.Desc, nullsFirst: nullsFirst})
	}
	s := q.Selects[0]
	if len(q.Selects) == 1 && len(q.With) == 0 && q.Limit == nil && s.From != nil && s.From.Unnest == nil &&
		len(spec.tables) == 1 && s.Where == nil && !s.Distinct && len(s.GroupBy) == 0 && s.Having == nil && len(s.Items) == 1 && s.Items[0].Star && s.Items[0].Table == nil {
		if _, ok := s.From.First.(*syntax.TableName); ok {
			spec.whole = spec.tables[0]
		}
	}
	return spec, nil
}

// fromless reports whether the query reads no table: a SELECT of
// expressions without FROM.
func (spec readSpec) fromless() bool { return len(spec.tables) == 0 }

// rowsOf returns the table of a query whose rows are rows of one table, with
// each of its columns: SELECT * of one SELECT part without WITH, whose one
// FROM item is that table. It returns "" for another query.
func (spec readSpec) rowsOf() string {
	q := spec.q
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

// source gives the tables of a state to a read: the table of the name, and
// its rows that the read sees, in the order of the texts of their keys. It
// returns an error that sqlmodel.MissingName reports when the state has no
// table of the name.
type source func(name string) (*catalog.Table, []sqlmodel.Row, error)

// sourceState is the state of the tables that a source gives a read, as the
// model reads a state (sqlmodel.Tables): the catalog of the tables of the
// names that the read names and of the tables that they link to, with the
// nominal types of m, and their rows.
type sourceState struct {
	cat  *sqlmodel.Catalog
	rows map[catalog.ObjectID][]sqlmodel.Row
}

// stateOf returns the state of the tables of the names, and of the tables
// that they link to (txModel.linked), that src gives.
func (m *txModel) stateOf(src source, names []string) (*sourceState, error) {
	st := &sourceState{cat: sqlmodel.NewCatalog(), rows: map[catalog.ObjectID][]sqlmodel.Row{}}
	base := m.catalog()
	for name := range m.typeNames {
		if nt, ok := base.Type(name); ok {
			st.cat.PutType(name, nt)
		}
	}
	for _, name := range m.linked(names) {
		t, rows, err := src(name)
		if sqlmodel.MissingName(err) {
			// The binding of the read fails on the name.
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

// Def returns the definition of the table id of the state.
func (st *sourceState) Def(id catalog.ObjectID) (*catalog.Table, bool) {
	t, _, ok := st.cat.TableByID(id)
	return t, ok
}

// Rows returns the rows of the table id of the state that the read sees.
func (st *sourceState) Rows(id catalog.ObjectID, _ string) ([]sqlmodel.Row, error) {
	if _, ok := st.Def(id); !ok {
		return nil, fmt.Errorf("%w: the state has no table %d", sqlmodel.ErrNoTable, id)
	}
	return st.rows[id], nil
}

// Row returns the row of the table id whose text of its key is key.
func (st *sourceState) Row(id catalog.ObjectID, key string) ([]history.Value, bool, error) {
	rows := st.rows[id]
	k, found := slices.BinarySearchFunc(rows, key, func(r sqlmodel.Row, key string) int { return strings.Compare(r.Key, key) })
	if !found {
		return nil, false, nil
	}
	return rows[k].Values, true, nil
}

// run returns what the query gives with the parameters params for the
// tenant ref tn on the state that src gives. It returns an error that
// sqlmodel.MissingName reports when the state has no table or column that
// the query names, as the server fails before it reads a row, and a
// *sqlmodel.FailError when the query fails on the state.
func (spec readSpec) run(m *txModel, src source, tn string, params []history.Value) (*sqlmodel.Result, error) {
	st, err := m.stateOf(src, spec.tables)
	if err != nil {
		return nil, err
	}
	b, err := sqlmodel.Bind(st.cat, spec.q, params)
	if err != nil {
		return nil, err
	}
	return sqlmodel.NewTx(st, tn, sqlmodel.TxOptions{}).Run(b)
}

// page returns every row of the paginated query with the parameters params
// for the tenant ref tn on the state that src gives, in the order of its
// pages (sqlmodel.Tx.Page), with the errors of run.
func (spec readSpec) page(m *txModel, src source, tn string, params []history.Value) (*sqlmodel.Paged, error) {
	st, err := m.stateOf(src, spec.tables)
	if err != nil {
		return nil, err
	}
	b, err := sqlmodel.Bind(st.cat, spec.q, params)
	if err != nil {
		return nil, err
	}
	return sqlmodel.NewTx(st, tn, sqlmodel.TxOptions{}).Page(b)
}

// queryTables calls add with the name of each table that the query q reads
// (sqlmodel.QueryNames).
func queryTables(q *syntax.Query, add func(string)) error {
	names, err := sqlmodel.QueryNames(q)
	for _, name := range names {
		add(name)
	}
	return err
}

// fromName returns the name of the FROM item ref, a table or a query of
// WITH, and the name by which the statement names it: its alias, or its
// name.
func fromName(ref syntax.TableRef) (name, as string, err error) {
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

// exprQueries calls fn with the query of each subquery in the expression e,
// which can be nil, and goes no deeper into the subquery. It returns an
// error that sqlmodel.NotRun reports for an expression of another form.
func exprQueries(e syntax.Expr, fn func(*syntax.Query) error) error {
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
