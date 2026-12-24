package sqlmodel

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// errNotRun says that the model cannot run a statement or an expression,
// because the load does not send its form. It is a defect in the harness.
var errNotRun = errors.New("the model does not run this form, which the load does not send")

// NotRun reports whether err says that the model does not run a form of a
// statement or of an expression.
func NotRun(err error) bool { return errors.Is(err, errNotRun) }

// FailError says that a statement fails on a state, with an error of one of
// the reasons of Fails.
type FailError struct {
	Fails Failures
	// What says what fails.
	What string
}

func (e *FailError) Error() string { return fmt.Sprintf("%s: %s", e.What, e.Fails) }

// storeError says that a place does not hold a value: NULL where its type
// allows none, a DECIMAL with more digits than its type holds, and a value
// of another type, such as a Struct with other fields.
type storeError struct {
	fail Failures
	msg  string
}

func (e *storeError) Error() string { return e.msg }

// keyTerms returns the terms of the condition where on the rows of the FROM
// item of the level of the evaluation, of the table t, that give the range
// of the primary key that the server reads, as its planner builds the range:
// the terms of the top AND (andTerms) that compare a column of the key with
// '=', 'IS NOT DISTINCT FROM', '<', '<=', '>', or '>=', or that put it
// BETWEEN, IN a list, has(<array>, <col>), IS NULL, or (<cols>) IN a list,
// against expressions that are fixed for the scan (fixedFor). The range
// takes the columns of the key in their order, up to the first column
// without such a term, and stops after the first column without a term of
// equality: '=', 'IS NOT DISTINCT FROM', IN, has(<array>, <col>), IS NULL,
// or a tuple IN on the columns from that point on.
//
// The server can also read fewer rows through another path: a UNIQUE key, a
// bitmap index, a link column, or a subquery of IN. The model does not
// follow the choice of the planner among the paths: when a term of the
// condition can take another path (otherPaths), an error on a row is only
// possible, as on a row outside the range. The server can also read more
// rows: through a UNIQUE key that it takes in place of the primary key, and
// past a column of the key whose value of '=' or IN fails, which ends the
// range there. Then an error on a row that the server reads is only
// possible in the model too. pick leaves out the range for a read of every
// tenant of a table with a tenant column, which reads every row, as the
// server does.
func (ev *evaluator) keyTerms(t *catalog.Table, where syntax.Expr) []syntax.Expr {
	keyColumn := func(e syntax.Expr) (catalog.ColumnID, bool) {
		pos, ok := ev.scanned(e)
		if !ok || !slices.Contains(t.PrimaryKey.Columns, t.Columns[pos].ID) {
			return 0, false
		}
		return t.Columns[pos].ID, true
	}
	fixed := func(es ...syntax.Expr) bool {
		return !slices.ContainsFunc(es, func(e syntax.Expr) bool { return !ev.fixedFor(e) })
	}
	type tupleTerm struct {
		cols []catalog.ColumnID
		term syntax.Expr
	}
	terms := map[catalog.ColumnID][]syntax.Expr{}
	equal := map[catalog.ColumnID]bool{}
	var tuples []tupleTerm
	add := func(id catalog.ColumnID, term syntax.Expr, eq bool) {
		terms[id] = append(terms[id], term)
		equal[id] = equal[id] || eq
	}
	tupleKeyCols := func(tup *syntax.Tuple) ([]catalog.ColumnID, bool) {
		cols := make([]catalog.ColumnID, len(tup.Elems))
		for i, el := range tup.Elems {
			id, ok := keyColumn(el)
			if !ok || slices.Contains(cols[:i], id) {
				return nil, false
			}
			cols[i] = id
		}
		return cols, len(cols) > 0
	}
	for _, term := range andTerms(where) {
		switch e := term.(type) {
		case *syntax.Binary:
			if !slices.Contains(rangeOps, e.Op) {
				continue
			}
			eq := e.Op == syntax.OpEq || e.Op == syntax.OpNotDistinct
			if id, ok := keyColumn(e.L); ok && fixed(e.R) {
				add(id, term, eq)
			} else if id, ok := keyColumn(e.R); ok && fixed(e.L) {
				add(id, term, eq)
			}
		case *syntax.Between:
			if id, ok := keyColumn(e.X); ok && !e.Not && fixed(e.Low, e.High) {
				add(id, term, false)
			}
		case *syntax.In:
			if e.Not || e.Query != nil || !fixed(e.List...) {
				continue
			}
			if id, ok := keyColumn(e.X); ok {
				add(id, term, true)
			} else if tup, ok := e.X.(*syntax.Tuple); ok {
				if cols, ok := tupleKeyCols(tup); ok {
					tuples = append(tuples, tupleTerm{cols: cols, term: term})
				}
			}
		case *syntax.IsNull:
			if id, ok := keyColumn(e.X); ok && !e.Not {
				add(id, term, true)
			}
		case *syntax.Call:
			if fn, ok := lookupCall2(e); ok && fn == functions.Has {
				if id, ok := keyColumn(e.Args[1]); ok && fixed(e.Args[0]) {
					add(id, term, true)
				}
			}
		}
	}
	tupleAt := func(i int) (tupleTerm, bool) {
		for _, tt := range tuples {
			w := len(tt.cols)
			if i+w > len(t.PrimaryKey.Columns) {
				continue
			}
			if !slices.ContainsFunc(t.PrimaryKey.Columns[i:i+w], func(id catalog.ColumnID) bool {
				return !slices.Contains(tt.cols, id)
			}) {
				return tt, true
			}
		}
		return tupleTerm{}, false
	}
	var out []syntax.Expr
	for i := 0; i < len(t.PrimaryKey.Columns); {
		id := t.PrimaryKey.Columns[i]
		if !equal[id] {
			if tt, ok := tupleAt(i); ok {
				for _, kc := range t.PrimaryKey.Columns[i : i+len(tt.cols)] {
					out = append(out, terms[kc]...)
				}
				out = append(out, tt.term)
				i += len(tt.cols)
				continue
			}
		}
		if len(terms[id]) == 0 {
			break
		}
		out = append(out, terms[id]...)
		if !equal[id] {
			break
		}
		i++
	}
	return out
}

// otherPaths reports whether a term of the top AND of the condition where on
// the rows of the table t can narrow the rows that the server reads through
// another path than the primary key: a comparison with '=',
// 'IS NOT DISTINCT FROM', '<', '<=', '>', or '>=', BETWEEN, IN a list,
// (<cols>) IN a list, has, has_all, has_any, or IS NULL on a column of a
// unique constraint, of an index, or of a link, against expressions that are
// fixed for the scan, and IN a subquery.
func (ev *evaluator) otherPaths(t *catalog.Table, where syntax.Expr) bool {
	paths := map[catalog.ColumnID]bool{}
	for _, u := range t.Uniques {
		for _, id := range u.Columns {
			paths[id] = true
		}
	}
	for _, ix := range t.Indexes {
		paths[ix.Column] = true
	}
	for _, l := range t.Links {
		for _, id := range l.Columns {
			paths[id] = true
		}
	}
	onPath := func(e syntax.Expr) bool {
		pos, ok := ev.scanned(e)
		return ok && paths[t.Columns[pos].ID]
	}
	fixed := func(es ...syntax.Expr) bool {
		return !slices.ContainsFunc(es, func(e syntax.Expr) bool { return !ev.fixedFor(e) })
	}
	for _, term := range andTerms(where) {
		switch e := term.(type) {
		case *syntax.Binary:
			if slices.Contains(rangeOps, e.Op) && (onPath(e.L) && fixed(e.R) || onPath(e.R) && fixed(e.L)) {
				return true
			}
		case *syntax.Between:
			if !e.Not && onPath(e.X) && fixed(e.Low, e.High) {
				return true
			}
		case *syntax.In:
			if !e.Not && e.Query != nil {
				return true
			}
			if !e.Not && fixed(e.List...) {
				if onPath(e.X) {
					return true
				}
				if tup, ok := e.X.(*syntax.Tuple); ok && slices.ContainsFunc(tup.Elems, onPath) {
					return true
				}
			}
		case *syntax.IsNull:
			if !e.Not && onPath(e.X) {
				return true
			}
		case *syntax.Call:
			fn, ok := lookupCall2(e)
			if !ok {
				continue
			}
			if pathMembershipChecks.Get(fn)(e, onPath, fixed) {
				return true
			}
		}
	}
	return false
}

func notPathMembership(*syntax.Call, func(syntax.Expr) bool, func(...syntax.Expr) bool) bool {
	return false
}

var pathMembershipChecks = functions.NewFunctionTable(functions.Cases[func(e *syntax.Call, onPath func(syntax.Expr) bool, fixed func(...syntax.Expr) bool) bool]{
	Has: func(e *syntax.Call, onPath func(syntax.Expr) bool, fixed func(...syntax.Expr) bool) bool {
		return onPath(e.Args[1]) && fixed(e.Args[0]) || onPath(e.Args[0]) && fixed(e.Args[1])
	},
	HasAny: func(e *syntax.Call, onPath func(syntax.Expr) bool, fixed func(...syntax.Expr) bool) bool {
		return onPath(e.Args[1]) && fixed(e.Args[0]) || onPath(e.Args[0]) && fixed(e.Args[1])
	},
	HasAll: func(e *syntax.Call, onPath func(syntax.Expr) bool, fixed func(...syntax.Expr) bool) bool {
		return onPath(e.Args[0]) && fixed(e.Args[1])
	},
	NonNull:             notPathMembership,
	Lower:               notPathMembership,
	Upper:               notPathMembership,
	CharLength:          notPathMembership,
	ByteLength:          notPathMembership,
	Trim:                notPathMembership,
	Substring:           notPathMembership,
	Abs:                 notPathMembership,
	Round:               notPathMembership,
	RoundHalfEven:       notPathMembership,
	Now:                 notPathMembership,
	ToDate:              notPathMembership,
	ToTimestamp:         notPathMembership,
	ParseTimestamp:      notPathMembership,
	DateTrunc:           notPathMembership,
	TimeBucket:          notPathMembership,
	DatePart:            notPathMembership,
	AddMonths:           notPathMembership,
	JsonValue:           notPathMembership,
	JsonQuery:           notPathMembership,
	JsonExists:          notPathMembership,
	JsonObject:          notPathMembership,
	JsonArray:           notPathMembership,
	JsonContains:        notPathMembership,
	JsonSet:             notPathMembership,
	JsonRemove:          notPathMembership,
	Length:              notPathMembership,
	MapContainsKey:      notPathMembership,
	MapKeys:             notPathMembership,
	Uuidv7:              notPathMembership,
	Uuidv4:              notPathMembership,
	Count:               notPathMembership,
	Sum:                 notPathMembership,
	Avg:                 notPathMembership,
	Min:                 notPathMembership,
	Max:                 notPathMembership,
	Percentile:          notPathMembership,
	ApproxCountDistinct: notPathMembership,
	ApproxPercentile:    notPathMembership,
	Unnest:              notPathMembership,
	DeadLetters:         notPathMembership,
	ScheduledEvents:     notPathMembership,
	UnsettledEvents:     notPathMembership,
	CompletedEvents:     notPathMembership,
})

// lookupCall2 returns the built-in function of a plain two-argument call.
func lookupCall2(e *syntax.Call) (functions.Function, bool) {
	if e.Name == nil || e.Star || e.Distinct || e.Filter != nil || len(e.Args) != 2 {
		return functions.Function{}, false
	}
	return functions.Lookup(strings.ToLower(e.Name.Name))
}

// rangeOps are the comparisons of a column of a key that give a range of
// the key.
var rangeOps = []syntax.BinaryOp{syntax.OpEq, syntax.OpNotDistinct, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe}

// scanned returns the position of the column of the scanned row that the
// expression e reads as a whole: a column reference whose binding is a
// column of the FROM item of the level of the evaluation, without a path
// after it.
func (ev *evaluator) scanned(e syntax.Expr) (int, bool) {
	ref, ok := e.(*syntax.ColumnRef)
	if !ok {
		return 0, false
	}
	cr := ev.b.refs[ref]
	if cr == nil || cr.up != 0 || cr.path.col < 0 || len(cr.path.fields) > 0 || cr.path.proj != nil {
		return 0, false
	}
	return cr.path.col, true
}

// fixedFor reports whether the expression e has one value for every row of
// the scan, as the planner of the server takes it for a range: it reads no
// column of the level of the scan, calls no function whose value changes
// at each call, and has no subquery, which the planner can take as fixed
// and keyTerms does not.
func (ev *evaluator) fixedFor(e syntax.Expr) bool {
	errNotFixed := errors.New("not fixed")
	err := WalkExpr(e, func(x syntax.Expr) error {
		switch x := x.(type) {
		case *syntax.ColumnRef:
			if cr := ev.b.refs[x]; cr == nil || cr.up == 0 {
				return errNotFixed
			}
		case *syntax.Call:
			if f, ok := functions.Lookup(strings.ToLower(x.Name.Name)); ok && f.Dependence() == functions.DependenceCall {
				return errNotFixed
			}
		case *syntax.Exists, *syntax.Subquery, *syntax.ArrayQuery:
			return errNotFixed
		case *syntax.In:
			if x.Query != nil {
				return errNotFixed
			}
		}
		return nil
	})
	return err == nil
}

// keyInside reports whether the row of the frame of ev is in the range of
// the key that the terms, which keyTerms gives, read, and returns the
// reasons of the errors that the terms can end with. A term that fails
// leaves the row in the range.
func (ev evaluator) keyInside(terms []syntax.Expr) (inside bool, fails Failures, err error) {
	inside = true
	for _, term := range terms {
		o, err := ev.eval(term, boolType)
		if err != nil {
			return false, 0, err
		}
		fails |= o.fails
		inside = inside && (!o.ok || o.isTrue())
	}
	return inside, fails, nil
}

// pick returns the rows of the table t that the condition where passes, in
// their order, and the reasons of the errors that the evaluation of where on
// the rows can end with. A nil condition passes each row. failed says that
// an evaluation that the statement needs fails. A row outside the range of
// the key that a term of where gives does not pass, and its errors can
// happen or not, as the errors of every row can when a term can take
// another path (otherPaths); a read of every tenant (everyTenant) of a table
// with a tenant column reads every row. The frame of ev, which can be nil, gives
// the level around the rows and its queries of WITH.
func (ev evaluator) pick(t *catalog.Table, where syntax.Expr, rows []Row, everyTenant bool) (pass []Row, fails Failures, failed bool, err error) {
	if where == nil {
		return rows, 0, false, nil
	}
	var terms []syntax.Expr
	if !everyTenant || !t.HasTenant() {
		terms = ev.keyTerms(t, where)
	}
	other := ev.otherPaths(t, where)
	base := ev.frame
	for _, r := range rows {
		ev.frame = base.one(t, r.Values)
		inside, keyFails, err := ev.keyInside(terms)
		if err != nil {
			return nil, 0, false, err
		}
		fails |= keyFails
		o, err := ev.eval(where, boolType)
		if err != nil {
			return nil, 0, false, err
		}
		if o.t.Kind() != types.Bool && o.t.Kind() != 0 {
			return nil, 0, false, NotRunForm("a condition of %s", o.t)
		}
		fails |= o.fails
		switch {
		case !inside:
		case !o.ok:
			failed = failed || !other
		case o.isTrue():
			pass = append(pass, r)
		}
	}
	return pass, fails, failed, nil
}
