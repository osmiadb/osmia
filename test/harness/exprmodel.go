package harness

import (
	"cmp"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks compute the value of each expression of the load with the
// functions of this file, exprvalues.go, exprfuncs.go, exprstrings.go, and
// exprjson.go, from the rules of the expressions and of the types, and not
// with the code of the server that binds and runs them. DECIMAL computes
// with math/big. The functions read and write the text forms of the types
// with the packages of the values, as typemodel.go does.
//
// An evaluation gives an outcome: a value, an error, or either. The rules
// let the server leave out an expression whose value the result does not
// need, so that its error does not happen: the operands of an operator
// beside a NULL that decides the result, the other elements of IN beside
// one that is equal, the bound of BETWEEN beside a bound that the value is
// outside, and the rows that a range of the primary key leaves out. The
// error of such an expression is possible, and not certain. The rules fix
// the order of CASE, COALESCE, AND, and OR, so the outcome of those follows
// it. The other operands are all needed, so the error of one of them is
// certain, and the rules do not say which of two errors comes first: the
// outcome holds the reasons of each.
//
// The checks run only the forms that the load sends. A form that the model
// does not run, or that breaks a rule of the types that the load keeps, is
// an error that wraps errNotRun: a defect in the harness.

// failures is a set of the reasons of the errors that an evaluation can end
// with.
type failures uint16

const (
	failRange failures = 1 << iota
	failZero
	failInvalid
	failNotNull
	failUnique
	failCheck
	failReference
	failDependents
	failType
	failAssert
	failSize
	failRequest
	// failNamed is NAMED_EVENT_EXISTS, which only a row that ON ROW ERROR
	// SKIP skips has as a failure of the model (rowFailureOf).
	failNamed
)

// failureReasons holds the reason of each failure.
var failureReasons = [...]struct {
	f      failures
	reason reasons.Error
}{
	{failRange, reasons.ValueOutOfRange},
	{failZero, reasons.DivisionByZero},
	{failInvalid, reasons.InvalidValue},
	{failNotNull, reasons.NotNullViolation},
	{failUnique, reasons.UniqueViolation},
	{failCheck, reasons.CheckViolation},
	{failReference, reasons.ReferenceViolation},
	{failDependents, reasons.DependentsExist},
	{failType, reasons.TypeMismatch},
	{failAssert, reasons.AssertionFailed},
	{failSize, reasons.SizeLimitExceeded},
	{failRequest, reasons.InvalidRequest},
}

// failureOf returns the failure of the reason, or 0 for a reason of no
// failure of the model.
func failureOf(reason string) failures {
	for _, fr := range failureReasons {
		if fr.reason.Reason() == reason {
			return fr.f
		}
	}
	return 0
}

// rowFailureOf returns the failure of the reason of the error of an input
// row that ON ROW ERROR SKIP skipped, or 0.
func rowFailureOf(reason string) failures {
	if reason == reasons.NamedEventExists.Reason() {
		return failNamed
	}
	return failureOf(reason)
}

func (f failures) String() string {
	var names []string
	for _, fr := range failureReasons {
		if f&fr.f != 0 {
			names = append(names, fr.reason.Reason())
		}
	}
	if f&failNamed != 0 {
		names = append(names, reasons.NamedEventExists.Reason())
	}
	if len(names) == 0 {
		return "no error"
	}
	return strings.Join(names, " or ")
}

// outcome is what the evaluation of an expression can give: the value v of
// the type t when ok, and an error with a reason of fails. An outcome that is
// ok with fails can give either.
type outcome struct {
	v     Value
	t     types.Type
	ok    bool
	fails failures
}

// give returns the outcome of the value v of the type t.
func give(v Value, t types.Type) outcome { return outcome{v: v, t: t, ok: true} }

// fail returns the outcome of an error with a reason of f, of an expression
// of the type t.
func fail(t types.Type, f failures) outcome { return outcome{t: t, fails: f} }

// isTrue reports whether o can give TRUE.
func (o outcome) isTrue() bool { return o.ok && o.v.Bool != nil && *o.v.Bool }

// notRunForm returns an error that wraps errNotRun.
func notRunForm(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errNotRun, fmt.Sprintf(format, args...))
}

// rowScope is the row of a table that an expression reads: the table, the
// name by which the statement names it, which is its alias or its name, and
// the row.
type rowScope struct {
	t    *catalog.Table
	name string
	row  []Value
}

// value returns the value of the column at pos of the row of r.
func (r *rowScope) value(pos int, _ bool) Value {
	return r.row[pos]
}

// volatile gives the values of NOW() and uuidv7(), which the checks cannot
// compute.
type volatile interface {
	// next returns the value of the next call of the function of the kind
	// kind: types.Timestamp for NOW(), and types.UUID for uuidv7().
	next(kind types.Kind) Value
}

// anyVolatile gives a value of the type of each call, for a check that does
// not compare the values of the calls.
type anyVolatile struct{}

func (anyVolatile) next(kind types.Kind) Value {
	if kind == types.UUID {
		return UUIDValue("00000000-0000-7000-8000-000000000000")
	}
	return TimestampValue(0, 0)
}

// evaluator evaluates the expressions of a statement on a row.
type evaluator struct {
	// frame holds the rows that the expression reads, or is nil for an
	// expression that reads none.
	frame *frame
	// params are the parameters of the statement.
	params []Value
	// ids gives the values of NOW() and uuidv7().
	ids volatile
	// typing says that the evaluator only finds the type of an expression,
	// which the outcome holds: the values of NOW() and uuidv7() are then any.
	typing bool
	// queries runs the subqueries of the expression on the state of its
	// statement, or is nil where the statement runs on no state.
	queries *queryRun
	// group holds the rows of the group of a grouped query, over which the
	// aggregate functions run, or is nil for an expression of no grouped
	// query.
	group *rowGroup
	// inserted returns the table of a name and the last row that the
	// transaction added to it before the statement, or nil, or is nil for
	// an expression of no statement of a batch.
	inserted func(name string) (*catalog.Table, []Value, error)
	// everyTenant says that the statement reads the rows of every tenant:
	// its request has no tenant ID. A value that names a row of a tenant
	// then has the tenant ID of its row.
	everyTenant bool
}

// typeOf returns the type of the expression e, in a place that expects the
// type want, or the zero type for none.
func (ev *evaluator) typeOf(e syntax.Expr, want types.Type) (types.Type, error) {
	te := *ev
	te.typing = true
	o, err := te.eval(e, want)
	return o.t, err
}

// eval returns the outcome of the expression e. want is the type that the
// place of e expects, which a literal takes, or the zero type for none.
func (ev *evaluator) eval(e syntax.Expr, want types.Type) (outcome, error) {
	if o, ok := ev.group.keyOf(e); ok {
		return o, nil
	}
	switch e := e.(type) {
	case *syntax.Cast:
		if e.Type.Kind == syntax.TypeInt64 {
			x, err := ev.eval(e.X, types.Type{})
			if err != nil || !x.ok || x.v.String == nil {
				if _, param := e.X.(*syntax.Param); err == nil && param && x.ok && !x.v.isNull() {
					return x, nil
				}
				if err == nil && x.ok && !x.v.isNull() {
					return outcome{}, notRunForm("a CAST to INT64 of a %s", x.v.kind())
				}
				return withType(x, types.Of(types.Int64)), err
			}
			return x.then(stringToInt64(*x.v.String)), nil
		}
		if _, ok := e.X.(*syntax.Param); ok {
			return ev.eval(e.X, want)
		}
		return outcome{}, notRunForm("the expression %T", e)
	case *syntax.Param:
		p, ok := paramOf(ev.params, e)
		if !ok {
			return outcome{}, fmt.Errorf("the statement has %d parameters, and no parameter $%s", len(ev.params), e.Name)
		}
		v, err := paramValue(p)
		if err != nil {
			return outcome{}, err
		}
		return give(v, typeOfValue(v)), nil
	case *syntax.Literal:
		return literal(e, want, false)
	case *syntax.TypedLiteral:
		return typedLiteral(e.Type, e.Text)
	case *syntax.ColumnRef:
		return ev.column(e)
	case *syntax.Unary:
		return ev.unary(e, want)
	case *syntax.Binary:
		return ev.binary(e)
	case *syntax.Fold:
		return ev.fold(e)
	case *syntax.Chain:
		return ev.chain(e)
	case *syntax.IsNull:
		x, err := ev.eval(e.X, types.Type{})
		if err != nil || !x.ok {
			return withType(x, boolType), err
		}
		return x.then(give(BoolValue(x.v.isNull() != e.Not), boolType)), nil
	case *syntax.Between:
		return ev.between(e)
	case *syntax.In:
		return ev.in(e)
	case *syntax.Like:
		return ev.like(e)
	case *syntax.Case:
		return ev.caseOf(e)
	case *syntax.Call:
		if aggregateFuncs[strings.ToLower(e.Name.Name)] {
			if e.Filter != nil {
				return ev.filtered(e)
			}
			return ev.aggregate(e)
		}
		f, ok := exprFuncs[strings.ToLower(e.Name.Name)]
		if !ok {
			return outcome{}, notRunForm("the function %s", e.Name.Name)
		}
		return f(ev, e.Args, want)
	case *syntax.ArrayLit:
		return ev.arrayLit(e, want)
	case *syntax.MapLit:
		return ev.mapLit(e, want)
	case *syntax.Exists:
		return ev.exists(e.Query)
	case *syntax.Subquery:
		return ev.scalar(e.Query)
	case *syntax.ArrayQuery:
		return ev.arrayQuery(e.Query)
	}
	return outcome{}, notRunForm("the expression %T", e)
}

// filtered returns the outcome of the call e of an aggregate function with
// FILTER (WHERE <cond>) over the rows of the group of ev. The condition
// runs on each row of the group first, so its errors are certain, and the
// argument runs only on the rows whose condition is TRUE: a row whose
// condition is FALSE or NULL gives no error of the argument.
func (ev *evaluator) filtered(e *syntax.Call) (outcome, error) {
	if ev.group == nil {
		return outcome{}, notRunForm("the aggregate function %s outside a grouped query", e.Name.Name)
	}
	passed := &rowGroup{keys: ev.group.keys}
	var fails failures
	failed := false
	for _, f := range ev.group.rows {
		rev := *ev
		rev.frame, rev.group = f, nil
		o, err := rev.eval(e.Filter, boolType)
		if err != nil {
			return outcome{}, err
		}
		fails |= o.fails
		switch {
		case !o.ok:
			failed = true
		case o.isTrue():
			passed.rows = append(passed.rows, f)
		}
	}
	call := *e
	call.Filter = nil
	gev := *ev
	gev.group = passed
	out, err := gev.aggregate(&call)
	if err != nil {
		return outcome{}, err
	}
	out.fails |= fails
	out.ok = out.ok && !failed
	return out, nil
}

// stringToInt64 returns the outcome of the CAST of the string s to INT64: a
// number in decimal with a sign + or - at times, and no other character,
// which fits in an INT64. A number that does not fit fails with
// VALUE_OUT_OF_RANGE or INVALID_VALUE, and another string with
// INVALID_VALUE.
func stringToInt64(s string) outcome {
	t := types.Of(types.Int64)
	digits := strings.TrimLeft(s, "+-")
	if len(s)-len(digits) > 1 || digits == "" || strings.ContainsFunc(digits, func(r rune) bool { return r < '0' || r > '9' }) {
		return outcome{t: t, fails: failInvalid}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return outcome{t: t, fails: failInvalid | failRange}
	}
	return give(Int64Value(n), t)
}

// withType returns o with the type t.
func withType(o outcome, t types.Type) outcome {
	o.t = t
	return o
}

// then returns the outcome r after the outcome o of an expression that the
// evaluation of r needed: r with the errors that o can end with.
func (o outcome) then(r outcome) outcome {
	r.fails |= o.fails
	return r
}

// The types of the results that do not depend on the operands.
var (
	boolType  = types.Of(types.Bool)
	int64Type = types.Of(types.Int64)
)

// typeOfValue returns the type of the value v of a parameter, which the
// parameter keeps: the zero type for NULL and for a value of an Array, a
// Struct, or a Map, which the load sends only into a column.
func typeOfValue(v Value) types.Type {
	k := v.kind()
	switch {
	case k == types.Decimal:
		return decimalType(scaleOf(*v.Decimal))
	case k == 0 || k.Composite():
		return types.Type{}
	}
	return types.Of(k)
}

// decimalType returns DECIMAL(38, s), the type of a result of DECIMAL with s
// digits after the point.
func decimalType(s int) types.Type {
	t, err := types.DecimalOf(maxDecimalDigits, s)
	if err != nil {
		panic(fmt.Sprintf("harness: DECIMAL(%d, %d): %v", maxDecimalDigits, s, err))
	}
	return t
}

// maxDecimalDigits is the most digits of a DECIMAL.
const maxDecimalDigits = 38

// scaleOf returns the number of the digits after the point of the text of a
// number.
func scaleOf(text string) int {
	_, frac, ok := strings.Cut(text, ".")
	if !ok {
		return 0
	}
	return len(frac)
}

// isLiteral reports whether e is a literal that takes the type of its place:
// a number, a negative number, a string, or NULL.
func isLiteral(e syntax.Expr) bool {
	switch e := e.(type) {
	case *syntax.Literal:
		return e.Kind != syntax.LiteralBool && e.Kind != syntax.LiteralBytes
	case *syntax.Unary:
		l, ok := e.X.(*syntax.Literal)
		return e.Op == syntax.OpNeg && ok && isNumber(l.Kind)
	}
	return false
}

func isNumber(k syntax.LiteralKind) bool {
	return k == syntax.LiteralInt || k == syntax.LiteralDecimal || k == syntax.LiteralFloat
}

// literal returns the value of the literal e in a place that expects the
// type want. neg says that a '-' comes before a number.
func literal(e *syntax.Literal, want types.Type, neg bool) (outcome, error) {
	want = want.ValueType()
	switch e.Kind {
	case syntax.LiteralNull:
		return give(NullValue(), want), nil
	case syntax.LiteralBool:
		return give(BoolValue(strings.EqualFold(e.Text, "TRUE")), boolType), nil
	case syntax.LiteralBytes:
		v, err := paramValue(Value{Bytes: &e.Text})
		return give(v, types.Of(types.Bytes)), err
	case syntax.LiteralString:
		// The other kinds of the place keep the string a STRING.
		//exhaustive:ignore
		switch k := want.Kind(); k {
		case types.Timestamp:
			t, err := timeval.ParseTimestamp(e.Text)
			if err != nil {
				return outcome{}, notRunForm("the TIMESTAMP %q in the place of %s: %v", e.Text, want, err)
			}
			return give(timestampOfMicros(t.Micros()), types.Of(types.Timestamp)), nil
		case types.UUID, types.Date, types.Interval, types.JSON:
			return typedLiteral(typedKinds[k], e.Text)
		}
		return give(StringValue(e.Text), types.Of(types.String)), nil
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat:
	}
	text := e.Text
	if neg {
		text = "-" + text
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return outcome{}, fmt.Errorf("the number %s does not parse", text)
	}
	// A number takes INT64, UINT64, and FLOAT64 from its place when the
	// type holds it. Next to a DECIMAL, and in another place, it has the
	// type of its form, and a DECIMAL keeps its own digits.
	//exhaustive:ignore
	switch want.Kind() {
	case types.Int64, types.Uint64:
		v, ok := intValue(r, want.Kind())
		if !ok {
			return outcome{}, notRunForm("the number %s in a place of %s", text, want)
		}
		return give(v, types.Of(want.Kind())), nil
	case types.Float64:
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return outcome{}, notRunForm("the number %s in a place of FLOAT64: %v", text, err)
		}
		return give(Float64Value(f+0), types.Of(types.Float64)), nil
	}
	switch {
	case e.Kind == syntax.LiteralDecimal || e.Kind == syntax.LiteralInt && want.Kind() == types.Decimal:
		s := scaleOf(text)
		v, ok := decimalValue(r, s)
		if !ok {
			return outcome{}, notRunForm("the number %s outside DECIMAL", text)
		}
		return give(v, decimalType(s)), nil
	case e.Kind == syntax.LiteralInt:
		v, ok := intValue(r, types.Int64)
		if !ok {
			return outcome{}, notRunForm("the number %s outside INT64", text)
		}
		return give(v, int64Type), nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return outcome{}, notRunForm("the number %s outside FLOAT64: %v", text, err)
	}
	return give(Float64Value(f+0), types.Of(types.Float64)), nil
}

// typedKinds holds the type of a typed literal of each kind that a string
// literal can take from its place.
var typedKinds = map[types.Kind]syntax.TypeKind{
	types.UUID: syntax.TypeUUID, types.Timestamp: syntax.TypeTimestamp, types.Date: syntax.TypeDate,
	types.Interval: syntax.TypeInterval, types.JSON: syntax.TypeJSON,
}

// typedLiteral returns the value of the typed literal of the type kind with
// the text. The load writes only texts that the type reads.
func typedLiteral(kind syntax.TypeKind, text string) (outcome, error) {
	//exhaustive:ignore
	switch kind {
	case syntax.TypeUUID:
		if _, err := uuidvalue.Parse(text); err != nil {
			return outcome{}, notRunForm("the UUID literal %q: %v", text, err)
		}
		return give(UUIDValue(text), types.Of(types.UUID)), nil
	case syntax.TypeTimestamp:
		t, err := timeval.ParseTimestamp(text)
		if err != nil {
			return outcome{}, notRunForm("the TIMESTAMP literal %q: %v", text, err)
		}
		return give(timestampOfMicros(t.Micros()), types.Of(types.Timestamp)), nil
	case syntax.TypeDate:
		d, err := timeval.ParseDate(text)
		if err != nil {
			return outcome{}, notRunForm("the DATE literal %q: %v", text, err)
		}
		return give(DateValue(d), types.Of(types.Date)), nil
	case syntax.TypeInterval:
		iv, err := timeval.ParseInterval(text)
		if err != nil {
			return outcome{}, notRunForm("the INTERVAL literal %q: %v", text, err)
		}
		return give(IntervalValue(iv), types.Of(types.Interval)), nil
	case syntax.TypeJSON:
		doc, err := jsonvalue.Parse(text)
		if err != nil {
			return outcome{}, notRunForm("the JSON literal %q: %v", text, err)
		}
		return give(JSONValue(doc), types.Of(types.JSON)), nil
	}
	return outcome{}, notRunForm("a typed literal of the type %d", kind)
}

// column returns the value of the column reference e: a column of a FROM
// item of the innermost level that has one with the name, a field of a
// Struct of that column, or the end of a path that begins at a LINK of the
// table.
//
// A step of a path from a LINK reads the row of the target of the link that
// the constituent column values name, in the tenant of the row of the link,
// and gives its column or next link of the name. The last step to a primary
// key column of the target reads no row, and gives the value of the
// corresponding constituent column (or NULL if any constituent column is NULL).
// After an unset (NULL) link, each step gives NULL. A link that names no row
// fails with REFERENCE_VIOLATION.
func (ev *evaluator) column(e *syntax.ColumnRef) (outcome, error) {
	if ev.frame == nil {
		return outcome{}, notRunForm("a column reference without a table")
	}
	r, pos, lnk, names, err := ev.frame.lookup(e)
	if err != nil {
		return outcome{}, err
	}
	if lnk == nil {
		o := give(r.value(pos, ev.everyTenant), r.t.Columns[pos].Type.ValueType())
		for _, name := range names {
			if o, err = field(o, name); err != nil {
				return outcome{}, err
			}
		}
		return o, nil
	}
	if len(names) == 0 {
		return outcome{}, notRunForm("bare link %s without a target column", lnk.Name)
	}
	if ev.queries == nil {
		return outcome{}, notRunForm("a path outside a statement on a state")
	}
	nullable := false
	cur := r
	var o outcome
	for k, name := range names {
		if lnk == nil {
			if o, err = field(o, name); err != nil {
				return outcome{}, err
			}
			continue
		}
		vals := make([]Value, len(lnk.Columns))
		anyNull := false
		for i, colID := range lnk.Columns {
			colIdx, ok := cur.t.ColumnIndex(colID)
			if !ok {
				return outcome{}, notRunForm("link %s column %d not found", lnk.Name, colID)
			}
			col := cur.t.Columns[colIdx]
			nullable = nullable || col.Type.Nullable() || !lnk.Enforced
			vals[i] = cur.value(colIdx, ev.everyTenant)
			if vals[i].isNull() {
				anyNull = true
			}
		}
		target, err := ev.queries.table(strings.TrimPrefix(lnk.TargetName, catalog.PublicName+"."))
		if err != nil {
			return outcome{}, err
		}
		if nextLnk, isNextLink := target.t.LinkByName(name); isNextLink {
			if k == len(names)-1 {
				return outcome{}, notRunForm("bare link %s without a target column", name)
			}
			if anyNull {
				t, err := ev.resolvePathType(target.t, &nextLnk, names[k+1:], nullable)
				if err != nil {
					return outcome{}, err
				}
				return give(NullValue(), t), nil
			}
			tn, _ := rowTenant(cur.t, cur.row)
			key, err := refKey(target.t, tn, vals)
			if err != nil {
				return outcome{}, err
			}
			row, found := target.rowOf(key)
			if !found {
				t, err := ev.resolvePathType(target.t, &nextLnk, names[k+1:], nullable)
				if err != nil {
					return outcome{}, err
				}
				return missingTarget(lnk, t), nil
			}
			cur = &rowScope{t: target.t, row: row}
			nl := nextLnk
			lnk = &nl
			continue
		}
		at, ok := target.t.ColumnIndexByName(name)
		if !ok {
			return outcome{}, notRunForm("the path to %s, which is no column of the table %s", name, lnk.TargetName)
		}
		t := target.t.Columns[at].Type.ValueType()
		if nullable {
			t = orNull(t)
		}
		if anyNull {
			o = give(NullValue(), t)
			lnk = nil
			continue
		}
		if pkPos := slices.Index(target.t.PrimaryKey.Columns, target.t.Columns[at].ID); lnk.Enforced && k == len(names)-1 && pkPos >= 0 && pkPos < len(vals) {
			return give(vals[pkPos], t), nil
		}
		tn, _ := rowTenant(cur.t, cur.row)
		key, err := refKey(target.t, tn, vals)
		if err != nil {
			return outcome{}, err
		}
		row, found := target.rowOf(key)
		if !found {
			o = missingTarget(lnk, t)
			lnk = nil
			continue
		}
		cur = &rowScope{t: target.t, row: row}
		o = give(cur.value(at, ev.everyTenant), t)
		lnk = nil
	}
	return o, nil
}

// resolvePathType resolves the final result type of a path starting at lnk on
// table src and continuing through names, given whether any earlier hop was nullable.
func (ev *evaluator) resolvePathType(src *catalog.Table, lnk *catalog.Link, names []string, nullable bool) (types.Type, error) {
	cur := src
	curLink := lnk
	var t types.Type
	for k, name := range names {
		if curLink == nil {
			if t.Kind() != types.Struct {
				return types.Type{}, notRunForm("field %s on non-Struct %s", name, t)
			}
			idx := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.Name == name })
			if idx < 0 {
				return types.Type{}, notRunForm("Struct %s has no field %s", t, name)
			}
			t = t.Fields()[idx].Type.ValueType()
			if nullable {
				t = orNull(t)
			}
			continue
		}
		for _, colID := range curLink.Columns {
			if colIdx, ok := cur.ColumnIndex(colID); ok && cur.Columns[colIdx].Type.Nullable() {
				nullable = true
			}
		}
		target, err := ev.queries.table(strings.TrimPrefix(curLink.TargetName, catalog.PublicName+"."))
		if err != nil {
			return types.Type{}, err
		}
		if nextLnk, ok := target.t.LinkByName(name); ok {
			if k == len(names)-1 {
				return types.Type{}, notRunForm("bare link %s without a target column", name)
			}
			cur = target.t
			nl := nextLnk
			curLink = &nl
			continue
		}
		at, ok := target.t.ColumnIndexByName(name)
		if !ok {
			return types.Type{}, notRunForm("the path to %s, which is no column of the table %s", name, curLink.TargetName)
		}
		t = target.t.Columns[at].Type.ValueType()
		if nullable {
			t = orNull(t)
		}
		curLink = nil
	}
	return t, nil
}

// resolveColumn returns the position in the table t of the column of the
// column reference e, and the names of the fields after it, in a statement
// that names t name, as rowScope.match finds them.
func resolveColumn(t *catalog.Table, name string, e *syntax.ColumnRef) (int, []string, error) {
	i, lnk, fields, ok, err := (&rowScope{t: t, name: name}).match(e)
	if err == nil && (!ok || lnk != nil) {
		err = fmt.Errorf("%w %s", errNoColumn, refText(e))
	}
	return i, fields, err
}

// unary returns the outcome of '-' or NOT.
func (ev *evaluator) unary(e *syntax.Unary, want types.Type) (outcome, error) {
	if l, ok := e.X.(*syntax.Literal); ok && e.Op == syntax.OpNeg && isNumber(l.Kind) {
		return literal(l, want, true)
	}
	x, err := ev.eval(e.X, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if e.Op == syntax.OpNot {
		if x.t.Kind() != types.Bool && x.t.Kind() != 0 {
			return outcome{}, notRunForm("NOT of %s", x.t)
		}
		return strict(boolType, NullValue(), []outcome{x}, func(vs []Value) outcome {
			return give(BoolValue(!*vs[0].Bool), boolType)
		}), nil
	}
	return negate(x)
}

// operands returns the outcomes of the two operands l and r of an operator.
// A literal takes the type of the other operand, which comes first, and two
// literals keep the types of their forms. rightWant returns what the right
// operand expects from the type of the left one.
func (ev *evaluator) operands(l, r syntax.Expr, rightWant func(types.Type) types.Type) (lo, ro outcome, err error) {
	if isLiteral(l) && !isLiteral(r) {
		if ro, err = ev.eval(r, types.Type{}); err != nil {
			return outcome{}, outcome{}, err
		}
		lo, err = ev.eval(l, ro.t)
		return lo, ro, err
	}
	if lo, err = ev.eval(l, types.Type{}); err != nil {
		return outcome{}, outcome{}, err
	}
	want := types.Type{}
	if !isLiteral(l) {
		want = rightWant(lo.t)
	}
	ro, err = ev.eval(r, want)
	return lo, ro, err
}

// same returns the type t as the type that the other operand expects.
func same(t types.Type) types.Type { return t }

// binary returns the outcome of a comparison, or of IS [NOT] DISTINCT FROM.
func (ev *evaluator) binary(e *syntax.Binary) (outcome, error) {
	l, r, err := ev.operands(e.L, e.R, same)
	if err != nil {
		return outcome{}, err
	}
	if err := comparable(e.Op, l.t, r.t); err != nil {
		return outcome{}, err
	}
	if e.Op == syntax.OpDistinct || e.Op == syntax.OpNotDistinct {
		if !l.ok || !r.ok {
			return fail(boolType, l.fails|r.fails), nil
		}
		return l.then(r.then(give(BoolValue(sameValue(l.v, r.v) == (e.Op == syntax.OpNotDistinct)), boolType))), nil
	}
	var cerr error
	o := strict(boolType, NullValue(), []outcome{l, r}, func(vs []Value) outcome {
		c, err := compareValues(vs[0], vs[1])
		if err != nil {
			cerr = err
			return outcome{}
		}
		if (e.Op == syntax.OpEq || e.Op == syntax.OpNe) && c == 0 && !sameTenant(vs[0], vs[1]) {
			// The keys of two tenants name two rows.
			c = 1
		}
		return give(BoolValue(holdsOrder(e.Op, c)), boolType)
	})
	return o, cerr
}

// sameTenant reports whether a and b can name one row: they can, unless
// both name rows of tenants, and the tenants differ. A value without a
// tenant ID, such as a parameter, names the row of its key in any tenant.
// The order of the values does not depend on their tenants.
func sameTenant(a, b Value) bool { return a.tenant == "" || b.tenant == "" || a.tenant == b.tenant }

// distinctText returns the text of the values of row, by which a set of
// distinct rows tells rows apart: the text of rowText, and the tenant ID of
// each value that names a row of a tenant. So the equal keys of two
// tenants are two values, and a key without a tenant ID is a third.
func distinctText(row []Value) string {
	var tenants strings.Builder
	for i, v := range row {
		if v.tenant != "" {
			fmt.Fprintf(&tenants, " %d:%q", i, v.tenant)
		}
	}
	return rowText(row) + tenants.String()
}

// holdsOrder reports whether the comparison op holds for two values whose
// order is c.
func holdsOrder(op syntax.BinaryOp, c int) bool {
	//exhaustive:ignore
	switch op {
	case syntax.OpEq:
		return c == 0
	case syntax.OpNe:
		return c != 0
	case syntax.OpLt:
		return c < 0
	case syntax.OpLe:
		return c <= 0
	case syntax.OpGt:
		return c > 0
	}
	return c >= 0
}

// comparable returns an error unless the comparison op takes values of the
// types a and b: of one kind, with an order for the operators of the
// order. The load compares Arrays, Structs, Maps, and JSON only with IS
// [NOT] DISTINCT FROM.
func comparable(op syntax.BinaryOp, a, b types.Type) error {
	if a.Kind() != 0 && b.Kind() != 0 && a.Kind() != b.Kind() {
		return notRunForm("a comparison of %s and %s", a, b)
	}
	k := max(a.Kind(), b.Kind())
	if op != syntax.OpDistinct && op != syntax.OpNotDistinct && k != 0 && !k.Ordered() {
		return notRunForm("the comparison %d of %s", op, k)
	}
	return nil
}

// strict returns the outcome of an operation that needs each of its
// operands args, of the type t: null when one of them is NULL, and
// otherwise what f returns from their values. A NULL decides the result, so
// the other operands are not needed then, and their errors can happen or
// not.
func strict(t types.Type, null Value, args []outcome, f func([]Value) outcome) outcome {
	out := outcome{t: t}
	all, null1 := true, false
	vs := make([]Value, len(args))
	for i, a := range args {
		out.fails |= a.fails
		switch {
		case !a.ok:
			all = false
		case a.v.isNull():
			null1 = true
		}
		vs[i] = a.v
	}
	switch {
	case null1:
		out.v, out.ok = null, true
	case all:
		r := f(vs)
		out.v, out.ok = r.v, r.ok
		out.fails |= r.fails
	}
	return out
}

// fold returns the outcome of a chain of operators of one level: of '+' and
// '-', of '*', '/', and '%', or of '[]', '.name', '.(...)', '->', and '->>'.
func (ev *evaluator) fold(e *syntax.Fold) (outcome, error) {
	var cur outcome
	for k, s := range e.Steps {
		var x, y outcome
		var err error
		switch {
		case s.Op == syntax.OpProject:
			if k == 0 {
				if ref, ok := e.First.(*syntax.ColumnRef); ok && ev.frame != nil {
					if cur, err = ev.projectFromRef(ref, s.Project); err != nil {
						return outcome{}, err
					}
					continue
				}
				if cur, err = ev.eval(e.First, types.Type{}); err != nil {
					return outcome{}, err
				}
			}
			if cur, err = projectStruct(cur, s.Project); err != nil {
				return outcome{}, err
			}
			continue
		case s.Op == syntax.OpField || s.Op == syntax.OpJSON || s.Op == syntax.OpJSONText:
			if k == 0 {
				if cur, err = ev.eval(e.First, types.Type{}); err != nil {
					return outcome{}, err
				}
			}
			if s.Op == syntax.OpField {
				cur, err = field(cur, s.Name.Name)
			} else {
				cur, err = ev.jsonStep(cur, s)
			}
			if err != nil {
				return outcome{}, err
			}
			continue
		case k == 0:
			x, y, err = ev.operands(e.First, s.Y, func(t types.Type) types.Type { return stepWant(s.Op, t) })
		default:
			x = cur
			y, err = ev.eval(s.Y, stepWant(s.Op, cur.t))
		}
		if err != nil {
			return outcome{}, err
		}
		if cur, err = step(s.Op, x, y); err != nil {
			return outcome{}, err
		}
	}
	return cur, nil
}

// stepWant returns what the right operand of the operator op expects from
// the left operand of the type t: the type of the left operand, an INT64
// after an INTERVAL in '*' and '/', the key of a Map, and an INT64 for an
// element of an Array.
func stepWant(op syntax.BinaryOp, t types.Type) types.Type {
	switch {
	case op == syntax.OpIndex && t.Kind() == types.Map:
		return t.Key()
	case op == syntax.OpIndex:
		return int64Type
	case t.Kind() == types.Interval && (op == syntax.OpMul || op == syntax.OpDiv):
		return int64Type
	}
	return t
}

// step returns the outcome of the operator op of a Fold on x and y.
func step(op syntax.BinaryOp, x, y outcome) (outcome, error) {
	//exhaustive:ignore
	switch op {
	case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod:
		return arith(op, x, y)
	case syntax.OpIndex:
		return index(x, y)
	}
	return outcome{}, notRunForm("the operator %d", op)
}

// chain returns the outcome of AND, OR, or '||'. AND and OR evaluate their
// terms from the left, and stop at the first that decides the result.
func (ev *evaluator) chain(e *syntax.Chain) (outcome, error) {
	if e.Op == syntax.OpConcat {
		return ev.concat(e.Terms)
	}
	// The value that ends the chain: FALSE for AND, TRUE for OR.
	decides := e.Op == syntax.OpOr
	out := outcome{t: boolType}
	unknown := false
	for _, term := range e.Terms {
		o, err := ev.eval(term, boolType)
		if err != nil {
			return outcome{}, err
		}
		if o.t.Kind() != types.Bool && o.t.Kind() != 0 {
			return outcome{}, notRunForm("AND or OR of %s", o.t)
		}
		out.fails |= o.fails
		switch {
		case !o.ok:
			return out, nil
		case o.v.isNull():
			unknown = true
		case *o.v.Bool == decides:
			out.v, out.ok = BoolValue(decides), true
			return out, nil
		}
	}
	out.v, out.ok = BoolValue(!decides), true
	if unknown {
		out.v = NullValue()
	}
	return out, nil
}

// concat returns the outcome of '||' on the terms: of STRING or of BYTES.
func (ev *evaluator) concat(terms []syntax.Expr) (outcome, error) {
	args, t, err := ev.alike(terms, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if k := t.Kind(); k != types.String && k != types.Bytes {
		return outcome{}, notRunForm("'||' of %s", t)
	}
	return strict(t, NullValue(), args, func(vs []Value) outcome {
		var b strings.Builder
		for _, v := range vs {
			if t.Kind() == types.String {
				b.WriteString(*v.String)
			} else {
				b.WriteString(*v.Bytes)
			}
		}
		if t.Kind() == types.String {
			return give(StringValue(b.String()), t)
		}
		text := b.String()
		return give(Value{Bytes: &text}, t)
	}), nil
}

// alike returns the outcomes of the expressions es, which have one type: a
// literal takes the type of the first expression that is not a literal, or
// want when they are all literals. It returns that type. The load gives
// them DECIMAL types of one scale.
func (ev *evaluator) alike(es []syntax.Expr, want types.Type) ([]outcome, types.Type, error) {
	t := want
	for _, e := range es {
		if isLiteral(e) {
			continue
		}
		et, err := ev.typeOf(e, types.Type{})
		if err != nil {
			return nil, types.Type{}, err
		}
		switch {
		case et.Kind() == 0:
		case t.Kind() == 0:
			t = et
		case !alikeTypes(t, et):
			return nil, types.Type{}, notRunForm("the types %s and %s together", t, et)
		}
	}
	out := make([]outcome, len(es))
	for i, e := range es {
		var err error
		if out[i], err = ev.eval(e, t); err != nil {
			return nil, types.Type{}, err
		}
		if t.Kind() == 0 {
			t = out[i].t
		}
	}
	return out, t, nil
}

// alikeTypes reports whether a and b are one type for the members of CASE,
// COALESCE, IN, BETWEEN, and '||': the same kind, and the same scale of a
// DECIMAL, which the load keeps. Nullable and the time zone do not count.
func alikeTypes(a, b types.Type) bool {
	if a.Kind() != b.Kind() {
		return false
	}
	// The other kinds have one type each.
	//exhaustive:ignore
	switch a.Kind() {
	case types.Decimal:
		return a.Scale() == b.Scale()
	case types.Array, types.Map, types.Struct:
		return a.NonNull().Equal(b.NonNull())
	}
	return true
}

// between returns the outcome of [NOT] BETWEEN: NULL when an operand is
// NULL, and otherwise whether the value is from low up to high. One bound
// that the value is outside decides the result, so the other bound is not
// needed then.
func (ev *evaluator) between(e *syntax.Between) (outcome, error) {
	args, t, err := ev.alike([]syntax.Expr{e.X, e.Low, e.High}, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if t.Kind() != 0 && !t.Kind().Ordered() {
		return outcome{}, notRunForm("BETWEEN of %s", t)
	}
	x, low, high := args[0], args[1], args[2]
	outside := func(bound outcome, inside func(int) bool) bool {
		if !x.ok || !bound.ok || x.v.isNull() || bound.v.isNull() {
			return false
		}
		c, err := compareValues(x.v, bound.v)
		return err == nil && !inside(c)
	}
	if outside(low, func(c int) bool { return c >= 0 }) || outside(high, func(c int) bool { return c <= 0 }) {
		return outcome{v: BoolValue(e.Not), t: boolType, ok: true, fails: x.fails | low.fails | high.fails}, nil
	}
	var cerr error
	o := strict(boolType, NullValue(), args, func(vs []Value) outcome {
		lo, err := compareValues(vs[0], vs[1])
		hi, herr := compareValues(vs[0], vs[2])
		if cerr = err; cerr == nil {
			cerr = herr
		}
		return give(BoolValue((lo >= 0 && hi <= 0) != e.Not), boolType)
	})
	return o, cerr
}

// in returns the outcome of [NOT] IN with a list, by the 3-valued logic of
// '=': TRUE when an element is equal, NULL when no element is equal and a
// comparison is UNKNOWN, and FALSE otherwise. The value is needed. An
// element that is equal, and a NULL value, decide the result, so the other
// elements are not needed then.
func (ev *evaluator) in(e *syntax.In) (outcome, error) {
	if e.Query != nil {
		return ev.inQuery(e)
	}
	args, t, err := ev.alike(append([]syntax.Expr{e.X}, e.List...), types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if t.Kind().Composite() || t.Kind() == types.JSON {
		return outcome{}, notRunForm("IN of %s", t)
	}
	x, elems := args[0], args[1:]
	out := outcome{t: boolType, fails: x.fails}
	if !x.ok {
		return out, nil
	}
	decided, unknown, all := x.v.isNull(), x.v.isNull(), true
	for _, el := range elems {
		out.fails |= el.fails
		switch {
		case !el.ok:
			all = false
		case el.v.isNull():
			unknown = true
		case !decided:
			c, err := compareValues(x.v, el.v)
			if err != nil {
				return outcome{}, err
			}
			decided = c == 0 && sameTenant(x.v, el.v)
		}
	}
	switch {
	case decided && x.v.isNull():
		out.v, out.ok = NullValue(), true
	case decided:
		out.v, out.ok = BoolValue(!e.Not), true
	case all && unknown:
		out.v, out.ok = NullValue(), true
	case all:
		out.v, out.ok = BoolValue(e.Not), true
	}
	return out, nil
}

// like returns the outcome of [NOT] LIKE: NULL when an operand is NULL, and
// otherwise whether the pattern matches the whole string.
func (ev *evaluator) like(e *syntax.Like) (outcome, error) {
	exprs := []syntax.Expr{e.X, e.Pattern}
	if e.Escape != nil {
		exprs = append(exprs, e.Escape)
	}
	args, t, err := ev.alike(exprs, types.Of(types.String))
	if err != nil {
		return outcome{}, err
	}
	if t.Kind() != types.String {
		return outcome{}, notRunForm("LIKE of %s", t)
	}
	return strict(boolType, NullValue(), args, func(vs []Value) outcome {
		escape := ""
		if len(vs) > 2 {
			escape = *vs[2].String
		}
		m, ok := likeMatch(*vs[0].String, *vs[1].String, escape)
		if !ok {
			return fail(boolType, failInvalid)
		}
		return give(BoolValue(m != e.Not), boolType)
	}), nil
}

// caseOf returns the outcome of CASE: of the first branch whose condition is
// TRUE, or whose value is equal to the operand, or of ELSE, or NULL. CASE
// without ELSE has the Nullable type of its branches. It
// evaluates the conditions in order up to the one that it chooses, and then
// only the value of that branch.
func (ev *evaluator) caseOf(e *syntax.Case) (outcome, error) {
	values := make([]syntax.Expr, 0, len(e.Whens)+1)
	for _, w := range e.Whens {
		values = append(values, w.Then)
	}
	if e.Else != nil {
		values = append(values, e.Else)
	}
	t, err := ev.commonType(values)
	if err != nil {
		return outcome{}, err
	}
	rt := t
	if e.Else == nil {
		rt = orNull(t)
	}
	out := outcome{t: rt}
	var operand outcome
	if e.Operand != nil {
		whens := make([]syntax.Expr, len(e.Whens))
		for i, w := range e.Whens {
			whens[i] = w.Cond
		}
		ot, err := ev.commonType(append([]syntax.Expr{e.Operand}, whens...))
		if err != nil {
			return outcome{}, err
		}
		if operand, err = ev.eval(e.Operand, ot); err != nil {
			return outcome{}, err
		}
		out.fails |= operand.fails
		if !operand.ok {
			return out, nil
		}
	}
	chosen := e.Else
	for _, w := range e.Whens {
		var c outcome
		var err error
		if e.Operand != nil {
			if c, err = ev.eval(w.Cond, operand.t); err != nil {
				return outcome{}, err
			}
			c = strict(boolType, NullValue(), []outcome{operand, c}, func(vs []Value) outcome {
				k, cerr := compareValues(vs[0], vs[1])
				err = cerr
				return give(BoolValue(k == 0), boolType)
			})
		} else {
			c, err = ev.eval(w.Cond, boolType)
		}
		if err != nil {
			return outcome{}, err
		}
		out.fails |= c.fails
		if !c.ok {
			return out, nil
		}
		if c.isTrue() {
			chosen = w.Then
			break
		}
	}
	if chosen == nil {
		out.v, out.ok = NullValue(), true
		return out, nil
	}
	v, err := ev.eval(chosen, t)
	if err != nil {
		return outcome{}, err
	}
	return conform(outcome{v: v.v, ok: v.ok, fails: out.fails | v.fails}, rt)
}

// conform returns the outcome o of a member of CASE, COALESCE, or NULLIF as
// a value of the type t of the expression: a DECIMAL with the digits after
// the point of t. The load gives a literal member no more digits than t has.
func conform(o outcome, t types.Type) (outcome, error) {
	o.t = t
	if !o.ok || o.v.Decimal == nil || t.Kind() != types.Decimal {
		return o, nil
	}
	if scaleOf(*o.v.Decimal) > t.Scale() {
		return outcome{}, notRunForm("a member with the DECIMAL %s in a place of %s", *o.v.Decimal, t)
	}
	v, ok := decimalValue(ratOf(*o.v.Decimal), t.Scale())
	if !ok {
		return outcome{}, notRunForm("a member with the DECIMAL %s in a place of %s", *o.v.Decimal, t)
	}
	o.v = v
	return o, nil
}

// commonType returns the type of the members es of CASE or COALESCE: the
// type of each member that is not a literal. A literal takes it.
func (ev *evaluator) commonType(es []syntax.Expr) (types.Type, error) {
	te := *ev
	te.ids, te.typing = anyVolatile{}, true
	_, t, err := te.alike(es, types.Type{})
	return t, err
}

// arrayLit returns the value of ARRAY[...], whose elements take the type of
// the elements of want, of an Array.
func (ev *evaluator) arrayLit(e *syntax.ArrayLit, want types.Type) (outcome, error) {
	var elem types.Type
	if want.Kind() == types.Array {
		elem = want.Elem()
	}
	args, t, err := ev.alike(e.Elems, elem)
	if err != nil {
		return outcome{}, err
	}
	at, err := types.ArrayOf(t)
	if err != nil {
		return outcome{}, notRunForm("an Array of %s: %v", t, err)
	}
	out := outcome{t: at, ok: true}
	elems := make([]Value, len(args))
	for i, a := range args {
		out.fails |= a.fails
		out.ok = out.ok && a.ok
		if a.ok && a.v.isNull() {
			return outcome{}, notRunForm("NULL in an Array")
		}
		elems[i] = a.v
	}
	if out.ok {
		out.v = ArrayValue(elems...)
	}
	return out, nil
}

// mapLit returns the outcome of MAP[k => v, ...]: a Map with the entries
// in the order of their keys. want, when it is a Map, gives the types of the
// keys and of the values to their literals.
func (ev *evaluator) mapLit(e *syntax.MapLit, want types.Type) (outcome, error) {
	if len(e.Keys) == 0 {
		return outcome{}, notRunForm("an empty MAP[]")
	}
	var kw, vw types.Type
	if want.Kind() == types.Map {
		kw, vw = want.Key(), want.Value()
	}
	keys, kt, err := ev.alike(e.Keys, kw)
	if err != nil {
		return outcome{}, err
	}
	values, vt, err := ev.alike(e.Values, vw)
	if err != nil {
		return outcome{}, err
	}
	mt, err := types.MapOf(kt, vt)
	if err != nil {
		return outcome{}, notRunForm("a Map of %s and %s: %v", kt, vt, err)
	}
	out := outcome{t: mt, ok: true}
	entries := make([]MapEntry, len(keys))
	for i := range keys {
		out.fails |= keys[i].fails | values[i].fails
		out.ok = out.ok && keys[i].ok && values[i].ok
		if keys[i].ok && keys[i].v.isNull() {
			return outcome{}, notRunForm("a NULL key in a Map")
		}
		entries[i] = MapEntry{Key: keys[i].v, Value: values[i].v}
	}
	if !out.ok {
		return out, nil
	}
	var cerr error
	slices.SortStableFunc(entries, func(a, b MapEntry) int {
		c, err := compareValues(a.Key, b.Key)
		cerr = cmp.Or(cerr, err)
		return c
	})
	if cerr != nil {
		return outcome{}, notRunForm("the keys of a Map: %v", cerr)
	}
	for i := 1; i < len(entries); i++ {
		if c, _ := compareValues(entries[i-1].Key, entries[i].Key); c == 0 {
			return outcome{}, notRunForm("a Map with a key two times")
		}
	}
	out.v = MapValue(entries...)
	return out, nil
}

// orNull returns the type of a value of the type t that can be NULL:
// Nullable(t), or t when Nullable does not take t.
func orNull(t types.Type) types.Type {
	if t.Kind() == 0 {
		return t
	}
	n, err := types.NullableOf(t.NonNull())
	if err != nil {
		return t
	}
	return n
}

// field returns the outcome of the field name of the Struct of the outcome
// o: NULL of the type of the field when the Struct is NULL.
func field(o outcome, name string) (outcome, error) {
	if o.t.Kind() != types.Struct {
		return outcome{}, notRunForm("the field %s of %s", name, o.t)
	}
	fields := o.t.Fields()
	i := -1
	for k, f := range fields {
		if f.Name == name {
			i = k
		}
	}
	if i < 0 {
		return outcome{}, notRunForm("the field %s of %s", name, o.t)
	}
	ft := fields[i].Type
	if o.t.Nullable() {
		ft = orNull(ft)
	}
	if !o.ok {
		return withType(o, ft), nil
	}
	if o.v.isNull() {
		return o.then(give(NullValue(), ft)), nil
	}
	return o.then(give((*o.v.Struct)[i], ft)), nil
}

// projectFromRef evaluates ref.(items...) where ref names either a LINK path
// or a Struct column/field in ev.frame.
func (ev *evaluator) projectFromRef(ref *syntax.ColumnRef, items []*syntax.ProjectItem) (outcome, error) {
	r, _, lnk, names, err := ev.frame.lookup(ref)
	if err != nil {
		return outcome{}, err
	}
	if lnk == nil {
		o, err := ev.column(ref)
		if err != nil {
			return outcome{}, err
		}
		return projectStruct(o, items)
	}
	if ev.queries == nil {
		return outcome{}, notRunForm("a projection path outside a statement on a state")
	}
	return ev.projectLinkPath(r, lnk, names, items)
}

// projectLinkPath follows lnk and any intermediate path steps in names from r,
// then evaluates the multi-field projection items on the resulting target row
// or Struct field.
func (ev *evaluator) projectLinkPath(r *rowScope, lnk *catalog.Link, names []string, items []*syntax.ProjectItem) (outcome, error) {
	nullable := false
	cur := r
	var o outcome
	for k, name := range names {
		if lnk == nil {
			var err error
			if o, err = field(o, name); err != nil {
				return outcome{}, err
			}
			continue
		}
		vals, anyNull, linkNull, err := ev.linkValues(cur, lnk)
		if err != nil {
			return outcome{}, err
		}
		nullable = nullable || linkNull
		target, err := ev.queries.table(strings.TrimPrefix(lnk.TargetName, catalog.PublicName+"."))
		if err != nil {
			return outcome{}, err
		}
		if nextLnk, isNextLink := target.t.LinkByName(name); isNextLink {
			if anyNull {
				st, err := ev.projectLinkPathType(target.t, &nextLnk, names[k+1:], items, true)
				if err != nil {
					return outcome{}, err
				}
				return give(NullValue(), st), nil
			}
			tn, _ := rowTenant(cur.t, cur.row)
			key, err := refKey(target.t, tn, vals)
			if err != nil {
				return outcome{}, err
			}
			row, found := target.rowOf(key)
			if !found {
				st, err := ev.projectLinkPathType(target.t, &nextLnk, names[k+1:], items, nullable)
				if err != nil {
					return outcome{}, err
				}
				return missingTarget(lnk, st), nil
			}
			cur = &rowScope{t: target.t, row: row}
			nl := nextLnk
			lnk = &nl
			continue
		}
		at, ok := target.t.ColumnIndexByName(name)
		if !ok {
			return outcome{}, notRunForm("the path to %s, which is no column of the table %s", name, lnk.TargetName)
		}
		t := target.t.Columns[at].Type.ValueType()
		if nullable {
			t = orNull(t)
		}
		if anyNull {
			o = give(NullValue(), t)
			lnk = nil
			continue
		}
		tn, _ := rowTenant(cur.t, cur.row)
		key, err := refKey(target.t, tn, vals)
		if err != nil {
			return outcome{}, err
		}
		row, found := target.rowOf(key)
		if !found {
			o = missingTarget(lnk, t)
			lnk = nil
			continue
		}
		cur = &rowScope{t: target.t, row: row}
		o = give(cur.value(at, ev.everyTenant), t)
		lnk = nil
	}
	if lnk == nil {
		return projectStruct(o, items)
	}
	return ev.projectLink(cur, lnk, items, nullable)
}

// missingTarget returns the outcome of a path of type t over the link lnk
// whose row names no row of the target: NULL for a link without ENFORCED,
// whose path reads the row only when it exists, and the failure of a
// reference for LINK ... ENFORCED, whose committed rows always name a row.
func missingTarget(lnk *catalog.Link, t types.Type) outcome {
	if !lnk.Enforced {
		return give(NullValue(), orNull(t))
	}
	return fail(t, failReference)
}

// linkValues extracts the constituent column values of lnk from cur, reporting
// whether any value is NULL, and whether any constituent column type is
// Nullable or lnk is a link without ENFORCED, whose path gives NULL for a
// row that it names and that does not exist.
func (ev *evaluator) linkValues(cur *rowScope, lnk *catalog.Link) (vals []Value, anyNull, nullable bool, err error) {
	vals = make([]Value, len(lnk.Columns))
	for i, colID := range lnk.Columns {
		colIdx, ok := cur.t.ColumnIndex(colID)
		if !ok {
			return nil, false, false, notRunForm("link %s column %d not found", lnk.Name, colID)
		}
		col := cur.t.Columns[colIdx]
		nullable = nullable || col.Type.Nullable() || !lnk.Enforced
		vals[i] = cur.value(colIdx, ev.everyTenant)
		if vals[i].isNull() {
			anyNull = true
		}
	}
	return vals, anyNull, nullable, nil
}

// projectLink evaluates items on the target row named by lnk on cur.
func (ev *evaluator) projectLink(cur *rowScope, lnk *catalog.Link, items []*syntax.ProjectItem, nullable bool) (outcome, error) {
	vals, anyNull, linkNull, err := ev.linkValues(cur, lnk)
	if err != nil {
		return outcome{}, err
	}
	nullable = nullable || linkNull
	target, err := ev.queries.table(strings.TrimPrefix(lnk.TargetName, catalog.PublicName+"."))
	if err != nil {
		return outcome{}, err
	}
	if anyNull {
		st, err := ev.projectTableItemsType(target.t, items)
		if err != nil {
			return outcome{}, err
		}
		return give(NullValue(), orNull(st)), nil
	}
	tn, _ := rowTenant(cur.t, cur.row)
	key, err := refKey(target.t, tn, vals)
	if err != nil {
		return outcome{}, err
	}
	row, found := target.rowOf(key)
	if !found {
		st, err := ev.projectTableItemsType(target.t, items)
		if err != nil {
			return outcome{}, err
		}
		if nullable {
			st = orNull(st)
		}
		return missingTarget(lnk, st), nil
	}
	nextScope := rowScope{t: target.t, row: row}
	cev := *ev
	cev.frame = &frame{items: []rowScope{nextScope}}
	fields := make([]types.Field, len(items))
	fvals := make([]Value, len(items))
	allOK := true
	var fails failures
	for i, item := range items {
		name := projectItemName(item)
		ref := &syntax.ColumnRef{Parts: item.Parts}
		var fo outcome
		if len(item.Items) == 0 {
			fo, err = cev.column(ref)
		} else {
			fo, err = cev.projectFromRef(ref, item.Items)
		}
		if err != nil {
			return outcome{}, err
		}
		fails |= fo.fails
		allOK = allOK && fo.ok
		fields[i] = types.Field{Name: name, Type: fo.t}
		fvals[i] = fo.v
	}
	st, err := types.StructOf(fields)
	if err != nil {
		return outcome{}, notRunForm("projection struct: %v", err)
	}
	if nullable {
		st = orNull(st)
	}
	if !allOK {
		return fail(st, fails), nil
	}
	return outcome{v: StructValue(fvals...), t: st, ok: true, fails: fails}, nil
}

// projectLinkPathType resolves the output Struct type of a link projection path
// when an earlier hop is NULL or missing.
func (ev *evaluator) projectLinkPathType(src *catalog.Table, lnk *catalog.Link, names []string, items []*syntax.ProjectItem, nullable bool) (types.Type, error) {
	cur := src
	curLink := lnk
	var t types.Type
	for _, name := range names {
		if curLink == nil {
			if t.Kind() != types.Struct {
				return types.Type{}, notRunForm("field %s on non-Struct %s", name, t)
			}
			idx := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.Name == name })
			if idx < 0 {
				return types.Type{}, notRunForm("Struct %s has no field %s", t, name)
			}
			t = t.Fields()[idx].Type.ValueType()
			if nullable {
				t = orNull(t)
			}
			continue
		}
		for _, colID := range curLink.Columns {
			if colIdx, ok := cur.ColumnIndex(colID); ok && cur.Columns[colIdx].Type.Nullable() {
				nullable = true
			}
		}
		target, err := ev.queries.table(strings.TrimPrefix(curLink.TargetName, catalog.PublicName+"."))
		if err != nil {
			return types.Type{}, err
		}
		if nextLnk, ok := target.t.LinkByName(name); ok {
			cur = target.t
			nl := nextLnk
			curLink = &nl
			continue
		}
		at, ok := target.t.ColumnIndexByName(name)
		if !ok {
			return types.Type{}, notRunForm("the path to %s, which is no column of the table %s", name, curLink.TargetName)
		}
		t = target.t.Columns[at].Type.ValueType()
		if nullable {
			t = orNull(t)
		}
		curLink = nil
	}
	if curLink == nil {
		st, err := projectStructType(t, items)
		if err != nil {
			return types.Type{}, err
		}
		if nullable || t.Nullable() {
			st = orNull(st)
		}
		return st, nil
	}
	for _, colID := range curLink.Columns {
		if colIdx, ok := cur.ColumnIndex(colID); ok && cur.Columns[colIdx].Type.Nullable() {
			nullable = true
		}
	}
	target, err := ev.queries.table(strings.TrimPrefix(curLink.TargetName, catalog.PublicName+"."))
	if err != nil {
		return types.Type{}, err
	}
	st, err := ev.projectTableItemsType(target.t, items)
	if err != nil {
		return types.Type{}, err
	}
	if nullable {
		st = orNull(st)
	}
	return st, nil
}

// projectTableItemsType resolves the non-Nullable Struct type of items
// projected from table t.
func (ev *evaluator) projectTableItemsType(t *catalog.Table, items []*syntax.ProjectItem) (types.Type, error) {
	fields := make([]types.Field, len(items))
	for i, item := range items {
		name := projectItemName(item)
		parts := make([]string, len(item.Parts))
		for k, p := range item.Parts {
			parts[k] = p.Name
		}
		var ft types.Type
		var err error
		if lnk, ok := t.LinkByName(parts[0]); ok {
			if len(item.Items) == 0 {
				ft, err = ev.resolvePathType(t, &lnk, parts[1:], false)
			} else {
				ft, err = ev.projectLinkPathType(t, &lnk, parts[1:], item.Items, false)
			}
		} else if at, ok := t.ColumnIndexByName(parts[0]); ok {
			ft = t.Columns[at].Type.ValueType()
			for _, fn := range parts[1:] {
				if ft.Kind() != types.Struct {
					return types.Type{}, notRunForm("field %s on non-Struct %s", fn, ft)
				}
				idx := slices.IndexFunc(ft.Fields(), func(f types.Field) bool { return f.Name == fn })
				if idx < 0 {
					return types.Type{}, notRunForm("Struct %s has no field %s", ft, fn)
				}
				null := ft.Nullable()
				ft = ft.Fields()[idx].Type.ValueType()
				if null {
					ft = orNull(ft)
				}
			}
			if len(item.Items) > 0 {
				null := ft.Nullable()
				ft, err = projectStructType(ft, item.Items)
				if err == nil && null {
					ft = orNull(ft)
				}
			}
		} else {
			return types.Type{}, notRunForm("the table %d has no column or link %s", t.ID, parts[0])
		}
		if err != nil {
			return types.Type{}, err
		}
		fields[i] = types.Field{Name: name, Type: ft}
	}
	return types.StructOf(fields)
}

// projectStruct evaluates o.(items...) on a Struct (or Nullable(Struct)) value.
func projectStruct(o outcome, items []*syntax.ProjectItem) (outcome, error) {
	if o.t.Kind() != types.Struct {
		return outcome{}, notRunForm("projection on %s", o.t)
	}
	st, err := projectStructType(o.t, items)
	if err != nil {
		return outcome{}, err
	}
	if o.t.Nullable() {
		st = orNull(st)
	}
	if !o.ok {
		return fail(st, o.fails), nil
	}
	if o.v.isNull() {
		return o.then(give(NullValue(), st)), nil
	}
	nonNull := outcome{v: o.v, t: o.t.NonNull(), ok: true}
	vals := make([]Value, len(items))
	allOK := true
	fails := o.fails
	for i, item := range items {
		cur := nonNull
		for _, p := range item.Parts {
			cur, err = field(cur, p.Name)
			if err != nil {
				return outcome{}, err
			}
		}
		if len(item.Items) > 0 {
			cur, err = projectStruct(cur, item.Items)
			if err != nil {
				return outcome{}, err
			}
		}
		fails |= cur.fails
		allOK = allOK && cur.ok
		vals[i] = cur.v
	}
	if !allOK {
		return fail(st, fails), nil
	}
	return outcome{v: StructValue(vals...), t: st, ok: true, fails: fails}, nil
}

// projectStructType resolves the non-Nullable Struct type of items projected
// from a Struct type st.
func projectStructType(st types.Type, items []*syntax.ProjectItem) (types.Type, error) {
	if st.Kind() != types.Struct {
		return types.Type{}, notRunForm("projection on %s", st)
	}
	fields := make([]types.Field, len(items))
	for i, item := range items {
		ft := st.NonNull()
		for _, p := range item.Parts {
			if ft.Kind() != types.Struct {
				return types.Type{}, notRunForm("field %s on non-Struct %s", p.Name, ft)
			}
			idx := slices.IndexFunc(ft.Fields(), func(f types.Field) bool { return f.Name == p.Name })
			if idx < 0 {
				return types.Type{}, notRunForm("Struct %s has no field %s", ft, p.Name)
			}
			null := ft.Nullable()
			ft = ft.Fields()[idx].Type.ValueType()
			if null {
				ft = orNull(ft)
			}
		}
		if len(item.Items) > 0 {
			null := ft.Nullable()
			var err error
			ft, err = projectStructType(ft, item.Items)
			if err != nil {
				return types.Type{}, err
			}
			if null {
				ft = orNull(ft)
			}
		}
		fields[i] = types.Field{Name: projectItemName(item), Type: ft}
	}
	return types.StructOf(fields)
}

func projectItemName(item *syntax.ProjectItem) string {
	if item.Alias != nil {
		return item.Alias.Name
	}
	return item.Parts[len(item.Parts)-1].Name
}

// index returns the outcome of x[y]: the element y of an Array, from 1, or
// the value of the key y of a Map. A NULL Array or Map, a NULL element
// number or key, and a key that the Map does not have give NULL. An element
// number outside the Array is an error.
func index(x, y outcome) (outcome, error) {
	//exhaustive:ignore
	switch x.t.Kind() {
	case types.Array:
		if y.t.Kind() != types.Int64 && y.t.Kind() != 0 {
			return outcome{}, notRunForm("an element %s of an Array", y.t)
		}
		et := orNull(x.t.Elem())
		if x.ok && x.v.isNull() {
			return x.then(y.then(give(NullValue(), et))), nil
		}
		return strict(et, NullValue(), []outcome{x, y}, func(vs []Value) outcome {
			elems, i := *vs[0].Array, *vs[1].Int64
			if i < 1 || i > int64(len(elems)) {
				return fail(et, failRange)
			}
			return give(elems[i-1], et)
		}), nil
	case types.Map:
		vt := orNull(x.t.Value())
		if x.ok && x.v.isNull() {
			return x.then(y.then(give(NullValue(), vt))), nil
		}
		var cerr error
		o := strict(vt, NullValue(), []outcome{x, y}, func(vs []Value) outcome {
			for _, en := range *vs[0].Map {
				c, err := compareValues(en.Key, vs[1])
				if err != nil {
					cerr = err
				}
				if c == 0 {
					return give(en.Value, vt)
				}
			}
			return give(NullValue(), vt)
		})
		return o, cerr
	}
	return outcome{}, notRunForm("a subscript of %s", x.t)
}

// sameValue reports whether a and b are the same value, as IS NOT DISTINCT
// FROM says: two NULLs are the same, and so are the NULLs in the fields of
// Structs and in Arrays and Maps.
func sameValue(a, b Value) bool {
	switch {
	case a.isNull() || b.isNull():
		return a.isNull() && b.isNull()
	case a.kind() != b.kind():
		return false
	}
	//exhaustive:ignore
	switch a.kind() {
	case types.JSON:
		return jsonvalue.Equal(*a.JSON, *b.JSON)
	case types.Array:
		return sameValues(*a.Array, *b.Array)
	case types.Struct:
		return sameValues(*a.Struct, *b.Struct)
	case types.Map:
		x, y := *a.Map, *b.Map
		if len(x) != len(y) {
			return false
		}
		for i := range x {
			if !sameValue(x[i].Key, y[i].Key) || !sameValue(x[i].Value, y[i].Value) {
				return false
			}
		}
		return true
	}
	c, err := compareValues(a, b)
	return err == nil && c == 0 && sameTenant(a, b)
}

func sameValues(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameValue(a[i], b[i]) {
			return false
		}
	}
	return true
}

// likeMatch reports whether the pattern matches the whole of s: '%' matches
// any run of code points, '_' one code point, and the escape, when it is not
// "", makes the '%', the '_', or the escape after it match itself. ok is
// false when the escape is not one code point, or when it comes before
// another code point or at the end of the pattern.
func likeMatch(s, pattern, escape string) (match, ok bool) {
	var esc rune = -1
	if escape != "" {
		rs := []rune(escape)
		if len(rs) != 1 {
			return false, false
		}
		esc = rs[0]
	}
	// The pattern as tokens: a code point that matches itself, or -1 for '%'
	// and -2 for '_'.
	var toks []rune
	pr := []rune(pattern)
	for i := 0; i < len(pr); i++ {
		switch c := pr[i]; c {
		case esc:
			if i+1 == len(pr) || pr[i+1] != '%' && pr[i+1] != '_' && pr[i+1] != esc {
				return false, false
			}
			i++
			toks = append(toks, pr[i])
		case '%':
			toks = append(toks, -1)
		case '_':
			toks = append(toks, -2)
		default:
			toks = append(toks, c)
		}
	}
	text := []rune(s)
	// at[j] says that the tokens so far match the first j code points.
	at := make([]bool, len(text)+1)
	at[0] = true
	for _, tok := range toks {
		next := make([]bool, len(text)+1)
		for j := range at {
			switch {
			case tok == -1:
				next[j] = at[j] || j > 0 && next[j-1]
			case j == 0:
			case tok == -2 || text[j-1] == tok:
				next[j] = at[j-1]
			}
		}
		at = next
	}
	return at[len(text)], true
}
