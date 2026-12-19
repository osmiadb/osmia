package conformance

import (
	"math"
	"strings"
	"testing"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The test in this file checks the precedence of every pair of operators of
// the table of the precedence. For each two operators X and Y that share an
// operand, X before Y in the text, it writes one expression three times:
// without parentheses, with the parentheses of the grouping that the table
// gives, and with the parentheses of the other grouping. The three texts
// have one length: a space stands where another text has a parenthesis. So
// an error has the same offset in each.
//
// The expression without parentheses has the outcome of the grouping that
// the table gives: the same value, or the same error at the same offset.
// Two operators of one row that do not associate, and an operator that
// would have to take as its operand an operator of a lower row, give
// SQL_SYNTAX; the same text with parentheses does not.
//
// The operands are the columns of one row of a table. A model of the
// operators chooses them, so that the two groupings give different
// outcomes: then the outcome shows which grouping the server took. Two
// operators that take no common type of operand fail in both groupings with
// TYPE_MISMATCH, and two operators of one row whose grouping never changes
// the value, such as AND and AND, give one value in both. For those pairs,
// the test checks only that the expression without parentheses has the
// outcome of the grouping that the table gives.

// precShape is where an operator stands among its operands.
type precShape uint8

const (
	// shapePrefix is an operator before its operand: unary - and NOT.
	shapePrefix precShape = iota + 1
	// shapeInfix is an operator between two operands.
	shapeInfix
	// shapePostfix is an operator after its operand: [i], .field, ->,
	// ->>, IN with its list, and IS [NOT] NULL. The text of the operator
	// closes what it adds, so no operand of the pair follows it.
	shapePostfix
)

// precAssoc is the associativity of a row of the table.
type precAssoc uint8

const (
	assocLeft precAssoc = iota + 1
	assocRight
	assocNone
)

// mtype is a type of the model of the operators: a type of the list of the
// types of SQL, and for an Array, a Map, and a Struct, the type of their
// elements, of their values, or of their field. A type without parts has
// the zero part.
type mtype struct {
	kind, part sqltypes.Type
}

// The types of the model.
var (
	mInt     = mtype{kind: sqltypes.Int64}
	mBool    = mtype{kind: sqltypes.Bool}
	mStr     = mtype{kind: sqltypes.String}
	mArrInt  = mtype{kind: sqltypes.Array, part: sqltypes.Int64}
	mArrStr  = mtype{kind: sqltypes.Array, part: sqltypes.String}
	mArrBool = mtype{kind: sqltypes.Array, part: sqltypes.Bool}
	mMapInt  = mtype{kind: sqltypes.Map, part: sqltypes.Int64}
	mMapStr  = mtype{kind: sqltypes.Map, part: sqltypes.String}
	mMapBool = mtype{kind: sqltypes.Map, part: sqltypes.Bool}
	mRecInt  = mtype{kind: sqltypes.Struct, part: sqltypes.Int64}
	mRecStr  = mtype{kind: sqltypes.Struct, part: sqltypes.String}
	mRecBool = mtype{kind: sqltypes.Struct, part: sqltypes.Bool}
	mJSON    = mtype{kind: sqltypes.Json}
)

// ordered reports whether the values of t have an order.
func (t mtype) ordered() bool { return t.kind.Order() }

// mval is a value of the model: NULL, or a value of its type. An Array, a
// Map, and a Struct are the value of their column: the table has one
// column of each of their types.
type mval struct {
	t    mtype
	null bool
	i    int64
	b    bool
	s    string
}

// merr is an error of the model.
type merr uint8

const (
	noErr merr = iota
	typeErr
	rangeErr
	zeroErr
)

// mout is the outcome of an expression in the model: an error, or a value.
type mout struct {
	err merr
	v   mval
}

func mInt64(i int64) mout   { return mout{v: mval{t: mInt, i: i}} }
func mBoolean(b bool) mout  { return mout{v: mval{t: mBool, b: b}} }
func mString(s string) mout { return mout{v: mval{t: mStr, s: s}} }
func mNull(t mtype) mout    { return mout{v: mval{t: t, null: true}} }

// precColumn is a column of the table of the test, with its value.
type precColumn struct {
	name, sqlType, literal string
	v                      mval
}

// precColumns are the columns of the table of the test, in the order in
// which the model tries them as operands.
var precColumns = []precColumn{
	{"i1", "INT64", "1", mval{t: mInt, i: 1}},
	{"i2", "INT64", "2", mval{t: mInt, i: 2}},
	{"i3", "INT64", "3", mval{t: mInt, i: 3}},
	{"i0", "INT64", "0", mval{t: mInt}},
	{"i7", "INT64", "7", mval{t: mInt, i: 7}},
	{"imax", "INT64", "9223372036854775807", mval{t: mInt, i: math.MaxInt64}},
	{"imin", "INT64", "-9223372036854775808", mval{t: mInt, i: math.MinInt64}},
	{"inul", "Nullable(INT64)", "NULL", mval{t: mInt, null: true}},
	{"bt", "BOOL", "TRUE", mval{t: mBool, b: true}},
	{"bf", "BOOL", "FALSE", mval{t: mBool}},
	{"bnul", "Nullable(BOOL)", "NULL", mval{t: mBool, null: true}},
	{"sa", "STRING", "'a'", mval{t: mStr, s: "a"}},
	{"sb", "STRING", "'b'", mval{t: mStr, s: "b"}},
	{"sab", "STRING", "'ab'", mval{t: mStr, s: "ab"}},
	{"s0", "STRING", "''", mval{t: mStr}},
	{"spct", "STRING", "'%'", mval{t: mStr, s: "%"}},
	{"snul", "Nullable(STRING)", "NULL", mval{t: mStr, null: true}},
	{"arr", "Array(INT64)", "ARRAY[1, 2, 3]", mval{t: mArrInt}},
	{"sarr", "Array(STRING)", "ARRAY['x', 'y', 'z']", mval{t: mArrStr}},
	{"barr", "Array(BOOL)", "ARRAY[TRUE, FALSE, FALSE]", mval{t: mArrBool}},
	{"mp", "Map(STRING, INT64)", "MAP['a' => 1, 'b' => 2]", mval{t: mMapInt}},
	{"smp", "Map(STRING, STRING)", "MAP['a' => 'x', 'b' => 'y']", mval{t: mMapStr}},
	{"bmp", "Map(STRING, BOOL)", "MAP['a' => TRUE, 'b' => FALSE]", mval{t: mMapBool}},
	{"st", "Struct(f INT64)", "STRUCT(2 AS f)", mval{t: mRecInt}},
	{"sst", "Struct(f STRING)", "STRUCT('s' AS f)", mval{t: mRecStr}},
	{"bst", "Struct(f BOOL)", "STRUCT(FALSE AS f)", mval{t: mRecBool}},
	{"js", "JSON", `JSON '{"k":1}'`, mval{t: mJSON, s: `{"k":1}`}},
}

// precParts holds the value of the operators of the first row on the
// columns of the table: the third element of an Array, the value of the
// key 'b' of a Map, and the field f of a Struct.
var precParts = map[mtype]mout{
	mArrInt: mInt64(3), mArrStr: mString("z"), mArrBool: mBoolean(false),
	mMapInt: mInt64(2), mMapStr: mString("y"), mMapBool: mBoolean(false),
	mRecInt: mInt64(2), mRecStr: mString("s"), mRecBool: mBoolean(false),
}

// The type of the parts of each type of an Array, a Map, and a Struct.
var (
	precElems  = map[mtype]mtype{mArrInt: mInt, mArrStr: mStr, mArrBool: mBool}
	precValues = map[mtype]mtype{mMapInt: mInt, mMapStr: mStr, mMapBool: mBool}
	precFields = map[mtype]mtype{mRecInt: mInt, mRecStr: mStr, mRecBool: mBool}
)

// precColumnNamed returns the column with the name name.
func precColumnNamed(name string) precColumn {
	for _, c := range precColumns {
		if c.name == name {
			return c
		}
	}
	panic("no column " + name)
}

// precColumnOf returns the first column of the type t, or the first column
// when the table has none of that type.
func precColumnOf(t mtype) precColumn {
	for _, c := range precColumns {
		if c.v.t == t {
			return c
		}
	}
	return precColumns[0]
}

// precLow returns the column of the low end of BETWEEN after an operand of
// the type t: the least value of the type, or the first column of the type
// for a type without an order.
func precLow(t mtype) precColumn {
	first := func() precColumn { return precColumnOf(t) }
	if t == (mtype{}) {
		// An operand whose operator does not take its operands has no type.
		return first()
	}
	named := func(name string) func() precColumn { return func() precColumn { return precColumnNamed(name) } }
	return t.kind.Match(sqltypes.Cases[func() precColumn]{
		Bool:      named("bf"),
		Int64:     named("imin"),
		Uint64:    first,
		Decimal:   first,
		Float64:   first,
		String:    named("s0"),
		Bytes:     first,
		Uuid:      first,
		Timestamp: first,
		Date:      first,
		Interval:  first,
		Json:      first,
		Array:     first,
		Struct:    first,
		Map:       first,
	})()
}

// precOp is an operator of the table of the precedence, with its model.
type precOp struct {
	name  string
	level int
	assoc precAssoc
	shape precShape
	// text returns the text of the operator with the spaces around it,
	// and the columns of the operands that the text holds: the low end of
	// BETWEEN, the element of the list of IN, and the subscript of [i] and
	// [k]. left is the type of the operand on the left of the operator.
	text func(left mtype) (string, []precColumn)
	// check returns the type of the result for operands of the types ts,
	// in the order of the text, and false when the operator does not take
	// them.
	check func(ts []mtype) (mtype, bool)
	// eval evaluates the operator on the operands kids, which check took.
	eval func(kids []*mnode) mout
}

// mnode is an expression of the model: an operator and its operands, or a
// column.
type mnode struct {
	op   *precOp
	kids []*mnode
	col  precColumn
}

// typeOf returns the type of n, and false when an operator in n does not
// take the types of its operands.
func (n *mnode) typeOf() (mtype, bool) {
	if n.op == nil {
		return n.col.v.t, true
	}
	ts := make([]mtype, len(n.kids))
	for i, k := range n.kids {
		t, ok := k.typeOf()
		if !ok {
			return mtype{}, false
		}
		ts[i] = t
	}
	return n.op.check(ts)
}

// outcome returns the outcome of n. TYPE_MISMATCH comes before any value,
// as the server checks the types of the whole statement before it reads a
// row.
func (n *mnode) outcome() mout {
	if _, ok := n.typeOf(); !ok {
		return mout{err: typeErr}
	}
	return n.evalNode()
}

func (n *mnode) evalNode() mout {
	if n.op == nil {
		return mout{v: n.col.v}
	}
	return n.op.eval(n.kids)
}

// evalAll evaluates kids from the left, and returns their values, or the
// first error.
func evalAll(kids []*mnode) ([]mval, mout) {
	vs := make([]mval, len(kids))
	for i, k := range kids {
		o := k.evalNode()
		if o.err != noErr {
			return nil, o
		}
		vs[i] = o.v
	}
	return vs, mout{}
}

// sameTypes checks that the operands have one type, which has an order
// when ordered is true, and gives the type res.
func sameTypes(ordered bool, res mtype) func(ts []mtype) (mtype, bool) {
	return func(ts []mtype) (mtype, bool) {
		for _, t := range ts {
			if t != ts[0] || ordered && !t.ordered() {
				return mtype{}, false
			}
		}
		return res, true
	}
}

// only checks that the operands have the types want, and gives the type
// res.
func only(res mtype, want ...mtype) func(ts []mtype) (mtype, bool) {
	return func(ts []mtype) (mtype, bool) {
		for i, t := range ts {
			if t != want[i] {
				return mtype{}, false
			}
		}
		return res, true
	}
}

// mequal reports whether a and b, which are not NULL and have one type,
// are equal.
func mequal(a, b mval) bool { return a.i == b.i && a.b == b.b && a.s == b.s }

// mcompare compares a and b, which are not NULL and have one type with an
// order.
func mcompare(a, b mval) int {
	switch {
	case a.t == mStr:
		return strings.Compare(a.s, b.s)
	case a.t == mBool && a.b != b.b:
		if a.b {
			return 1
		}
		return -1
	case a.i < b.i:
		return -1
	case a.i > b.i:
		return 1
	}
	return 0
}

// strict returns the model of an operator whose value is NULL of the type
// res when an operand is NULL, and fn of the values otherwise.
func strict(res mtype, fn func(vs []mval) mout) func(kids []*mnode) mout {
	return func(kids []*mnode) mout {
		vs, o := evalAll(kids)
		if o.err != noErr {
			return o
		}
		for _, v := range vs {
			if v.null {
				return mNull(res)
			}
		}
		return fn(vs)
	}
}

// likeModel reports whether s matches the pattern p of LIKE without ESCAPE.
func likeModel(s, p string) bool {
	if p == "" {
		return s == ""
	}
	r, n := utf8.DecodeRuneInString(p)
	switch r {
	case '%':
		for i := 0; ; {
			if likeModel(s[i:], p[n:]) {
				return true
			}
			if i == len(s) {
				return false
			}
			_, w := utf8.DecodeRuneInString(s[i:])
			i += w
		}
	case '_':
		if s == "" {
			return false
		}
		_, w := utf8.DecodeRuneInString(s)
		return likeModel(s[w:], p[n:])
	}
	return strings.HasPrefix(s, p[:n]) && likeModel(s[n:], p[n:])
}

// precOps returns the operators of the table of the precedence, from the
// top row. An operator with NOT, such as NOT BETWEEN, is an operator of
// its own.
func precOps() []*precOp {
	fixed := func(s string, extra ...precColumn) func(mtype) (string, []precColumn) {
		return func(mtype) (string, []precColumn) { return s, extra }
	}
	withNot := func(not bool, name string) string {
		if not {
			return "NOT " + name
		}
		return name
	}
	arith := func(name string, level int, fn func(a, b int64) mout) *precOp {
		return &precOp{
			name: name, level: level, assoc: assocLeft, shape: shapeInfix,
			text:  fixed(" " + name + " "),
			check: only(mInt, mInt, mInt),
			eval:  strict(mInt, func(vs []mval) mout { return fn(vs[0].i, vs[1].i) }),
		}
	}
	add := func(a, b int64) mout {
		if b > 0 && a > math.MaxInt64-b || b < 0 && a < math.MinInt64-b {
			return mout{err: rangeErr}
		}
		return mInt64(a + b)
	}
	compare := func(name string, ordered bool, test func(c int) bool) *precOp {
		return &precOp{
			name: name, level: 7, assoc: assocNone, shape: shapeInfix,
			text:  fixed(" " + name + " "),
			check: sameTypes(ordered, mBool),
			eval: strict(mBool, func(vs []mval) mout {
				c := 1
				switch {
				case ordered:
					c = mcompare(vs[0], vs[1])
				case mequal(vs[0], vs[1]):
					c = 0
				}
				return mBoolean(test(c))
			}),
		}
	}
	between := func(not bool) *precOp {
		name := withNot(not, "BETWEEN")
		return &precOp{
			name: name, level: 6, assoc: assocNone, shape: shapeInfix,
			text: func(left mtype) (string, []precColumn) {
				low := precLow(left)
				return " " + name + " " + low.name + " AND ", []precColumn{low}
			},
			check: sameTypes(true, mBool),
			eval: strict(mBool, func(vs []mval) mout {
				return mBoolean(mcompare(vs[1], vs[0]) <= 0 && mcompare(vs[0], vs[2]) <= 0 != not)
			}),
		}
	}
	in := func(not bool) *precOp {
		name := withNot(not, "IN")
		return &precOp{
			name: name, level: 6, assoc: assocNone, shape: shapePostfix,
			text: func(left mtype) (string, []precColumn) {
				elem := precColumnOf(left)
				return " " + name + " (" + elem.name + ")", []precColumn{elem}
			},
			check: sameTypes(false, mBool),
			eval:  strict(mBool, func(vs []mval) mout { return mBoolean(mequal(vs[0], vs[1]) != not) }),
		}
	}
	like := func(not bool) *precOp {
		name := withNot(not, "LIKE")
		return &precOp{
			name: name, level: 6, assoc: assocNone, shape: shapeInfix,
			text:  fixed(" " + name + " "),
			check: only(mBool, mStr, mStr),
			eval:  strict(mBool, func(vs []mval) mout { return mBoolean(likeModel(vs[0].s, vs[1].s) != not) }),
		}
	}
	isNull := func(not bool) *precOp {
		name := "IS NULL"
		if not {
			name = "IS NOT NULL"
		}
		return &precOp{
			name: name, level: 8, assoc: assocNone, shape: shapePostfix,
			text:  fixed(" " + name),
			check: func([]mtype) (mtype, bool) { return mBool, true },
			eval: func(kids []*mnode) mout {
				vs, o := evalAll(kids)
				if o.err != noErr {
					return o
				}
				return mBoolean(vs[0].null != not)
			},
		}
	}
	distinct := func(not bool) *precOp {
		name := "IS DISTINCT FROM"
		if not {
			name = "IS NOT DISTINCT FROM"
		}
		return &precOp{
			name: name, level: 8, assoc: assocNone, shape: shapeInfix,
			text:  fixed(" " + name + " "),
			check: sameTypes(false, mBool),
			eval: func(kids []*mnode) mout {
				vs, o := evalAll(kids)
				if o.err != noErr {
					return o
				}
				same := vs[0].null && vs[1].null || !vs[0].null && !vs[1].null && mequal(vs[0], vs[1])
				return mBoolean(same == not)
			},
		}
	}
	logic := func(name string, level int, stop bool) *precOp {
		return &precOp{
			name: name, level: level, assoc: assocLeft, shape: shapeInfix,
			text:  fixed(" " + name + " "),
			check: only(mBool, mBool, mBool),
			eval: func(kids []*mnode) mout {
				unknown := false
				for _, k := range kids {
					o := k.evalNode()
					switch {
					case o.err != noErr:
						return o
					case o.v.null:
						unknown = true
					case o.v.b == stop:
						return o
					}
				}
				if unknown {
					return mNull(mBool)
				}
				return mBoolean(!stop)
			},
		}
	}
	// part returns an operator of the first row, which takes a part of a
	// value whose type parts has, with the subscript sub, or none for nil.
	part := func(name, text string, parts map[mtype]mtype, sub *precColumn) *precOp {
		var extra []precColumn
		if sub != nil {
			extra = append(extra, *sub)
		}
		return &precOp{
			name: name, level: 1, assoc: assocLeft, shape: shapePostfix,
			text: fixed(text, extra...),
			check: func(ts []mtype) (mtype, bool) {
				t, ok := parts[ts[0]]
				if sub != nil && ts[1] != sub.v.t {
					return mtype{}, false
				}
				return t, ok
			},
			eval: func(kids []*mnode) mout {
				vs, o := evalAll(kids)
				if o.err != noErr {
					return o
				}
				return precParts[vs[0].t]
			},
		}
	}
	i3, sb := precColumnNamed("i3"), precColumnNamed("sb")
	return []*precOp{
		part("[i]", "[i3]", precElems, &i3),
		part("[k]", "[sb]", precValues, &sb),
		part(".field", " .f", precFields, nil),
		{
			name: "->", level: 1, assoc: assocLeft, shape: shapePostfix,
			text:  fixed(" ->'k'"),
			check: only(mJSON, mJSON),
			eval: strict(mJSON, func(vs []mval) mout {
				if vs[0].s != `{"k":1}` {
					return mNull(mJSON)
				}
				return mout{v: mval{t: mJSON, s: "1"}}
			}),
		},
		{
			name: "->>", level: 1, assoc: assocLeft, shape: shapePostfix,
			text:  fixed(" ->>'k'"),
			check: only(mStr, mJSON),
			eval: strict(mStr, func(vs []mval) mout {
				if vs[0].s != `{"k":1}` {
					return mNull(mStr)
				}
				return mString("1")
			}),
		},
		{
			name: "unary -", level: 2, assoc: assocRight, shape: shapePrefix,
			text:  fixed("- "),
			check: only(mInt, mInt),
			eval: strict(mInt, func(vs []mval) mout {
				if vs[0].i == math.MinInt64 {
					return mout{err: rangeErr}
				}
				return mInt64(-vs[0].i)
			}),
		},
		arith("*", 3, func(a, b int64) mout {
			p := a * b
			if a != 0 && (p/a != b || a == -1 && b == math.MinInt64) {
				return mout{err: rangeErr}
			}
			return mInt64(p)
		}),
		arith("/", 3, func(a, b int64) mout {
			if b == 0 {
				return mout{err: zeroErr}
			}
			return mInt64(a / b)
		}),
		arith("%", 3, func(a, b int64) mout {
			if b == 0 {
				return mout{err: zeroErr}
			}
			return mInt64(a % b)
		}),
		arith("+", 4, add),
		arith("-", 4, func(a, b int64) mout {
			if b == math.MinInt64 {
				if a >= 0 {
					return mout{err: rangeErr}
				}
				return mInt64(a - b)
			}
			return add(a, -b)
		}),
		{
			name: "||", level: 5, assoc: assocLeft, shape: shapeInfix,
			text:  fixed(" || "),
			check: only(mStr, mStr, mStr),
			eval:  strict(mStr, func(vs []mval) mout { return mString(vs[0].s + vs[1].s) }),
		},
		between(false), between(true), in(false), in(true), like(false), like(true),
		compare("=", false, func(c int) bool { return c == 0 }),
		compare("!=", false, func(c int) bool { return c != 0 }),
		compare("<>", false, func(c int) bool { return c != 0 }),
		compare("<", true, func(c int) bool { return c < 0 }),
		compare("<=", true, func(c int) bool { return c <= 0 }),
		compare(">", true, func(c int) bool { return c > 0 }),
		compare(">=", true, func(c int) bool { return c >= 0 }),
		isNull(false), isNull(true), distinct(false), distinct(true),
		{
			name: "NOT", level: 9, assoc: assocRight, shape: shapePrefix,
			text:  fixed("NOT "),
			check: only(mBool, mBool),
			eval:  strict(mBool, func(vs []mval) mout { return mBoolean(!vs[0].b) }),
		},
		logic("AND", 10, false),
		logic("OR", 11, true),
	}
}

// precGrouping is a grouping of the two operators of a pair.
type precGrouping uint8

const (
	// groupLeft applies X first: the parentheses hold X and its operands.
	groupLeft precGrouping = iota + 1
	// groupRight applies Y first: the parentheses hold Y and its
	// operands.
	groupRight
	// groupNone is SQL_SYNTAX: the table gives no grouping.
	groupNone
)

// precPair is an expression with two operators X and Y, X first, that
// share an operand, and the operands that the model chose for it.
type precPair struct {
	x, y *precOp
	// left, middle, and right are the parts of the text. The left
	// grouping puts parentheses around left and middle, and the right
	// grouping around middle and right. trees holds the model of each
	// grouping that the text can have.
	left, middle, right string
	trees               map[precGrouping]*mnode
	want                precGrouping
	// apart is true when the model gives the two groupings different
	// outcomes. It is false for a pair with one grouping.
	apart bool
}

// name returns the name of the subtest of p.
func (p *precPair) name() string { return p.x.name + " then " + p.y.name }

// text returns the text of p with the parentheses of the grouping g, or
// with none for 0. A space stands for each parenthesis that it does not
// write.
func (p *precPair) text(g precGrouping) string {
	paren := func(on bool, c string) string {
		if on {
			return c
		}
		return " "
	}
	l, r := g == groupLeft, g == groupRight
	return paren(l, "(") + p.left + paren(r, "(") + p.middle + paren(l, ")") + p.right + paren(r, ")")
}

// other returns the grouping of p that the table does not give, or 0 when
// p has no other grouping.
func (p *precPair) other() precGrouping {
	for g := range p.trees {
		if g != p.want {
			return g
		}
	}
	return 0
}

// operandsOf returns how many columns the pair of x and y takes: the
// operand on the left of X, the operand that X and Y share, and the operand
// on the right of Y, as their shapes have them.
func operandsOf(x, y *precOp) int {
	n := 0
	if x.shape != shapePrefix {
		n++
	}
	if x.shape != shapePostfix {
		n++
	}
	if y.shape == shapeInfix {
		n++
	}
	return n
}

// buildPair returns the pair of x and y with the columns cs as its
// operands, in the order of operandsOf, or nil when x and y share no
// operand: a postfix operator before a prefix operator.
func buildPair(x, y *precOp, cs []precColumn) *precPair {
	if x.shape == shapePostfix && y.shape == shapePrefix {
		return nil
	}
	// The left grouping needs a Y that takes the result of X on its left,
	// and the right grouping an X that takes the result of Y on its right.
	hasLeft, hasRight := y.shape != shapePrefix, x.shape != shapePostfix
	p := &precPair{x: x, y: y, trees: map[precGrouping]*mnode{}, want: expectedGrouping(x, y, hasLeft, hasRight)}
	next := 0
	take := func() precColumn {
		c := cs[next]
		next++
		return c
	}
	var a, s, c precColumn
	if x.shape != shapePrefix {
		a = take()
	}
	if x.shape != shapePostfix {
		s = take()
	}
	if y.shape == shapeInfix {
		c = take()
	}
	leaf := func(c precColumn) *mnode { return &mnode{col: c} }
	// apply returns the node of op with the operand left on its left, the
	// operands of its text extra, and the operand right on its right, as
	// its shape has them.
	apply := func(op *precOp, extra []precColumn, left, right *mnode) *mnode {
		n := &mnode{op: op}
		if op.shape != shapePrefix {
			n.kids = append(n.kids, left)
		}
		for _, e := range extra {
			n.kids = append(n.kids, leaf(e))
		}
		if op.shape != shapePostfix {
			n.kids = append(n.kids, right)
		}
		return n
	}
	xText, xExtra := x.text(a.v.t)
	applyX := func(right *mnode) *mnode { return apply(x, xExtra, leaf(a), right) }
	// The operand on the left of Y is the result of X in the left
	// grouping, and the shared column in the right grouping. Its type, in
	// the grouping that the table gives, chooses the operands of the text
	// of Y.
	xFirst := applyX(leaf(s))
	yLeft := s.v.t
	if p.want == groupLeft || x.shape == shapePostfix {
		if t, ok := xFirst.typeOf(); ok {
			yLeft = t
		}
	}
	yText, yExtra := y.text(yLeft)
	applyY := func(left *mnode) *mnode { return apply(y, yExtra, left, leaf(c)) }
	if hasLeft {
		p.trees[groupLeft] = applyY(xFirst)
	}
	if hasRight {
		if y.shape == shapePrefix {
			p.trees[groupRight] = applyX(apply(y, yExtra, nil, leaf(s)))
		} else {
			p.trees[groupRight] = applyX(applyY(leaf(s)))
		}
	}
	right := yText
	if y.shape == shapeInfix {
		right += c.name
	}
	switch {
	case x.shape == shapePostfix:
		p.left, p.middle, p.right = a.name, xText, right
	case y.shape == shapePrefix:
		p.left, p.middle, p.right = a.name+xText, strings.TrimSpace(yText), " "+s.name
	default:
		p.left, p.middle, p.right = a.name+xText, s.name, right
	}
	return p
}

// expectedGrouping returns the grouping that the table gives to x before
// y, when the text can have the left grouping when hasLeft is true, and
// the right grouping when hasRight is true. The operator of the higher row
// applies first, and in one row, the associativity of the row decides. A
// grouping that the text cannot have gives SQL_SYNTAX: an operator that
// would take an operator of a lower row as its operand, such as NOT after
// =.
func expectedGrouping(x, y *precOp, hasLeft, hasRight bool) precGrouping {
	var g precGrouping
	switch {
	case x.level < y.level:
		g = groupLeft
	case x.level > y.level:
		g = groupRight
	case x.assoc == assocLeft:
		g = groupLeft
	case x.assoc == assocRight:
		g = groupRight
	default:
		return groupNone
	}
	if g == groupLeft && !hasLeft || g == groupRight && !hasRight {
		return groupNone
	}
	return g
}

// precPairs returns every pair of operators of the table that share an
// operand, with the operands that the model chose. It tries the types of
// the operands, and then the columns of those types, in the order of
// precColumns. It takes the first operands with which the grouping that
// the table gives has a value and the other grouping another outcome.
// Without such operands, it takes the first types with which only the
// other grouping takes its operands, then the first operands with which the
// grouping that the table gives has a value, and then the first operands.
func precPairs() []*precPair {
	var types []mtype
	byType := map[mtype][]precColumn{}
	for _, c := range precColumns {
		if byType[c.v.t] == nil {
			types = append(types, c.v.t)
		}
		byType[c.v.t] = append(byType[c.v.t], c)
	}
	ops := precOps()
	var pairs []*precPair
	for _, x := range ops {
		for _, y := range ops {
			n := operandsOf(x, y)
			if buildPair(x, y, precColumns[:n]) == nil {
				continue
			}
			var first, chosen, apart, valued *precPair
			forEachOf(n, types, func(ts []mtype) bool {
				firsts := make([]precColumn, n)
				for i, t := range ts {
					firsts[i] = byType[t][0]
				}
				p := buildPair(x, y, firsts)
				if first == nil {
					first = p
				}
				if p.want == groupNone {
					return false
				}
				other := p.other()
				if _, ok := p.trees[p.want].typeOf(); !ok {
					if other == 0 || apart != nil {
						return true
					}
					if _, ok := p.trees[other].typeOf(); ok {
						p.apart, apart = true, p
					}
					return true
				}
				columns := make([][]precColumn, n)
				for i, t := range ts {
					columns[i] = byType[t]
				}
				return forEachIn(columns, func(cs []precColumn) bool {
					p := buildPair(x, y, cs)
					want := p.trees[p.want].outcome()
					p.apart = other != 0 && p.trees[other].outcome() != want
					switch {
					case want.err == noErr && (p.apart || other == 0):
						chosen = p
						return false
					case p.apart && apart == nil:
						apart = p
					case want.err == noErr && valued == nil:
						valued = p
					}
					return true
				})
			})
			p := first
			for _, q := range []*precPair{chosen, apart, valued} {
				if q != nil {
					p = q
					break
				}
			}
			pairs = append(pairs, p)
		}
	}
	return pairs
}

// forEachOf calls fn with each list of n items of items, in order, until fn
// returns false. It returns false when fn did.
func forEachOf[T any](n int, items []T, fn func([]T) bool) bool {
	lists := make([][]T, n)
	for i := range lists {
		lists[i] = items
	}
	return forEachIn(lists, fn)
}

// forEachIn calls fn with each list that takes its item i from lists[i], in
// order, until fn returns false. It returns false when fn did.
func forEachIn[T any](lists [][]T, fn func([]T) bool) bool {
	cur := make([]T, len(lists))
	var walk func(i int) bool
	walk = func(i int) bool {
		if i == len(lists) {
			return fn(cur)
		}
		for _, item := range lists[i] {
			cur[i] = item
			if !walk(i + 1) {
				return false
			}
		}
		return true
	}
	return walk(0)
}

// precTable returns the statements that create the table of the test and
// its row.
func precTable() []*osmiav1.SqlStep {
	names := []string{"id"}
	cols := []string{"id INT64"}
	vals := []string{"1"}
	for _, c := range precColumns {
		names = append(names, c.name)
		cols = append(cols, c.name+" "+c.sqlType)
		vals = append(vals, c.literal)
	}
	return []*osmiav1.SqlStep{
		sqlStep("CREATE TABLE p (" + strings.Join(cols, ", ") + ", PRIMARY KEY (id))"),
		sqlStep("INSERT INTO p (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(vals, ", ") + ")"),
	}
}

// For each pair of operators of the table of the precedence, X before Y in
// the text, the expression without parentheses has the outcome of the
// grouping that the table gives, and the other grouping has another
// outcome. A pair that the table does not group fails with SQL_SYNTAX, and
// does not with parentheses. A postfix operator before a prefix operator
// shares no operand with it, so the test has no such pair. The test sends
// one batch to create its table, and runs each expression with Query.
func TestEachPairOfOperatorsFollowsThePrecedence(t *testing.T) {
	parallel(t)
	pairs := precPairs()
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("table setup runs once; the test evaluates every operator pair through Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			run := func(expr string) outcome {
				t.Helper()
				o, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT " + expr + " AS v FROM p"})
				return o
			}
			for _, p := range pairs {
				t.Run(p.name(), func(t *testing.T) {
					bare := p.text(0)
					if p.want == groupNone {
						if got := run(bare); got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
							t.Errorf("%q = %v, want SQL_SYNTAX", bare, got)
						}
						for _, g := range []precGrouping{groupLeft, groupRight} {
							if p.trees[g] == nil {
								continue
							}
							if got := run(p.text(g)); got.reason == "SQL_SYNTAX" {
								t.Errorf("%q = %v, want no SQL_SYNTAX", p.text(g), got)
							}
						}
						return
					}
					want := run(p.text(p.want))
					if want.reason == "SQL_SYNTAX" {
						t.Errorf("%q = %v, want no SQL_SYNTAX", p.text(p.want), want)
					}
					if got := run(bare); !got.equal(want) {
						t.Errorf("%q = %v, want %v as %q", bare, got, want, p.text(p.want))
					}
					if p.apart {
						if alt := run(p.text(p.other())); alt.equal(want) {
							t.Errorf("%q and %q both give %v; the operands do not tell the groupings apart", p.text(p.want), p.text(p.other()), want)
						}
					}
				})
			}
		},
	}, func(t *testing.T, admin *client) {
		steps := precTable()
		admin.execDDL(t, steps[0])
		admin.batch(t, steps[1:]...)
	})
}

// For each pair with two groupings, the model tells the groupings apart,
// or no operands can: the two operators take no common type of operand, so
// both groupings fail with TYPE_MISMATCH, or they are in one row and their
// grouping does not change the value, as for AND and AND.
func TestThePrecedenceModelTellsTheGroupingsApart(t *testing.T) {
	for _, p := range precPairs() {
		other := p.other()
		if p.want == groupNone || other == 0 {
			continue
		}
		want, alt := p.trees[p.want].outcome(), p.trees[other].outcome()
		switch {
		case p.apart && want == alt:
			t.Errorf("%s: %q has the outcome %+v in both groupings", p.name(), p.text(0), want)
		case !p.apart && want.err != typeErr && p.x.level != p.y.level:
			t.Errorf("%s: %q does not tell the groupings apart, and has the outcome %+v", p.name(), p.text(0), want)
		}
	}
}
