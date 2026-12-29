package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Constant returns the value of the constant expression e, and its type, as
// a statement reads e where its place expects no type. So 1 is an INT64,
// 1.5 a DECIMAL(2, 1), and '2026-01-15' a STRING. A constant is one of
// these:
//
//   - NULL, TRUE, FALSE, a number or interval literal with or without a unary
//     '-', a string, a bytes literal, or a typed literal, such as DATE
//     '2026-01-15'.
//   - CAST(<constant> AS <type>), where the type is a scalar type of the DB,
//     such as UINT64 or DECIMAL(10, 2), and not a named type, an Array, a
//     Struct, a Map, or a Nullable.
//   - ARRAY[...], STRUCT(...), or MAP[...] of constants.
//
// Any other expression, such as a column, a parameter, a function, an
// operator, or a query, fails with INVALID_REQUEST, and the error gives the
// offset of the first part of e that is not a constant. A constant whose
// value the statement would refuse fails as the statement does.
func Constant(e syntax.Expr) (types.Value, types.Type, error) {
	if err := checkConstant(e, scalarCastOnly); err != nil {
		return types.Value{}, types.Type{}, err
	}
	b := newBinder(bindConfig{}, nil, 0)
	x, err := b.compile(e, &scope{})
	if err != nil {
		return types.Value{}, types.Type{}, err
	}
	v, err := x.Eval(nil, &Env{Work: unbounded{}})
	if err != nil {
		return types.Value{}, types.Type{}, err
	}
	return v, x.Type(), nil
}

// unbounded is the Work of the evaluation of a constant. The text of the
// constant bounds its work, so nothing stops it.
type unbounded struct{}

func (unbounded) Pass(int) error          { return nil }
func (unbounded) RecordComputedValue(int) {}

// constantCastRule selects which CAST targets checkConstant accepts.
type constantCastRule uint8

const (
	scalarCastOnly constantCastRule = iota
	anyCastTarget
)

// checkConstant returns the INVALID_REQUEST error of the first part of e
// that is not a constant, as Constant says (when casts is scalarCastOnly) or
// allowing non-scalar CAST targets such as Nullable (when casts is
// anyCastTarget), or nil.
func checkConstant(e syntax.Expr, casts constantCastRule) error {
	switch e := e.(type) {
	case *syntax.Literal, *syntax.TypedLiteral:
		return nil
	case *syntax.Unary:
		if _, ok := typerule.NegativeNumber(e); ok {
			return nil
		}
		if _, ok := typerule.NegativeInterval(e); ok {
			return nil
		}
		return notConstant(e.At, dberr.Sprintf("an operator"), casts)
	case *syntax.Cast:
		if casts == scalarCastOnly && (e.Type.Kind < syntax.TypeBool || e.Type.Kind > syntax.TypeJSON) {
			return notConstant(e.Type.At, dberr.Sprintf("a CAST to a type that is not a scalar type of the DB"), casts)
		}
		return checkConstant(e.X, casts)
	case *syntax.ArrayLit:
		return checkConstants(e.Elems, casts)
	case *syntax.StructLit:
		for _, f := range e.Fields {
			if err := checkConstant(f.X, casts); err != nil {
				return err
			}
		}
		return nil
	case *syntax.MapLit:
		if err := checkConstants(e.Keys, casts); err != nil {
			return err
		}
		return checkConstants(e.Values, casts)
	case *syntax.ColumnRef:
		return notConstant(e.Pos(), dberr.Sprintf("a column"), casts)
	case *syntax.Param:
		return notConstant(e.At, dberr.Sprintf("a parameter"), casts)
	case *syntax.Call:
		return notConstant(e.Pos(), dberr.Sprintf("a function"), casts)
	case *syntax.Subquery, *syntax.Exists, *syntax.ArrayQuery:
		return notConstant(e.Pos(), dberr.Sprintf("a query"), casts)
	}
	return notConstant(e.Pos(), dberr.Sprintf("an operator"), casts)
}

func checkConstants(es []syntax.Expr, casts constantCastRule) error {
	for _, e := range es {
		if err := checkConstant(e, casts); err != nil {
			return err
		}
	}
	return nil
}

// notConstant returns the INVALID_REQUEST error of a part of an expression
// at the offset at that is not a constant. what says what the part is, and
// casts selects whether the hint restricts CAST targets to scalar types.
func notConstant(at int, what dberr.Msg, casts constantCastRule) error {
	castHint := dberr.ConstMsg("CAST of a constant to a scalar type")
	if casts == anyCastTarget {
		castHint = "CAST of a constant"
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the expression at the offset %d is %s, which is not a constant; a constant is NULL, a boolean, a number, an interval literal, a string, a bytes literal, a typed literal, %s, or ARRAY[...], STRUCT(...), or MAP[...] of constants", at, what, dberr.Const(castHint)))
}
