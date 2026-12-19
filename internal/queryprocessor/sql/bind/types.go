package bind

import (
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// simpleKinds holds the kind of each type that has no argument.
var simpleKinds = map[syntax.TypeKind]types.Kind{
	syntax.TypeBool:      types.Bool,
	syntax.TypeInt64:     types.Int64,
	syntax.TypeUint64:    types.Uint64,
	syntax.TypeFloat64:   types.Float64,
	syntax.TypeString:    types.String,
	syntax.TypeBytes:     types.Bytes,
	syntax.TypeUUID:      types.UUID,
	syntax.TypeTimestamp: types.Timestamp,
	syntax.TypeDate:      types.Date,
	syntax.TypeInterval:  types.Interval,
	syntax.TypeJSON:      types.JSON,
}

// ParseType returns the type that text writes as a statement writes a type,
// such as the type of a column of a result. It fails as a statement with that
// type fails: with SQL_SYNTAX for a text that is not a type of the DB. A
// nominal type has its schema and name as written, and no base type: the text
// does not give it without a catalog.
func ParseType(text string) (types.Type, error) {
	st, err := syntax.ParseType(text)
	if err != nil {
		return types.Type{}, err.DBError()
	}
	return bindType(st, func(st *syntax.Type) (types.Type, error) {
		if st.Name.Schema == nil {
			return types.Type{}, at(dberr.New(reasons.SqlSyntax, "expected a type, found a name that is not a type"), st.Pos())
		}
		return types.NominalOf(types.NominalTarget{Schema: st.Name.Schema.Name, Name: st.Name.Name.Name}, types.Type{}), nil
	})
}

// namedType returns the nominal type that st writes.
type namedType func(st *syntax.Type) (types.Type, error)

// bindType returns the type that a statement writes as st, resolving nominal
// types with named. The functions of package types check the rules of the
// types. A type that the DB does not have fails with SQL_SYNTAX, whose
// sqlOffset is the offset of the type inside that breaks the rule, such as
// Nullable(INT64) in Array(Nullable(INT64)).
func bindType(st *syntax.Type, named namedType) (types.Type, error) {
	// The other kinds have no argument and no part: simpleKinds has them.
	switch st.Kind {
	case syntax.TypeNullable:
		inner, err := bindType(st.Elem, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckNullable(inner); err != nil {
			return types.Type{}, at(err, st.Elem.At)
		}
		return types.NullableOf(inner)
	case syntax.TypeArray:
		elem, err := bindType(st.Elem, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckElement(elem); err != nil {
			return types.Type{}, at(err, st.Elem.At)
		}
		return types.ArrayOf(elem)
	case syntax.TypeMap:
		key, err := bindType(st.Key, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckMapKey(key); err != nil {
			return types.Type{}, at(err, st.Key.At)
		}
		value, err := bindType(st.Elem, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckMapValue(value); err != nil {
			return types.Type{}, at(err, st.Elem.At)
		}
		return types.MapOf(key, value)
	case syntax.TypeStruct:
		fields := make([]types.Field, len(st.Fields))
		for i, f := range st.Fields {
			t, err := bindType(f.Type, named)
			if err != nil {
				return types.Type{}, err
			}
			fields[i] = types.Field{Name: f.Name.Name, Type: t}
		}
		return types.StructOf(fields)
	case syntax.TypeDecimal:
		p, s := typeArgument(st.Precision), typeArgument(st.Scale)
		if p < 1 || p > decimal.MaxDigits {
			return types.Type{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("DECIMAL(p, s) has a precision p outside 1 to %d", decimal.MaxDigits))
		}
		if s < 0 || s > p {
			return types.Type{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("DECIMAL(p, s) has a scale s outside 0 to p"))
		}
		return decimalTable()[p][s], nil
	case syntax.TypeNamed:
		return named(st)
	case syntax.TypeBool, syntax.TypeInt64, syntax.TypeUint64, syntax.TypeFloat64,
		syntax.TypeString, syntax.TypeBytes, syntax.TypeUUID, syntax.TypeTimestamp,
		syntax.TypeDate, syntax.TypeInterval, syntax.TypeJSON:
	}
	kind, ok := simpleKinds[st.Kind]
	if !ok {
		return types.Type{}, fmt.Errorf("the type at the offset %d has the kind %d, which bind does not know", st.At, st.Kind)
	}
	return types.Of(kind), nil
}

// typeArgument returns the integer that the literal l of an argument of
// DECIMAL writes. A number that does not fit an int is any number above the
// largest precision, which DecimalOf refuses in the same way.
func typeArgument(l *syntax.Literal) int {
	n, err := strconv.Atoi(l.Text)
	if err != nil {
		return decimal.MaxDigits + 1
	}
	return n
}

// at returns err with the offset pos of the statement in sqlOffset, when err
// is SQL_SYNTAX or TYPE_MISMATCH: the errors whose position a client can
// show.
func at(err error, pos int) error {
	var e *dberr.Error
	if errors.As(err, &e) && (e.Reason() == reasons.SqlSyntax || e.Reason() == reasons.TypeMismatch) {
		return e.With(dberr.FieldInt(reasons.MetadataSqlOffset, int64(pos)))
	}
	return err
}

var decimalTable = sync.OnceValue(func() [decimal.MaxDigits + 1][decimal.MaxDigits + 1]types.Type {
	var tbl [decimal.MaxDigits + 1][decimal.MaxDigits + 1]types.Type
	for p := 1; p <= decimal.MaxDigits; p++ {
		for s := 0; s <= p; s++ {
			t, err := types.DecimalOf(p, s)
			if err != nil {
				panic(err)
			}
			tbl[p][s] = t
		}
	}
	return tbl
})
