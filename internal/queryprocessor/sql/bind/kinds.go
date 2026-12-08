package bind

import (
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// sqlType returns the type of the list of the types that has the kind k, or
// the zero sqltypes.Type for the zero Kind, the type of NULL alone. The lists
// of the functions and of the operators give the types of their arguments and
// of their results as types of that list.
func sqlType(k types.Kind) sqltypes.Type {
	switch k {
	case types.Bool:
		return sqltypes.Bool
	case types.Int64:
		return sqltypes.Int64
	case types.Uint64:
		return sqltypes.Uint64
	case types.Decimal:
		return sqltypes.Decimal
	case types.Float64:
		return sqltypes.Float64
	case types.String:
		return sqltypes.String
	case types.Bytes:
		return sqltypes.Bytes
	case types.UUID:
		return sqltypes.Uuid
	case types.Timestamp:
		return sqltypes.Timestamp
	case types.Date:
		return sqltypes.Date
	case types.Interval:
		return sqltypes.Interval
	case types.JSON:
		return sqltypes.Json
	case types.Array:
		return sqltypes.Array
	case types.Struct:
		return sqltypes.Struct
	case types.Map:
		return sqltypes.Map
	case types.Ref:
		return sqltypes.Ref
	case types.Nominal:
		return sqltypes.Type{}
	}
	return sqltypes.Type{}
}

// kinds holds the kind of each type of the list of the types, as sqlType
// gives it.
var kinds = func() map[sqltypes.Type]types.Kind {
	m := make(map[sqltypes.Type]types.Kind)
	for k := types.Int64; k.Valid(); k++ {
		if st := sqlType(k); st != (sqltypes.Type{}) {
			m[st] = k
		}
	}
	return m
}()

// kindOf returns the kind of the type t of the list of the types.
func kindOf(t sqltypes.Type) types.Kind { return kinds[t] }

// typeOf returns the type t of the list of the types, which has no
// arguments, as a types.Type: TIMESTAMP without a time zone. A type of the
// list with arguments, such as DECIMAL, stands for every type of its kind,
// so the lists give such a result by a rule, and not by the type.
func typeOf(t sqltypes.Type) types.Type { return types.Of(kindOf(t)) }

// ListColumns returns the columns cols of a view or of the rows of a
// statement of the list of the system views, with their types. The list
// gives only types that the DB has, so a column whose type the DB does not
// have is a defect of the list, and ListColumns panics on it.
func ListColumns(cols []systemviews.Column) []Column {
	out := make([]Column, len(cols))
	for i, c := range cols {
		t, err := listColumnType(c)
		if err != nil {
			panic("bind: the list of the system views gives the column " + c.Name() + " the type " + c.TypeName() + ", which the DB does not have: " + err.Error())
		}
		out[i] = Column{Name: c.Name(), Type: t}
	}
	return out
}

// listColumnType returns the type of the column c of the list of the system
// views.
func listColumnType(c systemviews.Column) (types.Type, error) {
	var t types.Type
	if c.Type() == sqltypes.Array {
		var err error
		if t, err = types.ArrayOf(typeOf(c.Element())); err != nil {
			return types.Type{}, err
		}
	} else {
		t = typeOf(c.Type())
	}
	if c.Nullable() {
		return types.NullableOf(t)
	}
	return t, nil
}
