package bind

import (
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ListColumns returns the columns cols of a view or of the rows of a
// statement of the list of the system views, with their types. The list
// gives only types that the DB has, so a column whose type the DB does not
// have is a defect of the list, and ListColumns panics on it.
func ListColumns(cols []systemviews.Column) []Column {
	out := make([]Column, len(cols))
	for i, c := range cols {
		t, err := listColumnType(c)
		if err != nil {
			panic("bind: the list of the system views gives the column " + c.Name() + " the type " + c.TypeName() + ", which the DB does not have: " + err.Error()) // unreachable: generated system view definitions contain only valid types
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
		if t, err = types.ArrayOf(typerule.TypeOf(c.Element())); err != nil {
			return types.Type{}, err
		}
	} else {
		t = typerule.TypeOf(c.Type())
	}
	if c.Nullable() {
		return types.NullableOf(t)
	}
	return t, nil
}
