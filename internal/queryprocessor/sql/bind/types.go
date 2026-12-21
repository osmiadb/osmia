package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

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
	return typerule.BindType(st, func(st *syntax.Type) (types.Type, error) {
		if st.Name.Schema == nil {
			return types.Type{}, typerule.At(dberr.New(reasons.SqlSyntax, "expected a type, found a name that is not a type"), st.Pos())
		}
		if err := types.CheckName("schema", st.Name.Schema.Name); err != nil {
			return types.Type{}, err
		}
		if err := types.CheckName("type", st.Name.Name.Name); err != nil {
			return types.Type{}, err
		}
		return types.NominalOf(types.NominalTarget{Schema: st.Name.Schema.Name, Name: st.Name.Name.Name}, types.Type{}), nil
	})
}
