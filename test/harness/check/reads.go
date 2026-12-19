package check

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type readSpec = checkcore.ReadSpec

// SortColumn is a column of ORDER BY: the name of a column of the result,
// its column/path expression, whether it sorts in the descending order, and
// whether NULL comes first.
type SortColumn = checkcore.SortColumn

type source = checkcore.Source

func readOf(q *syntax.Query) (readSpec, error) {
	return checkcore.ReadOf(q)
}

func runRead(spec readSpec, m *txModel, src source, tn string, params []history.Value) (*sqlmodel.Result, error) {
	return spec.Run(txModelView{m: m}, src, tn, params)
}

func fromName(ref syntax.TableRef) (name, as string, err error) {
	return checkcore.FromName(ref)
}

func exprQueries(e syntax.Expr, fn func(*syntax.Query) error) error {
	return checkcore.ExprQueries(e, fn)
}
