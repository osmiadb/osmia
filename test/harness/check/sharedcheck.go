package check

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

// ErrSharedOrderCycle reports that cross-shard SHARED linearization edges form
// a cycle with per-shard commit order or Meta catalog epoch boundaries.
var ErrSharedOrderCycle = sharedcheck.ErrSharedOrderCycle

type sharedSnap = checkcore.SharedSnap
type objectScope = sharedcheck.ObjectScope
type tableScope = sharedcheck.TableScope

func stmtReadTables(s syntax.Statement, add func(string)) bool {
	return sharedcheck.StmtReadTables(s, add)
}

func tableScopes(stmts [][]syntax.Statement) map[string]tableScope {
	return sharedcheck.TableScopes(stmts)
}

func staticRefusal(req *history.Request, stmts []syntax.Statement, scopes map[string]tableScope) (why, inv string) {
	return sharedcheck.StaticRefusal(req, stmts, scopes)
}

func writtenTable(s syntax.Statement) (name string, rows bool) {
	return sharedcheck.WrittenTable(s)
}
