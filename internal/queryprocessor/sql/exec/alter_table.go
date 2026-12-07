package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// alterTable runs the plan p of an ALTER TABLE: it writes the definition of
// the table after the statement, and the definitions of the other tables
// that the statement changes, through access.AlterTable.
func (r *run) alterTable(p *plan.AlterTable) (Result, error) {
	return Result{}, access.AlterTable(r.tx, p.Old, p.Def, p.Full, p.Peers)
}
