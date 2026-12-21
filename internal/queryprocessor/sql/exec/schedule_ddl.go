package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// createSchedule runs the plan p of a CREATE SCHEDULE. The Schedule gets an
// object ID that the instance never gave, which is not a read of the
// transaction.
func (d ddlExecutor) createSchedule(p *plan.CreateSchedule) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, ddl.CreateSchedule(d.tx, p.Namespace, p.Name, p.Full, def)
}
