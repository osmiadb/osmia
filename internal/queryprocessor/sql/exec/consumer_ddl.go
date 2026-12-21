package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// createConsumer runs the plan p of a CREATE CONSUMER. The Consumer gets an
// object ID that the instance never gave, which is not a read of the
// transaction.
func (d ddlExecutor) createConsumer(p *plan.CreateConsumer) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, ddl.CreateConsumer(d.tx, p.Namespace, p.Schema, p.Name, def)
}
