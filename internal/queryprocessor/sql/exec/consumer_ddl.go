package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// createConsumer runs the plan p of a CREATE CONSUMER. The Consumer gets an
// object ID that the instance never gave, which is not a read of the
// transaction.
func (r *run) createConsumer(p *plan.CreateConsumer) (Result, error) {
	id, err := r.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, access.CreateConsumer(r.tx, p.Namespace, p.Schema, p.Name, def)
}
