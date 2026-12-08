package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// createSchema runs the plan p of a CREATE SCHEMA. The namespace gets an
// object ID that the instance never gave, as a table does in createTable.
func (r *run) createSchema(p *plan.CreateSchema) (Result, error) {
	id, err := r.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	return Result{}, access.CreateNamespace(r.tx, p.Name, &catalog.Namespace{ID: id})
}

// createType runs the plan p of a CREATE TYPE. The nominal type gets an object
// ID that the instance never gave, as a namespace or table does.
func (r *run) createType(p *plan.CreateType) (Result, error) {
	id, err := r.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	nt := p.Def.Clone()
	nt.ID = id
	return Result{}, access.CreateType(r.tx, p.Namespace, p.Name, p.Full, nt)
}
