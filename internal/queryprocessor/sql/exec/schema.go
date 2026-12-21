package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// createSchema runs the plan p of a CREATE SCHEMA. The namespace gets an
// object ID that the instance never gave, as a table does in createTable.
func (d ddlExecutor) createSchema(p *plan.CreateSchema) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	return Result{}, ddl.CreateNamespace(d.tx, p.Name, &catalog.Namespace{ID: id})
}

// createType runs the plan p of a CREATE TYPE. The nominal type gets an object
// ID that the instance never gave, as a namespace or table does.
func (d ddlExecutor) createType(p *plan.CreateType) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	nt := p.Def.Clone()
	nt.ID = id
	return Result{}, ddl.CreateType(d.tx, p.Namespace, p.Name, p.Full, nt)
}
