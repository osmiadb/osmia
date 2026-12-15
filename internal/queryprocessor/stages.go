package queryprocessor

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A statement passes through four stages: the parser turns the text into a
// syntax tree, bind turns the names into objects with the catalog of the
// transaction, the planner chooses the reads, and the executor runs the
// plan with the values of the parameters. Only the executor reads the
// values of the parameters, and only bind reads names.

// bindSource is what bind reads of the transaction in which a statement
// runs: the catalog from which the statement takes the names and the
// definitions that it only uses, the catalog at the snapshot without the
// writes of the transaction, the reads of the keys of the catalog for the
// statements that change the definitions, and the tenant.
type bindSource interface {
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	Catalog() catalog.Reader
	SnapshotCatalog() catalog.Reader
	Tenant() tenant.Key
}

// prepare binds the parsed statement in the catalog of tx using only static
// SQL and schema context, with pagination eligibility when paginated is true.
// It checks the named parameters params of the request against the
// parameters of the statement, and returns its plan and the values of its
// parameters by their ParamIDs, with the OPTIONAL items that params omit. A
// request that sends a part of the parameters that control one OPTIONAL
// item fails with INVALID_REQUEST before the statement runs. query is true
// when running via Query RPC, false for ExecuteTx and Transaction. readOnly
// is true for a request that commits nothing: Query, and a read-only
// transaction.
func prepare(tx bindSource, parsed *syntax.Parsed, params ParamMap, query, readOnly, paginated bool) (plan.Plan, *bind.ParamValues, error) {
	// The statements that change the definitions read the catalog through
	// the transaction, and those reads have no source.
	reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
	c := bind.Catalog{Uses: tx.Catalog(), Reads: reads, Snapshot: tx.SnapshotCatalog()}
	bound, err := bind.Bind(parsed, c, bind.Request{Tenant: tx.Tenant(), Query: query, ReadOnly: readOnly, Paginated: paginated})
	if err != nil {
		return nil, nil, err
	}
	values, err := namedParams(params, bound.Params)
	if err != nil {
		return nil, nil, err
	}
	omitted, err := bind.MaskOf(bound.Optionals, bound.Params, func(id int) bool { return params[bound.Params[id].Name].State == bind.ParamOmitted })
	if err != nil {
		return nil, nil, err
	}
	return plan.Build(bound.Statement), &bind.ParamValues{Values: values, Omitted: omitted}, nil
}
