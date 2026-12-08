package queryprocessor

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A statement passes through four stages: the parser turns the text into a
// syntax tree, bind turns the names into objects with the catalog of the
// transaction, the planner chooses the reads, and the executor runs the
// plan with the values of the parameters. Only the executor reads the
// values of the parameters, and only bind reads names.

// statementTx is a transaction in which a statement runs. A statement
// reads the names and the definitions that it only uses from its Catalog.
type statementTx interface {
	exec.Txn
	// SnapshotCatalog returns the catalog at the snapshot of the
	// transaction, without its writes.
	SnapshotCatalog() catalog.Reader
}

// prepare binds the parsed statement in the catalog of tx, with the tenant
// ID of tx and the types that the values params give, and returns its plan.
// query is true when running via Query RPC, false for ExecuteTx and
// Transaction. It fails with TYPE_MISMATCH when the elements of an Array or the
// entries of a Map in a value have different types.
func prepare(tx statementTx, parsed *syntax.Parsed, params []types.Value, query bool) (plan.Plan, error) {
	typs, err := paramTypes(params)
	if err != nil {
		return nil, err
	}
	// The statements that change the definitions read the catalog through
	// the transaction, and those reads have no source.
	reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
	c := bind.Catalog{Uses: tx.Catalog(), Reads: reads, Snapshot: tx.SnapshotCatalog()}
	s, err := bind.Bind(parsed, c, bind.Request{Params: typs, Tenant: tx.Tenant(), Query: query})
	if err != nil {
		return nil, err
	}
	return plan.Build(s), nil
}
