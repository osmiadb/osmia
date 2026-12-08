package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// checkTableAccess enforces single-shard table boundaries for non-DDL
// statements: a request with a tenant ID accesses only TENANT KEY tables, and
// a transaction without a tenant ID accesses only shared tables. A Query
// without a tenant ID reads both.
func (b *binder) checkTableAccess(t *catalog.Table, full string) error {
	if _, ok := b.tenant.Get(); ok {
		if !t.HasTenant() {
			//msgcheck:allow full is the qualified name of the table
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("a request with a tenant ID cannot access the shared table %s; send it without a tenant ID", full))
		}
		return nil
	}
	if !b.query && t.HasTenant() {
		//msgcheck:allow full is the qualified name of the table
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("a transaction without a tenant ID cannot access the TENANT KEY table %s; specify a tenant ID on the request or read it with Query", full))
	}
	return nil
}
