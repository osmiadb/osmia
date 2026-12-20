package plan

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// DropOutbox is the plan of a DROP OUTBOX control statement.
type DropOutbox struct {
	To         bool
	TenantType uint64
	Tenant     opt.Val[bind.EvalExpr]
	Target     *catalog.StreamRef
}

func (*DropOutbox) planned() {}
