package plan

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// TriggerSchedule is the plan of a TRIGGER SCHEDULE. It reads the ranges of
// the scans of the subqueries of AT and of RETURNING, and no key of the
// Schedule: the tick reads nothing, as the event of an EMIT does.
type TriggerSchedule struct {
	Subplans
	Schedule bind.Stream
	At       opt.Val[bind.EvalExpr]
	Returning
	Deferred []bool
}

func (*TriggerSchedule) planned() {}
