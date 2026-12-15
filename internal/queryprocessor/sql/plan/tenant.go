package plan

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"

// FenceTenant is the plan of a FENCE TENANT. It reads the ranges of the
// scans of the subqueries of its expression, and no key of the fence: the
// commit decides the fence on the state at the commit.
type FenceTenant struct {
	Subplans
	bind.FenceTenant
}

// UnfenceTenant is the plan of an UNFENCE TENANT. It reads no key and no
// range.
type UnfenceTenant struct{ bind.UnfenceTenant }

func (*FenceTenant) planned()   {}
func (*UnfenceTenant) planned() {}
