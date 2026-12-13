package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// selectBranch returns the plan of the SELECT p that the run in env takes:
// p itself, or for a SELECT with ORDER BY SWITCH the plan of the branch
// that the parameter of the switch names. It reads no row, so a request
// that names no branch fails before the statement reads anything.
func selectBranch(p *plan.Select, env *bind.Env) (*plan.Select, error) {
	if p.Switch == nil {
		return p, nil
	}
	i, err := p.Switch.Of.Branch(env)
	if err != nil {
		return nil, err
	}
	return p.Branch(i), nil
}
