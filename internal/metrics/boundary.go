package metrics

import (
	"fmt"
)

// ObserveTestBoundaryRules registers osmia_test_boundary_rules on r on first
// call and reads the live count of registered test boundary rules from read on
// each scrape. Servers call this only in --in-memory mode so disk servers
// never emit the metric family.
func ObserveTestBoundaryRules(r *Registry, read func() int) error {
	r.testBoundaryRules.Store(&read)
	if r.testBoundaryRegistered.CompareAndSwap(false, true) {
		if err := r.reg.RegisterOsmiaTestBoundaryRulesFunc(func() (float64, error) {
			if f := r.testBoundaryRules.Load(); f != nil {
				return float64((*f)()), nil
			}
			return 0, nil
		}); err != nil {
			r.testBoundaryRegistered.Store(false)
			return fmt.Errorf("register osmia_test_boundary_rules: %w", err)
		}
	}
	return nil
}
