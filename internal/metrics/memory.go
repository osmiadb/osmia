package metrics

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// ObserveMemory makes osmia_memory_bytes report the live bytes of every
// counted memlimit.User in budget on each /metrics scrape of r.
func ObserveMemory(r *Registry, budget *memlimit.Budget) {
	r.memory.Store(budget)
}

func registerMemory(r *Registry) error {
	if err := r.reg.RegisterOsmiaMemoryBytesFunc(func(add func(use string, n float64)) error {
		b := r.memory.Load()
		if b == nil {
			return nil
		}
		for u := range memlimit.Users() {
			rule := u.Rule()
			if !rule.Counted {
				continue
			}
			add(rule.Name, float64(b.Used(u)))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_memory_bytes: %w", err)
	}
	return nil
}
