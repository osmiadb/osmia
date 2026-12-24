package metrics

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// StatementStats holds the leader-only statement_stats gauge values for one
// shard.
type StatementStats struct {
	ShardID     ids.ShardID
	PeriodPairs uint64
	Bytes       uint64
}

// ObserveStatementStats makes osmia_statement_stats_period_pairs and
// osmia_statement_stats_bytes read from read on each scrape.
func ObserveStatementStats(r *Registry, read func() []StatementStats) {
	r.statementStats.Store(&read)
}

func registerStatementStats(r *Registry) error {
	if err := r.reg.RegisterOsmiaStatementStatsPeriodPairsFunc(func(add func(shardID string, n float64)) error {
		read := r.statementStats.Load()
		if read == nil {
			return nil
		}
		for _, s := range (*read)() {
			add(string(s.ShardID), float64(s.PeriodPairs))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_statement_stats_period_pairs: %w", err)
	}
	if err := r.reg.RegisterOsmiaStatementStatsBytesFunc(func(add func(shardID string, n float64)) error {
		read := r.statementStats.Load()
		if read == nil {
			return nil
		}
		for _, s := range (*read)() {
			add(string(s.ShardID), float64(s.Bytes))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_statement_stats_bytes: %w", err)
	}
	return nil
}

// TenantStats holds the leader-only tenant_stats gauge values for one shard.
type TenantStats struct {
	ShardID       ids.ShardID
	PeriodTenants uint64
	Bytes         uint64
}

// ObserveTenantStats makes osmia_tenant_stats_period_tenants and
// osmia_tenant_stats_bytes read from read on each scrape.
func ObserveTenantStats(r *Registry, read func() []TenantStats) {
	r.tenantStats.Store(&read)
}

func registerTenantStats(r *Registry) error {
	if err := r.reg.RegisterOsmiaTenantStatsPeriodTenantsFunc(func(add func(shardID string, n float64)) error {
		read := r.tenantStats.Load()
		if read == nil {
			return nil
		}
		for _, s := range (*read)() {
			add(string(s.ShardID), float64(s.PeriodTenants))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_tenant_stats_period_tenants: %w", err)
	}
	if err := r.reg.RegisterOsmiaTenantStatsBytesFunc(func(add func(shardID string, n float64)) error {
		read := r.tenantStats.Load()
		if read == nil {
			return nil
		}
		for _, s := range (*read)() {
			add(string(s.ShardID), float64(s.Bytes))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_tenant_stats_bytes: %w", err)
	}
	return nil
}
