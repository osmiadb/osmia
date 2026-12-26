package metrics

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// TableTTLSkipReasons lists the closed set of reason label values for
// osmia_table_ttl_skipped_rows_total.
var TableTTLSkipReasons = []string{
	"value_out_of_range",
	"check_violation",
	"unique_violation",
	"not_null_violation",
	"size_limit_exceeded",
	"shared_data_size",
	"buffer_full",
	"division_by_zero",
	"invalid_value",
	"dependents_exist",
}

// TableTTLStats holds the leader-only osmia_table_ttl_* metric values for one
// table on one shard.
type TableTTLStats struct {
	ShardID        ids.ShardID
	SchemaName     string
	TableName      string
	DeletedRows    uint64
	ClearedColumns map[string]uint64
	SkippedRows    map[string]uint64
	OldestOverdue  time.Duration
}

// ObserveTableTTL makes osmia_table_ttl_* read from read on each scrape.
func ObserveTableTTL(r *Registry, read func() ([]TableTTLStats, error)) {
	r.tableTTL.Store(&read)
}

func readTableTTL(r *Registry) ([]TableTTLStats, error) {
	read := r.tableTTL.Load()
	if read == nil {
		return nil, nil
	}
	return (*read)()
}

func registerTableTTL(r *Registry) error {
	if err := r.reg.RegisterOsmiaTableTtlDeletedRowsTotalFunc(func(add func(shardID, schemaName, tableName string, n float64)) error {
		rows, err := readTableTTL(r)
		if err != nil {
			return err
		}
		for _, s := range rows {
			add(string(s.ShardID), s.SchemaName, s.TableName, float64(s.DeletedRows))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_table_ttl_deleted_rows_total: %w", err)
	}
	if err := r.reg.RegisterOsmiaTableTtlClearedColumnsTotalFunc(func(add func(shardID, schemaName, tableName, columnName string, n float64)) error {
		rows, err := readTableTTL(r)
		if err != nil {
			return err
		}
		for _, s := range rows {
			for _, col := range slices.Sorted(maps.Keys(s.ClearedColumns)) {
				add(string(s.ShardID), s.SchemaName, s.TableName, col, float64(s.ClearedColumns[col]))
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_table_ttl_cleared_columns_total: %w", err)
	}
	if err := r.reg.RegisterOsmiaTableTtlSkippedRowsTotalFunc(func(add func(shardID, schemaName, tableName, reason string, n float64)) error {
		rows, err := readTableTTL(r)
		if err != nil {
			return err
		}
		for _, s := range rows {
			for _, reason := range slices.Sorted(maps.Keys(s.SkippedRows)) {
				add(string(s.ShardID), s.SchemaName, s.TableName, reason, float64(s.SkippedRows[reason]))
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_table_ttl_skipped_rows_total: %w", err)
	}
	if err := r.reg.RegisterOsmiaTableTtlOldestOverdueSecondsFunc(func(add func(shardID, schemaName, tableName string, n float64)) error {
		rows, err := readTableTTL(r)
		if err != nil {
			return err
		}
		for _, s := range rows {
			add(string(s.ShardID), s.SchemaName, s.TableName, s.OldestOverdue.Seconds())
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_table_ttl_oldest_overdue_seconds: %w", err)
	}
	return nil
}
