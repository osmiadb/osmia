package metrics

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// TableTTLSkipReason is a value from the closed set of reason labels emitted
// by osmia_table_ttl_skipped_rows_total.
type TableTTLSkipReason string

// The closed set of reason label values for osmia_table_ttl_skipped_rows_total.
const (
	TableTTLSkipValueOutOfRange  TableTTLSkipReason = "value_out_of_range"
	TableTTLSkipCheckViolation   TableTTLSkipReason = "check_violation"
	TableTTLSkipUniqueViolation  TableTTLSkipReason = "unique_violation"
	TableTTLSkipNotNullViolation TableTTLSkipReason = "not_null_violation"
	TableTTLSkipSizeLimit        TableTTLSkipReason = "size_limit_exceeded"
	TableTTLSkipSharedDataSize   TableTTLSkipReason = "shared_data_size"
	TableTTLSkipBufferFull       TableTTLSkipReason = "buffer_full"
	TableTTLSkipDivisionByZero   TableTTLSkipReason = "division_by_zero"
	TableTTLSkipInvalidValue     TableTTLSkipReason = "invalid_value"
	TableTTLSkipDependentsExist  TableTTLSkipReason = "dependents_exist"
)

// Valid reports whether r is one of the defined TableTTLSkipReason values.
func (r TableTTLSkipReason) Valid() bool {
	switch r {
	case TableTTLSkipValueOutOfRange,
		TableTTLSkipCheckViolation,
		TableTTLSkipUniqueViolation,
		TableTTLSkipNotNullViolation,
		TableTTLSkipSizeLimit,
		TableTTLSkipSharedDataSize,
		TableTTLSkipBufferFull,
		TableTTLSkipDivisionByZero,
		TableTTLSkipInvalidValue,
		TableTTLSkipDependentsExist:
		return true
	default:
		return false
	}
}

// TableTTLStats holds the leader-only osmia_table_ttl_* metric values for one
// table on one shard.
type TableTTLStats struct {
	ShardID        ids.ShardID
	SchemaName     string
	TableName      string
	DeletedRows    uint64
	ClearedColumns map[string]uint64
	SkippedRows    map[TableTTLSkipReason]uint64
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
				if !reason.Valid() {
					return fmt.Errorf("invalid osmia_table_ttl_skipped_rows_total reason %q", reason)
				}
				add(string(s.ShardID), s.SchemaName, s.TableName, string(reason), float64(s.SkippedRows[reason]))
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
