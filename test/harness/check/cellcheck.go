package check

import (
	"bytes"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/test/harness/history"
)

type mapCellLookup map[string]string

func (l mapCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := l[string(key)]
	if !ok {
		return nil, false, nil
	}
	return []byte(v), true, nil
}

// MapCellLookup returns a codec.Lookup backed by a snapshot KV map.
func MapCellLookup(tables map[string]string) codec.Lookup {
	return mapCellLookup(tables)
}

func verifyRowCellsMap(tables map[string]string) error {
	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		for _, k := range slices.Sorted(maps.Keys(tables)) {
			kb := []byte(k)
			if bytes.Compare(kb, lower) >= 0 && (upper == nil || bytes.Compare(kb, upper) < 0) {
				if err := fn(kb, []byte(tables[k])); err != nil {
					return err
				}
			}
		}
		return nil
	}
	get := func(key []byte) ([]byte, bool, error) {
		v, ok := tables[string(key)]
		if !ok {
			return nil, false, nil
		}
		return []byte(v), true, nil
	}
	return codec.VerifyRowCells(scan, get)
}

// CheckRowCells verifies every table_row and row_cell pair in m without a
// catalog, returning TX-2 violations on any missing, orphan, or mismatched
// cell.
func CheckRowCells(m history.Model) []history.Violation {
	if err := verifyRowCellsMap(m.Tables); err != nil {
		return []history.Violation{ShardViolation("TX-2", "%v", err)}
	}
	return nil
}

// CheckShardRowCells verifies every table_row and row_cell pair in each shard
// model of layersByShard in sorted shard order.
func CheckShardRowCells(layersByShard map[ids.ShardID]history.Model) []history.Violation {
	var vs []history.Violation
	for _, sid := range slices.Sorted(maps.Keys(layersByShard)) {
		if err := verifyRowCellsMap(layersByShard[sid].Tables); err != nil {
			vs = append(vs, ShardViolation("TX-2", "shard %q: %v", sid, err))
		}
	}
	return vs
}

func checkRefKVRowCells(got map[string]string, globalLSN logentry.LSN) []history.Violation {
	if err := verifyRowCellsMap(got); err != nil {
		return []history.Violation{ShardViolation("OP-3", "the projection of the SHARED tables at LSN %d: %v", globalLSN, err)}
	}
	return nil
}
