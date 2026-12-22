package sqlmodel

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Counter names a counter of an AUTO_INCREMENT column: its table, its
// column, and the tenant ref of its rows, or "" for a table without a tenant
// column.
type Counter struct {
	Table  catalog.ObjectID
	Column catalog.ColumnID
	Tenant string
}

// NumberGap is what a statement with ON ROW ERROR SKIP knows of the
// numbers of a counter: the last number that a row that it wrote took, and
// the number of the rows after that row that took a number and then failed,
// whose numbers no row has.
type NumberGap struct {
	Last    Value
	HasLast bool
	Gaps    int
}

// freshNumbers is the first number that the model gives to an
// AUTO_INCREMENT column where the caller does not know the number of the
// server: a number far above the numbers of a run, which no row has.
const freshNumbers = 1 << 40

// counterOf returns the counter of the AUTO_INCREMENT column at pos of t for
// the row row under l.
func (l TenantLayout) counterOf(t *catalog.Table, pos int, row []Value) Counter {
	tn, _ := l.RowTenant(t, row)
	return Counter{Table: t.ID, Column: t.Columns[pos].ID, Tenant: tn}
}

func counterOf(t *catalog.Table, pos int, row []Value) Counter {
	return DefaultTenantLayout().counterOf(t, pos, row)
}

// CounterUint64 returns the number v of a counter as a UINT64.
func CounterUint64(v Value) (uint64, bool) {
	if v.Uint64 != nil {
		return *v.Uint64, true
	}
	if v.Int64 != nil && *v.Int64 >= 0 {
		return uint64(*v.Int64), true
	}
	return 0, false
}

// counterLimit returns the highest number that the AUTO_INCREMENT column c
// holds: math.MaxInt64 for INT64 and math.MaxUint64 for UINT64.
func counterLimit(c catalog.Column) uint64 {
	if c.Type.ValueType().Kind() == types.Uint64 {
		return math.MaxUint64
	}
	return math.MaxInt64
}

// autoValue returns n as a Value of the type of the AUTO_INCREMENT column c.
func autoValue(c catalog.Column, n uint64) Value {
	if c.Type.ValueType().Kind() == types.Uint64 {
		return history.Uint64Value(n)
	}
	return history.Int64Value(int64(n))
}

// raiseFloor records the explicit positive AUTO_INCREMENT value at pos of row
// in floors when it exceeds the floor already recorded for that counter.
func raiseFloor(floors map[Counter]uint64, t *catalog.Table, pos int, row []Value) {
	if floors == nil {
		return
	}
	n, ok := CounterUint64(row[pos])
	if !ok || n == 0 {
		return
	}
	c := counterOf(t, pos, row)
	floors[c] = max(floors[c], n)
}

// compareCounter orders Counter values by table, column, and tenant.
func compareCounter(a, b Counter) int {
	return cmp.Or(cmp.Compare(a.Table, b.Table), cmp.Compare(a.Column, b.Column), strings.Compare(a.Tenant, b.Tenant))
}

// mergeFloors raises each counter in dst to at least its value in src.
func mergeFloors(dst, src map[Counter]uint64) {
	for _, c := range slices.SortedFunc(maps.Keys(src), compareCounter) {
		dst[c] = max(dst[c], src[c])
	}
}

// nextNumber returns the number that the AUTO_INCREMENT column at pos of t
// takes for the new row row, enforcing the highest committed or
// intra-statement floor recorded in tx.floors and stmtFloors. It records a
// violation in tx.wrong when TxOptions.Number returns a value at or below that
// floor.
func (tx *Tx) nextNumber(t *catalog.Table, pos int, row []Value, stmtFloors map[Counter]uint64) (Value, error) {
	col := t.Columns[pos]
	c := counterOf(t, pos, row)
	floor := max(tx.floors[c], stmtFloors[c])
	limit := counterLimit(col)
	if floor >= limit {
		return Value{}, &FailError{Fails: FailRange, What: "the AUTO_INCREMENT counter of " + col.Name}
	}
	if tx.opts.Number != nil {
		v, ok, err := tx.opts.Number(t, pos, row)
		if err != nil || ok {
			if err == nil {
				if n, valid := CounterUint64(v); valid && n <= floor {
					tx.wrong = append(tx.wrong, fmt.Sprintf("gives the number %d to column %s of table %d at or below the raised counter floor %d", n, col.Name, t.ID, floor))
				}
			}
			return v, err
		}
	}
	tx.fresh++
	base := uint64(freshNumbers) + uint64(tx.fresh)
	if base <= floor {
		if stmtFloors != nil {
			stmtFloors[c] = floor + 1
		}
		return autoValue(col, floor+1), nil
	}
	return autoValue(col, base), nil
}
