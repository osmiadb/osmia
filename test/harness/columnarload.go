package harness

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// The load at the boundary between the Journal and the State Machine writes
// the rows of two Append-Only tables of the Columnar Store too: colShared,
// with no tenant column, and colTenanted, whose rows have the tenants of
// colTenants. An operation can append rows to them after its other
// mutations, in the same entry, so that the rows of an entry and its table
// changes commit together. Some operations delete the rows of a tenant, of a
// whole table, or of a day up to a time, as PURGE TENANT, TRUNCATE TABLE,
// and the expiry of a TTL do: such a deletion never follows an append to its
// table in the same entry, as the State Machine requires.
//
// The rows have a column of TIME INDEX, an INT64 column with INDEX, whose
// parts get a Binary Fuse Filter, a FLOAT64 column, whose parts encode it
// with ALP, with decimal fractions, NaN, the infinities, -0.0, subnormal
// numbers, and any bits, and a STRING column that can be NULL and holds the
// name of the operation. Their times are in the days around clockStart.
// These mutations read their own stream of random numbers, so that the
// other mutations of the load stay as they are.

// The Append-Only tables of the load at the boundary, by their table IDs.
// Only worker 0 writes colAltered, whose columns it changes, as ALTER TABLE
// does (columnarAlters).
const (
	colShared   uint64 = 1001
	colTenanted uint64 = 1002
	colAltered  uint64 = 1003
)

// colTenants are the tenants of the rows of colTenanted.
var colTenants = []string{"ta", "tb", "tc"}

// colDays is the number of the UTC days of the rows of the load, which end
// with the day of clockStart.
const colDays = 3

// The IDs of the columns of the Append-Only tables of the load.
const (
	colTime   uint32 = 1
	colKey    uint32 = 2
	colFloat  uint32 = 3
	colString uint32 = 4
)

// colColumns are the columns of the Append-Only tables of the load.
var colColumns = []logentry.ColumnarColumnSpec{
	{ColumnID: colTime, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)},
	{ColumnID: colKey, Kind: uint8(internalv1.TypeKind_TYPE_KIND_INT64), Indexed: true},
	{ColumnID: colFloat, Kind: uint8(internalv1.TypeKind_TYPE_KIND_FLOAT64)},
	{ColumnID: colString, Kind: uint8(internalv1.TypeKind_TYPE_KIND_STRING), Nullable: true},
}

// colFloats are the FLOAT64 values that the rows take, besides any bits.
var colFloats = []float64{
	0, 0.1, 1.5, -2.25, 12.34, 99.99, 1e15, -1e-9,
	math.Copysign(0, -1), math.NaN(), math.Inf(1), math.Inf(-1),
	math.SmallestNonzeroFloat64, 0x1p-1030, math.MaxFloat64,
}

// colSeqKey is a table of the Columnar Store and a tenant of its rows: the
// unit of the sequence numbers of the rows.
type colSeqKey struct {
	table  uint64
	tenant string
}

// firstDay is the first UTC day of the rows of the load.
var firstDay = logentry.PartitionDayOf(clockStart.UnixMicro()) - (colDays - 1)

// columnarMutations returns the Columnar mutations of operation i of worker
// w, which reads its random numbers from rng. They go after the other
// mutations of the operation, and none of them deletes rows of a table that
// an append before it appends to.
func columnarMutations(rng *rand.Rand, w, i int) []logentry.Mutation {
	var out []logentry.Mutation
	appended := map[uint64]bool{}
	for j := range rng.IntN(3) {
		name := fmt.Sprintf("w%d.%d.c%d", w, i, j)
		switch k := rng.IntN(100); {
		case k < 50:
			out = append(out, colAppend(rng, colTenanted, colTenants[rng.IntN(len(colTenants))], name))
			appended[colTenanted] = true
		case k < 88:
			out = append(out, colAppend(rng, colShared, "", name))
			appended[colShared] = true
		case k < 94 && !appended[colTenanted]:
			out = append(out, logentry.ColumnarDelete{TableID: colTenanted, HasTenant: true, Tenant: colTenants[rng.IntN(len(colTenants))]})
		case k < 96:
			table := colShared
			if rng.IntN(2) == 0 {
				table = colTenanted
			}
			if !appended[table] {
				out = append(out, logentry.ColumnarDelete{TableID: table})
			}
		case !appended[colShared]:
			day := firstDay + int32(rng.IntN(colDays))
			at := int64(day)*logentry.MicrosPerDay + rng.Int64N(logentry.MicrosPerDay)
			out = append(out, logentry.ExpireColumnarParts{TableID: colShared, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: at}}})
		}
	}
	return out
}

// colAppend returns an append of 1 to 4 rows to the table, of the tenant
// tn, or of no tenant when tn is "", in one UTC day. The leader gives its
// first sequence number.
func colAppend(rng *rand.Rand, table uint64, tn, name string) logentry.ColumnarAppend {
	day := firstDay + int32(rng.IntN(colDays))
	a := logentry.ColumnarAppend{
		TableID: table, PartitionDay: day, HasTenant: tn != "", Tenant: tn,
		TimeIndexColumnID: colTime, Columns: colColumns,
	}
	for r := range 1 + rng.IntN(4) {
		at := int64(day)*logentry.MicrosPerDay + rng.Int64N(logentry.MicrosPerDay)
		x := colFloats[rng.IntN(len(colFloats))]
		if rng.IntN(4) == 0 {
			x = math.Float64frombits(rng.Uint64())
		}
		var s *string
		if rng.IntN(5) > 0 {
			v := fmt.Sprintf("%s.r%d", name, r)
			s = &v
		}
		a.Timestamps = append(a.Timestamps, at)
		a.Rows = append(a.Rows, colRow(at, int64(rng.IntN(8)), x, s))
	}
	return a
}

// colRow returns the canonical value of a row of the Append-Only tables of
// the load: its time, its key, its FLOAT64 value, and its string, or NULL
// for a nil s.
func colRow(at, key int64, x float64, s *string) []byte {
	field := func(b []byte, id uint32, payload []byte) []byte {
		b = binary.AppendUvarint(b, uint64(id))
		b = binary.AppendUvarint(b, uint64(len(payload))+1)
		return append(b, payload...)
	}
	var b []byte
	b = field(b, colTime, binary.AppendVarint(nil, at))
	b = field(b, colKey, binary.AppendVarint(nil, key))
	b = field(b, colFloat, binary.BigEndian.AppendUint64(nil, math.Float64bits(x)))
	if s != nil {
		b = field(b, colString, []byte(*s))
	}
	return b
}

// columnarAlters makes the mutations of worker 0 on colAltered, whose columns
// change as the sync of ALTER TABLE ... ADD COLUMN and DROP COLUMN changes the
// columns of an Append-Only table: a ColumnarAlterTable with the columns of
// the table after the change. An added column gets a new ID, and holds a
// value in the rows from before it, or NULL. A drop removes an added column.
// Each append to colAltered has the columns that the changes before it give,
// as an append that the server builds with the definition of the table has.
// The worker sends its operations in order and gives up on none of them, so
// an append follows the changes of the operations before it, and the
// columns of each change follow from the change before it.
type columnarAlters struct {
	rng *rand.Rand
	// added are the columns that the changes added and did not drop, in
	// increasing order of their IDs, with the values of the rows from before
	// them, and nextID is the ID of the next column.
	added  []logentry.ColumnarAlterColumn
	nextID uint32
}

func newColumnarAlters(rng *rand.Rand) *columnarAlters {
	return &columnarAlters{rng: rng, nextID: colString + 1}
}

// next returns the mutations of operation i of worker 0 on colAltered: a
// change of its columns, an append of rows to it, or none.
func (a *columnarAlters) next(i int) []logentry.Mutation {
	switch k := a.rng.IntN(100); {
	case k < 15:
		return []logentry.Mutation{a.alter()}
	case k < 55:
		return []logentry.Mutation{a.append(fmt.Sprintf("w0.%d.a", i))}
	}
	return nil
}

// alter returns a change that adds a column, or that drops an added column.
// Its slices are empty and not nil, as the history reads them back.
func (a *columnarAlters) alter() logentry.ColumnarAlterTable {
	out := logentry.ColumnarAlterTable{TableID: colAltered, DroppedColumnIDs: []uint32{}}
	if len(a.added) > 0 && a.rng.IntN(2) == 0 {
		j := a.rng.IntN(len(a.added))
		out.DroppedColumnIDs = []uint32{a.added[j].ColumnID}
		a.added = append(a.added[:j:j], a.added[j+1:]...)
	} else {
		c := logentry.ColumnarAlterColumn{ColumnID: a.nextID, Kind: uint8(internalv1.TypeKind_TYPE_KIND_INT64), OriginDefault: []byte{}}
		if a.rng.IntN(3) > 0 {
			c.HasOriginDefault, c.OriginDefault = true, binary.AppendVarint(nil, int64(a.rng.IntN(1000)))
		}
		a.added = append(a.added, c)
		a.nextID++
	}
	for _, c := range colColumns {
		out.Columns = append(out.Columns, logentry.ColumnarAlterColumn{ColumnID: c.ColumnID, Kind: c.Kind, Indexed: c.Indexed, OriginDefault: []byte{}})
	}
	out.Columns = append(out.Columns, a.added...)
	return out
}

// append returns an append of rows to colAltered, with the columns that the
// changes give it. An added column holds a value or NULL.
func (a *columnarAlters) append(name string) logentry.ColumnarAppend {
	app := colAppend(a.rng, colAltered, "", name)
	for _, c := range a.added {
		app.Columns = append(app.Columns, logentry.ColumnarColumnSpec{ColumnID: c.ColumnID, Kind: c.Kind, Nullable: true})
	}
	for r := range app.Rows {
		v := app.Rows[r]
		for _, c := range a.added {
			if a.rng.IntN(3) > 0 {
				v = binary.AppendUvarint(v, uint64(c.ColumnID))
				payload := binary.AppendVarint(nil, int64(a.rng.IntN(1000)))
				v = binary.AppendUvarint(v, uint64(len(payload))+1)
				v = append(v, payload...)
			}
		}
		app.Rows[r] = v
	}
	return app
}
