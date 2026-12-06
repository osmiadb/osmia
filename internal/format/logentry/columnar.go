package logentry

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// The Columnar mutations change the rows of the Append-Only tables in the
// Columnar Store. Each holds what the State Machine needs to apply it: the
// State Machine reads no catalog descriptor, so a mutation names the
// columns, their kinds, and the tenant itself.

// MicrosPerDay is the number of microseconds in one UTC day: the length of a
// partition of the rows of an Append-Only table.
const MicrosPerDay = 86_400_000_000

// PartitionDayOf returns the UTC day of the time index value micros, in
// microseconds since the Unix epoch, as the number of days since 1970-01-01.
// A value before the epoch is in a day before 0. The day of every int64
// fits in an int32.
func PartitionDayOf(micros int64) int32 {
	day := micros / MicrosPerDay
	if micros%MicrosPerDay < 0 {
		day--
	}
	return int32(day)
}

// ColumnarAppend adds Rows to the Columnar Store: rows of one Append-Only
// table, of one tenant or of a table with no tenant column, whose time
// index values are in one UTC day.
type ColumnarAppend struct {
	TableID uint64
	// PartitionDay is the UTC day of each of Timestamps, as PartitionDayOf
	// gives it.
	PartitionDay int32
	// HasTenant says whether the table has a tenant column. Tenant is the
	// tenant ID of the rows when it has one, and empty when it does not.
	HasTenant bool
	Tenant    string
	// TimeIndexColumnID is the ID of the column of TIME INDEX. It is the ID
	// of one of Columns.
	TimeIndexColumnID uint32
	// Columns are the columns of the table, in increasing order of their
	// IDs.
	Columns []ColumnarColumnSpec
	// FirstSeq is the internal sequence number of the first row. The rows
	// have the numbers from FirstSeq up, one each, in their order. The
	// Adjudicator gives the numbers when it decides the commit. They start
	// at 1 for each table and tenant.
	FirstSeq uint64
	// Timestamps are the time index values of the rows, in microseconds since
	// the Unix epoch, and Rows are the encoded values of the rows, both in
	// the order of the rows. They have the same length, at least 1.
	Timestamps []int64
	Rows       [][]byte
}

// ColumnarColumnSpec is a column of an Append-Only table, as the Columnar
// Store stores it.
type ColumnarColumnSpec struct {
	// ColumnID is the ID of the column in its table. It is 1 or more.
	ColumnID uint32
	// Kind is the kind of the type of the column, without its arguments: a
	// value of the TypeKind of the internal encoding of the catalog, other
	// than its zero value.
	Kind uint8
	// Nullable says whether the type allows NULL.
	Nullable bool
	// Scale is the scale of a DECIMAL(p, s) column, and 0 for the other
	// kinds.
	Scale uint8
	// Indexed says whether the table has INDEX on the column.
	Indexed bool
}

// ColumnarDelete deletes rows of an Append-Only table from the Columnar
// Store: the rows of the whole table when HasTenant is false, which is
// TRUNCATE TABLE without a tenant, and the rows of the tenant Tenant when it
// is true, which is TRUNCATE TABLE for a tenant or PURGE TENANT. The
// snapshots at the entry and after it do not read the rows that the
// entries before it added.
type ColumnarDelete struct {
	TableID   uint64
	HasTenant bool
	Tenant    string
}

// ExpireColumnarParts removes the rows of the UTC days Partitions of an
// Append-Only table from the Columnar Store: the days whose TTL the leader
// found passed.
type ExpireColumnarParts struct {
	TableID uint64
	// Partitions are the days, in increasing order of their days.
	Partitions []ExpiredPartition
}

// ExpiredPartition is one UTC day of ExpireColumnarParts.
type ExpiredPartition struct {
	PartitionDay int32
	// MaxTimestamp is the highest time index value of the day that the
	// leader saw, in microseconds since the Unix epoch. It is in the day.
	MaxTimestamp int64
}

func (ColumnarAppend) isMutation()      {}
func (ColumnarDelete) isMutation()      {}
func (ExpireColumnarParts) isMutation() {}

// CheckColumnarAppend returns an error when a, the mutation i of n, is not a
// ColumnarAppend that every build can apply: it has no table ID, no row,
// rows and time index values of different lengths, a time index value
// outside its day, a first sequence number of 0, sequence numbers past the
// highest uint64, a tenant that does not agree with HasTenant, columns that
// are not in increasing order of their IDs, a column of no kind or of a
// kind that this build does not know, or no column of TIME INDEX.
func CheckColumnarAppend(i, n int, a ColumnarAppend) error {
	what := fmt.Sprintf("mutation %d of %d appends %d rows to the Append-Only table %d", i, n, len(a.Rows), a.TableID)
	switch {
	case a.TableID == 0:
		return fmt.Errorf("%s, and the table ID 0 is no table", what)
	case len(a.Rows) == 0:
		return fmt.Errorf("%s, and an append has at least 1 row", what)
	case len(a.Timestamps) != len(a.Rows):
		return fmt.Errorf("%s with %d time index values, and each row has 1", what, len(a.Timestamps))
	case a.FirstSeq == 0:
		return fmt.Errorf("%s from the sequence number 0, and the sequence numbers start at 1", what)
	case uint64(len(a.Rows))-1 > math.MaxUint64-a.FirstSeq:
		return fmt.Errorf("%s from the sequence number %d, past the highest sequence number %d", what, a.FirstSeq, uint64(math.MaxUint64))
	}
	if err := checkTenant(a.HasTenant, a.Tenant); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	for j, ts := range a.Timestamps {
		if day := PartitionDayOf(ts); day != a.PartitionDay {
			return fmt.Errorf("%s in the day %d, and the time index value of row %d is in the day %d", what, a.PartitionDay, j, day)
		}
	}
	timeIndex := false
	for j, c := range a.Columns {
		switch {
		case c.ColumnID == 0:
			return fmt.Errorf("%s, and its column %d has the ID 0", what, j)
		case j > 0 && c.ColumnID <= a.Columns[j-1].ColumnID:
			return fmt.Errorf("%s, and its column %d has the ID %d after the ID %d; the columns are in increasing order of their IDs", what, j, c.ColumnID, a.Columns[j-1].ColumnID)
		case !knownKind(c.Kind):
			return fmt.Errorf("%s, and its column %d has the kind %d, which this build does not know", what, j, c.Kind)
		}
		timeIndex = timeIndex || c.ColumnID == a.TimeIndexColumnID
	}
	if !timeIndex {
		return fmt.Errorf("%s, and no column has the ID %d of its TIME INDEX", what, a.TimeIndexColumnID)
	}
	return nil
}

// CheckColumnarDelete returns an error when d, the mutation i of n, has no
// table ID, or a tenant that does not agree with HasTenant.
func CheckColumnarDelete(i, n int, d ColumnarDelete) error {
	if d.TableID == 0 {
		return fmt.Errorf("mutation %d of %d deletes rows of the table ID 0, which is no table", i, n)
	}
	if err := checkTenant(d.HasTenant, d.Tenant); err != nil {
		return fmt.Errorf("mutation %d of %d deletes rows of the Append-Only table %d: %w", i, n, d.TableID, err)
	}
	return nil
}

// CheckExpireColumnarParts returns an error when x, the mutation i of n, has
// no table ID, no day, days that are not in increasing order, or a highest
// time index value outside its day.
func CheckExpireColumnarParts(i, n int, x ExpireColumnarParts) error {
	what := fmt.Sprintf("mutation %d of %d expires %d days of the Append-Only table %d", i, n, len(x.Partitions), x.TableID)
	switch {
	case x.TableID == 0:
		return fmt.Errorf("%s, and the table ID 0 is no table", what)
	case len(x.Partitions) == 0:
		return fmt.Errorf("%s, and an expiry has at least 1 day", what)
	}
	for j, p := range x.Partitions {
		if j > 0 && p.PartitionDay <= x.Partitions[j-1].PartitionDay {
			return fmt.Errorf("%s, and its day %d is %d after the day %d; the days are in increasing order", what, j, p.PartitionDay, x.Partitions[j-1].PartitionDay)
		}
		if day := PartitionDayOf(p.MaxTimestamp); day != p.PartitionDay {
			return fmt.Errorf("%s, and the highest time index value of the day %d is in the day %d", what, p.PartitionDay, day)
		}
	}
	return nil
}

// checkTenant returns an error when tenant does not agree with hasTenant: a
// tenant ID is not empty, and there is none when hasTenant is false.
func checkTenant(hasTenant bool, tenant string) error {
	switch {
	case hasTenant && tenant == "":
		return fmt.Errorf("it has a tenant with an empty tenant ID, and a tenant ID is not empty")
	case !hasTenant && tenant != "":
		return fmt.Errorf("it has no tenant, and a tenant ID of %d bytes", len(tenant))
	}
	return nil
}

// knownKind reports whether k is a kind of a type that this build knows.
func knownKind(k uint8) bool {
	_, ok := internalv1.TypeKind_name[int32(k)]
	return ok && internalv1.TypeKind(k) != internalv1.TypeKind_TYPE_KIND_UNSPECIFIED
}
