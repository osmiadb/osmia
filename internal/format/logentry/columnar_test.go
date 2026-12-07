package logentry_test

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// day is a UTC day after the epoch, and dayStart its first microsecond.
const (
	day      int32 = 20_000
	dayStart int64 = int64(day) * logentry.MicrosPerDay
)

var (
	kindTimestamp = uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)
	kindDecimal   = uint8(internalv1.TypeKind_TYPE_KIND_DECIMAL)
	kindString    = uint8(internalv1.TypeKind_TYPE_KIND_STRING)
)

// validAppend returns a ColumnarAppend that every build can apply: two rows
// of a tenant, with a time index column, a DECIMAL column, and an indexed
// STRING column.
func validAppend() logentry.ColumnarAppend {
	return logentry.ColumnarAppend{
		TableID:           7,
		PartitionDay:      day,
		HasTenant:         true,
		Tenant:            "t1",
		TimeIndexColumnID: 2,
		Columns: []logentry.ColumnarColumnSpec{
			{ColumnID: 1, Kind: kindString},
			{ColumnID: 2, Kind: kindTimestamp},
			{ColumnID: 4, Kind: kindDecimal, Nullable: true, Scale: 2},
			{ColumnID: 9, Kind: kindString, Indexed: true},
		},
		FirstSeq:   41,
		Timestamps: []int64{dayStart, dayStart + logentry.MicrosPerDay - 1},
		Rows:       [][]byte{[]byte("row 1"), []byte("row 2")},
	}
}

// validAlter returns a ColumnarAlterTable that every build can apply: the
// columns of validAppend after a change that dropped the column 3, took the
// index of the column 9, and added the column 10, whose rows before it hold
// an empty STRING, and the column 11, whose rows before it hold NULL.
func validAlter() logentry.ColumnarAlterTable {
	return logentry.ColumnarAlterTable{
		TableID: 7,
		Columns: []logentry.ColumnarAlterColumn{
			{ColumnID: 1, Kind: kindString},
			{ColumnID: 2, Kind: kindTimestamp},
			{ColumnID: 4, Kind: kindDecimal, Scale: 2},
			{ColumnID: 9, Kind: kindString},
			{ColumnID: 10, Kind: kindString, HasOriginDefault: true, OriginDefault: []byte{}},
			{ColumnID: 11, Kind: kindDecimal, Scale: 3, Indexed: true},
		},
		DroppedColumnIDs: []uint32{3, 5},
	}
}

func TestTheColumnarMutationsKeepTheirFieldsThroughTheEncoding(t *testing.T) {
	noTenant := validAppend()
	noTenant.HasTenant, noTenant.Tenant = false, ""
	beforeEpoch := validAppend()
	beforeEpoch.PartitionDay, beforeEpoch.Timestamps = -1, []int64{-logentry.MicrosPerDay, -1}
	last := validAppend()
	last.FirstSeq = math.MaxUint64 - 1
	e := logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{
		logentry.TablePut{Key: []byte("k1"), Value: []byte("v1")},
		validAppend(),
		noTenant,
		beforeEpoch,
		last,
		logentry.ColumnarDelete{TableID: 7},
		logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "t1"},
		logentry.ExpireColumnarParts{TableID: 7, Partitions: []logentry.ExpiredPartition{
			{PartitionDay: -1, MaxTimestamp: -1},
			{PartitionDay: day, MaxTimestamp: dayStart + 5},
		}},
		validAlter(),
		logentry.ColumnarAlterTable{TableID: 8, Columns: []logentry.ColumnarAlterColumn{{ColumnID: 1, Kind: kindTimestamp, HasOriginDefault: true, OriginDefault: []byte{4}}}},
	}}
	got, err := logentry.DecodeEntry(9, mustEncode(t, e))
	if err != nil {
		t.Fatalf("DecodeEntry: %v", err)
	}
	// The encoding gives an empty payload as nil: HasOriginDefault tells it
	// from no payload.
	alter := got.Mutations[8].(logentry.ColumnarAlterTable)
	if c := alter.Columns[4]; !c.HasOriginDefault || len(c.OriginDefault) != 0 {
		t.Errorf("the column 10 after the encoding = %+v, want an empty payload of a value", c)
	}
	alter.Columns[4].OriginDefault = []byte{}
	got.Mutations[8] = alter
	if !reflect.DeepEqual(got.Mutations, e.Mutations) {
		t.Errorf("DecodeEntry(EncodeEntry(e)).Mutations =\n%+v\nwant\n%+v", got.Mutations, e.Mutations)
	}
}

// The day of a time index value is the floor of its microseconds divided by
// the microseconds of a day, also before the epoch.
func TestPartitionDayOfIsTheUTCDayOfTheValue(t *testing.T) {
	year1 := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	year9999 := time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
	for _, ts := range []time.Time{
		year1,
		year1.Add(-time.Microsecond),
		time.Unix(0, 0).UTC().Add(-time.Microsecond),
		time.Unix(0, 0).UTC(),
		time.Date(2026, 12, 6, 23, 59, 59, 999999000, time.UTC),
		time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
		year9999,
	} {
		// The Unix time of a midnight is a whole number of days.
		midnight := time.Date(ts.Year(), ts.Month(), ts.Day(), 0, 0, 0, 0, time.UTC)
		want := int32(midnight.Unix() / 86400)
		if got := logentry.PartitionDayOf(ts.UnixMicro()); got != want {
			t.Errorf("PartitionDayOf(%s) = %d, want %d", ts.Format(time.RFC3339Nano), got, want)
		}
	}
	// The days of the ends of an int64 fit in an int32.
	for _, end := range []struct {
		micros int64
		want   int32
	}{{math.MinInt64, -106_751_992}, {math.MaxInt64, 106_751_991}} {
		if got := logentry.PartitionDayOf(end.micros); got != end.want {
			t.Errorf("PartitionDayOf(%d) = %d, want %d", end.micros, got, end.want)
		}
	}
}

func TestTheChecksRefuseAColumnarMutationThatNoBuildCanApply(t *testing.T) {
	withAppend := func(edit func(*logentry.ColumnarAppend)) logentry.Mutation {
		a := validAppend()
		edit(&a)
		return a
	}
	withAlter := func(edit func(*logentry.ColumnarAlterTable)) logentry.Mutation {
		a := validAlter()
		edit(&a)
		return a
	}
	tests := []struct {
		name string
		m    logentry.Mutation
		want string
	}{
		{"an alter of the table 0", withAlter(func(a *logentry.ColumnarAlterTable) { a.TableID = 0 }), "the table ID 0 is no table"},
		{"an alter with a column ID 0", withAlter(func(a *logentry.ColumnarAlterTable) { a.Columns[0].ColumnID = 0 }), "its column 0 has the ID 0"},
		{"an alter with columns out of order", withAlter(func(a *logentry.ColumnarAlterTable) { a.Columns[0].ColumnID = 3 }), "its column 1 has the ID 2 after the ID 3"},
		{"an alter with a column of no kind", withAlter(func(a *logentry.ColumnarAlterTable) { a.Columns[1].Kind = 0 }), "its column 1 has the kind 0"},
		{"an alter with a column of an unknown kind", withAlter(func(a *logentry.ColumnarAlterTable) { a.Columns[1].Kind = 200 }), "its column 1 has the kind 200"},
		{"an alter with a payload and no value", withAlter(func(a *logentry.ColumnarAlterTable) { a.Columns[3].OriginDefault = []byte{1} }), "its column 3 has the payload of a value of the rows before it"},
		{"an alter that drops the column ID 0", withAlter(func(a *logentry.ColumnarAlterTable) { a.DroppedColumnIDs[0] = 0 }), "its dropped column 0 has the ID 0"},
		{"an alter that drops columns out of order", withAlter(func(a *logentry.ColumnarAlterTable) { a.DroppedColumnIDs[1] = 3 }), "its dropped column 1 has the ID 3 after the ID 3"},
		{"an alter that drops a column that it keeps", withAlter(func(a *logentry.ColumnarAlterTable) { a.DroppedColumnIDs[1] = 9 }), "the column 9 is both a column and a dropped column"},
		{"an append to the table 0", withAppend(func(a *logentry.ColumnarAppend) { a.TableID = 0 }), "the table ID 0 is no table"},
		{"an append with no row", withAppend(func(a *logentry.ColumnarAppend) { a.Rows, a.Timestamps = nil, nil }), "an append has at least 1 row"},
		{"an append with a time index value too few", withAppend(func(a *logentry.ColumnarAppend) { a.Timestamps = a.Timestamps[:1] }), "with 1 time index values"},
		{"an append from the sequence number 0", withAppend(func(a *logentry.ColumnarAppend) { a.FirstSeq = 0 }), "the sequence numbers start at 1"},
		{"an append past the highest sequence number", withAppend(func(a *logentry.ColumnarAppend) { a.FirstSeq = math.MaxUint64 }), "past the highest sequence number"},
		{"an append of a tenant with an empty ID", withAppend(func(a *logentry.ColumnarAppend) { a.Tenant = "" }), "a tenant ID is not empty"},
		{"an append of no tenant with a tenant ID", withAppend(func(a *logentry.ColumnarAppend) { a.HasTenant = false }), "it has no tenant, and a tenant ID of 2 bytes"},
		{"an append with a row of the day before", withAppend(func(a *logentry.ColumnarAppend) { a.Timestamps[0] = dayStart - 1 }), "the time index value of row 0 is in the day 19999"},
		{"an append with a row of the day after", withAppend(func(a *logentry.ColumnarAppend) { a.Timestamps[1] = dayStart + logentry.MicrosPerDay }), "the time index value of row 1 is in the day 20001"},
		{"an append with a column ID 0", withAppend(func(a *logentry.ColumnarAppend) { a.Columns[0].ColumnID = 0 }), "its column 0 has the ID 0"},
		{"an append with two columns of one ID", withAppend(func(a *logentry.ColumnarAppend) { a.Columns[2].ColumnID = 2 }), "its column 2 has the ID 2 after the ID 2"},
		{"an append with columns out of order", withAppend(func(a *logentry.ColumnarAppend) { a.Columns[0].ColumnID = 3 }), "its column 1 has the ID 2 after the ID 3"},
		{"an append with a column of no kind", withAppend(func(a *logentry.ColumnarAppend) { a.Columns[1].Kind = 0 }), "its column 1 has the kind 0"},
		{"an append with a column of an unknown kind", withAppend(func(a *logentry.ColumnarAppend) { a.Columns[1].Kind = 200 }), "its column 1 has the kind 200"},
		{"an append with no column of its TIME INDEX", withAppend(func(a *logentry.ColumnarAppend) { a.TimeIndexColumnID = 3 }), "no column has the ID 3 of its TIME INDEX"},
		{"a delete of the table 0", logentry.ColumnarDelete{}, "the table ID 0, which is no table"},
		{"a delete of a tenant with an empty ID", logentry.ColumnarDelete{TableID: 7, HasTenant: true}, "a tenant ID is not empty"},
		{"a delete of the whole table with a tenant ID", logentry.ColumnarDelete{TableID: 7, Tenant: "t1"}, "it has no tenant"},
		{"an expiry of the table 0", logentry.ExpireColumnarParts{Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: dayStart}}}, "the table ID 0 is no table"},
		{"an expiry of no day", logentry.ExpireColumnarParts{TableID: 7}, "an expiry has at least 1 day"},
		{"an expiry of one day twice", logentry.ExpireColumnarParts{TableID: 7, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: dayStart}, {PartitionDay: day, MaxTimestamp: dayStart}}}, "the days are in increasing order"},
		{"an expiry with a highest value of another day", logentry.ExpireColumnarParts{TableID: 7, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: dayStart - 1}}}, "the highest time index value of the day 20000 is in the day 19999"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// EncodeEntry refuses the mutation, and DecodeEntry refuses the
			// bytes that a broken leader could have written for it.
			_, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{tt.m}})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("EncodeEntry error = %v, want one with %q", err, tt.want)
			}
			_, err = logentry.DecodeEntry(5, marshal(t, &internalv1.Entry{LeaderTime: timestamppb.New(t0), Effects: []*internalv1.Effect{effectOf(tt.m)}}))
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "decode the entry at LSN 5") {
				t.Errorf("DecodeEntry error = %v, want one with %q", err, tt.want)
			}
		})
	}
}

// effectOf returns the message of the Columnar mutation m without the checks
// of EncodeEntry, as a broken leader could have written it.
func effectOf(m logentry.Mutation) *internalv1.Effect {
	switch m := m.(type) {
	case logentry.ColumnarAppend:
		msg := &internalv1.ColumnarAppend{
			TableId: m.TableID, PartitionDay: m.PartitionDay, HasTenant: m.HasTenant, Tenant: m.Tenant,
			TimeIndexColumnId: m.TimeIndexColumnID, FirstSeq: m.FirstSeq, Timestamps: m.Timestamps, Rows: m.Rows,
		}
		for _, c := range m.Columns {
			msg.Columns = append(msg.Columns, &internalv1.ColumnarColumn{ColumnId: c.ColumnID, Kind: internalv1.TypeKind(c.Kind), Nullable: c.Nullable, Scale: uint32(c.Scale), Indexed: c.Indexed})
		}
		return &internalv1.Effect{Kind: &internalv1.Effect_ColumnarAppend{ColumnarAppend: msg}}
	case logentry.ColumnarDelete:
		return &internalv1.Effect{Kind: &internalv1.Effect_ColumnarDelete{ColumnarDelete: &internalv1.ColumnarDelete{TableId: m.TableID, HasTenant: m.HasTenant, Tenant: m.Tenant}}}
	case logentry.ExpireColumnarParts:
		msg := &internalv1.ExpireColumnarParts{TableId: m.TableID}
		for _, p := range m.Partitions {
			msg.Partitions = append(msg.Partitions, &internalv1.ExpiredPartition{PartitionDay: p.PartitionDay, MaxTimestamp: p.MaxTimestamp})
		}
		return &internalv1.Effect{Kind: &internalv1.Effect_ExpireColumnarParts{ExpireColumnarParts: msg}}
	case logentry.ColumnarAlterTable:
		msg := &internalv1.ColumnarAlterTable{TableId: m.TableID, DroppedColumnIds: m.DroppedColumnIDs}
		for _, c := range m.Columns {
			msg.Columns = append(msg.Columns, &internalv1.ColumnarAlterColumn{ColumnId: c.ColumnID, Kind: internalv1.TypeKind(c.Kind), Scale: uint32(c.Scale), Indexed: c.Indexed, HasOriginDefault: c.HasOriginDefault, OriginDefaultPayload: c.OriginDefault})
		}
		return &internalv1.Effect{Kind: &internalv1.Effect_ColumnarAlterTable{ColumnarAlterTable: msg}}
	}
	panic("effectOf takes a Columnar mutation")
}

// A column of a stored append has a kind and a scale that fit in a byte.
// Larger numbers are bytes that no build wrote.
func TestDecodeEntryRefusesAColumnWhoseKindOrScaleDoesNotFitInAByte(t *testing.T) {
	for _, edit := range []func(*internalv1.ColumnarColumn){
		func(c *internalv1.ColumnarColumn) { c.Kind = 256 },
		func(c *internalv1.ColumnarColumn) { c.Kind = -1 },
		func(c *internalv1.ColumnarColumn) { c.Scale = 256 },
	} {
		eff := effectOf(validAppend())
		edit(eff.GetColumnarAppend().Columns[0])
		data := marshal(t, &internalv1.Entry{LeaderTime: timestamppb.New(t0), Effects: []*internalv1.Effect{eff}})
		if _, err := logentry.DecodeEntry(5, data); err == nil || !strings.Contains(err.Error(), "each fits in a byte") {
			t.Errorf("DecodeEntry error = %v, want one about a byte", err)
		}
	}
	for _, edit := range []func(*internalv1.ColumnarAlterColumn){
		func(c *internalv1.ColumnarAlterColumn) { c.Kind = 256 },
		func(c *internalv1.ColumnarAlterColumn) { c.Kind = -1 },
		func(c *internalv1.ColumnarAlterColumn) { c.Scale = 256 },
	} {
		eff := effectOf(validAlter())
		edit(eff.GetColumnarAlterTable().Columns[0])
		data := marshal(t, &internalv1.Entry{LeaderTime: timestamppb.New(t0), Effects: []*internalv1.Effect{eff}})
		if _, err := logentry.DecodeEntry(5, data); err == nil || !strings.Contains(err.Error(), "each fits in a byte") {
			t.Errorf("DecodeEntry error = %v, want one about a byte", err)
		}
	}
}

func TestTheColumnarMutationsDoNotChangeTheCatalog(t *testing.T) {
	for _, m := range []logentry.Mutation{
		validAppend(),
		logentry.ColumnarDelete{TableID: 7},
		logentry.ExpireColumnarParts{TableID: 7, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: dayStart}}},
		validAlter(),
	} {
		if logentry.ChangesCatalog(m) {
			t.Errorf("ChangesCatalog(%T) = true, want false", m)
		}
	}
}
