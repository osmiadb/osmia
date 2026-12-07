package logentry_test

import (
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeEntry decodes arbitrary bytes as a WAL entry across all mutation
// types. Every decode stays within a linear allocation bound, and every
// accepted entry re-encodes deterministically and round-trips to itself.
func FuzzDecodeEntry(f *testing.F) {
	addValid := func(e logentry.Entry) {
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			f.Fatalf("EncodeEntry seed: %v", err)
		}
		f.Add(data)
	}

	day := logentry.PartitionDayOf(0)
	addValid(logentry.Entry{LeaderTime: t0})
	addValid(logentry.Entry{
		LeaderTime:     t0,
		CatalogVersion: 9,
		ShardMapEpoch:  3,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("k1"), Value: []byte("v1")},
			logentry.TableDelete{Key: []byte("k2")},
			logentry.TableDeleteRange{Lower: []byte("a"), Upper: []byte("z")},
			logentry.StreamAppend{Stream: 7, Position: 0, Events: [][]byte{[]byte("e0"), {}}},
			logentry.StreamDelete{Stream: 7, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}, {Start: 2, End: 5}}},
			logentry.StreamDelete{Stream: 8, Drop: true},
		},
	})
	addValid(logentry.Entry{
		LeaderTime: t0.Add(time.Second),
		Mutations: []logentry.Mutation{
			logentry.ColumnarAppend{
				TableID:           10,
				PartitionDay:      day,
				HasTenant:         true,
				Tenant:            "tenant-a",
				TimeIndexColumnID: 1,
				Columns: []logentry.ColumnarColumnSpec{
					{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP), Nullable: false},
					{ColumnID: 2, Kind: uint8(internalv1.TypeKind_TYPE_KIND_DECIMAL), Nullable: true, Scale: 4, Indexed: true},
				},
				FirstSeq:   1,
				Timestamps: []int64{100, 200},
				Rows:       [][]byte{[]byte("r1"), []byte("r2")},
			},
			logentry.ColumnarDelete{TableID: 10, HasTenant: true, Tenant: "tenant-a"},
			logentry.ExpireColumnarParts{
				TableID: 10,
				Partitions: []logentry.ExpiredPartition{
					{PartitionDay: day, MaxTimestamp: 500},
					{PartitionDay: day + 1, MaxTimestamp: logentry.MicrosPerDay + 1},
				},
			},
			logentry.ColumnarAlterTable{
				TableID: 10,
				Columns: []logentry.ColumnarAlterColumn{
					{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)},
					{ColumnID: 3, Kind: uint8(internalv1.TypeKind_TYPE_KIND_STRING), HasOriginDefault: true, OriginDefault: []byte("x")},
				},
				DroppedColumnIDs: []uint32{2},
			},
		},
	})

	// Forward-compatible entry carrying unknown fields.
	withUnknown := &internalv1.Entry{
		LeaderTime: timestamppb.New(t0),
		Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TablePut{TablePut: &internalv1.TablePut{Key: []byte("k"), Value: []byte("v")}}},
		},
	}
	var extra []byte
	extra = protowire.AppendTag(extra, 2047, protowire.BytesType)
	extra = protowire.AppendBytes(extra, []byte("future-ext"))
	withUnknown.ProtoReflect().SetUnknown(extra)
	f.Add(marshalF(f, withUnknown))

	// Invalid / corrupted seeds.
	f.Add([]byte(nil))
	f.Add([]byte{0xff, 0xff, 0xff})
	f.Add(marshalF(f, &internalv1.Entry{
		LeaderTime: timestamppb.New(t0),
		Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: &internalv1.TableDeleteRange{Lower: []byte("z"), Upper: []byte("a")}}},
		},
	}))

	f.Fuzz(func(t *testing.T, data []byte) {
		var e logentry.Entry
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			e, err = logentry.DecodeEntry(42, data)
		})
		if err != nil {
			return
		}
		if e.LSN != 42 {
			t.Fatalf("DecodeEntry returned LSN %d, want 42", e.LSN)
		}
		enc, err := logentry.EncodeEntry(e)
		if err != nil {
			t.Fatalf("EncodeEntry failed on decoded entry: %v", err)
		}
		enc2, err := logentry.EncodeEntry(e)
		if err != nil {
			t.Fatalf("second EncodeEntry failed: %v", err)
		}
		fuzzcheck.SameBytes(t, "re-encoded entry", enc, enc2)
		rt, err := logentry.DecodeEntry(42, enc)
		if err != nil {
			t.Fatalf("round-trip DecodeEntry failed: %v", err)
		}
		if !rt.LeaderTime.Equal(e.LeaderTime) || rt.LSN != e.LSN || rt.CatalogVersion != e.CatalogVersion || rt.ShardMapEpoch != e.ShardMapEpoch || !reflect.DeepEqual(rt.Mutations, e.Mutations) {
			t.Fatalf("round-trip entry mismatch:\ngot:  %+v\nwant: %+v", rt, e)
		}
		enc3, err := logentry.EncodeEntry(rt)
		if err != nil {
			t.Fatalf("third EncodeEntry failed: %v", err)
		}
		fuzzcheck.SameBytes(t, "canonical entry", enc, enc3)
	})
}

// FuzzDecodeStreamEvent decodes arbitrary bytes as a StreamEventRecord. Every
// decode stays within a linear allocation bound, and every accepted event
// re-encodes deterministically and round-trips to itself.
func FuzzDecodeStreamEvent(f *testing.F) {
	addValid := func(e logentry.StreamEvent) {
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			f.Fatalf("EncodeStreamEvent seed: %v", err)
		}
		f.Add(data)
	}

	addValid(logentry.StreamEvent{
		EventID:        [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		Seq:            7,
		EmittedAt:      100,
		VisibleAt:      200,
		Type:           "invoice.paid",
		HasTenant:      true,
		Tenant:         "tenant-a",
		HasOrderingKey: true,
		OrderingKey:    "order-1",
		HasName:        true,
		Name:           "ev-name",
		Headers:        []logentry.StreamHeader{{Name: "a", Value: "1"}, {Name: "b", Value: "2"}},
		Payload:        []byte("payload"),
	})
	addValid(logentry.StreamEvent{
		EventID: [16]byte{0xff},
		Type:    "",
	})
	f.Add([]byte(nil))
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var ev logentry.StreamEvent
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			ev, err = logentry.DecodeStreamEvent(data)
		})
		if err != nil {
			return
		}
		enc, err := logentry.EncodeStreamEvent(ev)
		if err != nil {
			t.Fatalf("EncodeStreamEvent failed on decoded event: %v", err)
		}
		enc2, err := logentry.EncodeStreamEvent(ev)
		if err != nil {
			t.Fatalf("second EncodeStreamEvent failed: %v", err)
		}
		fuzzcheck.SameBytes(t, "re-encoded stream event", enc, enc2)
		rt, err := logentry.DecodeStreamEvent(enc)
		if err != nil {
			t.Fatalf("round-trip DecodeStreamEvent failed: %v", err)
		}
		if !reflect.DeepEqual(rt, ev) {
			t.Fatalf("round-trip stream event mismatch:\ngot:  %+v\nwant: %+v", rt, ev)
		}
		enc3, err := logentry.EncodeStreamEvent(rt)
		if err != nil {
			t.Fatalf("third EncodeStreamEvent failed: %v", err)
		}
		fuzzcheck.SameBytes(t, "canonical stream event", enc, enc3)
	})
}

func marshalF(t testing.TB, m proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return data
}
