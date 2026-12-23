package shardmap_test

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

func TestCanonicalShardIDs(t *testing.T) {
	if shardmap.MetaID != "meta" || shardmap.GlobalID != "global" {
		t.Fatalf("canonical IDs = %q, %q, want meta, global", shardmap.MetaID, shardmap.GlobalID)
	}
	wantDefaults := []ids.ShardID{"shard_1", "shard_2", "shard_3", "shard_4", "shard_5", "shard_6", "shard_7", "shard_8"}
	if got := shardmap.DefaultDataShardIDs(); !slices.Equal(got, wantDefaults) {
		t.Errorf("DefaultDataShardIDs() = %q, want %q", got, wantDefaults)
	}
	for _, id := range []string{"meta", "global", "shard_1", "shard_8", "shard_9", "shard_1024"} {
		if !shardmap.IsValidShardID(ids.ShardID(id)) {
			t.Errorf("IsValidShardID(%q) = false, want true", id)
		}
	}
	for _, id := range []string{"shard_1", "shard_8", "shard_9", "shard_1024"} {
		if !shardmap.IsValidDataShardID(ids.ShardID(id)) {
			t.Errorf("IsValidDataShardID(%q) = false, want true", id)
		}
	}
	for _, id := range []string{"", "meta", "global", "shard_0", "shard_01", "shard_-1", "shard_", "shard_abc", "shard_1 ", "other"} {
		if shardmap.IsValidDataShardID(ids.ShardID(id)) {
			t.Errorf("IsValidDataShardID(%q) = true, want false", id)
		}
	}
	for _, id := range []string{"", "shard_01", "shard_-1", "shard_", "shard_abc", "other"} {
		if shardmap.IsValidShardID(ids.ShardID(id)) {
			t.Errorf("IsValidShardID(%q) = true, want false", id)
		}
	}
}

func TestDefaultCoversAllBuckets(t *testing.T) {
	m := shardmap.Default()
	if err := m.Validate(); err != nil {
		t.Fatalf("Default().Validate() = %v, want nil", err)
	}
	if m.Epoch != 1 {
		t.Errorf("Default().Epoch = %d, want 1", m.Epoch)
	}
	if len(m.Ranges) != 8 {
		t.Fatalf("len(Default().Ranges) = %d, want 8", len(m.Ranges))
	}
	for b := range uint16(keyspace.BucketCount) {
		want := shardmap.DataShardID(int(b/128) + 1)
		if got := m.ShardForBucket(b); got != want {
			t.Fatalf("Default().ShardForBucket(%d) = %q, want %q", b, got, want)
		}
	}
	if got := m.ShardForBucket(keyspace.BucketCount); got != "" {
		t.Errorf("Default().ShardForBucket(%d) = %q, want empty", keyspace.BucketCount, got)
	}
}

func TestPinRoutingPrecedenceAndReferenceModel(t *testing.T) {
	// Find two tenants in the same bucket so we can pin one and verify the
	// other still routes via the bucket range.
	byBucket := map[uint16]string{}
	var pinned, peer string
	for i := 0; pinned == ""; i++ {
		id := fmt.Sprintf("tenant-%d", i)
		b := keyspace.BucketOf(testTenantType, id)
		if other, ok := byBucket[b]; ok {
			pinned, peer = other, id
		} else {
			byBucket[b] = id
		}
	}

	m := shardmap.Map{
		Epoch: 7,
		Ranges: []shardmap.BucketRange{
			{Start: 0, End: 1, ShardID: "shard_1"},
			{Start: 1, End: 257, ShardID: "shard_2"},
			{Start: 257, End: 700, ShardID: "shard_3"},
			{Start: 700, End: 1024, ShardID: "shard_4"},
		},
		Pins: map[shardmap.Tenant]ids.ShardID{
			{TypeID: testTenantType, ID: pinned}: "shard_9",
		},
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Naive linear reference oracle for SH-1 routing.
	ref := func(tenantID string) string {
		if s, ok := m.Pins[shardmap.Tenant{TypeID: testTenantType, ID: tenantID}]; ok {
			return string(s)
		}
		b := keyspace.BucketOf(testTenantType, tenantID)
		for _, r := range m.Ranges {
			if b >= r.Start && b < r.End {
				return string(r.ShardID)
			}
		}
		return ""
	}

	if got := m.ShardForTenant(testTenantType, pinned); got != "shard_9" {
		t.Errorf("pinned tenant routed to %q, want shard_9", got)
	}
	if got, want := m.ShardForTenant(testTenantType, peer), ref(peer); got != ids.ShardID(want) || got == "shard_9" {
		t.Errorf("unpinned peer in same bucket routed to %q, want %q (not shard_9)", got, want)
	}
	for i := range 2000 {
		id := fmt.Sprintf("t-%d", i)
		if got, want := m.ShardForTenant(testTenantType, id), ref(id); got != ids.ShardID(want) || got == "" {
			t.Fatalf("ShardForTenant(%q) = %q, want %q", id, got, want)
		}
	}
}

func TestMarshalAndUnmarshalRoundTripAndDeterminism(t *testing.T) {
	cases := []struct {
		name string
		m    shardmap.Map
	}{
		{
			name: "default map",
			m:    shardmap.Default(),
		},
		{
			name: "custom ranges with pins",
			m: shardmap.Map{
				Epoch: 42,
				Ranges: []shardmap.BucketRange{
					{Start: 0, End: 512, ShardID: "shard_1"},
					{Start: 512, End: 1024, ShardID: "shard_2"},
				},
				Pins: map[shardmap.Tenant]ids.ShardID{
					{TypeID: testTenantType, ID: "zebra"}:  "shard_9",
					{TypeID: testTenantType, ID: "alpha"}:  "shard_10",
					{TypeID: testTenantType, ID: "middle"}: "shard_1",
				},
			},
		},
		{
			name: "1024 single-bucket ranges",
			m: func() shardmap.Map {
				ranges := make([]shardmap.BucketRange, keyspace.BucketCount)
				for i := range keyspace.BucketCount {
					ranges[i] = shardmap.BucketRange{
						Start:   uint16(i),
						End:     uint16(i + 1),
						ShardID: shardmap.DataShardID((i % 8) + 1),
					}
				}
				return shardmap.Map{Epoch: 3, Ranges: ranges}
			}(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := shardmap.Marshal(tc.m)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			// Deterministic encoding across repeated marshals.
			for range 10 {
				again, err := shardmap.Marshal(tc.m)
				if err != nil {
					t.Fatalf("Marshal repeat: %v", err)
				}
				if !bytes.Equal(data, again) {
					t.Fatalf("Marshal is not deterministic: %x != %x", data, again)
				}
			}
			got, err := shardmap.Unmarshal(data)
			if err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if got.Epoch != tc.m.Epoch || !slices.Equal(got.Ranges, tc.m.Ranges) || !maps.Equal(got.Pins, tc.m.Pins) {
				t.Errorf("Unmarshal(Marshal(m)) = %+v, want %+v", got, tc.m)
			}
		})
	}
}

func TestUnmarshalSkipsUnknownFields(t *testing.T) {
	msg := &internalv1.ShardMap{
		Epoch: 2,
		Ranges: []*internalv1.BucketRange{
			{Start: 0, End: 1024, ShardId: "shard_1"},
		},
	}
	var raw []byte
	raw = protowire.AppendTag(raw, 99, protowire.VarintType)
	raw = protowire.AppendVarint(raw, 12345)
	msg.ProtoReflect().SetUnknown(raw)

	data, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	got, err := shardmap.Unmarshal(data)
	if err != nil {
		t.Fatalf("Unmarshal with unknown field: %v", err)
	}
	if got.Epoch != 2 || len(got.Ranges) != 1 || got.Ranges[0].ShardID != "shard_1" {
		t.Errorf("got %+v, want epoch 2 and [0, 1024) -> shard_1", got)
	}
}

func TestValidateRejectsSH1Violations(t *testing.T) {
	cases := []struct {
		name string
		m    shardmap.Map
	}{
		{
			name: "epoch 0",
			m: shardmap.Map{
				Epoch:  0,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_1"}},
			},
		},
		{
			name: "no ranges",
			m:    shardmap.Map{Epoch: 1},
		},
		{
			name: "gap at start",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 1, End: 1024, ShardID: "shard_1"}},
			},
		},
		{
			name: "gap in middle",
			m: shardmap.Map{
				Epoch: 1,
				Ranges: []shardmap.BucketRange{
					{Start: 0, End: 500, ShardID: "shard_1"},
					{Start: 501, End: 1024, ShardID: "shard_2"},
				},
			},
		},
		{
			name: "gap at end",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1023, ShardID: "shard_1"}},
			},
		},
		{
			name: "overlap",
			m: shardmap.Map{
				Epoch: 1,
				Ranges: []shardmap.BucketRange{
					{Start: 0, End: 513, ShardID: "shard_1"},
					{Start: 512, End: 1024, ShardID: "shard_2"},
				},
			},
		},
		{
			name: "out of order",
			m: shardmap.Map{
				Epoch: 1,
				Ranges: []shardmap.BucketRange{
					{Start: 512, End: 1024, ShardID: "shard_2"},
					{Start: 0, End: 512, ShardID: "shard_1"},
				},
			},
		},
		{
			name: "empty range",
			m: shardmap.Map{
				Epoch: 1,
				Ranges: []shardmap.BucketRange{
					{Start: 0, End: 0, ShardID: "shard_1"},
					{Start: 0, End: 1024, ShardID: "shard_2"},
				},
			},
		},
		{
			name: "reversed range",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 512, End: 256, ShardID: "shard_1"}},
			},
		},
		{
			name: "out-of-range end bucket",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1025, ShardID: "shard_1"}},
			},
		},
		{
			name: "invalid range shard ID empty",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: ""}},
			},
		},
		{
			name: "invalid range shard ID meta",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: shardmap.MetaID}},
			},
		},
		{
			name: "invalid range shard ID shard_0",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: shardmap.GlobalID}},
			},
		},
		{
			name: "invalid range shard ID leading zero",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_01"}},
			},
		},
		{
			name: "pin with empty tenant ID",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_1"}},
				Pins:   map[shardmap.Tenant]ids.ShardID{{TypeID: testTenantType, ID: ""}: "shard_2"},
			},
		},
		{
			name: "pin with NUL byte in tenant ID",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_1"}},
				Pins:   map[shardmap.Tenant]ids.ShardID{{TypeID: testTenantType, ID: "a\x00b"}: "shard_2"},
			},
		},
		{
			name: "pin with invalid shard ID meta",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_1"}},
				Pins:   map[shardmap.Tenant]ids.ShardID{{TypeID: testTenantType, ID: "t1"}: ids.ShardID(string(shardmap.MetaID))},
			},
		},
		{
			name: "pin with invalid shard ID global",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_1"}},
				Pins:   map[shardmap.Tenant]ids.ShardID{{TypeID: testTenantType, ID: "t1"}: ids.ShardID(string(shardmap.GlobalID))},
			},
		},
		{
			name: "pin with the tenant type ID 0",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_1"}},
				Pins:   map[shardmap.Tenant]ids.ShardID{{ID: "t1"}: "shard_2"},
			},
		},
		{
			name: "pin with a tenant type ID at the bound",
			m: shardmap.Map{
				Epoch:  1,
				Ranges: []shardmap.BucketRange{{Start: 0, End: 1024, ShardID: "shard_1"}},
				Pins:   map[shardmap.Tenant]ids.ShardID{{TypeID: keyspace.MaxTenantTypeID, ID: "t1"}: "shard_2"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.m.Validate(); err == nil {
				t.Errorf("Validate() = nil, want an error")
			}
			if _, err := shardmap.Marshal(tc.m); err == nil {
				t.Errorf("Marshal() = nil, want an error")
			}
		})
	}
}

func TestUnmarshalRejectsInvalidWireData(t *testing.T) {
	marshalProto := func(t *testing.T, msg *internalv1.ShardMap) []byte {
		t.Helper()
		b, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	cases := []struct {
		name string
		data []byte
	}{
		{
			name: "corrupt protobuf",
			data: []byte{0xff, 0xff, 0xff},
		},
		{
			name: "uint32 bucket end wrapping uint16 to 1024",
			data: marshalProto(t, &internalv1.ShardMap{
				Epoch:  1,
				Ranges: []*internalv1.BucketRange{{Start: 0, End: 65536 + 1024, ShardId: "shard_1"}},
			}),
		},
		{
			name: "duplicate tenant pin on wire",
			data: marshalProto(t, &internalv1.ShardMap{
				Epoch:  1,
				Ranges: []*internalv1.BucketRange{{Start: 0, End: 1024, ShardId: "shard_1"}},
				Pins: []*internalv1.TenantPin{
					{TenantTypeId: testTenantType, TenantId: "t1", ShardId: "shard_2"},
					{TenantTypeId: testTenantType, TenantId: "t1", ShardId: "shard_3"},
				},
			}),
		},
		{
			name: "wire gap violates SH-1",
			data: marshalProto(t, &internalv1.ShardMap{
				Epoch:  1,
				Ranges: []*internalv1.BucketRange{{Start: 0, End: 512, ShardId: "shard_1"}},
			}),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := shardmap.Unmarshal(tc.data); err == nil {
				t.Errorf("Unmarshal() = %+v, want an error", got)
			}
		})
	}
}

// A pin names a tenant by its type and its ID: the same tenant ID of another
// type is another tenant, which routes by its own bucket, and the pins of
// both survive a round trip in the order of their types.
func TestPinsTellTheTenantTypesApart(t *testing.T) {
	const other, third = testTenantType + 1, testTenantType + 2
	m := shardmap.Map{
		Epoch:  1,
		Ranges: shardmap.Default().Ranges,
		Pins: map[shardmap.Tenant]ids.ShardID{
			{TypeID: other, ID: "acme"}:          "shard_9",
			{TypeID: testTenantType, ID: "acme"}: "shard_10",
			{TypeID: testTenantType, ID: "zeta"}: "shard_11",
		},
	}
	for _, tc := range []struct {
		typeID uint64
		want   string
	}{{testTenantType, "shard_10"}, {other, "shard_9"}} {
		if bucket := m.ShardForBucket(keyspace.BucketOf(ids.TenantTypeID(tc.typeID), "acme")); bucket == ids.ShardID(tc.want) {
			t.Fatalf("the bucket of acme of the type %d is on the pinned %s, so the pin is not seen", tc.typeID, bucket)
		}
		if got := m.ShardForTenant(ids.TenantTypeID(tc.typeID), "acme"); got != ids.ShardID(tc.want) {
			t.Errorf("ShardForTenant(%d, acme) = %q, want the pinned %s", tc.typeID, got, tc.want)
		}
	}
	if got, want := m.ShardForTenant(third, "acme"), m.ShardForBucket(keyspace.BucketOf(third, "acme")); got != want {
		t.Errorf("ShardForTenant(third, acme) = %q, want the shard of its bucket %q", got, want)
	}
	data, err := shardmap.Marshal(m)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var msg internalv1.ShardMap
	if err := proto.Unmarshal(data, &msg); err != nil {
		t.Fatalf("decode the bytes of Marshal: %v", err)
	}
	want := []shardmap.Tenant{{TypeID: testTenantType, ID: "acme"}, {TypeID: testTenantType, ID: "zeta"}, {TypeID: other, ID: "acme"}}
	pins := msg.GetPins()
	if len(pins) != len(want) {
		t.Fatalf("pins = %v, want %v", pins, want)
	}
	for i, p := range pins {
		if ids.TenantTypeID(p.GetTenantTypeId()) != want[i].TypeID || p.GetTenantId() != want[i].ID {
			t.Fatalf("pins = %v, want %v in this order", pins, want)
		}
	}
	back, err := shardmap.Unmarshal(data)
	if err != nil || !maps.Equal(back.Pins, m.Pins) {
		t.Fatalf("Unmarshal = %v, %v, want the pins of the map", back.Pins, err)
	}
}

func TestActiveTenantShardsNumericSortAndDedup(t *testing.T) {
	m := shardmap.Map{
		Epoch: 4,
		Ranges: []shardmap.BucketRange{
			{Start: 0, End: 100, ShardID: "shard_10"},
			{Start: 100, End: 200, ShardID: "shard_2"},
			{Start: 200, End: 300, ShardID: "shard_10"},
			{Start: 300, End: 1024, ShardID: "shard_65"},
		},
		Pins: map[shardmap.Tenant]ids.ShardID{
			{TypeID: testTenantType, ID: "a"}: "shard_9",
			{TypeID: testTenantType, ID: "b"}: "shard_2",
			{TypeID: testTenantType, ID: "c"}: "shard_11",
		},
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	want := []ids.ShardID{"shard_2", "shard_9", "shard_10", "shard_11", "shard_65"}
	if got := m.ActiveTenantShards(); !slices.Equal(got, want) {
		t.Fatalf("ActiveTenantShards() = %v, want %v", got, want)
	}
}
