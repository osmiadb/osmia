package shardmap_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzDecodeShardMap(f *testing.F) {
	addValid := func(m shardmap.Map) {
		data, err := shardmap.Marshal(m)
		if err != nil {
			f.Fatalf("Marshal seed: %v", err)
		}
		f.Add(data)
	}

	// Valid default 8-shard map.
	addValid(shardmap.Default())

	// Single-shard map covering [0, 1024).
	addValid(shardmap.Map{
		Epoch: 1,
		Ranges: []shardmap.BucketRange{
			{Start: 0, End: keyspace.BucketCount, ShardID: "shard_1"},
		},
	})

	// Multi-shard uneven splits with pinned tenants.
	addValid(shardmap.Map{
		Epoch: 42,
		Ranges: []shardmap.BucketRange{
			{Start: 0, End: 1, ShardID: "shard_1"},
			{Start: 1, End: 257, ShardID: "shard_2"},
			{Start: 257, End: 700, ShardID: "shard_3"},
			{Start: 700, End: keyspace.BucketCount, ShardID: "shard_4"},
		},
		Pins: map[shardmap.Tenant]ids.ShardID{
			{TypeID: testTenantType, ID: "alpha"}:  "shard_9",
			{TypeID: testTenantType, ID: "middle"}: "shard_1",
			{TypeID: testTenantType, ID: "zebra"}:  "shard_10",
		},
	})

	// Fine-grained 1024 single-bucket split.
	singleBuckets := make([]shardmap.BucketRange, keyspace.BucketCount)
	for i := range keyspace.BucketCount {
		singleBuckets[i] = shardmap.BucketRange{
			Start:   uint16(i),
			End:     uint16(i + 1),
			ShardID: shardmap.DataShardID((i % 8) + 1),
		}
	}
	addValid(shardmap.Map{Epoch: 3, Ranges: singleBuckets})

	// Forward-compatible wire payload carrying unknown fields (e.g. learner metadata).
	withUnknown := &internalv1.ShardMap{
		Epoch: 5,
		Ranges: []*internalv1.BucketRange{
			{Start: 0, End: 512, ShardId: "shard_1"},
			{Start: 512, End: keyspace.BucketCount, ShardId: "shard_2"},
		},
		Pins: []*internalv1.TenantPin{
			{TenantTypeId: testTenantType, TenantId: "pinned-tenant", ShardId: "shard_3"},
		},
	}
	var extra []byte
	extra = protowire.AppendTag(extra, 99, protowire.BytesType)
	extra = protowire.AppendString(extra, "learner-node-1")
	withUnknown.ProtoReflect().SetUnknown(extra)
	if raw, err := proto.Marshal(withUnknown); err != nil {
		f.Fatal(err)
	} else {
		f.Add(raw)
	}

	// Corrupted and SH-1-violating wire payloads.
	addRawProto := func(msg *internalv1.ShardMap) {
		raw, err := proto.Marshal(msg)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(raw)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff, 0xff, 0xff})
	f.Add([]byte{0x08, 0x01, 0x12, 0x7f})
	addRawProto(&internalv1.ShardMap{
		Epoch:  0,
		Ranges: []*internalv1.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardId: "shard_1"}},
	})
	addRawProto(&internalv1.ShardMap{
		Epoch:  1,
		Ranges: []*internalv1.BucketRange{{Start: 0, End: 65536 + keyspace.BucketCount, ShardId: "shard_1"}},
	})
	addRawProto(&internalv1.ShardMap{
		Epoch:  1,
		Ranges: []*internalv1.BucketRange{{Start: 0, End: 512, ShardId: "shard_1"}},
	})
	addRawProto(&internalv1.ShardMap{
		Epoch: 1,
		Ranges: []*internalv1.BucketRange{
			{Start: 0, End: 513, ShardId: "shard_1"},
			{Start: 512, End: keyspace.BucketCount, ShardId: "shard_2"},
		},
	})
	addRawProto(&internalv1.ShardMap{
		Epoch:  1,
		Ranges: []*internalv1.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardId: "shard_1"}},
		Pins: []*internalv1.TenantPin{
			{TenantTypeId: testTenantType, TenantId: "t1", ShardId: "shard_2"},
			{TenantTypeId: testTenantType, TenantId: "t1", ShardId: "shard_3"},
		},
	})
	addRawProto(&internalv1.ShardMap{
		Epoch:  1,
		Ranges: []*internalv1.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardId: "meta"}},
	})
	addRawProto(&internalv1.ShardMap{
		Epoch:  1,
		Ranges: []*internalv1.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardId: "shard_1"}},
		Pins:   []*internalv1.TenantPin{{TenantTypeId: testTenantType, TenantId: "a\x00b", ShardId: "shard_2"}},
	})

	f.Fuzz(func(t *testing.T, data []byte) {
		var m shardmap.Map
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			m, err = shardmap.Unmarshal(data)
		})
		if err != nil {
			if err.Error() == "" {
				t.Fatalf("Unmarshal returned empty error message")
			}
			return
		}

		// SH-1 invariants must hold for every accepted ShardMap.
		if err := m.Validate(); err != nil {
			t.Fatalf("accepted ShardMap fails Validate: %v", err)
		}
		if m.Epoch == 0 {
			t.Fatalf("accepted ShardMap has Epoch 0")
		}
		if len(m.Ranges) == 0 {
			t.Fatalf("accepted ShardMap has no ranges")
		}
		var next uint16
		for i, r := range m.Ranges {
			if !shardmap.IsValidDataShardID(r.ShardID) {
				t.Fatalf("range %d has invalid data shard ID %q", i, r.ShardID)
			}
			if r.Start != next || r.Start >= r.End || r.End > keyspace.BucketCount {
				t.Fatalf("range %d [%d, %d) violates SH-1 contiguity (expected start %d)", i, r.Start, r.End, next)
			}
			next = r.End
		}
		if next != keyspace.BucketCount {
			t.Fatalf("ranges end at %d, want %d", next, keyspace.BucketCount)
		}

		// Routing oracle: binary search agrees with linear scan over [0, 1024).
		for b := range uint16(keyspace.BucketCount) {
			got := m.ShardForBucket(b)
			if !shardmap.IsValidDataShardID(got) {
				t.Fatalf("ShardForBucket(%d) = %q, want valid data shard ID", b, got)
			}
			var want string
			for _, r := range m.Ranges {
				if b >= r.Start && b < r.End {
					want = string(r.ShardID)
					break
				}
			}
			if got != ids.ShardID(want) {
				t.Fatalf("ShardForBucket(%d) = %q, want %q", b, got, want)
			}
		}
		if got := m.ShardForBucket(keyspace.BucketCount); got != "" {
			t.Fatalf("ShardForBucket(%d) = %q, want empty", keyspace.BucketCount, got)
		}

		for tn, sid := range m.Pins {
			if tn.TypeID == 0 || tn.TypeID >= keyspace.MaxTenantTypeID || tn.ID == "" || strings.IndexByte(tn.ID, 0) >= 0 {
				t.Fatalf("accepted pin has invalid tenant %d:%q", tn.TypeID, tn.ID)
			}
			if !shardmap.IsValidDataShardID(sid) {
				t.Fatalf("accepted pin has invalid shard ID %q", sid)
			}
			if got := m.ShardForTenant(tn.TypeID, tn.ID); got != sid {
				t.Fatalf("ShardForTenant(%d, %q) = %q, want pinned %q", tn.TypeID, tn.ID, got, sid)
			}
		}

		// Deterministic Marshal and exact round-trip equality.
		encoded, err := shardmap.Marshal(m)
		if err != nil {
			t.Fatalf("Marshal accepted ShardMap failed: %v", err)
		}
		encodedAgain, err := shardmap.Marshal(m)
		if err != nil {
			t.Fatalf("second Marshal failed: %v", err)
		}
		fuzzcheck.SameBytes(t, "shard map", encoded, encodedAgain)
		rt, err := shardmap.Unmarshal(encoded)
		if err != nil {
			t.Fatalf("round-trip Unmarshal failed: %v", err)
		}
		if rt.Epoch != m.Epoch || !slices.Equal(rt.Ranges, m.Ranges) || !maps.Equal(rt.Pins, m.Pins) {
			t.Fatalf("round-trip mismatch: got %+v, want %+v", rt, m)
		}
	})
}
