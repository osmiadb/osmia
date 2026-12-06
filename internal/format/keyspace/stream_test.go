package keyspace_test

import (
	"bytes"
	"math"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// keyOf returns a function that returns a key, and fails t on its error.
func keyOf(t testing.TB) func([]byte, error) []byte {
	return func(key []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
}

// spanOf returns a function that returns a span, and fails t on its error.
func spanOf(t testing.TB) func(keyspace.Span, error) keyspace.Span {
	return func(s keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}

// Each key of the events of a stream decodes to the parts that built it, is
// in the range of its stream, of its tenant, and of the bucket of its tenant,
// and is in the range of its own index alone.
func FuzzStreamEventKeys(f *testing.F) {
	f.Add(uint64(1), true, "tenant-a", uint64(1), int64(0))
	f.Add(uint64(0xf7), false, "", uint64(math.MaxUint64), int64(math.MinInt64))
	f.Add(uint64(math.MaxUint64), true, "\xff\xfe", uint64(0), int64(math.MaxInt64))
	f.Add(uint64(2), true, "", uint64(7), int64(-1))
	f.Fuzz(func(t *testing.T, stream uint64, hasTenant bool, id string, seq uint64, at int64) {
		tenant := keyspace.NoTenant()
		if hasTenant {
			tenant = keyspace.ForTenant(id)
		}
		bySeq, err := keyspace.StreamBySeqKey(stream, tenant, seq)
		if err != nil {
			if !hasTenant || !bytes.Contains([]byte(id), []byte{0}) {
				t.Fatalf("StreamBySeqKey(%d, %q, %d): %v", stream, id, seq, err)
			}
			return
		}
		byTime := keyOf(t)(keyspace.StreamByTimeKey(stream, tenant, at, seq))
		stats := keyOf(t)(keyspace.StreamTenantStatsKey(stream, tenant))

		if s, tn, q, err := keyspace.DecodeStreamBySeqKey(bySeq); err != nil || s != stream || tn != tenant || q != seq {
			t.Fatalf("DecodeStreamBySeqKey = %d, %v, %d, %v, want %d, %v, %d", s, tn, q, err, stream, tenant, seq)
		}
		if s, tn, a, q, err := keyspace.DecodeStreamByTimeKey(byTime); err != nil || s != stream || tn != tenant || a != at || q != seq {
			t.Fatalf("DecodeStreamByTimeKey = %d, %v, %d, %d, %v, want %d, %v, %d, %d", s, tn, a, q, err, stream, tenant, at, seq)
		}
		if s, tn, err := keyspace.DecodeStreamTenantStatsKey(stats); err != nil || s != stream || tn != tenant {
			t.Fatalf("DecodeStreamTenantStatsKey = %d, %v, %v", s, tn, err)
		}
		if _, _, _, err := keyspace.DecodeStreamBySeqKey(byTime); err == nil {
			t.Fatal("DecodeStreamBySeqKey read a key of the index by time")
		}
		if _, _, _, _, err := keyspace.DecodeStreamByTimeKey(stats); err == nil {
			t.Fatal("DecodeStreamByTimeKey read the key of the counts of a tenant")
		}
		if _, _, err := keyspace.DecodeStreamTenantStatsKey(bySeq); err == nil {
			t.Fatal("DecodeStreamTenantStatsKey read a key of the index by sequence number")
		}

		group := keyspace.StreamEventGroupSpan(stream)
		own := spanOf(t)(keyspace.StreamEventSpan(stream, tenant.Scope()))
		bySeqSpan := spanOf(t)(keyspace.StreamBySeqSpan(stream, tenant))
		byTimeSpan := spanOf(t)(keyspace.StreamByTimeSpan(stream, tenant))
		for _, k := range [][]byte{bySeq, byTime, stats} {
			if kind, gid, ok := keyspace.GroupID(k); !ok || kind != keys.StreamEvent || gid != stream {
				t.Fatalf("GroupID(%x) = %s, %d, %v, want stream_event %d", k, kind.Name(), gid, ok, stream)
			}
			if !group.Contains(k) || !own.Contains(k) {
				t.Fatalf("the key %x is not in the range of its stream or of its tenant", k)
			}
			if bySeqSpan.Contains(k) != bytes.Equal(k, bySeq) || byTimeSpan.Contains(k) != bytes.Equal(k, byTime) {
				t.Fatalf("the key %x is in the range of another index of its tenant", k)
			}
			if !hasTenant {
				if spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.Buckets(0, keyspace.BucketCount))).Contains(k) {
					t.Fatalf("the key %x of no tenant is in the range of the buckets", k)
				}
				continue
			}
			b := keyspace.BucketOf(id)
			if !spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.Buckets(b, b+1))).Contains(k) {
				t.Fatalf("the key %x is not in the range of the bucket %d of its tenant", k, b)
			}
			if spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.NoTenant().Scope())).Contains(k) {
				t.Fatalf("the key %x of a tenant is in the range of no tenant", k)
			}
			if other := spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.ForTenant(id+"x").Scope())); other.Contains(k) {
				t.Fatalf("the key %x is in the range of a longer tenant ID", k)
			}
		}

		age := keyspace.StreamShardAgeKey(stream, at, seq)
		if s, a, q, err := keyspace.DecodeStreamShardAgeKey(age); err != nil || s != stream || a != at || q != seq {
			t.Fatalf("DecodeStreamShardAgeKey = %d, %d, %d, %v, want %d, %d, %d", s, a, q, err, stream, at, seq)
		}
		if !keyspace.StreamShardAgeSpan(stream).Contains(age) || !keyspace.StreamMetaGroupSpan(stream).Contains(age) {
			t.Fatalf("the key %x is not in the range of the oldest events of its stream", age)
		}
		if keyspace.StreamShardAgeSpan(stream).Contains(keyspace.StreamShardStatsKey(stream)) {
			t.Fatal("the key of the counts of the shard is in the range of the oldest events")
		}
		value := keyOf(t)(keyspace.EncodeStreamShardAgeValue(tenant))
		if got, err := keyspace.DecodeStreamShardAgeValue(value); err != nil || got != tenant {
			t.Fatalf("DecodeStreamShardAgeValue = %v, %v, want %v", got, err, tenant)
		}
	})
}

// The index by time and the index of the oldest events are in the order of
// the time, and then of the sequence number, also for times before the
// epoch.
func TestTheStreamKeysByTimeAreInTheOrderOfTheTime(t *testing.T) {
	type at struct {
		time int64
		seq  uint64
	}
	var want []at
	for _, tm := range []int64{math.MinInt64, -1_000_000, -1, 0, 1, 1_000_000, math.MaxInt64} {
		for _, seq := range []uint64{1, 2, 0xff, 0x100, math.MaxUint64} {
			want = append(want, at{tm, seq})
		}
	}
	tenant := keyspace.ForTenant("t")
	for name, key := range map[string]func(at) []byte{
		"by time":    func(a at) []byte { return keyOf(t)(keyspace.StreamByTimeKey(9, tenant, a.time, a.seq)) },
		"oldest age": func(a at) []byte { return keyspace.StreamShardAgeKey(9, a.time, a.seq) },
	} {
		got := slices.Clone(want)
		slices.Reverse(got)
		slices.SortFunc(got, func(a, b at) int { return bytes.Compare(key(a), key(b)) })
		if !slices.Equal(got, want) {
			t.Errorf("the keys %s sort as %v, want %v", name, got, want)
		}
	}
}

func TestTheStreamValuesKeepTheirFields(t *testing.T) {
	ref := keyspace.StreamEventRef{Pos: math.MaxUint64 - 3, Size: math.MaxUint32}
	if got, err := keyspace.DecodeStreamByTimeValue(keyspace.EncodeStreamByTimeValue(ref)); err != nil || got != ref {
		t.Errorf("by time: %+v, %v, want %+v", got, err, ref)
	}
	bySeq := keyspace.StreamBySeqValue{StreamEventRef: ref, EmittedAt: -42}
	if got, err := keyspace.DecodeStreamBySeqValue(keyspace.EncodeStreamBySeqValue(bySeq)); err != nil || got != bySeq {
		t.Errorf("by sequence number: %+v, %v, want %+v", got, err, bySeq)
	}
	ts := keyspace.StreamTenantStats{EventCount: 3, SizeBytes: 1 << 40, OldestVisibleAt: math.MinInt64, OldestSeq: 7}
	if got, err := keyspace.DecodeStreamTenantStats(keyspace.EncodeStreamTenantStats(ts)); err != nil || got != ts {
		t.Errorf("counts of a tenant: %+v, %v, want %+v", got, err, ts)
	}
	ss := keyspace.StreamShardStats{NextSeq: math.MaxUint64, EventCount: 1, SizeBytes: 2}
	if got, err := keyspace.DecodeStreamShardStats(keyspace.EncodeStreamShardStats(ss)); err != nil || got != ss {
		t.Errorf("counts of a shard: %+v, %v, want %+v", got, err, ss)
	}

	for name, decode := range map[string]func([]byte) error{
		"by time":            func(b []byte) error { _, err := keyspace.DecodeStreamByTimeValue(b); return err },
		"by sequence number": func(b []byte) error { _, err := keyspace.DecodeStreamBySeqValue(b); return err },
		"counts of a tenant": func(b []byte) error { _, err := keyspace.DecodeStreamTenantStats(b); return err },
		"counts of a shard":  func(b []byte) error { _, err := keyspace.DecodeStreamShardStats(b); return err },
		"oldest age":         func(b []byte) error { _, err := keyspace.DecodeStreamShardAgeValue(b); return err },
	} {
		for _, b := range [][]byte{nil, make([]byte, 11), make([]byte, 33)} {
			if decode(b) == nil {
				t.Errorf("%s: the value of %d bytes decoded", name, len(b))
			}
		}
	}
	if _, err := keyspace.DecodeStreamShardAgeValue(append(keyOf(t)(keyspace.EncodeStreamShardAgeValue(keyspace.ForTenant("a"))), 0)); err == nil {
		t.Error("the value of an oldest age with a byte after the tenant decoded")
	}
}

func TestTheStreamKeysRefuseATenantIDWithTheEndByte(t *testing.T) {
	bad := keyspace.ForTenant("a\x00b")
	if _, err := keyspace.StreamBySeqKey(1, bad, 1); err == nil {
		t.Error("StreamBySeqKey took a tenant ID with the byte 00")
	}
	if _, err := keyspace.StreamByTimeKey(1, bad, 0, 1); err == nil {
		t.Error("StreamByTimeKey took a tenant ID with the byte 00")
	}
	if _, err := keyspace.StreamTenantStatsKey(1, bad); err == nil {
		t.Error("StreamTenantStatsKey took a tenant ID with the byte 00")
	}
	if _, err := keyspace.EncodeStreamShardAgeValue(bad); err == nil {
		t.Error("EncodeStreamShardAgeValue took a tenant ID with the byte 00")
	}
	if _, _, _, err := keyspace.DecodeStreamShardAgeKey(keyspace.StreamShardStatsKey(1)); err == nil {
		t.Error("DecodeStreamShardAgeKey read the key of the counts of a shard")
	}
}
