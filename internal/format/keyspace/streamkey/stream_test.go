package streamkey_test

import (
	"bytes"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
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

// eventKey is a key of the kind stream_event, the range of its index, and
// whether its decoder reads it back to the parts that built it.
type eventKey struct {
	name    string
	key     []byte
	span    keyspace.Span
	decodes func([]byte) bool
}

// eventKeys returns one key of each index of the events of the stream and the
// tenant, built from the parts.
func eventKeys(t *testing.T, stream uint64, tenant keyspace.Tenant, seq ids.StreamSeq, at int64, id [16]byte, name string) []eventKey {
	k, sp := keyOf(t), spanOf(t)
	same := func(s uint64, tn keyspace.Tenant, err error) bool { return err == nil && s == stream && tn == tenant }
	stats := k(streamkey.StreamTenantStatsKey(ids.ObjectID(stream), tenant))
	return []eventKey{
		{"counts", stats, keyspace.Span{Start: stats, End: append(bytes.Clone(stats), 0)}, func(b []byte) bool {
			s, tn, err := streamkey.DecodeStreamTenantStatsKey(b)
			return same(uint64(s), tn, err)
		}},
		{"by seq", k(streamkey.StreamBySeqKey(ids.ObjectID(stream), tenant, seq)), sp(streamkey.StreamBySeqSpan(ids.ObjectID(stream), tenant)), func(b []byte) bool {
			s, tn, q, err := streamkey.DecodeStreamBySeqKey(b)
			return same(uint64(s), tn, err) && q == seq
		}},
		{"by emitted_at", k(streamkey.StreamByEmittedAtKey(ids.ObjectID(stream), tenant, ids.EpochMicros(at), seq)), sp(streamkey.StreamByEmittedAtSpan(ids.ObjectID(stream), tenant)), func(b []byte) bool {
			s, tn, a, q, err := streamkey.DecodeStreamByEmittedAtKey(b)
			return same(uint64(s), tn, err) && a == ids.EpochMicros(at) && q == seq
		}},
		{"by visible_at", k(streamkey.StreamByVisibleAtKey(ids.ObjectID(stream), tenant, ids.Stamp(at), ids.EpochMicros(at), seq)), sp(streamkey.StreamByVisibleAtSpan(ids.ObjectID(stream), tenant)), func(b []byte) bool {
			s, tn, st, a, q, err := streamkey.DecodeStreamByVisibleAtKey(b)
			return same(uint64(s), tn, err) && st == ids.Stamp(at) && a == ids.EpochMicros(at) && q == seq
		}},
		{"scheduled by id", k(streamkey.StreamSchedByIDKey(ids.ObjectID(stream), tenant, id)), keyspace.Span{}, func(b []byte) bool {
			s, tn, e, err := streamkey.DecodeStreamSchedByIDKey(b)
			return same(uint64(s), tn, err) && e == id
		}},
		{"scheduled by time", k(streamkey.StreamSchedByTimeKey(ids.ObjectID(stream), tenant, ids.EpochMicros(at), seq)), sp(streamkey.StreamSchedByTimeSpan(ids.ObjectID(stream), tenant)), func(b []byte) bool {
			s, tn, a, q, err := streamkey.DecodeStreamSchedByTimeKey(b)
			return same(uint64(s), tn, err) && a == ids.EpochMicros(at) && q == seq
		}},
		{"scheduled by name", k(streamkey.StreamSchedByNameKey(ids.ObjectID(stream), tenant, name)), sp(streamkey.StreamSchedByNameSpan(ids.ObjectID(stream), tenant)), func(b []byte) bool {
			s, tn, n, err := streamkey.DecodeStreamSchedByNameKey(b)
			return same(uint64(s), tn, err) && n == name
		}},
		{"scheduled by seq", k(streamkey.StreamSchedBySeqKey(ids.ObjectID(stream), tenant, seq)), sp(streamkey.StreamSchedBySeqSpan(ids.ObjectID(stream), tenant)), func(b []byte) bool {
			s, tn, q, err := streamkey.DecodeStreamSchedBySeqKey(b)
			return same(uint64(s), tn, err) && q == seq
		}},
		{"scheduled by emitted_at", k(streamkey.StreamSchedByEmittedAtKey(ids.ObjectID(stream), tenant, ids.EpochMicros(at), seq)), sp(streamkey.StreamSchedByEmittedAtSpan(ids.ObjectID(stream), tenant)), func(b []byte) bool {
			s, tn, a, q, err := streamkey.DecodeStreamSchedByEmittedAtKey(b)
			return same(uint64(s), tn, err) && a == ids.EpochMicros(at) && q == seq
		}},
	}
}

// Each key of the events of a stream decodes to the parts that built it, and
// no decoder of another index reads it. It is in the range of its stream, of
// its tenant, and of the bucket of its tenant, and in the range of its own
// index alone.
func FuzzStreamEventKeys(f *testing.F) {
	f.Add(uint64(1), true, "tenant-a", uint64(1), int64(0), []byte("id"), "order:1:expire")
	f.Add(uint64(0xf7), false, "", uint64(math.MaxUint64), int64(math.MinInt64), []byte{}, "")
	f.Add(uint64(math.MaxUint64), true, "\xff\xfe", uint64(0), int64(math.MaxInt64), bytes.Repeat([]byte{0xff}, 16), "a\x00b")
	f.Add(uint64(2), true, "", uint64(7), int64(-1), []byte{0}, "\x00\x01")
	f.Fuzz(func(t *testing.T, stream uint64, hasTenant bool, tid string, seq uint64, at int64, rawID []byte, name string) {
		tenant := keyspace.NoTenant()
		if hasTenant {
			tenant = keyspace.ForTenant(testTenantType, tid)
		}
		if _, err := streamkey.StreamBySeqKey(ids.ObjectID(stream), tenant, ids.StreamSeq(seq)); err != nil {
			if !hasTenant || !strings.Contains(tid, "\x00") {
				t.Fatalf("StreamBySeqKey(%d, %q, %d): %v", stream, tid, seq, err)
			}
			return
		}
		var id [16]byte
		copy(id[:], rawID)
		all := eventKeys(t, stream, tenant, ids.StreamSeq(seq), at, id, name)
		group := streamkey.StreamEventGroupSpan(ids.ObjectID(stream))
		own := spanOf(t)(streamkey.StreamEventSpan(ids.ObjectID(stream), tenant.Scope()))
		for _, ek := range all {
			for _, other := range all {
				if got := other.decodes(ek.key); got != (other.name == ek.name) {
					t.Fatalf("the decoder %s reads the key %s: %v", other.name, ek.name, got)
				}
				if other.span.Start != nil && other.span.Contains(ek.key) != (other.name == ek.name) {
					t.Fatalf("the key %s is in the range of the index %s", ek.name, other.name)
				}
			}
			k := ek.key
			if kind, gid, ok := keyspace.GroupID(k); !ok || kind != keys.StreamEvent || gid != stream {
				t.Fatalf("GroupID(%x) = %s, %d, %v, want stream_event %d", k, kind.Name(), gid, ok, stream)
			}
			if !group.Contains(k) || !own.Contains(k) {
				t.Fatalf("the key %s %x is not in the range of its stream or of its tenant", ek.name, k)
			}
			if !hasTenant {
				if spanOf(t)(streamkey.StreamEventSpan(ids.ObjectID(stream), keyspace.BucketsForType(testTenantType, 0, keyspace.BucketCount))).Contains(k) {
					t.Fatalf("the key %x of no tenant is in the range of the buckets", k)
				}
				continue
			}
			b := keyspace.BucketOf(testTenantType, tid)
			if !spanOf(t)(streamkey.StreamEventSpan(ids.ObjectID(stream), keyspace.BucketsForType(testTenantType, b, b+1))).Contains(k) {
				t.Fatalf("the key %x is not in the range of the bucket %d of its tenant", k, b)
			}
			if spanOf(t)(streamkey.StreamEventSpan(ids.ObjectID(stream), keyspace.NoTenant().Scope())).Contains(k) {
				t.Fatalf("the key %x of a tenant is in the range of no tenant", k)
			}
			if spanOf(t)(streamkey.StreamEventSpan(ids.ObjectID(stream), keyspace.ForTenant(testTenantType, tid+"x").Scope())).Contains(k) {
				t.Fatalf("the key %x is in the range of a longer tenant ID", k)
			}
		}
	})
}

// Each key of the state of a stream on a shard decodes to the parts that
// built it, is in the range of its own index alone, and holds a tenant part
// that decodes to its tenant.
func FuzzStreamMetaKeys(f *testing.F) {
	f.Add(uint64(1), int64(0), uint64(1), []byte("id"), true, "tenant-a")
	f.Add(uint64(math.MaxUint64), int64(math.MinInt64), uint64(math.MaxUint64), []byte{}, false, "")
	f.Fuzz(func(t *testing.T, stream uint64, at int64, n uint64, rawID []byte, hasTenant bool, tid string) {
		var id [16]byte
		copy(id[:], rawID)
		age, sched := streamkey.StreamShardAgeKey(ids.ObjectID(stream), ids.EpochMicros(at), ids.StreamSeq(n)), streamkey.StreamShardSchedKey(ids.ObjectID(stream), ids.EpochMicros(at), ids.StreamSeq(n))
		minPos, stats := streamkey.StreamShardMinPosKey(ids.ObjectID(stream), ids.StreamPos(n), streamkey.StreamOwnerTenant), streamkey.StreamShardStatsKey(ids.ObjectID(stream))
		consumer := uint64(at)
		heldPos := streamkey.StreamShardMinPosKey(ids.ObjectID(stream), ids.StreamPos(n), streamkey.StreamOwnerConsumer(ids.ObjectID(consumer)))
		if s, a, q, err := streamkey.DecodeStreamShardAgeKey(age); err != nil || s != ids.ObjectID(stream) || a != ids.EpochMicros(at) || q != ids.StreamSeq(n) {
			t.Fatalf("DecodeStreamShardAgeKey = %d, %d, %d, %v", s, a, q, err)
		}
		if s, a, q, err := streamkey.DecodeStreamShardSchedKey(sched); err != nil || s != ids.ObjectID(stream) || a != ids.EpochMicros(at) || q != ids.StreamSeq(n) {
			t.Fatalf("DecodeStreamShardSchedKey = %d, %d, %d, %v", s, a, q, err)
		}
		if s, p, owner, err := streamkey.DecodeStreamShardMinPosKey(minPos); err != nil || s != ids.ObjectID(stream) || p != ids.StreamPos(n) || owner != streamkey.StreamOwnerTenant {
			t.Fatalf("DecodeStreamShardMinPosKey = %d, %d, %v, %v", s, p, owner, err)
		}
		if _, ok := streamkey.StreamOwnerTenant.Consumer(); ok {
			t.Fatal("the owner of the events of a tenant is a Consumer")
		}
		s, p, owner, err := streamkey.DecodeStreamShardMinPosKey(heldPos)
		if c, ok := owner.Consumer(); err != nil || s != ids.ObjectID(stream) || p != ids.StreamPos(n) || !ok || c != ids.ObjectID(consumer) {
			t.Fatalf("DecodeStreamShardMinPosKey of a Consumer = %d, %d, %v, %v", s, p, owner, err)
		}
		spans := map[string]keyspace.Span{
			"age": streamkey.StreamShardAgeSpan(ids.ObjectID(stream)), "sched": streamkey.StreamShardSchedSpan(ids.ObjectID(stream)), "min pos": streamkey.StreamShardMinPosSpan(ids.ObjectID(stream)),
			"held pos": streamkey.StreamShardMinPosSpan(ids.ObjectID(stream)),
		}
		sameSpan := func(a, b string) bool {
			return a == b || (a == "min pos" && b == "held pos") || (a == "held pos" && b == "min pos")
		}
		for name, k := range map[string][]byte{"age": age, "sched": sched, "min pos": minPos, "held pos": heldPos, "stats": stats} {
			if !streamkey.StreamMetaGroupSpan(ids.ObjectID(stream)).Contains(k) {
				t.Fatalf("the key %s is not in the range of its stream", name)
			}
			for other, span := range spans {
				if span.Contains(k) != sameSpan(other, name) {
					t.Fatalf("the key %s is in the range of %s: %v", name, other, span.Contains(k))
				}
			}
		}
		for _, decode := range []func([]byte) error{
			func(b []byte) error { _, _, _, err := streamkey.DecodeStreamShardAgeKey(b); return err },
			func(b []byte) error { _, _, _, err := streamkey.DecodeStreamShardSchedKey(b); return err },
		} {
			n := 0
			for _, k := range [][]byte{age, sched, stats} {
				if decode(k) == nil {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("a decoder of the keys of a shard reads %d of the 3 kinds of keys, want 1", n)
			}
		}
		for _, k := range [][]byte{age, sched, stats} {
			if _, _, _, err := streamkey.DecodeStreamShardMinPosKey(k); err == nil {
				t.Fatalf("DecodeStreamShardMinPosKey read the key %x of another kind", k)
			}
		}
		tenant := keyspace.NoTenant()
		if hasTenant {
			tenant = keyspace.ForTenant(testTenantType, tid)
		}
		part, err := streamkey.EncodeStreamTenantPart(tenant)
		if err != nil {
			if !hasTenant || !strings.Contains(tid, "\x00") {
				t.Fatalf("EncodeStreamTenantPart(%q): %v", tid, err)
			}
			return
		}
		if got, err := streamkey.DecodeStreamTenantPart(part); err != nil || got != tenant {
			t.Fatalf("DecodeStreamTenantPart = %v, %v, want %v", got, err, tenant)
		}
		if _, err := streamkey.DecodeStreamTenantPart(append(part, 'x')); err == nil {
			t.Fatal("DecodeStreamTenantPart read a part with a byte after the tenant")
		}
	})
}

// The keys of each index are in the order of their parts: the times, also
// before the epoch, then the sequence numbers; the names; and the
// positions.
func TestTheStreamKeysAreInTheOrderOfTheirParts(t *testing.T) {
	type at struct {
		time int64
		n    uint64
	}
	var want []at
	for _, tm := range []int64{math.MinInt64, -1_000_000, -1, 0, 1, 1_000_000, math.MaxInt64} {
		for _, n := range []uint64{0, 1, 2, 0xff, 0x100, math.MaxUint64} {
			want = append(want, at{tm, n})
		}
	}
	tenant := keyspace.ForTenant(testTenantType, "t")
	k := keyOf(t)
	for name, key := range map[string]func(at) []byte{
		"by emitted_at": func(a at) []byte {
			return k(streamkey.StreamByEmittedAtKey(9, tenant, ids.EpochMicros(a.time), ids.StreamSeq(a.n)))
		},
		"by visible_at": func(a at) []byte {
			return k(streamkey.StreamByVisibleAtKey(9, tenant, ids.Stamp(a.time), ids.EpochMicros(a.time), ids.StreamSeq(a.n)))
		},
		"scheduled by emitted_at": func(a at) []byte {
			return k(streamkey.StreamSchedByEmittedAtKey(9, tenant, ids.EpochMicros(a.time), ids.StreamSeq(a.n)))
		},
		"scheduled by time": func(a at) []byte {
			return k(streamkey.StreamSchedByTimeKey(9, tenant, ids.EpochMicros(a.time), ids.StreamSeq(a.n)))
		},
		"oldest visible": func(a at) []byte { return streamkey.StreamShardAgeKey(9, ids.EpochMicros(a.time), ids.StreamSeq(a.n)) },
		"next scheduled": func(a at) []byte {
			return streamkey.StreamShardSchedKey(9, ids.EpochMicros(a.time), ids.StreamSeq(a.n))
		},
		"by seq": func(a at) []byte { return k(streamkey.StreamBySeqKey(9, tenant, ids.StreamSeq(uint64(a.time)^1<<63))) },
		"min pos": func(a at) []byte {
			return streamkey.StreamShardMinPosKey(9, ids.StreamPos(uint64(a.time)^1<<63), streamkey.StreamOwnerTenant)
		},
		"held pos": func(a at) []byte {
			return streamkey.StreamShardMinPosKey(9, ids.StreamPos(uint64(a.time)^1<<63), streamkey.StreamOwnerConsumer(ids.ObjectID(a.n)))
		},
	} {
		got := slices.Clone(want)
		slices.Reverse(got)
		slices.SortStableFunc(got, func(a, b at) int { return bytes.Compare(key(a), key(b)) })
		if name == "by seq" || name == "min pos" || name == "held pos" {
			// These keys have one number: the times as unsigned numbers in
			// the order of the times.
			for i := 1; i < len(got); i++ {
				if got[i-1].time > got[i].time {
					t.Errorf("the keys %s sort %v before %v", name, got[i-1], got[i])
				}
			}
			continue
		}
		if !slices.Equal(got, want) {
			t.Errorf("the keys %s sort as %v, want %v", name, got, want)
		}
	}
	names := []string{"", "\x00", "\x00\x00", "\x00\x01", "a", "a\x00", "a\x00b", "ab", "b", "\xff"}
	got := slices.Clone(names)
	slices.Reverse(got)
	slices.SortFunc(got, func(a, b string) int {
		return bytes.Compare(k(streamkey.StreamSchedByNameKey(9, tenant, a)), k(streamkey.StreamSchedByNameKey(9, tenant, b)))
	})
	if !slices.Equal(got, names) {
		t.Errorf("the keys by name sort as %q, want %q", got, names)
	}
}

// Each value of the keys of a stream decodes to the fields that built it,
// for the extreme values of its fields.
func TestTheStreamValuesKeepTheirFields(t *testing.T) {
	ref := streamkey.StreamEventRef{Pos: math.MaxUint64 - 3, Size: math.MaxUint32}
	id := [16]byte{0xff, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0}
	bySeq := streamkey.StreamBySeqValue{StreamEventRef: ref, Stamp: math.MaxInt64 - 5, EmittedAt: math.MinInt64, VisibleAt: math.MaxInt64}
	if got, err := streamkey.DecodeStreamBySeqValue(streamkey.EncodeStreamBySeqValue(bySeq)); err != nil || got != bySeq {
		t.Errorf("by seq: %+v, %v, want %+v", got, err, bySeq)
	}
	byEmitted := streamkey.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: -42}
	if got, err := streamkey.DecodeStreamByEmittedAtValue(streamkey.EncodeStreamByEmittedAtValue(byEmitted)); err != nil || got != byEmitted {
		t.Errorf("by emitted_at: %+v, %v, want %+v", got, err, byEmitted)
	}
	for _, ok := range []struct {
		has bool
		key string
	}{{false, ""}, {true, ""}, {true, "order:\x00:7"}, {true, strings.Repeat("k", 300)}} {
		byVisible := streamkey.StreamByVisibleAtValue{StreamEventRef: ref, EmittedAt: -1, EventID: id, OrderingKey: optWhen(ok.has, ok.key)}
		if got, err := streamkey.DecodeStreamByVisibleAtValue(streamkey.EncodeStreamByVisibleAtValue(byVisible)); err != nil || got != byVisible {
			t.Errorf("by visible_at: %+v, %v, want %+v", got, err, byVisible)
		}
		for _, name := range []struct {
			has  bool
			name string
		}{{false, ""}, {true, "n"}, {true, strings.Repeat("\x00", 255)}} {
			sched := streamkey.StreamScheduled{
				StreamEventRef: ref, Seq: math.MaxUint64, Stamp: math.MinInt64 + 7, EmittedAt: math.MinInt64, VisibleAt: math.MaxInt64, AfterMicros: 1, Token: math.MaxUint64,
				Name: optWhen(name.has, name.name), OrderingKey: optWhen(ok.has, ok.key),
			}
			if got, err := streamkey.DecodeStreamScheduled(streamkey.EncodeStreamScheduled(sched)); err != nil || got != sched {
				t.Errorf("scheduled: %+v, %v, want %+v", got, err, sched)
			}
		}
	}
	if got, err := streamkey.DecodeStreamEventIDValue(streamkey.EncodeStreamEventIDValue(id)); err != nil || got != id {
		t.Errorf("event ID: %x, %v, want %x", got, err, id)
	}
	ts := streamkey.StreamTenantStats{
		VisibleCount: 3, VisibleBytes: 1 << 40, OldestVisibleAt: math.MinInt64, OldestVisibleSeq: 7,
		ScheduledCount: math.MaxUint64, ScheduledBytes: 5, NextScheduledAt: math.MaxInt64, NextScheduledSeq: math.MaxUint64 - 2, MinLivePos: math.MaxUint64 - 1,
		MaxEmitDelay: math.MaxInt64 - 3,
	}
	if got, err := streamkey.DecodeStreamTenantStats(streamkey.EncodeStreamTenantStats(ts)); err != nil || got != ts {
		t.Errorf("counts of a tenant: %+v, %v, want %+v", got, err, ts)
	}
	ss := streamkey.StreamShardStats{NextSeq: math.MaxUint64, VisibleCount: 1, VisibleBytes: 2, ScheduledCount: 3, ScheduledBytes: 4}
	if got, err := streamkey.DecodeStreamShardStats(streamkey.EncodeStreamShardStats(ss)); err != nil || got != ss {
		t.Errorf("counts of a shard: %+v, %v, want %+v", got, err, ss)
	}
	if n, b := ts.Events(); n != 2 || b != 1<<40+5 {
		t.Errorf("the events of a tenant are %d of %d bytes, want the sums of the visible and the scheduled ones", n, b)
	}
	negStats := streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{MaxEmitDelay: -1})
	if _, err := streamkey.DecodeStreamTenantStats(negStats); err == nil {
		t.Error("DecodeStreamTenantStats accepted a negative MaxEmitDelay")
	}
}

// A value of the wrong size, a string field that runs past the end, an
// optional field with a flag other than 0 and 1, or a byte after the last
// field does not decode.
func TestTheStreamValuesRefuseBrokenBytes(t *testing.T) {
	sched := streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{Name: opt.Some("n"), OrderingKey: opt.Some("k")})
	byVisible := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{OrderingKey: opt.Some("k")})
	decoders := map[string]func([]byte) error{
		"by seq":             func(b []byte) error { _, err := streamkey.DecodeStreamBySeqValue(b); return err },
		"by emitted_at":      func(b []byte) error { _, err := streamkey.DecodeStreamByEmittedAtValue(b); return err },
		"by visible_at":      func(b []byte) error { _, err := streamkey.DecodeStreamByVisibleAtValue(b); return err },
		"scheduled":          func(b []byte) error { _, err := streamkey.DecodeStreamScheduled(b); return err },
		"event ID":           func(b []byte) error { _, err := streamkey.DecodeStreamEventIDValue(b); return err },
		"counts of a tenant": func(b []byte) error { _, err := streamkey.DecodeStreamTenantStats(b); return err },
		"counts of a shard":  func(b []byte) error { _, err := streamkey.DecodeStreamShardStats(b); return err },
		"tenant part":        func(b []byte) error { _, err := streamkey.DecodeStreamTenantPart(b); return err },
	}
	for name, decode := range decoders {
		for _, b := range [][]byte{nil, make([]byte, 11), make([]byte, 81)} {
			if decode(b) == nil {
				t.Errorf("%s: the value of %d bytes decoded", name, len(b))
			}
		}
	}
	for name, good := range map[string][]byte{"scheduled": sched, "by visible_at": byVisible} {
		decode := decoders[name]
		if err := decode(good); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for n := range len(good) {
			if decode(good[:n]) == nil {
				t.Errorf("%s: the first %d of the %d bytes decoded", name, n, len(good))
			}
		}
		if decode(append(bytes.Clone(good), 0)) == nil {
			t.Errorf("%s: the value with a byte after its last field decoded", name)
		}
		flag := bytes.Clone(good)
		flag[len(flag)-3] = 2
		if decode(flag) == nil {
			t.Errorf("%s: the value with an optional flag of 2 decoded", name)
		}
	}
	// Non-minimal overlong varint lengths (0x80 0x00 instead of 0x00) must be
	// refused by every value decoder that reads varint-prefixed string fields.
	overlong := func(prefixLen int, suffix ...byte) []byte {
		b := make([]byte, prefixLen, prefixLen+2+len(suffix))
		b = append(b, 0x80, 0x00)
		return append(b, suffix...)
	}
	overlongCases := map[string]struct {
		raw    []byte
		decode func([]byte) error
	}{
		"by visible_at": {overlong(36, 0), func(b []byte) error { _, err := streamkey.DecodeStreamByVisibleAtValue(b); return err }},
		"scheduled":     {append(make([]byte, 60), 0, 0x80, 0x00, 0), func(b []byte) error { _, err := streamkey.DecodeStreamScheduled(b); return err }},
	}
	for name, c := range overlongCases {
		if c.decode(c.raw) == nil {
			t.Errorf("%s: non-minimal overlong varint length decoded", name)
		}
	}
}

func TestTheStreamKeysRefuseATenantIDWithTheEndByte(t *testing.T) {
	bad := keyspace.ForTenant(testTenantType, "a\x00b")
	var id [16]byte
	for name, build := range map[string]func() ([]byte, error){
		"counts":                  func() ([]byte, error) { return streamkey.StreamTenantStatsKey(1, bad) },
		"by seq":                  func() ([]byte, error) { return streamkey.StreamBySeqKey(1, bad, 1) },
		"by emitted_at":           func() ([]byte, error) { return streamkey.StreamByEmittedAtKey(1, bad, 0, 1) },
		"by visible_at":           func() ([]byte, error) { return streamkey.StreamByVisibleAtKey(1, bad, 0, 0, 1) },
		"scheduled by id":         func() ([]byte, error) { return streamkey.StreamSchedByIDKey(1, bad, id) },
		"scheduled by time":       func() ([]byte, error) { return streamkey.StreamSchedByTimeKey(1, bad, 0, 1) },
		"scheduled by name":       func() ([]byte, error) { return streamkey.StreamSchedByNameKey(1, bad, "n") },
		"scheduled by seq":        func() ([]byte, error) { return streamkey.StreamSchedBySeqKey(1, bad, 1) },
		"scheduled by emitted_at": func() ([]byte, error) { return streamkey.StreamSchedByEmittedAtKey(1, bad, 0, 1) },
		"tenant part":             func() ([]byte, error) { return streamkey.EncodeStreamTenantPart(bad) },
	} {
		if _, err := build(); err == nil {
			t.Errorf("%s took a tenant ID with the byte 00", name)
		}
	}
	if _, _, _, err := streamkey.DecodeStreamShardAgeKey(streamkey.StreamShardStatsKey(1)); err == nil {
		t.Error("DecodeStreamShardAgeKey read the key of the counts of a shard")
	}
	tenantKey := streamkey.StreamShardMinPosKey(1, 5, streamkey.StreamOwnerTenant)
	consumerKey := streamkey.StreamShardMinPosKey(1, 5, streamkey.StreamOwnerConsumer(7))
	unknown := append(bytes.Clone(tenantKey[:len(tenantKey)-1]), 0x7f)
	for name, key := range map[string][]byte{
		"an owner of a kind with no meaning": unknown,
		"a tenant with a consumer ID":        append(bytes.Clone(tenantKey), consumerKey[len(tenantKey):]...),
		"a Consumer with no consumer ID":     consumerKey[:len(tenantKey)],
		"a Consumer with a short ID":         consumerKey[:len(consumerKey)-1],
	} {
		if _, _, _, err := streamkey.DecodeStreamShardMinPosKey(key); err == nil {
			t.Errorf("DecodeStreamShardMinPosKey read %s", name)
		}
	}
}

// The sizes of the fixed values of the keys of a Stream are the lengths of
// the values that the encoders make.
func TestTheSizesOfTheFixedValuesOfAStreamAreTheLengthsOfTheirEncodings(t *testing.T) {
	for _, tc := range []struct {
		name      string
		size, got int
	}{
		{"StreamEventIDValueSize", streamkey.StreamEventIDValueSize, len(streamkey.EncodeStreamEventIDValue([16]byte{}))},
		{"StreamTenantStatsValueSize", streamkey.StreamTenantStatsValueSize, len(streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{}))},
		{"StreamShardStatsValueSize", streamkey.StreamShardStatsValueSize, len(streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{}))},
	} {
		if tc.size != tc.got {
			t.Errorf("%s = %d, want the length %d of the value", tc.name, tc.size, tc.got)
		}
	}
}
