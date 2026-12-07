package keyspace_test

import (
	"bytes"
	"math"
	"slices"
	"strings"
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
func eventKeys(t *testing.T, stream uint64, tenant keyspace.Tenant, seq uint64, at int64, id [16]byte, name string) []eventKey {
	k, sp := keyOf(t), spanOf(t)
	same := func(s uint64, tn keyspace.Tenant, err error) bool { return err == nil && s == stream && tn == tenant }
	stats := k(keyspace.StreamTenantStatsKey(stream, tenant))
	return []eventKey{
		{"counts", stats, keyspace.Span{Start: stats, End: append(bytes.Clone(stats), 0)}, func(b []byte) bool {
			s, tn, err := keyspace.DecodeStreamTenantStatsKey(b)
			return same(s, tn, err)
		}},
		{"by seq", k(keyspace.StreamBySeqKey(stream, tenant, seq)), sp(keyspace.StreamBySeqSpan(stream, tenant)), func(b []byte) bool {
			s, tn, q, err := keyspace.DecodeStreamBySeqKey(b)
			return same(s, tn, err) && q == seq
		}},
		{"by emitted_at", k(keyspace.StreamByEmittedAtKey(stream, tenant, at, seq)), sp(keyspace.StreamByEmittedAtSpan(stream, tenant)), func(b []byte) bool {
			s, tn, a, q, err := keyspace.DecodeStreamByEmittedAtKey(b)
			return same(s, tn, err) && a == at && q == seq
		}},
		{"by visible_at", k(keyspace.StreamByVisibleAtKey(stream, tenant, at, seq)), sp(keyspace.StreamByVisibleAtSpan(stream, tenant)), func(b []byte) bool {
			s, tn, a, q, err := keyspace.DecodeStreamByVisibleAtKey(b)
			return same(s, tn, err) && a == at && q == seq
		}},
		{"scheduled by id", k(keyspace.StreamSchedByIDKey(stream, tenant, id)), keyspace.Span{}, func(b []byte) bool {
			s, tn, e, err := keyspace.DecodeStreamSchedByIDKey(b)
			return same(s, tn, err) && e == id
		}},
		{"scheduled by time", k(keyspace.StreamSchedByTimeKey(stream, tenant, at, id)), sp(keyspace.StreamSchedByTimeSpan(stream, tenant)), func(b []byte) bool {
			s, tn, a, e, err := keyspace.DecodeStreamSchedByTimeKey(b)
			return same(s, tn, err) && a == at && e == id
		}},
		{"scheduled by name", k(keyspace.StreamSchedByNameKey(stream, tenant, name)), sp(keyspace.StreamSchedByNameSpan(stream, tenant)), func(b []byte) bool {
			s, tn, n, err := keyspace.DecodeStreamSchedByNameKey(b)
			return same(s, tn, err) && n == name
		}},
		{"scheduled by seq", k(keyspace.StreamSchedBySeqKey(stream, tenant, seq)), sp(keyspace.StreamSchedBySeqSpan(stream, tenant)), func(b []byte) bool {
			s, tn, q, err := keyspace.DecodeStreamSchedBySeqKey(b)
			return same(s, tn, err) && q == seq
		}},
		{"scheduled by emitted_at", k(keyspace.StreamSchedByEmittedAtKey(stream, tenant, at, seq)), sp(keyspace.StreamSchedByEmittedAtSpan(stream, tenant)), func(b []byte) bool {
			s, tn, a, q, err := keyspace.DecodeStreamSchedByEmittedAtKey(b)
			return same(s, tn, err) && a == at && q == seq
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
			tenant = keyspace.ForTenant(tid)
		}
		if _, err := keyspace.StreamBySeqKey(stream, tenant, seq); err != nil {
			if !hasTenant || !strings.Contains(tid, "\x00") {
				t.Fatalf("StreamBySeqKey(%d, %q, %d): %v", stream, tid, seq, err)
			}
			return
		}
		var id [16]byte
		copy(id[:], rawID)
		all := eventKeys(t, stream, tenant, seq, at, id, name)
		group := keyspace.StreamEventGroupSpan(stream)
		own := spanOf(t)(keyspace.StreamEventSpan(stream, tenant.Scope()))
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
				if spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.Buckets(0, keyspace.BucketCount))).Contains(k) {
					t.Fatalf("the key %x of no tenant is in the range of the buckets", k)
				}
				continue
			}
			b := keyspace.BucketOf(tid)
			if !spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.Buckets(b, b+1))).Contains(k) {
				t.Fatalf("the key %x is not in the range of the bucket %d of its tenant", k, b)
			}
			if spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.NoTenant().Scope())).Contains(k) {
				t.Fatalf("the key %x of a tenant is in the range of no tenant", k)
			}
			if spanOf(t)(keyspace.StreamEventSpan(stream, keyspace.ForTenant(tid+"x").Scope())).Contains(k) {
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
		age, sched := keyspace.StreamShardAgeKey(stream, at, n), keyspace.StreamShardSchedKey(stream, at, id)
		minPos, stats := keyspace.StreamShardMinPosKey(stream, n, keyspace.StreamOwnerTenant), keyspace.StreamShardStatsKey(stream)
		if s, a, q, err := keyspace.DecodeStreamShardAgeKey(age); err != nil || s != stream || a != at || q != n {
			t.Fatalf("DecodeStreamShardAgeKey = %d, %d, %d, %v", s, a, q, err)
		}
		if s, a, e, err := keyspace.DecodeStreamShardSchedKey(sched); err != nil || s != stream || a != at || e != id {
			t.Fatalf("DecodeStreamShardSchedKey = %d, %d, %x, %v", s, a, e, err)
		}
		if s, p, kind, err := keyspace.DecodeStreamShardMinPosKey(minPos); err != nil || s != stream || p != n || kind != keyspace.StreamOwnerTenant {
			t.Fatalf("DecodeStreamShardMinPosKey = %d, %d, %d, %v", s, p, kind, err)
		}
		spans := map[string]keyspace.Span{
			"age": keyspace.StreamShardAgeSpan(stream), "sched": keyspace.StreamShardSchedSpan(stream), "min pos": keyspace.StreamShardMinPosSpan(stream),
		}
		for name, k := range map[string][]byte{"age": age, "sched": sched, "min pos": minPos, "stats": stats} {
			if !keyspace.StreamMetaGroupSpan(stream).Contains(k) {
				t.Fatalf("the key %s is not in the range of its stream", name)
			}
			for other, span := range spans {
				if span.Contains(k) != (other == name) {
					t.Fatalf("the key %s is in the range of %s: %v", name, other, span.Contains(k))
				}
			}
		}
		for _, decode := range []func([]byte) error{
			func(b []byte) error { _, _, _, err := keyspace.DecodeStreamShardAgeKey(b); return err },
			func(b []byte) error { _, _, _, err := keyspace.DecodeStreamShardSchedKey(b); return err },
			func(b []byte) error { _, _, _, err := keyspace.DecodeStreamShardMinPosKey(b); return err },
		} {
			n := 0
			for _, k := range [][]byte{age, sched, minPos, stats} {
				if decode(k) == nil {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("a decoder of the keys of a shard reads %d of the 4 kinds of keys, want 1", n)
			}
		}
		tenant := keyspace.NoTenant()
		if hasTenant {
			tenant = keyspace.ForTenant(tid)
		}
		part, err := keyspace.EncodeStreamTenantPart(tenant)
		if err != nil {
			if !hasTenant || !strings.Contains(tid, "\x00") {
				t.Fatalf("EncodeStreamTenantPart(%q): %v", tid, err)
			}
			return
		}
		if got, err := keyspace.DecodeStreamTenantPart(part); err != nil || got != tenant {
			t.Fatalf("DecodeStreamTenantPart = %v, %v, want %v", got, err, tenant)
		}
		if _, err := keyspace.DecodeStreamTenantPart(append(part, 'x')); err == nil {
			t.Fatal("DecodeStreamTenantPart read a part with a byte after the tenant")
		}
	})
}

// The keys of each index are in the order of their parts: the times, also
// before the epoch, then the sequence numbers or the event IDs; the names;
// and the positions.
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
	idOf := func(n uint64) [16]byte {
		var id [16]byte
		id[0], id[15] = byte(n>>56), byte(n)
		id[1], id[14] = byte(n>>48), byte(n>>8)
		return id
	}
	tenant := keyspace.ForTenant("t")
	k := keyOf(t)
	for name, key := range map[string]func(at) []byte{
		"by emitted_at":           func(a at) []byte { return k(keyspace.StreamByEmittedAtKey(9, tenant, a.time, a.n)) },
		"by visible_at":           func(a at) []byte { return k(keyspace.StreamByVisibleAtKey(9, tenant, a.time, a.n)) },
		"scheduled by emitted_at": func(a at) []byte { return k(keyspace.StreamSchedByEmittedAtKey(9, tenant, a.time, a.n)) },
		"scheduled by time":       func(a at) []byte { return k(keyspace.StreamSchedByTimeKey(9, tenant, a.time, idOf(a.n))) },
		"oldest visible":          func(a at) []byte { return keyspace.StreamShardAgeKey(9, a.time, a.n) },
		"next scheduled":          func(a at) []byte { return keyspace.StreamShardSchedKey(9, a.time, idOf(a.n)) },
		"by seq":                  func(a at) []byte { return k(keyspace.StreamBySeqKey(9, tenant, uint64(a.time)^1<<63)) },
		"min pos": func(a at) []byte {
			return keyspace.StreamShardMinPosKey(9, uint64(a.time)^1<<63, keyspace.StreamOwnerTenant)
		},
	} {
		got := slices.Clone(want)
		slices.Reverse(got)
		slices.SortStableFunc(got, func(a, b at) int { return bytes.Compare(key(a), key(b)) })
		if name == "by seq" || name == "min pos" {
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
		return bytes.Compare(k(keyspace.StreamSchedByNameKey(9, tenant, a)), k(keyspace.StreamSchedByNameKey(9, tenant, b)))
	})
	if !slices.Equal(got, names) {
		t.Errorf("the keys by name sort as %q, want %q", got, names)
	}
}

// Each value of the keys of a stream decodes to the fields that built it,
// for the extreme values of its fields.
func TestTheStreamValuesKeepTheirFields(t *testing.T) {
	ref := keyspace.StreamEventRef{Pos: math.MaxUint64 - 3, Size: math.MaxUint32}
	id := [16]byte{0xff, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0}
	bySeq := keyspace.StreamBySeqValue{StreamEventRef: ref, EmittedAt: math.MinInt64, VisibleAt: math.MaxInt64}
	if got, err := keyspace.DecodeStreamBySeqValue(keyspace.EncodeStreamBySeqValue(bySeq)); err != nil || got != bySeq {
		t.Errorf("by seq: %+v, %v, want %+v", got, err, bySeq)
	}
	byEmitted := keyspace.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: -42}
	if got, err := keyspace.DecodeStreamByEmittedAtValue(keyspace.EncodeStreamByEmittedAtValue(byEmitted)); err != nil || got != byEmitted {
		t.Errorf("by emitted_at: %+v, %v, want %+v", got, err, byEmitted)
	}
	for _, ok := range []struct {
		has bool
		key string
	}{{false, ""}, {true, ""}, {true, "order:\x00:7"}, {true, strings.Repeat("k", 300)}} {
		byVisible := keyspace.StreamByVisibleAtValue{StreamEventRef: ref, EmittedAt: -1, EventID: id, Type: "invoice.paid", HasOrderingKey: ok.has, OrderingKey: ok.key}
		if got, err := keyspace.DecodeStreamByVisibleAtValue(keyspace.EncodeStreamByVisibleAtValue(byVisible)); err != nil || got != byVisible {
			t.Errorf("by visible_at: %+v, %v, want %+v", got, err, byVisible)
		}
		for _, name := range []struct {
			has  bool
			name string
		}{{false, ""}, {true, "n"}, {true, strings.Repeat("\x00", 255)}} {
			sched := keyspace.StreamScheduled{
				StreamEventRef: ref, Seq: math.MaxUint64, EmittedAt: math.MinInt64, VisibleAt: math.MaxInt64, AfterMicros: 1, Token: math.MaxUint64,
				HasName: name.has, Name: name.name, Type: "", HasOrderingKey: ok.has, OrderingKey: ok.key,
			}
			if got, err := keyspace.DecodeStreamScheduled(keyspace.EncodeStreamScheduled(sched)); err != nil || got != sched {
				t.Errorf("scheduled: %+v, %v, want %+v", got, err, sched)
			}
		}
	}
	if got, err := keyspace.DecodeStreamEventIDValue(keyspace.EncodeStreamEventIDValue(id)); err != nil || got != id {
		t.Errorf("event ID: %x, %v, want %x", got, err, id)
	}
	ts := keyspace.StreamTenantStats{
		VisibleCount: 3, VisibleBytes: 1 << 40, OldestVisibleAt: math.MinInt64, OldestVisibleSeq: 7,
		ScheduledCount: math.MaxUint64, ScheduledBytes: 5, NextScheduledAt: math.MaxInt64, NextScheduledID: id, MinLivePos: math.MaxUint64 - 1,
	}
	if got, err := keyspace.DecodeStreamTenantStats(keyspace.EncodeStreamTenantStats(ts)); err != nil || got != ts {
		t.Errorf("counts of a tenant: %+v, %v, want %+v", got, err, ts)
	}
	ss := keyspace.StreamShardStats{NextSeq: math.MaxUint64, VisibleCount: 1, VisibleBytes: 2, ScheduledCount: 3, ScheduledBytes: 4}
	if got, err := keyspace.DecodeStreamShardStats(keyspace.EncodeStreamShardStats(ss)); err != nil || got != ss {
		t.Errorf("counts of a shard: %+v, %v, want %+v", got, err, ss)
	}
	if n, b := ts.Events(); n != 2 || b != 1<<40+5 {
		t.Errorf("the events of a tenant are %d of %d bytes, want the sums of the visible and the scheduled ones", n, b)
	}
}

// A value of the wrong size, a string field that runs past the end, an
// optional field with a flag other than 0 and 1, or a byte after the last
// field does not decode.
func TestTheStreamValuesRefuseBrokenBytes(t *testing.T) {
	sched := keyspace.EncodeStreamScheduled(keyspace.StreamScheduled{HasName: true, Name: "n", Type: "t", HasOrderingKey: true, OrderingKey: "k"})
	byVisible := keyspace.EncodeStreamByVisibleAtValue(keyspace.StreamByVisibleAtValue{Type: "t", HasOrderingKey: true, OrderingKey: "k"})
	decoders := map[string]func([]byte) error{
		"by seq":             func(b []byte) error { _, err := keyspace.DecodeStreamBySeqValue(b); return err },
		"by emitted_at":      func(b []byte) error { _, err := keyspace.DecodeStreamByEmittedAtValue(b); return err },
		"by visible_at":      func(b []byte) error { _, err := keyspace.DecodeStreamByVisibleAtValue(b); return err },
		"scheduled":          func(b []byte) error { _, err := keyspace.DecodeStreamScheduled(b); return err },
		"event ID":           func(b []byte) error { _, err := keyspace.DecodeStreamEventIDValue(b); return err },
		"counts of a tenant": func(b []byte) error { _, err := keyspace.DecodeStreamTenantStats(b); return err },
		"counts of a shard":  func(b []byte) error { _, err := keyspace.DecodeStreamShardStats(b); return err },
		"tenant part":        func(b []byte) error { _, err := keyspace.DecodeStreamTenantPart(b); return err },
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
}

func TestTheStreamKeysRefuseATenantIDWithTheEndByte(t *testing.T) {
	bad := keyspace.ForTenant("a\x00b")
	var id [16]byte
	for name, build := range map[string]func() ([]byte, error){
		"counts":                  func() ([]byte, error) { return keyspace.StreamTenantStatsKey(1, bad) },
		"by seq":                  func() ([]byte, error) { return keyspace.StreamBySeqKey(1, bad, 1) },
		"by emitted_at":           func() ([]byte, error) { return keyspace.StreamByEmittedAtKey(1, bad, 0, 1) },
		"by visible_at":           func() ([]byte, error) { return keyspace.StreamByVisibleAtKey(1, bad, 0, 1) },
		"scheduled by id":         func() ([]byte, error) { return keyspace.StreamSchedByIDKey(1, bad, id) },
		"scheduled by time":       func() ([]byte, error) { return keyspace.StreamSchedByTimeKey(1, bad, 0, id) },
		"scheduled by name":       func() ([]byte, error) { return keyspace.StreamSchedByNameKey(1, bad, "n") },
		"scheduled by seq":        func() ([]byte, error) { return keyspace.StreamSchedBySeqKey(1, bad, 1) },
		"scheduled by emitted_at": func() ([]byte, error) { return keyspace.StreamSchedByEmittedAtKey(1, bad, 0, 1) },
		"tenant part":             func() ([]byte, error) { return keyspace.EncodeStreamTenantPart(bad) },
	} {
		if _, err := build(); err == nil {
			t.Errorf("%s took a tenant ID with the byte 00", name)
		}
	}
	if _, _, _, err := keyspace.DecodeStreamShardAgeKey(keyspace.StreamShardStatsKey(1)); err == nil {
		t.Error("DecodeStreamShardAgeKey read the key of the counts of a shard")
	}
	unknown := keyspace.StreamShardMinPosKey(1, 5, keyspace.StreamOwnerKind(0x7f))
	if _, _, _, err := keyspace.DecodeStreamShardMinPosKey(unknown); err == nil {
		t.Error("DecodeStreamShardMinPosKey read an owner of a kind with no meaning")
	}
}
