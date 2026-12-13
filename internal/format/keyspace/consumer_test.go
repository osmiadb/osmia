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

// consumerKeys returns one key of each index of the state of the Consumer
// for the tenant, built from the parts, with the range of its index and a
// check that its decoder reads it back to the parts. shard says that the key
// holds the state of the shard, under the prefix of no tenant.
func consumerKeys(t *testing.T, consumer uint64, tenant keyspace.Tenant, at int64, n uint64, id [16]byte, name string) []struct {
	name    string
	key     []byte
	span    keyspace.Span
	shard   bool
	decodes func([]byte) bool
} {
	k, sp := keyOf(t), spanOf(t)
	same := func(c uint64, tn keyspace.Tenant, err error) bool { return err == nil && c == consumer && tn == tenant }
	stats := k(keyspace.ConsumerTenantStatsKey(consumer, tenant))
	meta := keyspace.ConsumerShardMetaKey(consumer)
	type ck = struct {
		name    string
		key     []byte
		span    keyspace.Span
		shard   bool
		decodes func([]byte) bool
	}
	return []ck{
		{"shard meta", meta, keyspace.Span{Start: meta, End: append(bytes.Clone(meta), 0)}, true, func(b []byte) bool {
			c, err := keyspace.DecodeConsumerShardMetaKey(b)
			return err == nil && c == consumer
		}},
		{"dlq age", k(keyspace.ConsumerDLQAgeKey(consumer, at, tenant)), keyspace.ConsumerDLQAgeSpan(consumer), true, func(b []byte) bool {
			c, a, tn, err := keyspace.DecodeConsumerDLQAgeKey(b)
			return err == nil && c == consumer && a == at && tn == tenant
		}},
		{"counts", stats, keyspace.Span{Start: stats, End: append(bytes.Clone(stats), 0)}, false, func(b []byte) bool {
			c, tn, err := keyspace.DecodeConsumerTenantStatsKey(b)
			return same(c, tn, err)
		}},
		{"pending", k(keyspace.ConsumerPendingKey(consumer, tenant, keyspace.ConsumerQueuePos{QueuedAt: at, Gen: ^n, Seq: n}, id)), sp(keyspace.ConsumerPendingSpan(consumer, tenant)), false, func(b []byte) bool {
			c, tn, pos, e, err := keyspace.DecodeConsumerPendingKey(b)
			return same(c, tn, err) && pos == keyspace.ConsumerQueuePos{QueuedAt: at, Gen: ^n, Seq: n} && e == id
		}},
		{"inflight", k(keyspace.ConsumerInflightKey(consumer, tenant, id)), sp(keyspace.ConsumerInflightSpan(consumer, tenant)), false, func(b []byte) bool {
			c, tn, e, err := keyspace.DecodeConsumerInflightKey(b)
			return same(c, tn, err) && e == id
		}},
		{"timer", k(keyspace.ConsumerTimerKey(consumer, tenant, at, n, id)), sp(keyspace.ConsumerTimerSpan(consumer, tenant)), false, func(b []byte) bool {
			c, tn, a, q, e, err := keyspace.DecodeConsumerTimerKey(b)
			return same(c, tn, err) && a == at && q == n && e == id
		}},
		{"ordering", k(keyspace.ConsumerOrderingKey(consumer, tenant, name)), sp(keyspace.ConsumerOrderingSpan(consumer, tenant)), false, func(b []byte) bool {
			c, tn, o, err := keyspace.DecodeConsumerOrderingKey(b)
			return same(c, tn, err) && o == name
		}},
		{"dlq", k(keyspace.ConsumerDLQKey(consumer, tenant, at, id)), sp(keyspace.ConsumerDLQSpan(consumer, tenant)), false, func(b []byte) bool {
			c, tn, a, e, err := keyspace.DecodeConsumerDLQKey(b)
			return same(c, tn, err) && a == at && e == id
		}},
		{"dlq by id", k(keyspace.ConsumerDLQByIDKey(consumer, tenant, id)), sp(keyspace.ConsumerDLQByIDSpan(consumer, tenant)), false, func(b []byte) bool {
			c, tn, e, err := keyspace.DecodeConsumerDLQByIDKey(b)
			return same(c, tn, err) && e == id
		}},
		{"dlq held pos", k(keyspace.ConsumerHeldPosKey(consumer, tenant, keyspace.HeldByDLQ, n)), sp(keyspace.ConsumerHeldPosSpan(consumer, tenant, keyspace.HeldByDLQ)), false, func(b []byte) bool {
			c, tn, h, p, err := keyspace.DecodeConsumerHeldPosKey(b)
			return same(c, tn, err) && h == keyspace.HeldByDLQ && p == n
		}},
		{"redriven held pos", k(keyspace.ConsumerHeldPosKey(consumer, tenant, keyspace.HeldByRedrive, n)), sp(keyspace.ConsumerHeldPosSpan(consumer, tenant, keyspace.HeldByRedrive)), false, func(b []byte) bool {
			c, tn, h, p, err := keyspace.DecodeConsumerHeldPosKey(b)
			return same(c, tn, err) && h == keyspace.HeldByRedrive && p == n
		}},
		{"seek skip", k(keyspace.ConsumerSeekSkipKey(consumer, tenant, at, n)), sp(keyspace.ConsumerSeekSkipSpan(consumer, tenant)), false, func(b []byte) bool {
			c, tn, a, q, err := keyspace.DecodeConsumerSeekSkipKey(b)
			return same(c, tn, err) && a == at && q == n
		}},
		{"seek", k(keyspace.ConsumerSeekKey(consumer, tenant)), keyspace.ConsumerSeekSpan(consumer), true, func(b []byte) bool {
			c, tn, err := keyspace.DecodeConsumerSeekKey(b)
			return err == nil && c == consumer && tn == tenant
		}},
	}
}

// transient reports whether the key with the name name of consumerKeys is
// a key that a SEEK replaces.
func transient(name string) bool {
	switch name {
	case "pending", "inflight", "timer", "ordering", "redriven held pos", "seek skip":
		return true
	}
	return false
}

// Each key of the state of a Consumer decodes to the parts that built it, and
// no decoder of another index reads it. It is in the range of its Consumer
// and in the range of its own index alone. A key of the state of a tenant is
// in the range of the state of its tenant, and of no other tenant, and in
// the range that a SEEK replaces when it is a key of the events in process
// or of the positions that they hold, and not when it is a key of the
// counts or of the DLQ. A key of the state of the shard has the prefix of
// no tenant, is in no range of the state of a tenant, and comes after every
// key of the tenants when it names a tenant.
func FuzzConsumerKeys(f *testing.F) {
	f.Add(uint64(1), true, "tenant-a", int64(0), uint64(1), []byte("id"), "order:1")
	f.Add(uint64(0xf7), false, "", int64(math.MinInt64), uint64(math.MaxUint64), []byte{}, "")
	f.Add(uint64(math.MaxUint64), true, "\xff\xfe", int64(math.MaxInt64), uint64(0), bytes.Repeat([]byte{0xff}, 16), "a\x00b")
	f.Fuzz(func(t *testing.T, consumer uint64, hasTenant bool, tid string, at int64, n uint64, rawID []byte, name string) {
		tenant := keyspace.NoTenant()
		if hasTenant {
			tenant = keyspace.ForTenant(testTenantType, tid)
		}
		if _, err := keyspace.ConsumerTenantStatsKey(consumer, tenant); err != nil {
			if !hasTenant || !strings.Contains(tid, "\x00") {
				t.Fatalf("ConsumerTenantStatsKey(%d, %q): %v", consumer, tid, err)
			}
			return
		}
		var id [16]byte
		copy(id[:], rawID)
		all := consumerKeys(t, consumer, tenant, at, n, id, name)
		group := keyspace.ConsumerStateGroupSpan(consumer)
		own := spanOf(t)(keyspace.ConsumerTenantStateSpan(consumer, tenant))
		noTenant := spanOf(t)(keyspace.ConsumerStateSpan(consumer, keyspace.NoTenant().Scope()))
		for _, ck := range all {
			for _, other := range all {
				if got := other.decodes(ck.key); got != (other.name == ck.name) {
					t.Fatalf("the decoder %s reads the key %s: %v", other.name, ck.name, got)
				}
				if other.span.Contains(ck.key) != (other.name == ck.name) {
					t.Fatalf("the key %s is in the range of the index %s", ck.name, other.name)
				}
			}
			if kind, gid, ok := keyspace.GroupID(ck.key); !ok || kind != keys.ConsumerState || gid != consumer {
				t.Fatalf("GroupID(%x) = %s, %d, %v, want consumer_state %d", ck.key, kind.Name(), gid, ok, consumer)
			}
			if !group.Contains(ck.key) {
				t.Fatalf("the key %s is not in the range of its Consumer", ck.name)
			}
			tail := keyspace.ConsumerShardTailSpan(consumer)
			if ck.shard {
				if !noTenant.Contains(ck.key) || own.Contains(ck.key) {
					t.Fatalf("the key %s of the shard is not under the prefix of no tenant alone", ck.name)
				}
				if tail.Contains(ck.key) != (ck.name != "shard meta") {
					t.Fatalf("the key %s of the shard is in the tail of the keys of the shard: %v", ck.name, tail.Contains(ck.key))
				}
				continue
			}
			if !own.Contains(ck.key) || tail.Contains(ck.key) {
				t.Fatalf("the key %s is not in the range of the state of its tenant alone", ck.name)
			}
			if got := spanOf(t)(keyspace.ConsumerTransientSpan(consumer, tenant)).Contains(ck.key); got != transient(ck.name) {
				t.Fatalf("the key %s is in the range that a SEEK replaces: %v", ck.name, got)
			}
			if hasTenant && (noTenant.Contains(ck.key) || spanOf(t)(keyspace.ConsumerTenantStateSpan(consumer, keyspace.ForTenant(testTenantType, tid+"x"))).Contains(ck.key)) {
				t.Fatalf("the key %s is in the range of another tenant", ck.name)
			}
		}
	})
}

// The keys of each index are in the order of their parts: the times, also
// before the epoch, then the sequence numbers, then the event IDs, with the
// queue_gen between the time and the sequence number of the events that
// wait for a delivery; the
// ordering keys; the positions of each holder; the times and then the
// sequence numbers of the events that a SEEK does not give; and the times
// and then the tenants of the oldest events in the DLQ.
func TestTheConsumerKeysAreInTheOrderOfTheirParts(t *testing.T) {
	type at struct {
		time int64
		n    uint64
		id   byte
	}
	var want []at
	for _, tm := range []int64{math.MinInt64, -1, 0, 1, math.MaxInt64} {
		for _, n := range []uint64{0, 1, 0x100, math.MaxUint64} {
			for _, id := range []byte{0, 1, 0xff} {
				want = append(want, at{tm, n, id})
			}
		}
	}
	tenant := keyspace.ForTenant(testTenantType, "t")
	k := keyOf(t)
	ident := func(b byte) [16]byte { return [16]byte{b, 15: b} }
	for name, key := range map[string]func(at) []byte{
		"pending": func(a at) []byte {
			return k(keyspace.ConsumerPendingKey(4, tenant, keyspace.ConsumerQueuePos{QueuedAt: a.time, Seq: a.n}, ident(a.id)))
		},
		"timer": func(a at) []byte { return k(keyspace.ConsumerTimerKey(4, tenant, a.time, a.n, ident(a.id))) },
	} {
		got := slices.Clone(want)
		slices.Reverse(got)
		slices.SortStableFunc(got, func(a, b at) int { return bytes.Compare(key(a), key(b)) })
		if !slices.Equal(got, want) {
			t.Errorf("the keys %s sort as %v, want %v", name, got, want)
		}
	}
	queue := []keyspace.ConsumerQueuePos{
		{QueuedAt: -1, Gen: math.MaxUint64, Seq: math.MaxUint64}, {QueuedAt: 0, Seq: math.MaxUint64},
		{QueuedAt: 0, Gen: 1}, {QueuedAt: 0, Gen: 1, Seq: 1}, {QueuedAt: 0, Gen: 2}, {QueuedAt: 1},
	}
	gotQueue := slices.Clone(queue)
	slices.Reverse(gotQueue)
	slices.SortFunc(gotQueue, func(a, b keyspace.ConsumerQueuePos) int {
		return bytes.Compare(k(keyspace.ConsumerPendingKey(4, tenant, a, ident(9))), k(keyspace.ConsumerPendingKey(4, tenant, b, ident(9))))
	})
	if !slices.Equal(gotQueue, queue) {
		t.Errorf("the keys of the events that wait for a delivery sort as %v, want %v", gotQueue, queue)
	}
	var dlqWant []at
	for _, a := range want {
		if a.n == 0 {
			dlqWant = append(dlqWant, a)
		}
	}
	got := slices.Clone(dlqWant)
	slices.Reverse(got)
	slices.SortStableFunc(got, func(a, b at) int {
		return bytes.Compare(k(keyspace.ConsumerDLQKey(4, tenant, a.time, ident(a.id))), k(keyspace.ConsumerDLQKey(4, tenant, b.time, ident(b.id))))
	})
	if !slices.Equal(got, dlqWant) {
		t.Errorf("the keys of the DLQ sort as %v, want %v", got, dlqWant)
	}
	positions := []uint64{0, 1, 0xff, 0x100, math.MaxUint64}
	for _, h := range []keyspace.ConsumerHolder{keyspace.HeldByDLQ, keyspace.HeldByRedrive} {
		gotPos := slices.Clone(positions)
		slices.Reverse(gotPos)
		slices.SortFunc(gotPos, func(a, b uint64) int {
			return bytes.Compare(k(keyspace.ConsumerHeldPosKey(4, tenant, h, a)), k(keyspace.ConsumerHeldPosKey(4, tenant, h, b)))
		})
		if !slices.Equal(gotPos, positions) {
			t.Errorf("the keys of the positions that %d holds sort as %v, want %v", h, gotPos, positions)
		}
	}
	var skipWant []at
	for _, a := range want {
		if a.id == 0 {
			skipWant = append(skipWant, a)
		}
	}
	gotSkip := slices.Clone(skipWant)
	slices.Reverse(gotSkip)
	slices.SortStableFunc(gotSkip, func(a, b at) int {
		return bytes.Compare(k(keyspace.ConsumerSeekSkipKey(4, tenant, a.time, a.n)), k(keyspace.ConsumerSeekSkipKey(4, tenant, b.time, b.n)))
	})
	if !slices.Equal(gotSkip, skipWant) {
		t.Errorf("the keys of the events that a SEEK does not give sort as %v, want %v", gotSkip, skipWant)
	}
	names := []string{"", "\x00", "\x00\x01", "a", "a\x00b", "ab", "\xff"}
	gotNames := slices.Clone(names)
	slices.Reverse(gotNames)
	slices.SortFunc(gotNames, func(a, b string) int {
		return bytes.Compare(k(keyspace.ConsumerOrderingKey(4, tenant, a)), k(keyspace.ConsumerOrderingKey(4, tenant, b)))
	})
	if !slices.Equal(gotNames, names) {
		t.Errorf("the keys of the ordering keys sort as %q, want %q", gotNames, names)
	}
	type age struct {
		time   int64
		tenant keyspace.Tenant
	}
	ages := []age{{-1, keyspace.ForTenant(testTenantType, "a")}, {0, keyspace.ForTenant(testTenantType, "a")}, {0, keyspace.NoTenant()}, {5, keyspace.ForTenant(testTenantType, "b")}}
	gotAges := slices.Clone(ages)
	slices.Reverse(gotAges)
	slices.SortStableFunc(gotAges, func(a, b age) int {
		return bytes.Compare(k(keyspace.ConsumerDLQAgeKey(4, a.time, a.tenant)), k(keyspace.ConsumerDLQAgeKey(4, b.time, b.tenant)))
	})
	for i := 1; i < len(gotAges); i++ {
		if gotAges[i-1].time > gotAges[i].time {
			t.Errorf("the keys of the oldest events in the DLQ sort %v before %v", gotAges[i-1], gotAges[i])
		}
	}
}

// Each value of the state of a Consumer decodes to the fields that built it,
// for the extreme values of its fields.
func TestTheConsumerValuesKeepTheirFields(t *testing.T) {
	meta := keyspace.ConsumerShardMeta{
		StartVisibleAt: math.MinInt64, LatestMode: true, BackfillDone: true, ShardInflightCount: 1,
		ShardDLQCount: math.MaxUint64, ShardDLQBytes: 3, DroppedUnconsumedCount: 4, DLQDroppedCount: math.MaxUint64 - 1,
		RedrivenCount: math.MaxUint64 - 2,
	}
	for _, m := range []keyspace.ConsumerShardMeta{meta, {}, {BackfillDone: true}} {
		if got, err := keyspace.DecodeConsumerShardMeta(keyspace.EncodeConsumerShardMeta(m)); err != nil || got != m {
			t.Errorf("shard meta: %+v, %v, want %+v", got, err, m)
		}
	}
	stats := keyspace.ConsumerTenantStats{
		SeekEpoch: math.MaxUint64, LagCount: 1, InflightCount: 2, BlockedKeyCount: 3, DLQCount: 4, DLQBytes: 5,
		OldestPendingAt: math.MinInt64, OldestDLQAt: math.MaxInt64, HeldCount: 6, MinHeldPos: math.MaxUint64 - 7,
		LastQueuedAt: math.MinInt64 + 1, LastQueueGen: math.MaxUint64 - 9,
		SeekFloor: keyspace.SeekFloorSeq, SeekFloorAt: math.MinInt64 + 2, SeekFloorSeq: math.MaxUint64 - 10,
		HasSeekBackfill: true, SeekBackfillAt: math.MaxInt64 - 1, SeekBackfillSeq: math.MaxUint64 - 11, SeekBackfillUntil: math.MinInt64,
	}
	for _, st := range []keyspace.ConsumerTenantStats{stats, {}, {SeekFloor: keyspace.SeekFloorTime, SeekFloorAt: -1}} {
		if got, err := keyspace.DecodeConsumerTenantStats(keyspace.EncodeConsumerTenantStats(st)); err != nil || got != st {
			t.Errorf("counts of a tenant: %+v, %v, want %+v", got, err, st)
		}
	}
	ref := keyspace.StreamEventRef{Pos: math.MaxUint64, Size: math.MaxUint32}
	for _, ok := range []struct {
		has bool
		key string
	}{{false, ""}, {true, ""}, {true, strings.Repeat("k\x00", 200)}} {
		ev := keyspace.ConsumerEvent{StreamEventRef: ref, Seq: math.MaxUint64, EmittedAt: math.MinInt64, VisibleAt: math.MaxInt64, Type: "invoice.paid", HasOrderingKey: ok.has, OrderingKey: ok.key}
		for _, redrive := range []bool{false, true} {
			for _, lastErr := range []struct {
				has bool
				s   string
			}{{false, ""}, {true, ""}, {true, "payment API timeout"}} {
				p := keyspace.ConsumerPending{Event: ev, RedriveCount: math.MaxUint64, FromRedrive: redrive, HasLastError: lastErr.has, LastError: lastErr.s}
				if got, err := keyspace.DecodeConsumerPending(keyspace.EncodeConsumerPending(p)); err != nil || got != p {
					t.Errorf("pending: %+v, %v, want %+v", got, err, p)
				}
				f := keyspace.ConsumerInflight{
					Event: ev, DueAt: -5, RetryWaiting: !redrive, AckWaitMicros: math.MaxInt64, DeliveredAt: math.MinInt64 + 1, Token: math.MaxUint64, DeliverCount: 7,
					RedriveCount: 8, HasLastError: lastErr.has, LastError: lastErr.s, FromRedrive: redrive,
				}
				if got, err := keyspace.DecodeConsumerInflight(keyspace.EncodeConsumerInflight(f)); err != nil || got != f {
					t.Errorf("inflight: %+v, %v, want %+v", got, err, f)
				}
				for _, reason := range []keyspace.DeadLetterReason{keyspace.DeadLetterMaxDeliver, keyspace.DeadLetterTerm} {
					d := keyspace.ConsumerDeadLetter{Event: ev, Reason: reason, HasLastError: lastErr.has, LastError: lastErr.s, DeliverCount: math.MaxUint64, RedriveCount: 1}
					if got, err := keyspace.DecodeConsumerDeadLetter(keyspace.EncodeConsumerDeadLetter(d)); err != nil || got != d {
						t.Errorf("dead letter: %+v, %v, want %+v", got, err, d)
					}
				}
			}
		}
	}
	if got, err := keyspace.DecodeConsumerTimeValue(keyspace.EncodeConsumerTimeValue(math.MinInt64)); err != nil || got != math.MinInt64 {
		t.Errorf("time: %d, %v", got, err)
	}
	if got, err := keyspace.DecodeConsumerHeldCount(keyspace.EncodeConsumerHeldCount(math.MaxUint64)); err != nil || got != math.MaxUint64 {
		t.Errorf("held count: %d, %v", got, err)
	}
}

// A value of the wrong size, a value that ends early, a byte after the last
// field, a flag, a reason, or a bound of a SEEK with no meaning, and a held
// count of 0 do not decode.
func TestTheConsumerValuesRefuseBrokenBytes(t *testing.T) {
	ev := keyspace.ConsumerEvent{Type: "t", HasOrderingKey: true, OrderingKey: "k"}
	variable := map[string]struct {
		good   []byte
		decode func([]byte) error
		// flag is the offset from the end of the byte of flags or of the
		// reason.
		flag int
	}{
		"pending": {keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev, FromRedrive: true}), func(b []byte) error { _, err := keyspace.DecodeConsumerPending(b); return err }, 1},
		"inflight": {keyspace.EncodeConsumerInflight(keyspace.ConsumerInflight{Event: ev, HasLastError: true, LastError: "e"}), func(b []byte) error {
			_, err := keyspace.DecodeConsumerInflight(b)
			return err
		}, 4},
		"dead letter": {keyspace.EncodeConsumerDeadLetter(keyspace.ConsumerDeadLetter{Event: ev, Reason: keyspace.DeadLetterTerm, HasLastError: true, LastError: "e"}), func(b []byte) error {
			_, err := keyspace.DecodeConsumerDeadLetter(b)
			return err
		}, 4},
	}
	for name, c := range variable {
		if err := c.decode(c.good); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for n := range len(c.good) {
			if c.decode(c.good[:n]) == nil {
				t.Errorf("%s: the first %d of the %d bytes decoded", name, n, len(c.good))
			}
		}
		if c.decode(append(bytes.Clone(c.good), 0)) == nil {
			t.Errorf("%s: the value with a byte after its last field decoded", name)
		}
		bad := bytes.Clone(c.good)
		bad[len(bad)-c.flag] = 0x80
		if c.decode(bad) == nil {
			t.Errorf("%s: the value with a flag or a reason of 0x80 decoded", name)
		}
	}
	fixed := map[string]func([]byte) error{
		"shard meta":  func(b []byte) error { _, err := keyspace.DecodeConsumerShardMeta(b); return err },
		"counts":      func(b []byte) error { _, err := keyspace.DecodeConsumerTenantStats(b); return err },
		"time":        func(b []byte) error { _, err := keyspace.DecodeConsumerTimeValue(b); return err },
		"held count":  func(b []byte) error { _, err := keyspace.DecodeConsumerHeldCount(b); return err },
		"ordering id": func(b []byte) error { _, err := keyspace.DecodeStreamEventIDValue(b); return err },
	}
	for name, decode := range fixed {
		for _, b := range [][]byte{nil, make([]byte, 7), make([]byte, 97)} {
			if decode(b) == nil {
				t.Errorf("%s: the value of %d bytes decoded", name, len(b))
			}
		}
	}
	flags := keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{})
	flags[8] = 0x04
	if _, err := keyspace.DecodeConsumerShardMeta(flags); err == nil {
		t.Error("shard meta: the value with a flag of 0x04 decoded")
	}
	counts := keyspace.EncodeConsumerTenantStats(keyspace.ConsumerTenantStats{})
	for _, bad := range []struct {
		at int
		b  byte
	}{{96, 3}, {97, 0x02}} {
		b := bytes.Clone(counts)
		b[bad.at] = bad.b
		if _, err := keyspace.DecodeConsumerTenantStats(b); err == nil {
			t.Errorf("counts: the value with the byte %#02x at %d decoded", bad.b, bad.at)
		}
	}
	if _, err := keyspace.DecodeConsumerHeldCount(keyspace.EncodeConsumerHeldCount(0)); err == nil {
		t.Error("held count: the count 0 decoded")
	}
}

func TestTheConsumerKeysRefuseATenantIDWithTheEndByte(t *testing.T) {
	bad := keyspace.ForTenant(testTenantType, "a\x00b")
	var id [16]byte
	for name, build := range map[string]func() ([]byte, error){
		"counts": func() ([]byte, error) { return keyspace.ConsumerTenantStatsKey(1, bad) },
		"pending": func() ([]byte, error) {
			return keyspace.ConsumerPendingKey(1, bad, keyspace.ConsumerQueuePos{Seq: 1}, id)
		},
		"inflight":  func() ([]byte, error) { return keyspace.ConsumerInflightKey(1, bad, id) },
		"timer":     func() ([]byte, error) { return keyspace.ConsumerTimerKey(1, bad, 0, 1, id) },
		"ordering":  func() ([]byte, error) { return keyspace.ConsumerOrderingKey(1, bad, "o") },
		"dlq":       func() ([]byte, error) { return keyspace.ConsumerDLQKey(1, bad, 0, id) },
		"dlq by id": func() ([]byte, error) { return keyspace.ConsumerDLQByIDKey(1, bad, id) },
		"held pos":  func() ([]byte, error) { return keyspace.ConsumerHeldPosKey(1, bad, keyspace.HeldByRedrive, 1) },
		"seek skip": func() ([]byte, error) { return keyspace.ConsumerSeekSkipKey(1, bad, 0, 1) },
		"seek":      func() ([]byte, error) { return keyspace.ConsumerSeekKey(1, bad) },
		"dlq age":   func() ([]byte, error) { return keyspace.ConsumerDLQAgeKey(1, 0, bad) },
		"span": func() ([]byte, error) {
			s, err := keyspace.ConsumerTenantStateSpan(1, bad)
			return s.Start, err
		},
		"transient": func() ([]byte, error) {
			s, err := keyspace.ConsumerTransientSpan(1, bad)
			return s.Start, err
		},
	} {
		if _, err := build(); err == nil {
			t.Errorf("%s took a tenant ID with the byte 00", name)
		}
	}
	// The keys of the shard have the prefix of no tenant: the same marks
	// under the prefix of a tenant do not decode.
	stats := keyOf(t)(keyspace.ConsumerTenantStatsKey(1, keyspace.ForTenant(testTenantType, "a")))
	meta := append(bytes.Clone(stats[:len(stats)-1]), 0x00)
	if _, err := keyspace.DecodeConsumerShardMetaKey(meta); err == nil {
		t.Error("DecodeConsumerShardMetaKey read a key under the prefix of a tenant")
	}
	if _, err := keyspace.ConsumerHeldPosKey(1, keyspace.ForTenant(testTenantType, "a"), 0, 1); err == nil {
		t.Error("ConsumerHeldPosKey took the holder 0")
	}
}
