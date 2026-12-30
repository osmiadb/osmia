package consumerkey_test

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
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
	stats := k(consumerkey.ConsumerTenantStatsKey(ids.ObjectID(consumer), tenant))
	meta := consumerkey.ConsumerShardMetaKey(ids.ObjectID(consumer))
	redrivePos := k(consumerkey.ConsumerRedrivePosKey(ids.ObjectID(consumer), tenant, ids.StreamPos(n)))
	type ck = struct {
		name    string
		key     []byte
		span    keyspace.Span
		shard   bool
		decodes func([]byte) bool
	}
	var all []ck
	for _, b := range []consumerkey.ConsumerBand{consumerkey.BandInStream, consumerkey.BandOutOfStream} {
		band := []string{"in", "out"}[b] + " "
		all = append(all,
			ck{band + "pending", k(consumerkey.ConsumerPendingKey(ids.ObjectID(consumer), tenant, b, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(at), EnqueueSeq: consumerkey.EnqueueSeq(n)}, id)), sp(consumerkey.ConsumerPendingSpan(ids.ObjectID(consumer), tenant, b)), false, func(x []byte) bool {
				c, tn, gb, pos, e, err := consumerkey.DecodeConsumerPendingKey(x)
				return same(uint64(c), tn, err) && gb == b && pos == consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(at), EnqueueSeq: consumerkey.EnqueueSeq(n)} && e == id
			}},
			ck{band + "inflight", k(consumerkey.ConsumerActiveKey(ids.ObjectID(consumer), tenant, b, id)), sp(consumerkey.ConsumerInflightSpan(ids.ObjectID(consumer), tenant, b)), false, func(x []byte) bool {
				c, tn, gb, e, err := consumerkey.DecodeConsumerInflightKey(x)
				return same(uint64(c), tn, err) && gb == b && e == id
			}},
			ck{band + "state due", k(consumerkey.ConsumerStateDueKey(ids.ObjectID(consumer), tenant, b, consumerkey.StateDeferred, ids.EpochMicros(at), ids.StreamSeq(n))), sp(consumerkey.ConsumerStateDueSpan(ids.ObjectID(consumer), tenant, b)), false, func(x []byte) bool {
				c, tn, gb, st, a, q, err := consumerkey.DecodeConsumerStateDueKey(x)
				return same(uint64(c), tn, err) && gb == b && st == consumerkey.StateDeferred && a == ids.EpochMicros(at) && q == ids.StreamSeq(n)
			}},
			ck{band + "ordering", k(consumerkey.ConsumerOrderingKey(ids.ObjectID(consumer), tenant, b, name)), sp(consumerkey.ConsumerOrderingSpan(ids.ObjectID(consumer), tenant, b)), false, func(x []byte) bool {
				c, tn, gb, o, err := consumerkey.DecodeConsumerOrderingKey(x)
				return same(uint64(c), tn, err) && gb == b && o == name
			}},
			ck{band + "unsettled", k(consumerkey.ConsumerUnsettledKey(ids.ObjectID(consumer), tenant, b, ids.StreamSeq(n))), sp(consumerkey.ConsumerUnsettledSpan(ids.ObjectID(consumer), tenant, b)), false, func(x []byte) bool {
				c, tn, gb, q, err := consumerkey.DecodeConsumerUnsettledKey(x)
				return same(uint64(c), tn, err) && gb == b && q == ids.StreamSeq(n)
			}},
			ck{band + "unsettled by ordering key", k(consumerkey.ConsumerUnsettledByOrdKey(ids.ObjectID(consumer), tenant, b, name, ids.StreamSeq(n))), sp(consumerkey.ConsumerUnsettledByOrdSpan(ids.ObjectID(consumer), tenant, b, name)), false, func(x []byte) bool {
				c, tn, gb, o, q, err := consumerkey.DecodeConsumerUnsettledByOrdKey(x)
				return same(uint64(c), tn, err) && gb == b && o == name && q == ids.StreamSeq(n)
			}},
		)
	}
	return append(all,
		ck{"shard meta", meta, keyspace.Span{Start: meta, End: append(bytes.Clone(meta), 0)}, true, func(b []byte) bool {
			c, err := consumerkey.DecodeConsumerShardMetaKey(b)
			return err == nil && c == ids.ObjectID(consumer)
		}},
		ck{"dlq age", k(consumerkey.ConsumerDLQAgeKey(ids.ObjectID(consumer), ids.EpochMicros(at), tenant)), consumerkey.ConsumerDLQAgeSpan(ids.ObjectID(consumer)), true, func(b []byte) bool {
			c, a, tn, err := consumerkey.DecodeConsumerDLQAgeKey(b)
			return err == nil && c == ids.ObjectID(consumer) && a == ids.EpochMicros(at) && tn == tenant
		}},
		ck{"counts", stats, keyspace.Span{Start: stats, End: append(bytes.Clone(stats), 0)}, false, func(b []byte) bool {
			c, tn, err := consumerkey.DecodeConsumerTenantStatsKey(b)
			return same(uint64(c), tn, err)
		}},
		ck{"dlq", k(consumerkey.ConsumerDLQKey(ids.ObjectID(consumer), tenant, ids.EpochMicros(at), id)), sp(consumerkey.ConsumerDLQSpan(ids.ObjectID(consumer), tenant)), false, func(b []byte) bool {
			c, tn, a, e, err := consumerkey.DecodeConsumerDLQKey(b)
			return same(uint64(c), tn, err) && a == ids.EpochMicros(at) && e == id
		}},
		ck{"dlq by id", k(consumerkey.ConsumerDLQByIDKey(ids.ObjectID(consumer), tenant, id)), sp(consumerkey.ConsumerDLQByIDSpan(ids.ObjectID(consumer), tenant)), false, func(b []byte) bool {
			c, tn, e, err := consumerkey.DecodeConsumerDLQByIDKey(b)
			return same(uint64(c), tn, err) && e == id
		}},
		ck{"dlq by ordering key", k(consumerkey.ConsumerDLQByOrdKey(ids.ObjectID(consumer), tenant, name, ids.EpochMicros(at), id)), sp(consumerkey.ConsumerDLQByOrdSpan(ids.ObjectID(consumer), tenant, name)), false, func(b []byte) bool {
			c, tn, o, a, e, err := consumerkey.DecodeConsumerDLQByOrdKey(b)
			return same(uint64(c), tn, err) && o == name && a == ids.EpochMicros(at) && e == id
		}},
		ck{"dlq held pos", k(consumerkey.ConsumerHeldPosKey(ids.ObjectID(consumer), tenant, consumerkey.HeldByDLQ, ids.StreamPos(n))), sp(consumerkey.ConsumerHeldPosSpan(ids.ObjectID(consumer), tenant, consumerkey.HeldByDLQ)), false, func(b []byte) bool {
			c, tn, h, p, err := consumerkey.DecodeConsumerHeldPosKey(b)
			return same(uint64(c), tn, err) && h == consumerkey.HeldByDLQ && p == ids.StreamPos(n)
		}},
		ck{"out held pos", k(consumerkey.ConsumerHeldPosKey(ids.ObjectID(consumer), tenant, consumerkey.HeldByOutOfStream, ids.StreamPos(n))), sp(consumerkey.ConsumerHeldPosSpan(ids.ObjectID(consumer), tenant, consumerkey.HeldByOutOfStream)), false, func(b []byte) bool {
			c, tn, h, p, err := consumerkey.DecodeConsumerHeldPosKey(b)
			return same(uint64(c), tn, err) && h == consumerkey.HeldByOutOfStream && p == ids.StreamPos(n)
		}},
		ck{"redrive pos", redrivePos, keyspace.Span{Start: redrivePos[:len(redrivePos)-8], End: append(bytes.Clone(redrivePos[:len(redrivePos)-9]), redrivePos[len(redrivePos)-9]+1)}, false, func(b []byte) bool {
			c, tn, p, err := consumerkey.DecodeConsumerRedrivePosKey(b)
			return same(uint64(c), tn, err) && p == ids.StreamPos(n)
		}},
		ck{"seek skip", k(consumerkey.ConsumerSeekSkipKey(ids.ObjectID(consumer), tenant, ids.Stamp(at), ids.EpochMicros(at), ids.StreamSeq(n))), sp(consumerkey.ConsumerSeekSkipSpan(ids.ObjectID(consumer), tenant)), false, func(b []byte) bool {
			c, tn, s, a, q, err := consumerkey.DecodeConsumerSeekSkipKey(b)
			return same(uint64(c), tn, err) && s == ids.Stamp(at) && a == ids.EpochMicros(at) && q == ids.StreamSeq(n)
		}},
		ck{"wait due", k(consumerkey.ConsumerWaitDueKey(ids.ObjectID(consumer), ids.EpochMicros(at), tenant)), consumerkey.ConsumerWaitDueSpan(ids.ObjectID(consumer)), true, func(b []byte) bool {
			c, a, tn, err := consumerkey.DecodeConsumerWaitDueKey(b)
			return err == nil && c == ids.ObjectID(consumer) && a == ids.EpochMicros(at) && tn == tenant
		}},
		ck{"seek", k(consumerkey.ConsumerSeekKey(ids.ObjectID(consumer), tenant)), consumerkey.ConsumerSeekSpan(ids.ObjectID(consumer)), true, func(b []byte) bool {
			c, tn, err := consumerkey.DecodeConsumerSeekKey(b)
			return err == nil && c == ids.ObjectID(consumer) && tn == tenant
		}},
	)
}

// transient reports whether the key with the name name of consumerKeys is
// a key that a SEEK replaces.
func transient(name string) bool {
	return strings.HasPrefix(name, "in ") || name == "redrive pos" || name == "seek skip"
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
		if _, err := consumerkey.ConsumerTenantStatsKey(ids.ObjectID(consumer), tenant); err != nil {
			if !hasTenant || !strings.Contains(tid, "\x00") {
				t.Fatalf("ConsumerTenantStatsKey(%d, %q): %v", consumer, tid, err)
			}
			return
		}
		var id [16]byte
		copy(id[:], rawID)
		all := consumerKeys(t, consumer, tenant, at, n, id, name)
		group := consumerkey.ConsumerStateGroupSpan(ids.ObjectID(consumer))
		own := spanOf(t)(consumerkey.ConsumerTenantStateSpan(ids.ObjectID(consumer), tenant))
		noTenant := spanOf(t)(consumerkey.ConsumerStateSpan(ids.ObjectID(consumer), keyspace.NoTenant().Scope()))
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
			tail := consumerkey.ConsumerShardTailSpan(ids.ObjectID(consumer))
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
			if got := spanOf(t)(consumerkey.ConsumerTransientSpan(ids.ObjectID(consumer), tenant)).Contains(ck.key); got != transient(ck.name) {
				t.Fatalf("the key %s is in the range that a SEEK replaces: %v", ck.name, got)
			}
			if hasTenant && (noTenant.Contains(ck.key) || spanOf(t)(consumerkey.ConsumerTenantStateSpan(ids.ObjectID(consumer), keyspace.ForTenant(testTenantType, tid+"x"))).Contains(ck.key)) {
				t.Fatalf("the key %s is in the range of another tenant", ck.name)
			}
		}
		cuts := []ids.EpochMicros{ids.EpochMicros(at), math.MaxInt64}
		if at > math.MinInt64 {
			cuts = append(cuts, ids.EpochMicros(at-1))
		}
		for _, ck := range all {
			for _, cut := range cuts {
				after := consumerkey.ConsumerWaitDueAfterSpan(ids.ObjectID(consumer), cut)
				want := ck.name == "wait due" && ids.EpochMicros(at) > cut
				if got := after.Contains(ck.key); got != want {
					t.Fatalf("ConsumerWaitDueAfterSpan(%d, %d).Contains(%s at %d) = %v, want %v", consumer, cut, ck.name, at, got, want)
				}
			}
		}
	})
}

func TestConsumerWaitDueAfterSpanBounds(t *testing.T) {
	k := keyOf(t)
	const targetID = ids.ObjectID(4)
	cuts := []ids.EpochMicros{math.MinInt64, -1, 0, 1, math.MaxInt64 - 1, math.MaxInt64}
	tenants := []keyspace.Tenant{keyspace.ForTenant(testTenantType, "a"), keyspace.NoTenant()}
	for _, cut := range cuts {
		span := consumerkey.ConsumerWaitDueAfterSpan(targetID, cut)
		if cut == math.MaxInt64 {
			if !bytes.Equal(span.Start, span.End) {
				t.Fatalf("ConsumerWaitDueAfterSpan(%d, MaxInt64) = [%x, %x), want empty span", targetID, span.Start, span.End)
			}
		}
		times := []ids.EpochMicros{math.MinInt64, cut, math.MaxInt64}
		if cut > math.MinInt64 {
			times = append(times, cut-1)
		}
		if cut < math.MaxInt64 {
			times = append(times, cut+1)
		}
		for _, at := range times {
			for _, tn := range tenants {
				for _, cid := range []ids.ObjectID{targetID - 1, targetID, targetID + 1} {
					key := k(consumerkey.ConsumerWaitDueKey(cid, at, tn))
					want := cid == targetID && at > cut
					if got := span.Contains(key); got != want {
						t.Errorf("ConsumerWaitDueAfterSpan(%d, %d).Contains(cid=%d, at=%d, hasTenant=%v) = %v, want %v", targetID, cut, cid, at, tn.HasTenant(), got, want)
					}
				}
			}
		}
	}
}

// The keys of each index are in the order of their parts: the times, also
// before the epoch, then the sequence numbers or the enqueue_seqs, then the
// event IDs; the states before the times of the events in process by state;
// the ordering keys, before the sequence numbers or the times after them;
// the positions of each holder; the times and then the sequence numbers of
// the events that a SEEK does not give; and the times and then the tenants
// of the oldest events in the DLQ.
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
	sorts := func(name string, want []at, key func(at) []byte) {
		t.Helper()
		got := slices.Clone(want)
		slices.Reverse(got)
		slices.SortStableFunc(got, func(a, b at) int { return bytes.Compare(key(a), key(b)) })
		if !slices.Equal(got, want) {
			t.Errorf("the keys %s sort as %v, want %v", name, got, want)
		}
	}
	only := func(keep func(at) bool) []at {
		var out []at
		for _, a := range want {
			if keep(a) {
				out = append(out, a)
			}
		}
		return out
	}
	for _, b := range []consumerkey.ConsumerBand{consumerkey.BandInStream, consumerkey.BandOutOfStream} {
		sorts("pending", want, func(a at) []byte {
			return k(consumerkey.ConsumerPendingKey(4, tenant, b, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(a.time), EnqueueSeq: consumerkey.EnqueueSeq(a.n)}, ident(a.id)))
		})
		sorts("by state", only(func(a at) bool { return a.id == 0 }), func(a at) []byte {
			return k(consumerkey.ConsumerStateDueKey(4, tenant, b, consumerkey.StateRetryWaiting, ids.EpochMicros(a.time), ids.StreamSeq(a.n)))
		})
		sorts("unsettled", only(func(a at) bool { return a.id == 0 && a.time == 0 }), func(a at) []byte {
			return k(consumerkey.ConsumerUnsettledKey(4, tenant, b, ids.StreamSeq(a.n)))
		})
		states := []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering, consumerkey.StateRetryWaiting, consumerkey.StateDeferred}
		gotStates := slices.Clone(states)
		slices.Reverse(gotStates)
		slices.SortFunc(gotStates, func(x, y consumerkey.ConsumerDeliveryState) int {
			return bytes.Compare(k(consumerkey.ConsumerStateDueKey(4, tenant, b, x, math.MaxInt64, 1)), k(consumerkey.ConsumerStateDueKey(4, tenant, b, y, math.MinInt64, 0)))
		})
		if !slices.Equal(gotStates, states) {
			t.Errorf("the keys by state sort their states as %v, want %v", gotStates, states)
		}
	}
	sorts("DLQ", only(func(a at) bool { return a.n == 0 }), func(a at) []byte {
		return k(consumerkey.ConsumerDLQKey(4, tenant, ids.EpochMicros(a.time), ident(a.id)))
	})
	sorts("DLQ by ordering key", only(func(a at) bool { return a.n == 0 }), func(a at) []byte {
		return k(consumerkey.ConsumerDLQByOrdKey(4, tenant, "o", ids.EpochMicros(a.time), ident(a.id)))
	})
	sorts("seek skip", only(func(a at) bool { return a.id == 0 }), func(a at) []byte {
		return k(consumerkey.ConsumerSeekSkipKey(4, tenant, ids.Stamp(a.time), ids.EpochMicros(a.time), ids.StreamSeq(a.n)))
	})
	positions := []ids.StreamPos{0, 1, 0xff, 0x100, math.MaxUint64}
	for name, key := range map[string]func(ids.StreamPos) []byte{
		"dlq": func(p ids.StreamPos) []byte {
			return k(consumerkey.ConsumerHeldPosKey(4, tenant, consumerkey.HeldByDLQ, p))
		},
		"out of stream": func(p ids.StreamPos) []byte {
			return k(consumerkey.ConsumerHeldPosKey(4, tenant, consumerkey.HeldByOutOfStream, p))
		},
		"redrive": func(p ids.StreamPos) []byte { return k(consumerkey.ConsumerRedrivePosKey(4, tenant, p)) },
	} {
		gotPos := slices.Clone(positions)
		slices.Reverse(gotPos)
		slices.SortFunc(gotPos, func(a, b ids.StreamPos) int { return bytes.Compare(key(a), key(b)) })
		if !slices.Equal(gotPos, positions) {
			t.Errorf("the keys of the positions of %s sort as %v, want %v", name, gotPos, positions)
		}
	}
	names := []string{"", "\x00", "\x00\x01", "a", "a\x00b", "ab", "\xff"}
	for name, key := range map[string]func(string) []byte{
		"ordering": func(o string) []byte {
			return k(consumerkey.ConsumerOrderingKey(4, tenant, consumerkey.BandInStream, o))
		},
		"unsettled by ordering": func(o string) []byte {
			return k(consumerkey.ConsumerUnsettledByOrdKey(4, tenant, consumerkey.BandOutOfStream, o, math.MaxUint64))
		},
		"dlq by ordering": func(o string) []byte {
			return k(consumerkey.ConsumerDLQByOrdKey(4, tenant, o, math.MaxInt64, ident(0xff)))
		},
	} {
		gotNames := slices.Clone(names)
		slices.Reverse(gotNames)
		slices.SortFunc(gotNames, func(a, b string) int { return bytes.Compare(key(a), key(b)) })
		if !slices.Equal(gotNames, names) {
			t.Errorf("the keys %s sort as %q, want %q", name, gotNames, names)
		}
	}
	type age struct {
		time   int64
		tenant keyspace.Tenant
	}
	ages := []age{{-1, keyspace.ForTenant(testTenantType, "a")}, {0, keyspace.ForTenant(testTenantType, "a")}, {0, keyspace.NoTenant()}, {5, keyspace.ForTenant(testTenantType, "b")}}
	gotAges := slices.Clone(ages)
	slices.Reverse(gotAges)
	slices.SortStableFunc(gotAges, func(a, b age) int {
		return bytes.Compare(k(consumerkey.ConsumerDLQAgeKey(4, ids.EpochMicros(a.time), a.tenant)), k(consumerkey.ConsumerDLQAgeKey(4, ids.EpochMicros(b.time), b.tenant)))
	})
	for i := 1; i < len(gotAges); i++ {
		if gotAges[i-1].time > gotAges[i].time {
			t.Errorf("the keys of the oldest events in the DLQ sort %v before %v", gotAges[i-1], gotAges[i])
		}
	}
	gotWaits := slices.Clone(ages)
	slices.Reverse(gotWaits)
	slices.SortStableFunc(gotWaits, func(a, b age) int {
		return bytes.Compare(k(consumerkey.ConsumerWaitDueKey(4, ids.EpochMicros(a.time), a.tenant)), k(consumerkey.ConsumerWaitDueKey(4, ids.EpochMicros(b.time), b.tenant)))
	})
	for i := 1; i < len(gotWaits); i++ {
		if gotWaits[i-1].time > gotWaits[i].time {
			t.Errorf("the keys of the earliest waiting events sort %v before %v", gotWaits[i-1], gotWaits[i])
		}
	}
	for _, st := range []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering, consumerkey.StateRetryWaiting, consumerkey.StateDeferred} {
		span := spanOf(t)(consumerkey.ConsumerStateDueStateSpan(4, tenant, consumerkey.BandOutOfStream, st))
		for _, other := range []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering, consumerkey.StateRetryWaiting, consumerkey.StateDeferred} {
			for _, at := range []int64{math.MinInt64, 0, math.MaxInt64} {
				key := k(consumerkey.ConsumerStateDueKey(4, tenant, consumerkey.BandOutOfStream, other, ids.EpochMicros(at), math.MaxUint64))
				if span.Contains(key) != (st == other) {
					t.Errorf("the range of the state %d holds a key of the state %d: %v", st, other, span.Contains(key))
				}
			}
		}
	}
	// Compare orders the places as their keys do.
	places := []consumerkey.ConsumerQueuePos{
		{Stamp: -1, QueuedAt: math.MaxInt64, EnqueueSeq: math.MaxUint64},
		{Stamp: 0, QueuedAt: -1, EnqueueSeq: math.MaxUint64},
		{Stamp: 0, QueuedAt: 0},
		{Stamp: 0, QueuedAt: 0, EnqueueSeq: 1},
		{Stamp: 0, QueuedAt: 1},
		{Stamp: 1, QueuedAt: math.MinInt64},
	}
	for i, p := range places {
		for j, q := range places {
			kp := k(consumerkey.ConsumerPendingKey(4, tenant, consumerkey.BandInStream, p, ident(1)))
			kq := k(consumerkey.ConsumerPendingKey(4, tenant, consumerkey.BandInStream, q, ident(1)))
			if got, want := p.Compare(q), bytes.Compare(kp, kq); got != want || got != cmpInt(i, j) {
				t.Errorf("Compare(%v, %v) = %d, the keys compare %d", p, q, got, want)
			}
		}
	}
}

func cmpInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Each value of the state of a Consumer decodes to the fields that built it,
// for the extreme values of its fields.
func TestTheConsumerValuesKeepTheirFields(t *testing.T) {
	meta := consumerkey.ConsumerShardMeta{
		StartVisibleAt: math.MinInt64, LatestMode: true, BackfillDone: true, ShardDeliveringCount: 1, ShardInProcessCount: math.MaxUint64 - 3,
		ShardDLQCount: math.MaxUint64, ShardDLQBytes: 3, ShardOutOfStreamBytes: math.MaxUint64 - 4, DroppedUnconsumedCount: 4,
		DLQDroppedCount: math.MaxUint64 - 1, RedrivenCount: math.MaxUint64 - 2, ShardInStreamRedrivenBytes: math.MaxUint64 - 5,
		ConvergedPerTenantBytes: math.MaxUint64,
	}
	for _, m := range []consumerkey.ConsumerShardMeta{meta, {}, {BackfillDone: true}} {
		if got, err := consumerkey.DecodeConsumerShardMeta(consumerkey.EncodeConsumerShardMeta(m)); err != nil || got != m {
			t.Errorf("shard meta: %+v, %v, want %+v", got, err, m)
		}
	}
	stats := consumerkey.ConsumerTenantStats{
		SeekEpoch: math.MaxUint64,
		InStream:  consumerkey.ConsumerBandCounts{PendingCount: 1, DeliveringCount: 2, RetryWaitingCount: 3, DeferredCount: 4, BlockedKeyCount: 5, OldestPendingStamp: math.MinInt64, OldestPendingAt: math.MinInt64},
		OutOfStream: consumerkey.ConsumerBandCounts{
			PendingCount: math.MaxUint64, DeliveringCount: 6, RetryWaitingCount: 7, DeferredCount: 8, BlockedKeyCount: 9, OldestPendingStamp: math.MaxInt64, OldestPendingAt: math.MaxInt64,
		},
		OutOfStreamBytes: 10, DLQCount: 11, DLQBytes: 12, OldestDLQAt: math.MaxInt64 - 2, HeldCount: 13, MinHeldPos: math.MaxUint64 - 7,
		LastQueuedStamp: math.MinInt64 + 1, NextEnqueueSeq: math.MaxUint64 - 9,
		SeekFloor: consumerkey.SeekFloorTimePast, SeekFloorAt: math.MinInt64 + 2, SeekFloorSeq: math.MaxUint64 - 10,
		SeekBackfill: opt.Some(consumerkey.ConsumerSeekBackfill{Stamp: math.MaxInt64 - 2, At: math.MaxInt64 - 1, Seq: math.MaxUint64 - 11, Until: math.MinInt64}),
		WaitDueAt:    -42, InStreamRedrivenBytes: math.MaxUint64 - 12,
	}
	for _, st := range []consumerkey.ConsumerTenantStats{stats, {}, {SeekFloor: consumerkey.SeekFloorTime, SeekFloorAt: -1}} {
		if got, err := consumerkey.DecodeConsumerTenantStats(consumerkey.EncodeConsumerTenantStats(st)); err != nil || got != st {
			t.Errorf("counts of a tenant: %+v, %v, want %+v", got, err, st)
		}
	}
	ref := streamkey.StreamEventRef{Pos: math.MaxUint64, Size: math.MaxUint32}
	for _, ok := range []struct {
		has bool
		key string
	}{{false, ""}, {true, ""}, {true, strings.Repeat("k\x00", 200)}} {
		ev := consumerkey.ConsumerEvent{StreamEventRef: ref, Seq: math.MaxUint64, Stamp: math.MinInt64 + 3, EmittedAt: math.MinInt64, VisibleAt: math.MaxInt64, OrderingKey: optWhen(ok.has, ok.key)}
		for _, redrive := range []bool{false, true} {
			for _, lastErr := range []struct {
				has bool
				s   string
			}{{false, ""}, {true, ""}, {true, "payment API timeout"}} {
				for _, counts := range [][2]uint64{{0, 0}, {1, 0}, {0, 1}, {math.MaxUint64, math.MaxUint64 - 1}} {
					p := consumerkey.ConsumerPending{Event: ev, RedriveCount: math.MaxUint64, FromRedrive: redrive, DeliverCount: counts[0], DeferCount: counts[1], LastError: optWhen(lastErr.has, lastErr.s)}
					if got, err := consumerkey.DecodeConsumerPending(consumerkey.EncodeConsumerPending(p)); err != nil || got != p {
						t.Errorf("pending: %+v, %v, want %+v", got, err, p)
					}
				}
				for _, state := range []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering, consumerkey.StateRetryWaiting, consumerkey.StateDeferred} {
					f := consumerkey.ConsumerInflight{
						Event: ev, State: state, DueAt: -5, Place: consumerkey.ConsumerQueuePos{Stamp: math.MaxInt64 - 4, QueuedAt: math.MinInt64, EnqueueSeq: math.MaxUint64},
						AckWaitMicros: math.MaxInt64, DeliveredAt: math.MinInt64 + 1, Token: math.MaxUint64, ReceiptSeekEpoch: 9, DeliverCount: 7,
						DeferCount: math.MaxUint64 - 1, RedriveCount: 8, LastError: optWhen(lastErr.has, lastErr.s), FromRedrive: redrive,
					}
					if got, err := consumerkey.DecodeConsumerInflight(consumerkey.EncodeConsumerInflight(f)); err != nil || got != f {
						t.Errorf("inflight: %+v, %v, want %+v", got, err, f)
					}
				}
				for _, reason := range []consumerkey.DeadLetterReason{consumerkey.DeadLetterMaxDeliver, consumerkey.DeadLetterTerm, consumerkey.DeadLetterMaxDefer} {
					d := consumerkey.ConsumerDeadLetter{
						Event: ev, Reason: reason, LastError: optWhen(lastErr.has, lastErr.s), DeliverCount: math.MaxUint64, DeferCount: 2, RedriveCount: 1,
					}
					if got, err := consumerkey.DecodeConsumerDeadLetter(consumerkey.EncodeConsumerDeadLetter(d)); err != nil || got != d {
						t.Errorf("dead letter: %+v, %v, want %+v", got, err, d)
					}
				}
			}
		}
	}
	u := consumerkey.ConsumerUnsettled{EventID: ident16(0xab), Pos: math.MaxUint64, Place: consumerkey.ConsumerQueuePos{Stamp: math.MaxInt64 - 1, QueuedAt: math.MinInt64, EnqueueSeq: 3}, AckWaitMicros: opt.Some[ids.DurationMicros](30_000_000)}
	if got, err := consumerkey.DecodeConsumerUnsettled(consumerkey.EncodeConsumerUnsettled(u)); err != nil || got != u {
		t.Errorf("unsettled with ack_wait: %+v, %v, want %+v", got, err, u)
	}
	uNoAck := consumerkey.ConsumerUnsettled{EventID: ident16(0xcd), Pos: math.MaxUint64, Place: consumerkey.ConsumerQueuePos{Stamp: -2, QueuedAt: -1, EnqueueSeq: 2}}
	if got, err := consumerkey.DecodeConsumerUnsettled(consumerkey.EncodeConsumerUnsettled(uNoAck)); err != nil || got != uNoAck {
		t.Errorf("unsettled without ack_wait: %+v, %v, want %+v", got, err, uNoAck)
	}
	for name, bad := range map[string][]byte{
		"zero ack_wait":            consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: ident16(0xab), AckWaitMicros: opt.Some[ids.DurationMicros](0)}),
		"negative ack_wait":        consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: ident16(0xab), AckWaitMicros: opt.Some[ids.DurationMicros](-1)}),
		"invalid ack_wait flag":    append(consumerkey.EncodeConsumerUnsettled(uNoAck)[:48], 2),
		"absent flag with payload": append(bytes.Clone(consumerkey.EncodeConsumerUnsettled(uNoAck)), 0),
		"present flag truncated":   consumerkey.EncodeConsumerUnsettled(u)[:53],
	} {
		if _, err := consumerkey.DecodeConsumerUnsettled(bad); err == nil {
			t.Errorf("DecodeConsumerUnsettled accepted %s", name)
		}
	}
	if got, err := consumerkey.DecodeConsumerTimeValue(consumerkey.EncodeConsumerTimeValue(math.MinInt64)); err != nil || got != math.MinInt64 {
		t.Errorf("time: %d, %v", got, err)
	}
	if got, err := consumerkey.DecodeConsumerHeldCount(consumerkey.EncodeConsumerHeldCount(math.MaxUint64)); err != nil || got != math.MaxUint64 {
		t.Errorf("held count: %d, %v", got, err)
	}
}

func ident16(b byte) [16]byte { return [16]byte{b, 15: b} }

// A pending event whose counts are both 0 has the value that it had before
// the counts: the counts take 16 bytes only when one of them is not 0. A
// value with the bit of the counts and two counts of 0 does not decode, so
// that each value has one encoding.
func TestThePendingCountsTakeBytesOnlyWhenOneIsNotZero(t *testing.T) {
	ev := consumerkey.ConsumerEvent{Seq: 3, OrderingKey: opt.Some("k")}
	p := consumerkey.ConsumerPending{Event: ev, RedriveCount: 2, FromRedrive: true, LastError: opt.Some("e")}
	plain := consumerkey.EncodeConsumerPending(p)
	want := binary.BigEndian.AppendUint64(nil, 2)
	want = append(want, 1, 1, 1, 'e')
	if !bytes.HasSuffix(plain, want) {
		t.Errorf("the pending event without counts ends with %x, want %x", plain[len(plain)-len(want):], want)
	}
	p.DeferCount = 5
	counted := consumerkey.EncodeConsumerPending(p)
	if len(counted) != len(plain)+16 {
		t.Errorf("the pending event with counts has %d bytes, want %d", len(counted), len(plain)+16)
	}
	// The flags are the 4 bytes before the end of plain, and the counts
	// follow them.
	at := len(plain) - 4
	if counted[at] != plain[at]|1<<1 {
		t.Errorf("the flags of the pending event with counts are %#02x, want %#02x", counted[at], plain[at]|1<<1)
	}
	zero := bytes.Clone(counted)
	zero[at+16] = 0
	if got, err := consumerkey.DecodeConsumerPending(zero); err == nil {
		t.Errorf("the pending event with the bit of the counts and two counts of 0 decoded as %+v", got)
	}
}

// The counts of a tenant add the counts of its two bands: the events that
// wait, the events in process in each state, and the ordering keys that they
// hold, and the oldest place of the events that wait in either band.
func TestTheCountsOfATenantAddItsBands(t *testing.T) {
	st := consumerkey.ConsumerTenantStats{
		InStream:    consumerkey.ConsumerBandCounts{PendingCount: 1, DeliveringCount: 2, RetryWaitingCount: 3, DeferredCount: 4, BlockedKeyCount: 5, OldestPendingStamp: 30, OldestPendingAt: 10},
		OutOfStream: consumerkey.ConsumerBandCounts{PendingCount: 10, DeliveringCount: 20, RetryWaitingCount: 30, DeferredCount: 40, BlockedKeyCount: 50, OldestPendingStamp: 20, OldestPendingAt: 40},
	}
	if st.PendingCount() != 11 || st.InProcess() != 99 || st.Waiting() != 77 || st.BlockedKeyCount() != 55 || st.OldestPendingAt() != 40 {
		t.Errorf("counts %+v: pending %d, in process %d, blocked %d, oldest %d", st, st.PendingCount(), st.InProcess(), st.BlockedKeyCount(), st.OldestPendingAt())
	}
	for state, want := range map[consumerkey.ConsumerDeliveryState]uint64{consumerkey.StateDelivering: 22, consumerkey.StateRetryWaiting: 33, consumerkey.StateDeferred: 44} {
		if got := st.Of(state); got != want {
			t.Errorf("Of(%d) = %d, want %d", state, got, want)
		}
	}
	st.OutOfStream.PendingCount = 0
	if st.OldestPendingAt() != 10 {
		t.Errorf("the oldest place with no event waiting out of the Stream is %d, want 10", st.OldestPendingAt())
	}
	st.InStream.PendingCount, st.OutOfStream.PendingCount = 0, 1
	if st.OldestPendingAt() != 40 {
		t.Errorf("the oldest place with no event waiting in the Stream is %d, want 40", st.OldestPendingAt())
	}
	c := st.Band(consumerkey.BandOutOfStream)
	c.Add(consumerkey.StateDeferred, 1)
	c.Add(consumerkey.StateRetryWaiting, -1)
	if st.OutOfStream.DeferredCount != 41 || st.OutOfStream.RetryWaitingCount != 29 || st.InStream.DeferredCount != 4 {
		t.Errorf("Band and Add changed %+v", st)
	}
}

// A value of the wrong size, a value that ends early, a byte after the last
// field, a flag, a state, a reason, or a bound of a SEEK with no meaning, and
// a held count of 0 do not decode.
func TestTheConsumerValuesRefuseBrokenBytes(t *testing.T) {
	ev := consumerkey.ConsumerEvent{OrderingKey: opt.Some("k")}
	inflight := consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev, State: consumerkey.StateDeferred, LastError: opt.Some("e")})
	variable := map[string]struct {
		good   []byte
		decode func([]byte) error
		// flag is the offset from the end of the byte of flags or of the
		// reason.
		flag int
	}{
		"pending": {consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, FromRedrive: true}), func(b []byte) error { _, err := consumerkey.DecodeConsumerPending(b); return err }, 1},
		"inflight": {inflight, func(b []byte) error {
			_, err := consumerkey.DecodeConsumerInflight(b)
			return err
		}, 4},
		// The state of the event in process follows the event.
		"inflight state": {inflight, func(b []byte) error {
			_, err := consumerkey.DecodeConsumerInflight(b)
			return err
		}, 4 + 11*8 + 1},
		"dead letter": {consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Event: ev, Reason: consumerkey.DeadLetterMaxDefer, LastError: opt.Some("e")}), func(b []byte) error {
			_, err := consumerkey.DecodeConsumerDeadLetter(b)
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
		for _, b := range []byte{0, 0x80} {
			bad := bytes.Clone(c.good)
			bad[len(bad)-c.flag] = b
			if c.decode(bad) == nil && (b != 0 || name == "inflight state" || name == "dead letter") {
				t.Errorf("%s: the value with a flag, a state, or a reason of %#02x decoded", name, b)
			}
		}
	}
	fixed := map[string]func([]byte) error{
		"shard meta":  func(b []byte) error { _, err := consumerkey.DecodeConsumerShardMeta(b); return err },
		"counts":      func(b []byte) error { _, err := consumerkey.DecodeConsumerTenantStats(b); return err },
		"time":        func(b []byte) error { _, err := consumerkey.DecodeConsumerTimeValue(b); return err },
		"held count":  func(b []byte) error { _, err := consumerkey.DecodeConsumerHeldCount(b); return err },
		"ordering id": func(b []byte) error { _, err := streamkey.DecodeStreamEventIDValue(b); return err },
		"unsettled":   func(b []byte) error { _, err := consumerkey.DecodeConsumerUnsettled(b); return err },
	}
	for name, decode := range fixed {
		for _, b := range [][]byte{nil, make([]byte, 7), make([]byte, 97)} {
			if decode(b) == nil {
				t.Errorf("%s: the value of %d bytes decoded", name, len(b))
			}
		}
	}
	flags := consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{})
	flags[8] = 0x04
	if _, err := consumerkey.DecodeConsumerShardMeta(flags); err == nil {
		t.Error("shard meta: the value with a flag of 0x04 decoded")
	}
	if _, err := consumerkey.DecodeConsumerShardMeta(consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardDeliveringCount: 2, ShardInProcessCount: 1})); err == nil {
		t.Error("shard meta: more events in delivery than in process decoded")
	}
	counts := consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{})
	for _, bad := range []struct {
		at int
		b  byte
	}{{len(counts) - 2, 4}, {len(counts) - 1, 0x02}} {
		b := bytes.Clone(counts)
		b[bad.at] = bad.b
		if _, err := consumerkey.DecodeConsumerTenantStats(b); err == nil {
			t.Errorf("counts: the value with the byte %#02x at %d decoded", bad.b, bad.at)
		}
	}
	if _, err := consumerkey.DecodeConsumerHeldCount(consumerkey.EncodeConsumerHeldCount(0)); err == nil {
		t.Error("held count: the count 0 decoded")
	}
	stateDue := keyOf(t)(consumerkey.ConsumerStateDueKey(1, keyspace.NoTenant(), consumerkey.BandInStream, consumerkey.StateDelivering, 0, 1))
	for _, b := range []byte{0, 4} {
		bad := bytes.Clone(stateDue)
		bad[len(bad)-17] = b
		if _, _, _, _, _, _, err := consumerkey.DecodeConsumerStateDueKey(bad); err == nil {
			t.Errorf("a key by state with the state %d decoded", b)
		}
	}
}

func TestTheConsumerKeysRefuseATenantIDWithTheEndByte(t *testing.T) {
	bad := keyspace.ForTenant(testTenantType, "a\x00b")
	var id [16]byte
	for name, build := range map[string]func() ([]byte, error){
		"counts": func() ([]byte, error) { return consumerkey.ConsumerTenantStatsKey(1, bad) },
		"pending": func() ([]byte, error) {
			return consumerkey.ConsumerPendingKey(1, bad, consumerkey.BandOutOfStream, consumerkey.ConsumerQueuePos{EnqueueSeq: 1}, id)
		},
		"inflight": func() ([]byte, error) { return consumerkey.ConsumerInflightKey(1, bad, id) },
		"state due": func() ([]byte, error) {
			return consumerkey.ConsumerStateDueKey(1, bad, consumerkey.BandInStream, consumerkey.StateDelivering, 0, 1)
		},
		"ordering":  func() ([]byte, error) { return consumerkey.ConsumerOrderingKey(1, bad, consumerkey.BandInStream, "o") },
		"unsettled": func() ([]byte, error) { return consumerkey.ConsumerUnsettledKey(1, bad, consumerkey.BandInStream, 1) },
		"unsettled by": func() ([]byte, error) {
			return consumerkey.ConsumerUnsettledByOrdKey(1, bad, consumerkey.BandInStream, "o", 1)
		},
		"dlq by ord":  func() ([]byte, error) { return consumerkey.ConsumerDLQByOrdKey(1, bad, "o", 0, id) },
		"redrive pos": func() ([]byte, error) { return consumerkey.ConsumerRedrivePosKey(1, bad, 1) },
		"dlq":         func() ([]byte, error) { return consumerkey.ConsumerDLQKey(1, bad, 0, id) },
		"dlq by id":   func() ([]byte, error) { return consumerkey.ConsumerDLQByIDKey(1, bad, id) },
		"held pos": func() ([]byte, error) {
			return consumerkey.ConsumerHeldPosKey(1, bad, consumerkey.HeldByOutOfStream, 1)
		},
		"seek skip": func() ([]byte, error) { return consumerkey.ConsumerSeekSkipKey(1, bad, 0, 0, 1) },
		"seek":      func() ([]byte, error) { return consumerkey.ConsumerSeekKey(1, bad) },
		"dlq age":   func() ([]byte, error) { return consumerkey.ConsumerDLQAgeKey(1, 0, bad) },
		"wait due":  func() ([]byte, error) { return consumerkey.ConsumerWaitDueKey(1, 0, bad) },
		"span": func() ([]byte, error) {
			s, err := consumerkey.ConsumerTenantStateSpan(1, bad)
			return s.Start, err
		},
		"transient": func() ([]byte, error) {
			s, err := consumerkey.ConsumerTransientSpan(1, bad)
			return s.Start, err
		},
	} {
		if _, err := build(); err == nil {
			t.Errorf("%s took a tenant ID with the byte 00", name)
		}
	}
	// The keys of the shard have the prefix of no tenant: the same marks
	// under the prefix of a tenant do not decode.
	stats := keyOf(t)(consumerkey.ConsumerTenantStatsKey(1, keyspace.ForTenant(testTenantType, "a")))
	meta := append(bytes.Clone(stats[:len(stats)-1]), 0x00)
	if _, err := consumerkey.DecodeConsumerShardMetaKey(meta); err == nil {
		t.Error("DecodeConsumerShardMetaKey read a key under the prefix of a tenant")
	}
	if _, err := consumerkey.ConsumerHeldPosKey(1, keyspace.ForTenant(testTenantType, "a"), 0, 1); err == nil {
		t.Error("ConsumerHeldPosKey took the holder 0")
	}
}

// The bytes that the limits of a DLQ count are the sum of the bytes of the
// DLQ, of the events that came back from it in the Stream, and of the events
// out of the Stream, on the shard and for a tenant, and the largest value
// when the sum does not fit.
func TestTheHeldBytesOfADLQSumItsThreeKinds(t *testing.T) {
	m := consumerkey.ConsumerShardMeta{ShardDLQBytes: 1, ShardInStreamRedrivenBytes: 2, ShardOutOfStreamBytes: 4}
	s := consumerkey.ConsumerTenantStats{DLQBytes: 8, InStreamRedrivenBytes: 16, OutOfStreamBytes: 32}
	if m.HeldBytes() != 7 || s.HeldBytes() != 56 {
		t.Errorf("the held bytes are %d and %d, want 7 and 56", m.HeldBytes(), s.HeldBytes())
	}
	m.ShardOutOfStreamBytes, s.InStreamRedrivenBytes = math.MaxUint64-2, math.MaxUint64
	if m.HeldBytes() != math.MaxUint64 || s.HeldBytes() != math.MaxUint64 {
		t.Errorf("the held bytes past 64 bits are %d and %d, want %d", m.HeldBytes(), s.HeldBytes(), uint64(math.MaxUint64))
	}
}

// TestTheConsumerValuesRefuseAnOverlongLength checks that each value decoder
// that reads a string field refuses a non-minimal varint length (0x80 0x00
// instead of 0x00).
func TestTheConsumerValuesRefuseAnOverlongLength(t *testing.T) {
	overlong := func(prefixLen int, suffix ...byte) []byte {
		b := make([]byte, prefixLen, prefixLen+2+len(suffix))
		b = append(b, 0x80, 0x00)
		return append(b, suffix...)
	}
	for name, c := range map[string]struct {
		raw    []byte
		decode func([]byte) error
	}{
		"pending":     {overlong(44, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), func(b []byte) error { _, err := consumerkey.DecodeConsumerPending(b); return err }},
		"inflight":    {overlong(44, append(make([]byte, 1+11*8+1), 0)...), func(b []byte) error { _, err := consumerkey.DecodeConsumerInflight(b); return err }},
		"dead letter": {overlong(44, append(make([]byte, 25), byte(consumerkey.DeadLetterTerm), 0)...), func(b []byte) error { _, err := consumerkey.DecodeConsumerDeadLetter(b); return err }},
	} {
		if c.decode(c.raw) == nil {
			t.Errorf("%s: non-minimal overlong varint length decoded", name)
		}
	}
}

// The sizes of the values of the state of a Consumer are the lengths of the
// values that the encoders make, for each size of the ordering key and of the
// last error, missing or not, with the largest numbers.
func TestTheSizesOfTheValuesOfAConsumerAreTheLengthsOfTheirEncodings(t *testing.T) {
	sizes := []opt.Val[int]{opt.None[int](), opt.Some(0), opt.Some(1), opt.Some(127), opt.Some(128), opt.Some(255), opt.Some(1 << 10), opt.Some(1 << 14)}
	text := func(n opt.Val[int]) opt.Val[string] {
		if l, ok := n.Get(); ok {
			return opt.Some(strings.Repeat("x", l))
		}
		return opt.None[string]()
	}
	for _, key := range sizes {
		for _, last := range sizes {
			ev := consumerkey.ConsumerEvent{
				StreamEventRef: streamkey.StreamEventRef{Pos: math.MaxUint64, Size: math.MaxUint32},
				Seq:            math.MaxUint64, EmittedAt: math.MaxInt64, VisibleAt: math.MaxInt64, OrderingKey: text(key),
			}
			for _, counts := range []bool{false, true} {
				p := consumerkey.ConsumerPending{Event: ev, RedriveCount: math.MaxUint64, FromRedrive: true, LastError: text(last)}
				if counts {
					p.DeliverCount, p.DeferCount = math.MaxUint64, math.MaxUint64
				}
				if got, want := consumerkey.ConsumerPendingSize(key, last, counts), len(consumerkey.EncodeConsumerPending(p)); got != want {
					t.Errorf("ConsumerPendingSize(%v, %v, %v) = %d, want %d", key, last, counts, got, want)
				}
			}
			f := consumerkey.ConsumerInflight{
				Event: ev, State: consumerkey.StateDelivering, DueAt: math.MaxInt64, DeliveredAt: math.MaxInt64, AckWaitMicros: math.MaxInt64,
				Token: math.MaxUint64, ReceiptSeekEpoch: math.MaxUint64, DeliverCount: math.MaxUint64, DeferCount: math.MaxUint64, RedriveCount: math.MaxUint64,
				LastError: text(last), FromRedrive: true,
			}
			if got, want := consumerkey.ConsumerInflightSize(key, last), len(consumerkey.EncodeConsumerInflight(f)); got != want {
				t.Errorf("ConsumerInflightSize(%v, %v) = %d, want %d", key, last, got, want)
			}
			d := consumerkey.ConsumerDeadLetter{
				Event: ev, Reason: consumerkey.DeadLetterMaxDefer, LastError: text(last),
				DeliverCount: math.MaxUint64, DeferCount: math.MaxUint64, RedriveCount: math.MaxUint64,
			}
			if got, want := consumerkey.ConsumerDeadLetterSize(key, last), len(consumerkey.EncodeConsumerDeadLetter(d)); got != want {
				t.Errorf("ConsumerDeadLetterSize(%v, %v) = %d, want %d", key, last, got, want)
			}
		}
	}
	for _, tc := range []struct {
		name      string
		size, got int
	}{
		{"ConsumerUnsettledValueSize", consumerkey.ConsumerUnsettledValueSize, len(consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{Pos: math.MaxUint64, AckWaitMicros: opt.Some[ids.DurationMicros](math.MaxInt64)}))},
		{"ConsumerShardMetaValueSize", consumerkey.ConsumerShardMetaValueSize, len(consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{}))},
		{"ConsumerTenantStatsValueSize", consumerkey.ConsumerTenantStatsValueSize, len(consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{}))},
		{"ConsumerTimeValueSize", consumerkey.ConsumerTimeValueSize, len(consumerkey.EncodeConsumerTimeValue(math.MaxInt64))},
		{"ConsumerCountValueSize", consumerkey.ConsumerCountValueSize, len(consumerkey.EncodeConsumerHeldCount(math.MaxUint64))},
	} {
		if tc.size != tc.got {
			t.Errorf("%s = %d, want the length %d of the value", tc.name, tc.size, tc.got)
		}
	}
}
