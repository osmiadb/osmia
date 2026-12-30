package outboxkey_test

import (
	"bytes"
	"cmp"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// outboxTenants are tenants of two types and no tenant, for the keys of
// EMIT ASYNC INTO.
func outboxTenants() []keyspace.Tenant {
	return []keyspace.Tenant{
		keyspace.NoTenant(),
		keyspace.ForTenant(testTenantType, "acme"),
		keyspace.ForTenant(testTenantType, ""),
		keyspace.ForTenant(testTenantType+1, "acme"),
	}
}

// outboxMetaKeys returns a key of each kind of outbox_meta for each sender
// and receiver of outboxTenants.
func outboxMetaKeys() []outboxkey.OutboxMetaKey {
	var ks []outboxkey.OutboxMetaKey
	none := keyspace.NoTenant()
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: 3, SourceLSN: math.MaxUint64, EmitOrdinal: math.MaxUint32}
	for _, src := range outboxTenants() {
		ks = append(ks,
			outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxSenderStats, Group: outboxkey.OutboxGroup{Src: src}},
			outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxSenderHourCount, Group: outboxkey.OutboxGroup{Src: src}, Hour: 494_000},
		)
		for _, dst := range outboxTenants() {
			g := outboxkey.OutboxGroup{Src: src, Dst: dst, Target: 1 << 40}
			ks = append(ks,
				outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxGroupStats, Group: g},
				outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxEntryKind, Group: g, Pos: pos},
				outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxGroupAge, Group: g, OldestMicros: -5},
				outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxDestIndex, Group: g},
			)
		}
		ks = append(ks,
			outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxPendingRetire, Group: outboxkey.OutboxGroup{Dst: src}, AckLSN: 77},
		)
	}
	return append(ks,
		outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxShardStats, Group: outboxkey.OutboxGroup{Src: none}},
		outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxHourRefCount, Group: outboxkey.OutboxGroup{Src: none}, Hour: 12},
	)
}

func TestOutboxMetaKeysRoundTrip(t *testing.T) {
	seen := map[string]bool{}
	for _, k := range outboxMetaKeys() {
		key, err := outboxkey.EncodeOutboxMetaKey(k)
		if err != nil {
			t.Fatalf("EncodeOutboxMetaKey(%+v): %v", k, err)
		}
		if seen[string(key)] {
			t.Fatalf("two keys of EMIT ASYNC INTO have the bytes %x", key)
		}
		seen[string(key)] = true
		got, err := outboxkey.DecodeOutboxMetaKey(key)
		if err != nil || got != k {
			t.Fatalf("DecodeOutboxMetaKey(%x) = %+v, %v, want %+v", key, got, err, k)
		}
		shard := byte(k.Kind) >= 0x10
		if _, err := outboxkey.DecodeOutboxShardMetaKey(key); (err == nil) != shard {
			t.Errorf("DecodeOutboxShardMetaKey(%x) of the kind %#02x: error %v, want an error %t", key, byte(k.Kind), err, !shard)
		}
		for i := range len(key) {
			if _, err := outboxkey.DecodeOutboxMetaKey(key[:i]); err == nil {
				t.Fatalf("DecodeOutboxMetaKey accepted the first %d bytes of %x", i, key)
			}
		}
		if _, err := outboxkey.DecodeOutboxMetaKey(append(slices.Clone(key), 0)); err == nil {
			t.Fatalf("DecodeOutboxMetaKey accepted %x with a byte after it", key)
		}
	}
}

func TestOutboxSenderSpanHoldsTheKeysOfItsSenderAlone(t *testing.T) {
	for _, src := range outboxTenants() {
		span, err := outboxkey.OutboxSenderMetaSpan(src.Scope())
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range outboxMetaKeys() {
			key, err := outboxkey.EncodeOutboxMetaKey(k)
			if err != nil {
				t.Fatal(err)
			}
			sender := byte(k.Kind) < 0x10 && k.Group.Src == src
			if got := span.Contains(key); got != sender {
				t.Errorf("the range of the sender %+v holds the key %+v: %t, want %t", src, k, got, sender)
			}
			hours, err := outboxkey.OutboxSenderHourSpan(src)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := hours.Contains(key), k.Kind == outboxkey.OutboxSenderHourCount && k.Group.Src == src; got != want {
				t.Errorf("the range of the hours of the sender %+v holds the key %+v: %t, want %t", src, k, got, want)
			}
			if got, want := outboxkey.OutboxShardMetaSpan().Contains(key), byte(k.Kind) >= 0x10; got != want {
				t.Errorf("the range of the state of the shard holds the key %+v: %t, want %t", k, got, want)
			}
		}
	}
	if _, err := outboxkey.OutboxSenderMetaSpan(keyspace.AllTenants()); err == nil {
		t.Error("OutboxSenderMetaSpan(AllTenants()) has no error")
	}
	span, err := outboxkey.OutboxSenderMetaSpan(keyspace.BucketsForType(testTenantType, 0, keyspace.BucketCount))
	if err != nil {
		t.Fatal(err)
	}
	for _, src := range outboxTenants() {
		key, err := outboxkey.OutboxSenderStatsKey(src)
		if err != nil {
			t.Fatal(err)
		}
		if want := src.TypeID() == testTenantType; span.Contains(key) != want {
			t.Errorf("the range of the tenant type %d holds the key of the sender %+v: %t, want %t", testTenantType, src, !want, want)
		}
	}
}

func TestOutboxEntriesAreInTheOrderOfDelivery(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	g := outboxkey.OutboxGroup{Src: keyspace.ForTenant(testTenantType, "a"), Dst: keyspace.NoTenant(), Target: 9}
	other := g
	other.Target = 10
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		t.Fatal(err)
	}
	type entry struct {
		pos outboxkey.OutboxPos
		key []byte
	}
	var es []entry
	for range 200 {
		pos := outboxkey.OutboxPos{OriginShardMapEpoch: ids.ShardMapEpoch(r.Uint64N(3)), SourceLSN: logentry.LSN(r.Uint64N(1 << uint(r.IntN(64)))), EmitOrdinal: r.Uint32N(5)}
		key, err := outboxkey.OutboxEntryKey(g, pos)
		if err != nil {
			t.Fatal(err)
		}
		if !span.Contains(key) {
			t.Fatalf("the range of the events of the group does not hold %x", key)
		}
		es = append(es, entry{pos, key})
		okey, err := outboxkey.OutboxEntryKey(other, pos)
		if err != nil {
			t.Fatal(err)
		}
		if span.Contains(okey) {
			t.Fatalf("the range of the events of the group holds the key %x of another group", okey)
		}
	}
	slices.SortFunc(es, func(a, b entry) int { return bytes.Compare(a.key, b.key) })
	for i := 1; i < len(es); i++ {
		a, b := es[i-1].pos, es[i].pos
		if c := cmp.Or(cmp.Compare(a.OriginShardMapEpoch, b.OriginShardMapEpoch), cmp.Compare(a.SourceLSN, b.SourceLSN), cmp.Compare(a.EmitOrdinal, b.EmitOrdinal)); c > 0 {
			t.Fatalf("the key of %+v sorts before the key of %+v", a, b)
		}
	}
}

func TestOutboxShardKeysAreNotKeysOfATenant(t *testing.T) {
	tenant := keyspace.ForTenant(testTenantType, "acme")
	prefix, err := outboxkey.OutboxMetaPrefix(tenant)
	if err != nil {
		t.Fatal(err)
	}
	for _, mark := range []byte{0x02, 0x10, 0x11, 0x12, 0x13, 0x14} {
		key := append(append(slices.Clone(prefix), mark), make([]byte, 64)...)
		if _, err := outboxkey.DecodeOutboxMetaKey(key); err == nil {
			t.Errorf("DecodeOutboxMetaKey accepted the kind %#02x under the prefix of a tenant", mark)
		}
	}
	none, err := outboxkey.OutboxMetaPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	for _, mark := range []byte{0x00, 0x02, 0x06, 0x0f, 0x15, 0xff} {
		if _, err := outboxkey.DecodeOutboxMetaKey(append(slices.Clone(none), mark)); err == nil {
			t.Errorf("DecodeOutboxMetaKey accepted the kind %#02x", mark)
		}
	}
	// 0x02 with a receiver after it is no kind of key either.
	group, err := outboxkey.OutboxGroupKey(outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: tenant, Target: 9})
	if err != nil {
		t.Fatal(err)
	}
	byReceiver := slices.Clone(group[:len(group)-8])
	byReceiver[len(none)] = 0x02
	if _, err := outboxkey.DecodeOutboxMetaKey(byReceiver); err == nil {
		t.Errorf("DecodeOutboxMetaKey accepted %x, the kind 0x02 with a receiver", byReceiver)
	}
}

func TestOutboxPayloadKeysAreInTheRangeOfTheirHour(t *testing.T) {
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 2, EmitOrdinal: 3}
	for _, src := range outboxTenants() {
		for _, dst := range outboxTenants() {
			g := outboxkey.OutboxGroup{Src: src, Dst: dst, Target: 4}
			key, err := outboxkey.OutboxPayloadKey(100, g, pos)
			if err != nil {
				t.Fatal(err)
			}
			hour, gotG, gotPos, err := outboxkey.DecodeOutboxPayloadKey(key)
			if err != nil || hour != 100 || gotG != g || gotPos != pos {
				t.Fatalf("DecodeOutboxPayloadKey(%x) = %d, %+v, %+v, %v", key, hour, gotG, gotPos, err)
			}
			if !outboxkey.OutboxPayloadGroupSpan(100).Contains(key) || outboxkey.OutboxPayloadGroupSpan(99).Contains(key) || outboxkey.OutboxPayloadGroupSpan(101).Contains(key) {
				t.Fatalf("the key %x of the hour 100 is not in the range of that hour alone", key)
			}
			span, err := outboxkey.OutboxPayloadSpan(100, src.Scope())
			if err != nil {
				t.Fatal(err)
			}
			if !span.Contains(key) {
				t.Fatalf("the range of the sender %+v in the hour 100 does not hold %x", src, key)
			}
			if _, _, _, err := outboxkey.DecodeOutboxPayloadKey(key[:len(key)-1]); err == nil {
				t.Fatalf("DecodeOutboxPayloadKey accepted %x without its last byte", key)
			}
			if _, _, _, err := outboxkey.DecodeOutboxPayloadKey(append(slices.Clone(key), 0)); err == nil {
				t.Fatalf("DecodeOutboxPayloadKey accepted %x with a byte after it", key)
			}
		}
	}
}

func TestInboxDedupKeysRoundTrip(t *testing.T) {
	id := [16]byte{1, 15: 0xff}
	for _, dst := range outboxTenants() {
		key, err := outboxkey.InboxDedupEventKey(dst, id)
		if err != nil {
			t.Fatal(err)
		}
		got, err := outboxkey.DecodeInboxDedupKey(key)
		if err != nil || got != (outboxkey.InboxDedupKey{Dst: dst, EventID: id}) {
			t.Fatalf("DecodeInboxDedupKey(%x) = %+v, %v", key, got, err)
		}
		events, err := outboxkey.InboxDedupEventSpan(dst)
		if err != nil {
			t.Fatal(err)
		}
		cutoffs, err := outboxkey.InboxDedupCutoffSpan(dst)
		if err != nil {
			t.Fatal(err)
		}
		all, err := outboxkey.InboxDedupSpan(dst.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if !events.Contains(key) || cutoffs.Contains(key) || !all.Contains(key) {
			t.Fatalf("the ranges of the receiver %+v do not hold the record %x as they should", dst, key)
		}
		for _, shard := range []string{"global", "shard_1", "a\x00b"} {
			key, err := outboxkey.InboxDedupCutoffKey(dst, 0, ids.ShardID(shard))
			if err != nil {
				t.Fatal(err)
			}
			got, err := outboxkey.DecodeInboxDedupKey(key)
			if err != nil || got != (outboxkey.InboxDedupKey{Dst: dst, Cutoff: true, OriginShardID: ids.ShardID(shard)}) {
				t.Fatalf("DecodeInboxDedupKey(%x) = %+v, %v", key, got, err)
			}
			if events.Contains(key) || !cutoffs.Contains(key) || !all.Contains(key) {
				t.Fatalf("the ranges of the receiver %+v do not hold the cutoff %x as they should", dst, key)
			}
		}
		rkey, err := outboxkey.RetiredDedupKey(7, dst, id)
		if err != nil {
			t.Fatal(err)
		}
		hour, gotDst, gotID, err := outboxkey.DecodeRetiredDedupKey(rkey)
		if err != nil || hour != 7 || gotDst != dst || gotID != id {
			t.Fatalf("DecodeRetiredDedupKey(%x) = %d, %+v, %x, %v", rkey, hour, gotDst, gotID, err)
		}
		if !outboxkey.RetiredDedupGroupSpan(7).Contains(rkey) || outboxkey.RetiredDedupGroupSpan(8).Contains(rkey) {
			t.Fatalf("the record %x of the hour 7 is not in the range of that hour alone", rkey)
		}
	}
	none, err := outboxkey.InboxDedupPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{none, append(slices.Clone(none), 0x03), append(append(slices.Clone(none), 0x01), make([]byte, 15)...), append(append(slices.Clone(none), 0x01), make([]byte, 17)...)} {
		if _, err := outboxkey.DecodeInboxDedupKey(bad); err == nil {
			t.Errorf("DecodeInboxDedupKey accepted %x", bad)
		}
	}
}

func TestOutboxFixedValuesRoundTrip(t *testing.T) {
	for _, s := range []outboxkey.OutboxStats{{}, {Count: 1, Bytes: 64}, {Count: math.MaxUint64, Bytes: math.MaxUint64}} {
		if got, err := outboxkey.DecodeOutboxStats(outboxkey.EncodeOutboxStats(s)); err != nil || got != s {
			t.Errorf("the counts %+v decode to %+v, %v", s, got, err)
		}
	}
	for _, n := range []uint64{0, 1, math.MaxUint64} {
		if got, err := outboxkey.DecodeOutboxCount(outboxkey.EncodeOutboxCount(n)); err != nil || got != n {
			t.Errorf("the count %d decodes to %d, %v", n, got, err)
		}
	}
	for _, m := range []int64{0, -1, math.MaxInt64, math.MinInt64} {
		if got, err := outboxkey.DecodeDedupCommittedAt(outboxkey.EncodeDedupCommittedAt(ids.Stamp(m))); err != nil || got != ids.Stamp(m) {
			t.Errorf("the time %d decodes to %d, %v", m, got, err)
		}
	}
	for _, c := range []outboxkey.OutboxCutoff{{}, {Epoch: 1, LSN: math.MaxUint64}} {
		if got, err := outboxkey.DecodeOutboxCutoff(outboxkey.EncodeOutboxCutoff(c)); err != nil || got != c {
			t.Errorf("the cutoff %+v decodes to %+v, %v", c, got, err)
		}
	}
	at := int64(1_700_000_000_123_456)
	hour, _ := outboxkey.OutboxHour(ids.Stamp(at))
	e := outboxkey.OutboxEntry{EmitHour: hour, EmittedAtMicros: ids.Stamp(at), EventID: [16]byte{7}, RetainedSize: 64}
	if got, err := outboxkey.DecodeOutboxEntry(outboxkey.EncodeOutboxEntry(e)); err != nil || got != e {
		t.Errorf("the event %+v decodes to %+v, %v", e, got, err)
	}
	for _, bad := range []outboxkey.OutboxEntry{{EmitHour: hour + 1, EmittedAtMicros: ids.Stamp(at)}, {EmitHour: 0, EmittedAtMicros: -1}} {
		if _, err := outboxkey.DecodeOutboxEntry(outboxkey.EncodeOutboxEntry(bad)); err == nil {
			t.Errorf("DecodeOutboxEntry accepted the hour %d for the time %d", bad.EmitHour, bad.EmittedAtMicros)
		}
	}
	r := outboxkey.OutboxRetire{AckTimeMicros: -3, EventIDs: [][16]byte{{1}, {2}}}
	v, err := outboxkey.EncodeOutboxRetire(r)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := outboxkey.DecodeOutboxRetire(v); err != nil || got.AckTimeMicros != r.AckTimeMicros || !slices.Equal(got.EventIDs, r.EventIDs) {
		t.Errorf("the events to retire %+v decode to %+v, %v", r, got, err)
	}
	if _, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{}); err == nil {
		t.Error("EncodeOutboxRetire encoded no event")
	}
	for _, n := range []int{0, 8, 23, 25} {
		if _, err := outboxkey.DecodeOutboxRetire(make([]byte, n)); err == nil {
			t.Errorf("DecodeOutboxRetire accepted %d bytes", n)
		}
	}
}

func outboxGroupMetaSeeds() []outboxkey.OutboxGroupMeta {
	return []outboxkey.OutboxGroupMeta{
		{PendingCount: 1, PendingBytes: 64, OldestEmittedAtMicros: 5, TargetKind: outboxkey.OutboxTargetStream, TargetSchema: "shop", TargetName: "card_refresh"},
		{PendingCount: math.MaxUint64, OldestEmittedAtMicros: math.MinInt64, TargetKind: outboxkey.OutboxTargetQueue},
	}
}

func outboxPayloadSeeds() []outboxkey.OutboxPayload {
	return []outboxkey.OutboxPayload{
		{EventID: [16]byte{1}, OriginShardID: "global"},
		{
			EventID: [16]byte{2, 15: 3}, EmittedAtMicros: 1_700_000_000_000_000, CatalogVersion: 9, OriginShardID: "shard_1",
			OrderingKey: opt.Some(""), Headers: []outboxkey.OutboxHeader{{Name: "a", Value: "1"}, {Name: "b"}},
			Columns: []byte{1, 2, 3}, CausedBy: [][16]byte{{4}, {5}},
		},
	}
}

func TestOutboxProtoValuesRoundTrip(t *testing.T) {
	for _, m := range outboxGroupMetaSeeds() {
		v, err := outboxkey.EncodeOutboxGroupMeta(m)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := outboxkey.DecodeOutboxGroupMeta(v); err != nil || got != m {
			t.Errorf("the group %+v decodes to %+v, %v", m, got, err)
		}
	}
	for _, bad := range []outboxkey.OutboxGroupMeta{{TargetKind: outboxkey.OutboxTargetStream}, {PendingCount: 1}} {
		if _, err := outboxkey.EncodeOutboxGroupMeta(bad); err == nil {
			t.Errorf("EncodeOutboxGroupMeta encoded %+v", bad)
		}
	}
	for _, p := range outboxPayloadSeeds() {
		v, err := outboxkey.EncodeOutboxPayload(p)
		if err != nil {
			t.Fatal(err)
		}
		got, err := outboxkey.DecodeOutboxPayload(v)
		if err != nil {
			t.Fatal(err)
		}
		if again, err := outboxkey.EncodeOutboxPayload(got); err != nil || !bytes.Equal(again, v) {
			t.Errorf("the event %+v decodes to %+v, which encodes to other bytes: %v", p, got, err)
		}
		if got.EventID != p.EventID || got.OriginShardID != p.OriginShardID || got.OrderingKey.IsSome() != p.OrderingKey.IsSome() || !slices.Equal(got.Headers, p.Headers) || !slices.Equal(got.CausedBy, p.CausedBy) {
			t.Errorf("the event %+v decodes to %+v", p, got)
		}
	}
	for _, bad := range []outboxkey.OutboxPayload{
		{},
		{OriginShardID: "g", Headers: []outboxkey.OutboxHeader{{Name: "b"}, {Name: "a"}}},
		{OriginShardID: "g", CausedBy: [][16]byte{{1}, {1}}},
	} {
		if _, err := outboxkey.EncodeOutboxPayload(bad); err == nil {
			t.Errorf("EncodeOutboxPayload encoded %+v", bad)
		}
	}
}

// outboxPayloadWithHeaderField is an event whose header has the field 3,
// which StreamEventHeader does not have: the event ID 0, the shard ID "g",
// and the header "a" with the field 3 of the value 1.
func outboxPayloadWithHeaderField() []byte {
	v := append([]byte{0x0a, 0x10}, make([]byte, 16)...)
	v = append(v, 0x22, 0x01, 'g')
	return append(v, 0x32, 0x05, 0x0a, 0x01, 'a', 0x18, 0x01)
}

// appendUnknownField appends the field 99, which neither message has, to v.
func appendUnknownField(v []byte) []byte {
	return protowire.AppendVarint(protowire.AppendTag(slices.Clone(v), 99, protowire.VarintType), 1)
}

func TestOutboxProtoValuesSkipUnknownFields(t *testing.T) {
	m := outboxGroupMetaSeeds()[0]
	v, err := outboxkey.EncodeOutboxGroupMeta(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := outboxkey.DecodeOutboxGroupMeta(appendUnknownField(v))
	if err != nil || got != m {
		t.Errorf("the group %+v with an unknown field decodes to %+v, %v", m, got, err)
	}
	checkStableOutboxValue(t, "group of EMIT ASYNC INTO", got, outboxkey.EncodeOutboxGroupMeta, outboxkey.DecodeOutboxGroupMeta)

	p := outboxPayloadSeeds()[0]
	v, err = outboxkey.EncodeOutboxPayload(p)
	if err != nil {
		t.Fatal(err)
	}
	want, err := outboxkey.DecodeOutboxPayload(v)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		value []byte
		want  outboxkey.OutboxPayload
	}{
		"top":    {appendUnknownField(v), want},
		"header": {outboxPayloadWithHeaderField(), outboxkey.OutboxPayload{OriginShardID: "g", Headers: []outboxkey.OutboxHeader{{Name: "a"}}}},
	} {
		got, err := outboxkey.DecodeOutboxPayload(tc.value)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: DecodeOutboxPayload(%x) = %+v, %v, want %+v", name, tc.value, got, err, tc.want)
			continue
		}
		checkStableOutboxValue(t, "payload of EMIT ASYNC INTO", got, outboxkey.EncodeOutboxPayload, outboxkey.DecodeOutboxPayload)
	}
}

// outboxPayloadOfEmptyHeaders returns a refused payload of many headers of
// no byte, which take the most memory for each byte of the input.
func outboxPayloadOfEmptyHeaders() []byte {
	v := append([]byte{0x0a, 0x10}, make([]byte, 16)...) // event_id
	v = append(v, 0x22, 0x01, 'g')                       // origin_shard_id
	return append(v, bytes.Repeat([]byte{0x32, 0x00}, 650)...)
}

// checkStableOutboxValue checks that the encoding of v, which a decoder
// returned, decodes to v, and encodes to the same bytes again.
func checkStableOutboxValue[T any](t *testing.T, what string, v T, encode func(T) ([]byte, error), decode func([]byte) (T, error)) {
	t.Helper()
	enc, err := encode(v)
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	again, err := decode(enc)
	if err != nil {
		t.Fatalf("%s: decode of the re-encoding failed: %v", what, err)
	}
	if !reflect.DeepEqual(again, v) {
		t.Fatalf("%s: the re-encoding decodes to %+v, want %+v", what, again, v)
	}
	enc2, err := encode(again)
	if err != nil {
		t.Fatalf("%s: second re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, enc, enc2)
}

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

// MaxOutboxGroupMetaSize is the length of the value of a group with the
// largest counts and a time that is not 0, for each kind of target and each
// size of its namespace and its name, and the fixed sizes are the lengths of
// their values.
func TestTheSizesOfTheValuesOfEmitAsyncIntoAreTheLengthsOfTheirEncodings(t *testing.T) {
	for _, kind := range []outboxkey.OutboxTargetKind{outboxkey.OutboxTargetStream, outboxkey.OutboxTargetQueue} {
		for _, schema := range []int{0, 1, 127, 128, 1 << 14} {
			for _, name := range []int{0, 5, 200} {
				for _, oldest := range []ids.Stamp{-1, 1, math.MinInt64, math.MaxInt64} {
					value, err := outboxkey.EncodeOutboxGroupMeta(outboxkey.OutboxGroupMeta{
						PendingCount: math.MaxUint64, PendingBytes: math.MaxUint64, OldestEmittedAtMicros: oldest,
						TargetKind: kind, TargetSchema: strings.Repeat("s", schema), TargetName: strings.Repeat("n", name),
					})
					if err != nil {
						t.Fatal(err)
					}
					if got, err := outboxkey.MaxOutboxGroupMetaSize(kind, schema, name); err != nil || got != len(value) {
						t.Errorf("MaxOutboxGroupMetaSize(%d, %d, %d) = %d, %v, want %d", kind, schema, name, got, err, len(value))
					}
				}
			}
		}
	}
	if _, err := outboxkey.MaxOutboxGroupMetaSize(0, 1, 1); err == nil {
		t.Error("MaxOutboxGroupMetaSize of no kind of target returned no error")
	}
	for _, tc := range []struct {
		name      string
		size, got int
	}{
		{"OutboxEntrySize", outboxkey.OutboxEntrySize, len(outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{}))},
		{"OutboxStatsSize", outboxkey.OutboxStatsSize, len(outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{}))},
		{"OutboxCountSize", outboxkey.OutboxCountSize, len(outboxkey.EncodeOutboxCount(math.MaxUint64))},
	} {
		if tc.size != tc.got {
			t.Errorf("%s = %d, want the length %d of the value", tc.name, tc.size, tc.got)
		}
	}
}

func TestOutboxPayloadEmittedDateRoundTrip(t *testing.T) {
	base := outboxkey.OutboxPayload{
		OriginShardID:   "shard_1",
		EventID:         [16]byte{1, 2, 3},
		EmittedAtMicros: ids.Stamp(10_000_000),
	}
	noDate, err := outboxkey.EncodeOutboxPayload(base)
	if err != nil {
		t.Fatal(err)
	}
	same := base
	same.EmittedDate = opt.Some(ids.EpochMicros(10_000_000))
	sameBytes, err := outboxkey.EncodeOutboxPayload(same)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(noDate, sameBytes) {
		t.Fatalf("encoding with EmittedDate == stamp added bytes: %x vs %x", noDate, sameBytes)
	}
	gotSame, err := outboxkey.DecodeOutboxPayload(sameBytes)
	if err != nil || gotSame.EmittedDate.IsSome() || gotSame.Date() != ids.EpochMicros(10_000_000) {
		t.Fatalf("DecodeOutboxPayload(same) = (%+v, %v), want no EmittedDate and Date()=10_000_000", gotSame, err)
	}
	diff := base
	diff.EmittedDate = opt.Some(ids.EpochMicros(7_000_000))
	diffBytes, err := outboxkey.EncodeOutboxPayload(diff)
	if err != nil {
		t.Fatal(err)
	}
	gotDiff, err := outboxkey.DecodeOutboxPayload(diffBytes)
	if err != nil || gotDiff.EmittedDate != diff.EmittedDate || gotDiff.Date() != ids.EpochMicros(7_000_000) {
		t.Fatalf("DecodeOutboxPayload(diff) = (%+v, %v), want EmittedDate=Some(7_000_000)", gotDiff, err)
	}
}
