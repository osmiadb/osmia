package keyspace_test

import (
	"bytes"
	"cmp"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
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
func outboxMetaKeys() []keyspace.OutboxMetaKey {
	var ks []keyspace.OutboxMetaKey
	none := keyspace.NoTenant()
	pos := keyspace.OutboxPos{OriginShardMapEpoch: 3, SourceLSN: math.MaxUint64, EmitOrdinal: math.MaxUint32}
	for _, src := range outboxTenants() {
		ks = append(ks,
			keyspace.OutboxMetaKey{Kind: keyspace.OutboxSenderStats, Group: keyspace.OutboxGroup{Src: src}},
			keyspace.OutboxMetaKey{Kind: keyspace.OutboxSenderHourCount, Group: keyspace.OutboxGroup{Src: src}, Hour: 494_000},
		)
		for _, dst := range outboxTenants() {
			g := keyspace.OutboxGroup{Src: src, Dst: dst, Target: 1 << 40}
			ks = append(ks,
				keyspace.OutboxMetaKey{Kind: keyspace.OutboxGroupStats, Group: g},
				keyspace.OutboxMetaKey{Kind: keyspace.OutboxEntryKind, Group: g, Pos: pos},
				keyspace.OutboxMetaKey{Kind: keyspace.OutboxGroupAge, Group: g, OldestMicros: -5},
				keyspace.OutboxMetaKey{Kind: keyspace.OutboxDestIndex, Group: g},
			)
		}
		ks = append(ks,
			keyspace.OutboxMetaKey{Kind: keyspace.OutboxPendingRetire, Group: keyspace.OutboxGroup{Dst: src}, AckLSN: 77},
		)
	}
	return append(ks,
		keyspace.OutboxMetaKey{Kind: keyspace.OutboxShardStats, Group: keyspace.OutboxGroup{Src: none}},
		keyspace.OutboxMetaKey{Kind: keyspace.OutboxHourRefCount, Group: keyspace.OutboxGroup{Src: none}, Hour: 12},
	)
}

func TestOutboxMetaKeysRoundTrip(t *testing.T) {
	seen := map[string]bool{}
	for _, k := range outboxMetaKeys() {
		key, err := keyspace.EncodeOutboxMetaKey(k)
		if err != nil {
			t.Fatalf("EncodeOutboxMetaKey(%+v): %v", k, err)
		}
		if seen[string(key)] {
			t.Fatalf("two keys of EMIT ASYNC INTO have the bytes %x", key)
		}
		seen[string(key)] = true
		got, err := keyspace.DecodeOutboxMetaKey(key)
		if err != nil || got != k {
			t.Fatalf("DecodeOutboxMetaKey(%x) = %+v, %v, want %+v", key, got, err, k)
		}
		shard := byte(k.Kind) >= 0x10
		if _, err := keyspace.DecodeOutboxShardMetaKey(key); (err == nil) != shard {
			t.Errorf("DecodeOutboxShardMetaKey(%x) of the kind %#02x: error %v, want an error %t", key, byte(k.Kind), err, !shard)
		}
		for i := range len(key) {
			if _, err := keyspace.DecodeOutboxMetaKey(key[:i]); err == nil {
				t.Fatalf("DecodeOutboxMetaKey accepted the first %d bytes of %x", i, key)
			}
		}
		if _, err := keyspace.DecodeOutboxMetaKey(append(slices.Clone(key), 0)); err == nil {
			t.Fatalf("DecodeOutboxMetaKey accepted %x with a byte after it", key)
		}
	}
}

func TestOutboxSenderSpanHoldsTheKeysOfItsSenderAlone(t *testing.T) {
	for _, src := range outboxTenants() {
		span, err := keyspace.OutboxSenderMetaSpan(src.Scope())
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range outboxMetaKeys() {
			key, err := keyspace.EncodeOutboxMetaKey(k)
			if err != nil {
				t.Fatal(err)
			}
			sender := byte(k.Kind) < 0x10 && k.Group.Src == src
			if got := span.Contains(key); got != sender {
				t.Errorf("the range of the sender %+v holds the key %+v: %t, want %t", src, k, got, sender)
			}
			hours, err := keyspace.OutboxSenderHourSpan(src)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := hours.Contains(key), k.Kind == keyspace.OutboxSenderHourCount && k.Group.Src == src; got != want {
				t.Errorf("the range of the hours of the sender %+v holds the key %+v: %t, want %t", src, k, got, want)
			}
			if got, want := keyspace.OutboxShardMetaSpan().Contains(key), byte(k.Kind) >= 0x10; got != want {
				t.Errorf("the range of the state of the shard holds the key %+v: %t, want %t", k, got, want)
			}
		}
	}
	if _, err := keyspace.OutboxSenderMetaSpan(keyspace.AllTenants()); err == nil {
		t.Error("OutboxSenderMetaSpan(AllTenants()) has no error")
	}
	span, err := keyspace.OutboxSenderMetaSpan(keyspace.BucketsForType(testTenantType, 0, keyspace.BucketCount))
	if err != nil {
		t.Fatal(err)
	}
	for _, src := range outboxTenants() {
		key, err := keyspace.OutboxSenderStatsKey(src)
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
	g := keyspace.OutboxGroup{Src: keyspace.ForTenant(testTenantType, "a"), Dst: keyspace.NoTenant(), Target: 9}
	other := g
	other.Target = 10
	span, err := keyspace.OutboxEntrySpan(g)
	if err != nil {
		t.Fatal(err)
	}
	type entry struct {
		pos keyspace.OutboxPos
		key []byte
	}
	var es []entry
	for range 200 {
		pos := keyspace.OutboxPos{OriginShardMapEpoch: ids.ShardMapEpoch(r.Uint64N(3)), SourceLSN: r.Uint64N(1 << uint(r.IntN(64))), EmitOrdinal: r.Uint32N(5)}
		key, err := keyspace.OutboxEntryKey(g, pos)
		if err != nil {
			t.Fatal(err)
		}
		if !span.Contains(key) {
			t.Fatalf("the range of the events of the group does not hold %x", key)
		}
		es = append(es, entry{pos, key})
		okey, err := keyspace.OutboxEntryKey(other, pos)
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
	prefix, err := keyspace.OutboxMetaPrefix(tenant)
	if err != nil {
		t.Fatal(err)
	}
	for _, mark := range []byte{0x02, 0x10, 0x11, 0x12, 0x13, 0x14} {
		key := append(append(slices.Clone(prefix), mark), make([]byte, 64)...)
		if _, err := keyspace.DecodeOutboxMetaKey(key); err == nil {
			t.Errorf("DecodeOutboxMetaKey accepted the kind %#02x under the prefix of a tenant", mark)
		}
	}
	none, err := keyspace.OutboxMetaPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	for _, mark := range []byte{0x00, 0x02, 0x06, 0x0f, 0x15, 0xff} {
		if _, err := keyspace.DecodeOutboxMetaKey(append(slices.Clone(none), mark)); err == nil {
			t.Errorf("DecodeOutboxMetaKey accepted the kind %#02x", mark)
		}
	}
	// 0x02 with a receiver after it is no kind of key either.
	group, err := keyspace.OutboxGroupKey(keyspace.OutboxGroup{Src: keyspace.NoTenant(), Dst: tenant, Target: 9})
	if err != nil {
		t.Fatal(err)
	}
	byReceiver := slices.Clone(group[:len(group)-8])
	byReceiver[len(none)] = 0x02
	if _, err := keyspace.DecodeOutboxMetaKey(byReceiver); err == nil {
		t.Errorf("DecodeOutboxMetaKey accepted %x, the kind 0x02 with a receiver", byReceiver)
	}
}

func TestOutboxPayloadKeysAreInTheRangeOfTheirHour(t *testing.T) {
	pos := keyspace.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 2, EmitOrdinal: 3}
	for _, src := range outboxTenants() {
		for _, dst := range outboxTenants() {
			g := keyspace.OutboxGroup{Src: src, Dst: dst, Target: 4}
			key, err := keyspace.OutboxPayloadKey(100, g, pos)
			if err != nil {
				t.Fatal(err)
			}
			hour, gotG, gotPos, err := keyspace.DecodeOutboxPayloadKey(key)
			if err != nil || hour != 100 || gotG != g || gotPos != pos {
				t.Fatalf("DecodeOutboxPayloadKey(%x) = %d, %+v, %+v, %v", key, hour, gotG, gotPos, err)
			}
			if !keyspace.OutboxPayloadGroupSpan(100).Contains(key) || keyspace.OutboxPayloadGroupSpan(99).Contains(key) || keyspace.OutboxPayloadGroupSpan(101).Contains(key) {
				t.Fatalf("the key %x of the hour 100 is not in the range of that hour alone", key)
			}
			span, err := keyspace.OutboxPayloadSpan(100, src.Scope())
			if err != nil {
				t.Fatal(err)
			}
			if !span.Contains(key) {
				t.Fatalf("the range of the sender %+v in the hour 100 does not hold %x", src, key)
			}
			if _, _, _, err := keyspace.DecodeOutboxPayloadKey(key[:len(key)-1]); err == nil {
				t.Fatalf("DecodeOutboxPayloadKey accepted %x without its last byte", key)
			}
			if _, _, _, err := keyspace.DecodeOutboxPayloadKey(append(slices.Clone(key), 0)); err == nil {
				t.Fatalf("DecodeOutboxPayloadKey accepted %x with a byte after it", key)
			}
		}
	}
}

func TestInboxDedupKeysRoundTrip(t *testing.T) {
	id := [16]byte{1, 15: 0xff}
	for _, dst := range outboxTenants() {
		key, err := keyspace.InboxDedupEventKey(dst, id)
		if err != nil {
			t.Fatal(err)
		}
		got, err := keyspace.DecodeInboxDedupKey(key)
		if err != nil || got != (keyspace.InboxDedupKey{Dst: dst, EventID: id}) {
			t.Fatalf("DecodeInboxDedupKey(%x) = %+v, %v", key, got, err)
		}
		events, err := keyspace.InboxDedupEventSpan(dst)
		if err != nil {
			t.Fatal(err)
		}
		cutoffs, err := keyspace.InboxDedupCutoffSpan(dst)
		if err != nil {
			t.Fatal(err)
		}
		all, err := keyspace.InboxDedupSpan(dst.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if !events.Contains(key) || cutoffs.Contains(key) || !all.Contains(key) {
			t.Fatalf("the ranges of the receiver %+v do not hold the record %x as they should", dst, key)
		}
		for _, shard := range []string{"global", "shard_1", "a\x00b"} {
			key, err := keyspace.InboxDedupCutoffKey(dst, 0, ids.ShardID(shard))
			if err != nil {
				t.Fatal(err)
			}
			got, err := keyspace.DecodeInboxDedupKey(key)
			if err != nil || got != (keyspace.InboxDedupKey{Dst: dst, Cutoff: true, OriginShardID: ids.ShardID(shard)}) {
				t.Fatalf("DecodeInboxDedupKey(%x) = %+v, %v", key, got, err)
			}
			if events.Contains(key) || !cutoffs.Contains(key) || !all.Contains(key) {
				t.Fatalf("the ranges of the receiver %+v do not hold the cutoff %x as they should", dst, key)
			}
		}
		rkey, err := keyspace.RetiredDedupKey(7, dst, id)
		if err != nil {
			t.Fatal(err)
		}
		hour, gotDst, gotID, err := keyspace.DecodeRetiredDedupKey(rkey)
		if err != nil || hour != 7 || gotDst != dst || gotID != id {
			t.Fatalf("DecodeRetiredDedupKey(%x) = %d, %+v, %x, %v", rkey, hour, gotDst, gotID, err)
		}
		if !keyspace.RetiredDedupGroupSpan(7).Contains(rkey) || keyspace.RetiredDedupGroupSpan(8).Contains(rkey) {
			t.Fatalf("the record %x of the hour 7 is not in the range of that hour alone", rkey)
		}
	}
	none, err := keyspace.InboxDedupPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{none, append(slices.Clone(none), 0x03), append(append(slices.Clone(none), 0x01), make([]byte, 15)...), append(append(slices.Clone(none), 0x01), make([]byte, 17)...)} {
		if _, err := keyspace.DecodeInboxDedupKey(bad); err == nil {
			t.Errorf("DecodeInboxDedupKey accepted %x", bad)
		}
	}
}

func TestOutboxFixedValuesRoundTrip(t *testing.T) {
	for _, s := range []keyspace.OutboxStats{{}, {Count: 1, Bytes: 64}, {Count: math.MaxUint64, Bytes: math.MaxUint64}} {
		if got, err := keyspace.DecodeOutboxStats(keyspace.EncodeOutboxStats(s)); err != nil || got != s {
			t.Errorf("the counts %+v decode to %+v, %v", s, got, err)
		}
	}
	for _, n := range []uint64{0, 1, math.MaxUint64} {
		if got, err := keyspace.DecodeOutboxCount(keyspace.EncodeOutboxCount(n)); err != nil || got != n {
			t.Errorf("the count %d decodes to %d, %v", n, got, err)
		}
	}
	for _, m := range []int64{0, -1, math.MaxInt64, math.MinInt64} {
		if got, err := keyspace.DecodeDedupCommittedAt(keyspace.EncodeDedupCommittedAt(ids.EpochMicros(m))); err != nil || got != ids.EpochMicros(m) {
			t.Errorf("the time %d decodes to %d, %v", m, got, err)
		}
	}
	for _, c := range []keyspace.OutboxCutoff{{}, {Epoch: 1, LSN: math.MaxUint64}} {
		if got, err := keyspace.DecodeOutboxCutoff(keyspace.EncodeOutboxCutoff(c)); err != nil || got != c {
			t.Errorf("the cutoff %+v decodes to %+v, %v", c, got, err)
		}
	}
	at := int64(1_700_000_000_123_456)
	hour, _ := keyspace.OutboxHour(ids.EpochMicros(at))
	e := keyspace.OutboxEntry{EmitHour: hour, EmittedAtMicros: ids.EpochMicros(at), EventID: [16]byte{7}, RetainedSize: 64}
	if got, err := keyspace.DecodeOutboxEntry(keyspace.EncodeOutboxEntry(e)); err != nil || got != e {
		t.Errorf("the event %+v decodes to %+v, %v", e, got, err)
	}
	for _, bad := range []keyspace.OutboxEntry{{EmitHour: hour + 1, EmittedAtMicros: ids.EpochMicros(at)}, {EmitHour: 0, EmittedAtMicros: -1}} {
		if _, err := keyspace.DecodeOutboxEntry(keyspace.EncodeOutboxEntry(bad)); err == nil {
			t.Errorf("DecodeOutboxEntry accepted the hour %d for the time %d", bad.EmitHour, bad.EmittedAtMicros)
		}
	}
	r := keyspace.OutboxRetire{AckTimeMicros: -3, EventIDs: [][16]byte{{1}, {2}}}
	v, err := keyspace.EncodeOutboxRetire(r)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := keyspace.DecodeOutboxRetire(v); err != nil || got.AckTimeMicros != r.AckTimeMicros || !slices.Equal(got.EventIDs, r.EventIDs) {
		t.Errorf("the events to retire %+v decode to %+v, %v", r, got, err)
	}
	if _, err := keyspace.EncodeOutboxRetire(keyspace.OutboxRetire{}); err == nil {
		t.Error("EncodeOutboxRetire encoded no event")
	}
	for _, n := range []int{0, 8, 23, 25} {
		if _, err := keyspace.DecodeOutboxRetire(make([]byte, n)); err == nil {
			t.Errorf("DecodeOutboxRetire accepted %d bytes", n)
		}
	}
}

func outboxGroupMetaSeeds() []keyspace.OutboxGroupMeta {
	return []keyspace.OutboxGroupMeta{
		{PendingCount: 1, PendingBytes: 64, OldestEmittedAtMicros: 5, TargetKind: keyspace.OutboxTargetStream, TargetSchema: "shop", TargetName: "card_refresh"},
		{PendingCount: math.MaxUint64, OldestEmittedAtMicros: math.MinInt64, TargetKind: keyspace.OutboxTargetQueue},
	}
}

func outboxPayloadSeeds() []keyspace.OutboxPayload {
	return []keyspace.OutboxPayload{
		{EventID: [16]byte{1}, OriginShardID: "global"},
		{
			EventID: [16]byte{2, 15: 3}, EmittedAtMicros: 1_700_000_000_000_000, CatalogVersion: 9, OriginShardID: "shard_1",
			OrderingKey: opt.Some(""), Headers: []keyspace.OutboxHeader{{Name: "a", Value: "1"}, {Name: "b"}},
			Columns: []byte{1, 2, 3}, CausedBy: [][16]byte{{4}, {5}},
		},
	}
}

func TestOutboxProtoValuesRoundTrip(t *testing.T) {
	for _, m := range outboxGroupMetaSeeds() {
		v, err := keyspace.EncodeOutboxGroupMeta(m)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := keyspace.DecodeOutboxGroupMeta(v); err != nil || got != m {
			t.Errorf("the group %+v decodes to %+v, %v", m, got, err)
		}
	}
	for _, bad := range []keyspace.OutboxGroupMeta{{TargetKind: keyspace.OutboxTargetStream}, {PendingCount: 1}} {
		if _, err := keyspace.EncodeOutboxGroupMeta(bad); err == nil {
			t.Errorf("EncodeOutboxGroupMeta encoded %+v", bad)
		}
	}
	for _, p := range outboxPayloadSeeds() {
		v, err := keyspace.EncodeOutboxPayload(p)
		if err != nil {
			t.Fatal(err)
		}
		got, err := keyspace.DecodeOutboxPayload(v)
		if err != nil {
			t.Fatal(err)
		}
		if again, err := keyspace.EncodeOutboxPayload(got); err != nil || !bytes.Equal(again, v) {
			t.Errorf("the event %+v decodes to %+v, which encodes to other bytes: %v", p, got, err)
		}
		if got.EventID != p.EventID || got.OriginShardID != p.OriginShardID || got.OrderingKey.IsSome() != p.OrderingKey.IsSome() || !slices.Equal(got.Headers, p.Headers) || !slices.Equal(got.CausedBy, p.CausedBy) {
			t.Errorf("the event %+v decodes to %+v", p, got)
		}
	}
	for _, bad := range []keyspace.OutboxPayload{
		{},
		{OriginShardID: "g", Headers: []keyspace.OutboxHeader{{Name: "b"}, {Name: "a"}}},
		{OriginShardID: "g", CausedBy: [][16]byte{{1}, {1}}},
	} {
		if _, err := keyspace.EncodeOutboxPayload(bad); err == nil {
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
	v, err := keyspace.EncodeOutboxGroupMeta(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := keyspace.DecodeOutboxGroupMeta(appendUnknownField(v))
	if err != nil || got != m {
		t.Errorf("the group %+v with an unknown field decodes to %+v, %v", m, got, err)
	}
	checkStableOutboxValue(t, "group of EMIT ASYNC INTO", got, keyspace.EncodeOutboxGroupMeta, keyspace.DecodeOutboxGroupMeta)

	p := outboxPayloadSeeds()[0]
	v, err = keyspace.EncodeOutboxPayload(p)
	if err != nil {
		t.Fatal(err)
	}
	want, err := keyspace.DecodeOutboxPayload(v)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		value []byte
		want  keyspace.OutboxPayload
	}{
		"top":    {appendUnknownField(v), want},
		"header": {outboxPayloadWithHeaderField(), keyspace.OutboxPayload{OriginShardID: "g", Headers: []keyspace.OutboxHeader{{Name: "a"}}}},
	} {
		got, err := keyspace.DecodeOutboxPayload(tc.value)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: DecodeOutboxPayload(%x) = %+v, %v, want %+v", name, tc.value, got, err, tc.want)
			continue
		}
		checkStableOutboxValue(t, "payload of EMIT ASYNC INTO", got, keyspace.EncodeOutboxPayload, keyspace.DecodeOutboxPayload)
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

// FuzzDecodeOutboxKeys feeds arbitrary bytes to the decoders of the keys of
// EMIT ASYNC INTO, checking bounded allocation and that a key that one
// accepts is the encoding of what it returns.
func FuzzDecodeOutboxKeys(f *testing.F) {
	for _, k := range outboxMetaKeys() {
		key, err := keyspace.EncodeOutboxMetaKey(k)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(key)
	}
	g := keyspace.OutboxGroup{Src: keyspace.ForTenant(testTenantType, "a"), Target: 3}
	key, err := keyspace.OutboxPayloadKey(5, g, keyspace.OutboxPos{SourceLSN: 4})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	key, err = keyspace.InboxDedupEventKey(g.Src, [16]byte{1})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	key, err = keyspace.InboxDedupCutoffKey(g.Dst, 2, "shard_1")
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	key, err = keyspace.RetiredDedupKey(5, g.Src, [16]byte{1})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(key)
	f.Add(keyspace.ControlStateKey())
	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var k keyspace.OutboxMetaKey
			var err error
			fuzzcheck.Alloc(t, n, func() { k, err = keyspace.DecodeOutboxMetaKey(data) })
			if err == nil {
				checkCanonicalKey(t, "outbox_meta key", data, func() ([]byte, error) { return keyspace.EncodeOutboxMetaKey(k) })
			}
			fuzzcheck.Alloc(t, n, func() { k, err = keyspace.DecodeOutboxShardMetaKey(data) })
			if err == nil {
				checkCanonicalKey(t, "outbox_meta key of the shard", data, func() ([]byte, error) { return keyspace.EncodeOutboxMetaKey(k) })
			}
		}
		{
			var tn keyspace.Tenant
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { tn, rest, err = keyspace.DecodeOutboxMetaPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "outbox_meta prefix", data, rest, func() ([]byte, error) { return keyspace.OutboxMetaPrefix(tn) })
			}
			fuzzcheck.Alloc(t, n, func() { tn, rest, err = keyspace.DecodeInboxDedupPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "inbox_dedup prefix", data, rest, func() ([]byte, error) { return keyspace.InboxDedupPrefix(tn) })
			}
		}
		{
			var hour uint64
			var tn keyspace.Tenant
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { hour, tn, rest, err = keyspace.DecodeOutboxPayloadPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "outbox_payload prefix", data, rest, func() ([]byte, error) { return keyspace.OutboxPayloadPrefix(hour, tn) })
			}
			fuzzcheck.Alloc(t, n, func() { hour, tn, rest, err = keyspace.DecodeRetiredDedupPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "retired_dedup prefix", data, rest, func() ([]byte, error) { return keyspace.RetiredDedupPrefix(hour, tn) })
			}
		}
		{
			var hour uint64
			var g keyspace.OutboxGroup
			var pos keyspace.OutboxPos
			var err error
			fuzzcheck.Alloc(t, n, func() { hour, g, pos, err = keyspace.DecodeOutboxPayloadKey(data) })
			if err == nil {
				checkCanonicalKey(t, "outbox_payload key", data, func() ([]byte, error) { return keyspace.OutboxPayloadKey(hour, g, pos) })
			}
		}
		{
			var k keyspace.InboxDedupKey
			var err error
			fuzzcheck.Alloc(t, n, func() { k, err = keyspace.DecodeInboxDedupKey(data) })
			if err == nil {
				checkCanonicalKey(t, "inbox_dedup key", data, func() ([]byte, error) {
					if k.Cutoff {
						return keyspace.InboxDedupCutoffKey(k.Dst, k.Target, k.OriginShardID)
					}
					return keyspace.InboxDedupEventKey(k.Dst, k.EventID)
				})
			}
		}
		{
			var hour uint64
			var tn keyspace.Tenant
			var id [16]byte
			var err error
			fuzzcheck.Alloc(t, n, func() { hour, tn, id, err = keyspace.DecodeRetiredDedupKey(data) })
			if err == nil {
				checkCanonicalKey(t, "retired_dedup key", data, func() ([]byte, error) { return keyspace.RetiredDedupKey(hour, tn, id) })
			}
		}
	})
}

// FuzzDecodeOutboxValues feeds arbitrary bytes to the decoders of the
// values of EMIT ASYNC INTO, checking bounded allocation, that a fixed
// value that one accepts is the encoding of what it returns, and that the
// encoding of a Protobuf value that one returns decodes to the same.
func FuzzDecodeOutboxValues(f *testing.F) {
	f.Add(keyspace.EncodeOutboxStats(keyspace.OutboxStats{Count: 1, Bytes: 2}))
	f.Add(keyspace.EncodeOutboxEntry(keyspace.OutboxEntry{EmitHour: 1, EmittedAtMicros: keyspace.MicrosPerHour}))
	f.Add(keyspace.EncodeOutboxCount(3))
	f.Add(keyspace.EncodeOutboxCutoff(keyspace.OutboxCutoff{Epoch: 1, LSN: 2}))
	v, err := keyspace.EncodeOutboxRetire(keyspace.OutboxRetire{AckTimeMicros: 1, EventIDs: [][16]byte{{1}}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(v)
	for _, m := range outboxGroupMetaSeeds() {
		v, err := keyspace.EncodeOutboxGroupMeta(m)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(v)
	}
	for _, p := range outboxPayloadSeeds() {
		v, err := keyspace.EncodeOutboxPayload(p)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(v)
	}
	f.Add(outboxPayloadWithHeaderField())
	f.Add(outboxPayloadOfEmptyHeaders())
	// Empty caused_by entries of 2 bytes each, at a count where the growth
	// of the slice in proto.Unmarshal allocates the most for each byte.
	f.Add(bytes.Repeat([]byte{0x42, 0x00}, 17750))
	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var s keyspace.OutboxStats
			var err error
			fuzzcheck.Alloc(t, n, func() { s, err = keyspace.DecodeOutboxStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "counts of EMIT ASYNC INTO", data, keyspace.EncodeOutboxStats(s))
			}
		}
		{
			var c uint64
			var err error
			fuzzcheck.Alloc(t, n, func() { c, err = keyspace.DecodeOutboxCount(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "count of EMIT ASYNC INTO", data, keyspace.EncodeOutboxCount(c))
			}
		}
		{
			var m ids.EpochMicros
			var err error
			fuzzcheck.Alloc(t, n, func() { m, err = keyspace.DecodeDedupCommittedAt(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "commit time of a stored event", data, keyspace.EncodeDedupCommittedAt(m))
			}
		}
		{
			var e keyspace.OutboxEntry
			var err error
			fuzzcheck.Alloc(t, n, func() { e, err = keyspace.DecodeOutboxEntry(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "event of EMIT ASYNC INTO", data, keyspace.EncodeOutboxEntry(e))
			}
		}
		{
			var c keyspace.OutboxCutoff
			var err error
			fuzzcheck.Alloc(t, n, func() { c, err = keyspace.DecodeOutboxCutoff(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "cutoff of DROP OUTBOX", data, keyspace.EncodeOutboxCutoff(c))
			}
		}
		{
			var r keyspace.OutboxRetire
			var err error
			fuzzcheck.Alloc(t, n, func() { r, err = keyspace.DecodeOutboxRetire(data) })
			if err == nil {
				checkCanonicalKey(t, "events to retire", data, func() ([]byte, error) { return keyspace.EncodeOutboxRetire(r) })
			}
		}
		// A Protobuf message decodes into Go values that take more memory
		// than its bytes.
		{
			var m keyspace.OutboxGroupMeta
			var err error
			fuzzcheck.AllocPerByte(t, n, 64, func() { m, err = keyspace.DecodeOutboxGroupMeta(data) })
			if err == nil {
				checkStableOutboxValue(t, "group of EMIT ASYNC INTO", m, keyspace.EncodeOutboxGroupMeta, keyspace.DecodeOutboxGroupMeta)
			}
		}
		{
			var p keyspace.OutboxPayload
			var err error
			// An entry of a repeated field can take 2 bytes, and
			// proto.Unmarshal allocates for each growth of its slice.
			fuzzcheck.AllocPerByte(t, n, 128, func() { p, err = keyspace.DecodeOutboxPayload(data) })
			if err == nil {
				checkStableOutboxValue(t, "payload of EMIT ASYNC INTO", p, keyspace.EncodeOutboxPayload, keyspace.DecodeOutboxPayload)
			}
		}
	})
}
