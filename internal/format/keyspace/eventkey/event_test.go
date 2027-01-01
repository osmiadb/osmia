package eventkey_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

const testTenantType ids.TenantTypeID = 7

func TestEventKeyTagsAndRoundTrips(t *testing.T) {
	if !bytes.Equal(keys.EventEntry.Tag(), []byte{0x2e}) {
		t.Fatalf("EventEntry tag = %x, want 2e", keys.EventEntry.Tag())
	}
	if !bytes.Equal(keys.EventMeta.Tag(), []byte{0x2f}) {
		t.Fatalf("EventMeta tag = %x, want 2f", keys.EventMeta.Tag())
	}
	tenants := []keyspace.Tenant{
		keyspace.NoTenant(),
		keyspace.ForTenant(testTenantType, "alpha"),
		keyspace.ForTenant(testTenantType, "beta"),
	}
	for _, tn := range tenants {
		tk, err := eventkey.NewEventTenantKeys(42, tn)
		if err != nil {
			t.Fatalf("NewEventTenantKeys(%v): %v", tn, err)
		}
		statsKey, err := eventkey.EventTenantStatsKey(42, tn)
		if err != nil {
			t.Fatalf("EventTenantStatsKey: %v", err)
		}
		if !bytes.Equal(statsKey, tk.StatsKey()) {
			t.Fatalf("StatsKey mismatch: %x != %x", statsKey, tk.StatsKey())
		}
		if !eventkey.IsEventTenantStatsKey(statsKey) {
			t.Fatalf("IsEventTenantStatsKey(%x) = false, want true", statsKey)
		}
		if id, gotTn, err := eventkey.DecodeEventTenantStatsKey(statsKey); err != nil || id != 42 || gotTn != tn {
			t.Fatalf("DecodeEventTenantStatsKey = (%d, %v, %v)", id, gotTn, err)
		}
		if eventkey.IsEventTenantStatsKey(append(bytes.Clone(statsKey), 0)) {
			t.Fatal("IsEventTenantStatsKey accepted trailing byte")
		}

		bySeq, err := eventkey.EventBySeqKey(42, tn, 99)
		if err != nil {
			t.Fatalf("EventBySeqKey: %v", err)
		}
		if eventkey.IsEventTenantStatsKey(bySeq) {
			t.Fatal("IsEventTenantStatsKey accepted by_seq key")
		}
		if id, gotTn, seq, err := eventkey.DecodeEventBySeqKey(bySeq); err != nil || id != 42 || gotTn != tn || seq != 99 {
			t.Fatalf("DecodeEventBySeqKey = (%d, %v, %d, %v)", id, gotTn, seq, err)
		}
		if !tk.BySeqSpan().Contains(bySeq) || !tk.Span().Contains(bySeq) {
			t.Fatal("BySeqSpan or Span does not contain EventBySeqKey")
		}

		byEmit, err := eventkey.EventByEmittedAtKey(42, tn, -123, 77)
		if err != nil {
			t.Fatalf("EventByEmittedAtKey: %v", err)
		}
		if id, gotTn, at, seq, err := eventkey.DecodeEventByEmittedAtKey(byEmit); err != nil || id != 42 || gotTn != tn || at != -123 || seq != 77 {
			t.Fatalf("DecodeEventByEmittedAtKey = (%d, %v, %d, %d, %v)", id, gotTn, at, seq, err)
		}
		if !tk.ByEmittedAtSpan().Contains(byEmit) || !tk.Span().Contains(byEmit) {
			t.Fatal("ByEmittedAtSpan or Span does not contain EventByEmittedAtKey")
		}

		minPos, err := eventkey.EventShardMinPosKey(42, 12345, tn)
		if err != nil {
			t.Fatalf("EventShardMinPosKey: %v", err)
		}
		if id, pos, gotTn, err := eventkey.DecodeEventShardMinPosKey(minPos); err != nil || id != 42 || pos != 12345 || gotTn != tn {
			t.Fatalf("DecodeEventShardMinPosKey = (%d, %d, %v, %v)", id, pos, gotTn, err)
		}
		if !eventkey.EventShardMinPosSpan(42).Contains(minPos) {
			t.Fatal("EventShardMinPosSpan does not contain EventShardMinPosKey")
		}
		if _, _, _, err := eventkey.DecodeEventShardMinPosKey(append(bytes.Clone(minPos), 0)); err == nil {
			t.Fatal("DecodeEventShardMinPosKey accepted trailing byte")
		}

		part, err := eventkey.EncodeEventTenantPart(tn)
		if err != nil {
			t.Fatalf("EncodeEventTenantPart: %v", err)
		}
		if gotTn, err := eventkey.DecodeEventTenantPart(part); err != nil || gotTn != tn {
			t.Fatalf("DecodeEventTenantPart = (%v, %v), want (%v, nil)", gotTn, err, tn)
		}
		if _, err := eventkey.DecodeEventTenantPart(append(bytes.Clone(part), 0)); err == nil {
			t.Fatal("DecodeEventTenantPart accepted trailing byte")
		}
	}

	shardStats := eventkey.EventShardStatsKey(42)
	if id, err := eventkey.DecodeEventShardStatsKey(shardStats); err != nil || id != 42 {
		t.Fatalf("DecodeEventShardStatsKey = (%d, %v)", id, err)
	}
	if _, err := eventkey.DecodeEventShardStatsKey(append(bytes.Clone(shardStats), 0)); err == nil {
		t.Fatal("DecodeEventShardStatsKey accepted trailing byte")
	}

	age := eventkey.EventShardAgeKey(42, -5, 10)
	if id, at, seq, err := eventkey.DecodeEventShardAgeKey(age); err != nil || id != 42 || at != -5 || seq != 10 {
		t.Fatalf("DecodeEventShardAgeKey = (%d, %d, %d, %v)", id, at, seq, err)
	}
	if !eventkey.EventShardAgeSpan(42).Contains(age) {
		t.Fatal("EventShardAgeSpan does not contain EventShardAgeKey")
	}
	if _, _, _, err := eventkey.DecodeEventShardAgeKey(append(bytes.Clone(age), 0)); err == nil {
		t.Fatal("DecodeEventShardAgeKey accepted trailing byte")
	}
}

func TestEventKeyByteOrderMonotonicity(t *testing.T) {
	tn := keyspace.ForTenant(testTenantType, "alpha")
	var prev []byte
	for _, seq := range []ids.StreamSeq{0, 1, 2, 255, 256, 1<<32 - 1, 1 << 32, ^ids.StreamSeq(0)} {
		k, err := eventkey.EventBySeqKey(1, tn, seq)
		if err != nil {
			t.Fatalf("EventBySeqKey(%d): %v", seq, err)
		}
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("EventBySeq order violated at %d: %x >= %x", seq, prev, k)
		}
		prev = k
	}

	prev = nil
	for _, pair := range []struct {
		at  ids.EpochMicros
		seq ids.StreamSeq
	}{
		{-1 << 62, 1},
		{-100, 1},
		{-100, 2},
		{-1, 0},
		{0, 0},
		{0, 1},
		{100, 0},
		{1 << 62, 9},
	} {
		k, err := eventkey.EventByEmittedAtKey(1, tn, pair.at, pair.seq)
		if err != nil {
			t.Fatalf("EventByEmittedAtKey(%+v): %v", pair, err)
		}
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("EventByEmittedAt order violated at %+v: %x >= %x", pair, prev, k)
		}
		prev = k
	}

	prev = nil
	for _, pair := range []struct {
		at  ids.EpochMicros
		seq ids.StreamSeq
	}{
		{-100, 1},
		{-1, 5},
		{0, 0},
		{0, 1},
		{10, 0},
	} {
		k := eventkey.EventShardAgeKey(1, pair.at, pair.seq)
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("EventShardAge order violated at %+v: %x >= %x", pair, prev, k)
		}
		prev = k
	}

	// EventShardMinPos sorts primarily by minLivePos, then by canonical
	// encoded tenantPart (typeID, bucket, tenantID; NoTenant sorts last).
	tnA := keyspace.ForTenant(testTenantType, "a")
	tnB := keyspace.ForTenant(testTenantType, "b")
	partA, err := eventkey.EncodeEventTenantPart(tnA)
	if err != nil {
		t.Fatal(err)
	}
	partB, err := eventkey.EncodeEventTenantPart(tnB)
	if err != nil {
		t.Fatal(err)
	}
	loTn, hiTn := tnA, tnB
	if bytes.Compare(partB, partA) < 0 {
		loTn, hiTn = tnB, tnA
	}
	prev = nil
	for _, pair := range []struct {
		pos ids.StreamPos
		tn  keyspace.Tenant
	}{
		{0, loTn},
		{0, hiTn},
		{0, keyspace.NoTenant()},
		{1, loTn},
		{1, hiTn},
		{1, keyspace.NoTenant()},
		{1000, loTn},
	} {
		k, err := eventkey.EventShardMinPosKey(1, pair.pos, pair.tn)
		if err != nil {
			t.Fatalf("EventShardMinPosKey(%+v): %v", pair, err)
		}
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("EventShardMinPos order violated at %+v: %x >= %x", pair, prev, k)
		}
		prev = k
	}
}

func TestEventValueCodecs(t *testing.T) {
	ts := eventkey.EventTenantStats{
		Count: 5, Bytes: 1024, OldestEmittedAt: -10, OldestSeq: 3, MinLivePos: 42, MaxStampLead: 777,
	}
	encTS := eventkey.EncodeEventTenantStats(ts)
	if len(encTS) != eventkey.EventTenantStatsValueSize {
		t.Fatalf("len(tenantStats) = %d, want %d", len(encTS), eventkey.EventTenantStatsValueSize)
	}
	if got, err := eventkey.DecodeEventTenantStats(encTS); err != nil || got != ts {
		t.Fatalf("DecodeEventTenantStats = (%+v, %v), want %+v", got, err, ts)
	}
	if _, err := eventkey.DecodeEventTenantStats(encTS[:len(encTS)-1]); err == nil {
		t.Fatal("DecodeEventTenantStats accepted short value")
	}

	bs := eventkey.EventBySeqValue{Pos: 12, Size: 512, Stamp: 99, EmittedAt: -5}
	encBS := eventkey.EncodeEventBySeqValue(bs)
	if len(encBS) != eventkey.EventBySeqValueSize {
		t.Fatalf("len(bySeq) = %d, want %d", len(encBS), eventkey.EventBySeqValueSize)
	}
	if got, err := eventkey.DecodeEventBySeqValue(encBS); err != nil || got != bs {
		t.Fatalf("DecodeEventBySeqValue = (%+v, %v), want %+v", got, err, bs)
	}
	if _, err := eventkey.DecodeEventBySeqValue(append(bytes.Clone(encBS), 0)); err == nil {
		t.Fatal("DecodeEventBySeqValue accepted trailing byte")
	}

	be := eventkey.EventByEmittedAtValue{Pos: 12, Size: 512}
	encBE := eventkey.EncodeEventByEmittedAtValue(be)
	if len(encBE) != eventkey.EventByEmittedAtValueSize {
		t.Fatalf("len(byEmittedAt) = %d, want %d", len(encBE), eventkey.EventByEmittedAtValueSize)
	}
	if got, err := eventkey.DecodeEventByEmittedAtValue(encBE); err != nil || got != be {
		t.Fatalf("DecodeEventByEmittedAtValue = (%+v, %v), want %+v", got, err, be)
	}
	if _, err := eventkey.DecodeEventByEmittedAtValue(encBE[:len(encBE)-1]); err == nil {
		t.Fatal("DecodeEventByEmittedAtValue accepted short value")
	}

	ss := eventkey.EventShardStats{NextSeq: 100, Count: 50, Bytes: 4096}
	encSS := eventkey.EncodeEventShardStats(ss)
	if len(encSS) != eventkey.EventShardStatsValueSize {
		t.Fatalf("len(shardStats) = %d, want %d", len(encSS), eventkey.EventShardStatsValueSize)
	}
	if got, err := eventkey.DecodeEventShardStats(encSS); err != nil || got != ss {
		t.Fatalf("DecodeEventShardStats = (%+v, %v), want %+v", got, err, ss)
	}
	if _, err := eventkey.DecodeEventShardStats(encSS[:len(encSS)-1]); err == nil {
		t.Fatal("DecodeEventShardStats accepted short value")
	}
}

func TestEventDiffPendingAndNextEventDiffPending(t *testing.T) {
	key := eventkey.EventDiffPendingKey(42)
	if id, err := eventkey.DecodeEventDiffPendingKey(key); err != nil || id != 42 {
		t.Fatalf("DecodeEventDiffPendingKey = (%d, %v), want (42, nil)", id, err)
	}
	if _, err := eventkey.DecodeEventDiffPendingKey(append(bytes.Clone(key), 0)); err == nil {
		t.Fatal("DecodeEventDiffPendingKey accepted trailing byte")
	}
	if _, err := eventkey.DecodeEventDiffPendingKey(eventkey.EventShardStatsKey(42)); err == nil {
		t.Fatal("DecodeEventDiffPendingKey accepted shard stats key")
	}
	for _, want := range []eventkey.EventDiffPending{
		{},
		{Cursor: 0, NeedsPass: true},
		{Cursor: 65536, NeedsPass: false},
		{Cursor: 1<<63 + 7, NeedsPass: true},
	} {
		enc := eventkey.EncodeEventDiffPending(want)
		if len(enc) != eventkey.EventDiffPendingValueSize {
			t.Fatalf("len(EncodeEventDiffPending(%+v)) = %d, want %d", want, len(enc), eventkey.EventDiffPendingValueSize)
		}
		got, err := eventkey.DecodeEventDiffPending(enc)
		if err != nil || got != want {
			t.Fatalf("roundtrip(%+v) = (%+v, %v)", want, got, err)
		}
	}
	if _, err := eventkey.DecodeEventDiffPending(make([]byte, eventkey.EventDiffPendingValueSize-1)); err == nil {
		t.Fatal("DecodeEventDiffPending accepted short value")
	}
	bad := eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{Cursor: 5})
	bad[8] = 2
	if _, err := eventkey.DecodeEventDiffPending(bad); err == nil {
		t.Fatal("DecodeEventDiffPending accepted flag 2")
	}

	cases := []struct {
		name     string
		existing opt.Val[eventkey.EventDiffPending]
		want     eventkey.EventDiffPending
	}{
		{"absent", opt.None[eventkey.EventDiffPending](), eventkey.EventDiffPending{Cursor: 0, NeedsPass: false}},
		{"cursor zero false", opt.Some(eventkey.EventDiffPending{Cursor: 0, NeedsPass: false}), eventkey.EventDiffPending{Cursor: 0, NeedsPass: true}},
		{"cursor zero true", opt.Some(eventkey.EventDiffPending{Cursor: 0, NeedsPass: true}), eventkey.EventDiffPending{Cursor: 0, NeedsPass: true}},
		{"active pass", opt.Some(eventkey.EventDiffPending{Cursor: 70000, NeedsPass: false}), eventkey.EventDiffPending{Cursor: 70000, NeedsPass: true}},
		{"active pass already flagged", opt.Some(eventkey.EventDiffPending{Cursor: 70000, NeedsPass: true}), eventkey.EventDiffPending{Cursor: 70000, NeedsPass: true}},
	}
	for _, tc := range cases {
		if got := eventkey.NextEventDiffPending(tc.existing); got != tc.want {
			t.Errorf("%s: NextEventDiffPending = %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func TestEventTenantKeysZeroPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("zero EventTenantKeys.StatsKey did not panic")
		}
	}()
	var zero eventkey.EventTenantKeys
	_ = zero.StatsKey()
}
