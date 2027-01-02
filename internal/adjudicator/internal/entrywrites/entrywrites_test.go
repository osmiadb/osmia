package entrywrites

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func TestDeriveTracksAlwaysTrackedAndSkipsUntrackedKinds(t *testing.T) {
	// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
	tracked := keys.NewTable(keys.Cases[bool]{
		TableRow:          true,
		IndexEntry:        true,
		UniqueEntry:       true,
		AutoIncrement:     false,
		IdempotencyKey:    false,
		Job:               false,
		StatementStats:    false,
		Descriptor:        true,
		Name:              true,
		IdCounter:         false,
		ConsumerState:     true,
		Role:              false,
		Grant:             false,
		Token:             false,
		Issuer:            false,
		TokenHash:         false,
		ClusterState:      false,
		StreamEnd:         false,
		ColumnarPart:      false,
		ColumnarWatermark: false,
		ShardMap:          false,
		RowIdCounter:      false,
		RowIdMap:          true,
		ColumnarMark:      false,
		StreamEvent:       true,
		StreamMeta:        false,
		ScheduleState:     false,
		TenantFence:       false,
		OutboxMeta:        false,
		OutboxPayload:     false,
		InboxDedup:        false,
		RetiredDedup:      false,
		ControlState:      false,
		DatabaseId:        false,
		TenantStats:       false,
		JobProgress:       false,
		TenantJob:         false,
		TableJobLease:     false,
		ActiveDmlJob:      false,
		JobData:           false,
		RowCell:           true,
		StampSigningKey:   false,
		EventEntry:        true,
		EventMeta:         false,
	})
	for _, k := range keys.Kinds() {
		if k == keys.StreamEvent || k == keys.ConsumerState || k == keys.EventEntry {
			continue
		}
		key := append(k.Tag(), "payload"...)
		putWrites := Derive([]logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("v")}})
		delWrites := Derive([]logentry.Mutation{logentry.TableDelete{Key: key}})
		rngWrites := Derive([]logentry.Mutation{logentry.TableDeleteRange{Lower: k.Tag(), Upper: k.End()}})
		if tracked.Get(k) {
			if len(putWrites) != 1 || len(delWrites) != 1 || len(rngWrites) != 1 {
				t.Errorf("kind %s: got put=%d del=%d rng=%d, want 1, 1, 1", k.Name(), len(putWrites), len(delWrites), len(rngWrites))
			}
			continue
		}
		if len(putWrites) != 0 || len(delWrites) != 0 || len(rngWrites) != 0 {
			t.Errorf("untracked kind %s: got put=%d del=%d rng=%d, want 0, 0, 0", k.Name(), len(putWrites), len(delWrites), len(rngWrites))
		}
	}
}

func TestDeriveSubkeyFiltersAndStreamNoOps(t *testing.T) {
	const sid = ids.ObjectID(7)
	const cid = ids.ObjectID(11)
	tn := keyspace.NoTenant()

	statsKey, err := streamkey.StreamTenantStatsKey(sid, tn)
	if err != nil {
		t.Fatal(err)
	}
	bySeqKey, err := streamkey.StreamBySeqKey(sid, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	byVisKey, err := streamkey.StreamByVisibleAtKey(sid, tn, 100, 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	schedKey, err := streamkey.StreamSchedByIDKey(sid, tn, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	if got := Derive([]logentry.Mutation{logentry.TablePut{Key: statsKey, Value: []byte("s")}}); len(got) != 0 {
		t.Fatalf("StreamTenantStatsKey tracked %d writes, want 0", len(got))
	}
	for name, k := range map[string][]byte{"bySeq": bySeqKey, "byVis": byVisKey, "sched": schedKey} {
		if got := Derive([]logentry.Mutation{logentry.TablePut{Key: k}}); len(got) != 1 {
			t.Errorf("stream_event %s tracked %d writes, want 1", name, len(got))
		}
	}

	evStatsKey, err := eventkey.EventTenantStatsKey(sid, tn)
	if err != nil {
		t.Fatal(err)
	}
	evBySeqKey, err := eventkey.EventBySeqKey(sid, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	evByEmitKey, err := eventkey.EventByEmittedAtKey(sid, tn, 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	evMetaKey := eventkey.EventShardStatsKey(sid)
	if got := Derive([]logentry.Mutation{logentry.TablePut{Key: evStatsKey, Value: []byte("s")}}); len(got) != 0 {
		t.Fatalf("EventTenantStatsKey tracked %d writes, want 0", len(got))
	}
	if got := Derive([]logentry.Mutation{logentry.TablePut{Key: evMetaKey, Value: []byte("m")}}); len(got) != 0 {
		t.Fatalf("EventShardStatsKey tracked %d writes, want 0", len(got))
	}
	for name, k := range map[string][]byte{"bySeq": evBySeqKey, "byEmit": evByEmitKey} {
		if got := Derive([]logentry.Mutation{logentry.TablePut{Key: k}}); len(got) != 1 {
			t.Errorf("event_entry %s tracked %d writes, want 1", name, len(got))
		}
	}

	dlqKey, err := consumerkey.ConsumerDLQKey(cid, tn, 100, [16]byte{2})
	if err != nil {
		t.Fatal(err)
	}
	dlqByIDKey, err := consumerkey.ConsumerDLQByIDKey(cid, tn, [16]byte{2})
	if err != nil {
		t.Fatal(err)
	}
	dlqByOrdKey, err := consumerkey.ConsumerDLQByOrdKey(cid, tn, "ord", 100, [16]byte{2})
	if err != nil {
		t.Fatal(err)
	}
	dlqPosKey, err := consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, 5)
	if err != nil {
		t.Fatal(err)
	}
	pendingKey, err := consumerkey.ConsumerPendingKey(cid, tn, consumerkey.BandInStream, consumerkey.ConsumerQueuePos{QueuedAt: 10, EnqueueSeq: 1}, [16]byte{3})
	if err != nil {
		t.Fatal(err)
	}
	shardMeta := consumerkey.ConsumerShardMetaKey(cid)
	for name, k := range map[string][]byte{"dlq": dlqKey, "dlqByID": dlqByIDKey, "dlqByOrd": dlqByOrdKey} {
		if got := Derive([]logentry.Mutation{logentry.TablePut{Key: k}}); len(got) != 1 {
			t.Errorf("consumer_state %s tracked %d writes, want 1", name, len(got))
		}
	}
	for name, k := range map[string][]byte{"dlqPos": dlqPosKey, "pending": pendingKey, "shardMeta": shardMeta} {
		if got := Derive([]logentry.Mutation{logentry.TablePut{Key: k}}); len(got) != 0 {
			t.Errorf("consumer_state %s tracked %d writes, want 0", name, len(got))
		}
	}

	if got := Derive([]logentry.Mutation{
		logentry.StreamAppend{Stream: sid, Position: 1, Events: [][]byte{[]byte("e")}},
		logentry.StreamDelete{Stream: sid, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}},
	}); len(got) != 0 {
		t.Fatalf("StreamAppend/StreamDelete tracked %d writes, want 0", len(got))
	}
}

func TestDeriveRangeEdgeCasesAndUnprefixedKeys(t *testing.T) {
	// Mixed range overlapping untracked (0x06, 0x07) and tracked (0x08) is kept and cloned.
	lo := []byte{0x06, 0x01}
	hi := []byte{0x09, 0x00}
	got := Derive([]logentry.Mutation{logentry.TableDeleteRange{Lower: lo, Upper: hi}})
	if len(got) != 1 || !bytes.Equal(got[0].Lower, lo) || !bytes.Equal(got[0].Upper, hi) {
		t.Fatalf("mixed range = %+v, want [{%x %x}]", got, lo, hi)
	}
	lo[0], hi[0] = 0xff, 0xff
	if got[0].Lower[0] != 0x06 || got[0].Upper[0] != 0x09 {
		t.Fatalf("range bounds were not cloned: %+v", got[0])
	}

	// Pure untracked multi-kind range (Job 0x06 + StatementStats 0x07) is skipped.
	if skipped := Derive([]logentry.Mutation{
		logentry.TableDeleteRange{Lower: keys.Job.Tag(), Upper: keys.Descriptor.Tag()},
	}); len(skipped) != 0 {
		t.Fatalf("pure untracked range [0x06, 0x08) tracked %+v, want empty", skipped)
	}

	// Pure untracked range over TenantStats and JobProgress is skipped.
	if skipped := Derive([]logentry.Mutation{
		logentry.TableDeleteRange{Lower: keys.TenantStats.Tag(), Upper: []byte{0x28}},
	}); len(skipped) != 0 {
		t.Fatalf("pure untracked range [0x25, 0x28) tracked %+v, want empty", skipped)
	}

	// Empty range is skipped even on a tracked kind.
	if empty := Derive([]logentry.Mutation{
		logentry.TableDeleteRange{Lower: keys.TableRow.Tag(), Upper: keys.TableRow.Tag()},
	}); len(empty) != 0 {
		t.Fatalf("empty range tracked %+v, want empty", empty)
	}

	// Unprefixed raw keys in synthetic tests default to tracked.
	raw := []byte("synthetic-raw-key")
	if rawWrites := Derive([]logentry.Mutation{
		logentry.TablePut{Key: raw, Value: []byte("v")},
		logentry.TableDeleteRange{Lower: []byte("raw-a"), Upper: []byte("raw-z")},
	}); len(rawWrites) != 2 {
		t.Fatalf("unprefixed raw mutations tracked %d writes, want 2", len(rawWrites))
	}

	// Malformed short stream_event / consumer_state keys conservatively track.
	if short := Derive([]logentry.Mutation{
		logentry.TablePut{Key: keys.StreamEvent.Tag()},
		logentry.TablePut{Key: keys.ConsumerState.Tag()},
	}); len(short) != 2 {
		t.Fatalf("truncated subkey mutations tracked %d writes, want 2", len(short))
	}

	if got := Derive(nil); got != nil {
		t.Fatalf("Derive(nil) = %+v, want nil", got)
	}
}

func TestDeriveRetainsStreamAndConsumerDeleteRanges(t *testing.T) {
	const sid = ids.ObjectID(7)
	const cid = ids.ObjectID(11)
	tn := keyspace.ForTenant(1, "acme")

	streamTenant, err := streamkey.StreamEventSpan(sid, tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	consumerTenant, err := consumerkey.ConsumerTenantStateSpan(cid, tn)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		span keyspace.Span
	}{
		{"stream_group", streamkey.StreamEventGroupSpan(sid)},
		{"stream_tenant", streamTenant},
		{"consumer_group", consumerkey.ConsumerStateGroupSpan(cid)},
		{"consumer_tenant", consumerTenant},
	}
	for _, tc := range cases {
		got := Derive([]logentry.Mutation{logentry.TableDeleteRange{Lower: tc.span.Start, Upper: tc.span.End}})
		if len(got) != 1 || !bytes.Equal(got[0].Lower, tc.span.Start) || !bytes.Equal(got[0].Upper, tc.span.End) {
			t.Errorf("%s DeleteRange = %+v, want [{%x %x}]", tc.name, got, tc.span.Start, tc.span.End)
		}
	}
}
