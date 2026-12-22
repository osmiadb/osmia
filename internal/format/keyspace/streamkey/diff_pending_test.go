package streamkey_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestDiffPendingKeyAndValueCodec(t *testing.T) {
	key := streamkey.StreamDiffPendingKey(ids.ObjectID(42))
	gotID, err := streamkey.DecodeStreamDiffPendingKey(key)
	if err != nil || gotID != 42 {
		t.Fatalf("DecodeStreamDiffPendingKey = (%d, %v), want (42, nil)", gotID, err)
	}
	if _, err := streamkey.DecodeStreamDiffPendingKey(append(bytes.Clone(key), 0)); err == nil {
		t.Fatal("DecodeStreamDiffPendingKey accepted trailing byte")
	}
	if _, err := streamkey.DecodeStreamDiffPendingKey(streamkey.StreamShardStatsKey(42)); err == nil {
		t.Fatal("DecodeStreamDiffPendingKey accepted shard stats key")
	}

	for _, want := range []streamkey.DiffPending{
		{},
		{Cursor: 0, NeedsPass: true},
		{Cursor: 65536, NeedsPass: false},
		{Cursor: 1<<63 + 7, NeedsPass: true},
	} {
		enc := streamkey.EncodeDiffPending(want)
		if len(enc) != streamkey.StreamDiffPendingValueSize {
			t.Fatalf("len(EncodeDiffPending(%+v)) = %d, want %d", want, len(enc), streamkey.StreamDiffPendingValueSize)
		}
		got, err := streamkey.DecodeDiffPending(enc)
		if err != nil || got != want {
			t.Fatalf("roundtrip(%+v) = (%+v, %v)", want, got, err)
		}
	}
	if _, err := streamkey.DecodeDiffPending(make([]byte, streamkey.StreamDiffPendingValueSize-1)); err == nil {
		t.Fatal("DecodeDiffPending accepted short value")
	}
	badFlag := streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 5})
	badFlag[8] = 2
	if _, err := streamkey.DecodeDiffPending(badFlag); err == nil {
		t.Fatal("DecodeDiffPending accepted invalid needs_pass flag 2")
	}
}

func TestNextDiffPendingPreservesCursorAndPreventsStarvation(t *testing.T) {
	cases := []struct {
		name     string
		existing opt.Val[streamkey.DiffPending]
		want     streamkey.DiffPending
	}{
		{"absent", opt.None[streamkey.DiffPending](), streamkey.DiffPending{}},
		{"cursor zero false", opt.Some(streamkey.DiffPending{Cursor: 0, NeedsPass: false}), streamkey.DiffPending{Cursor: 0, NeedsPass: false}},
		{"cursor zero true", opt.Some(streamkey.DiffPending{Cursor: 0, NeedsPass: true}), streamkey.DiffPending{Cursor: 0, NeedsPass: true}},
		{"active pass", opt.Some(streamkey.DiffPending{Cursor: 70000, NeedsPass: false}), streamkey.DiffPending{Cursor: 70000, NeedsPass: true}},
		{"active pass already flagged", opt.Some(streamkey.DiffPending{Cursor: 70000, NeedsPass: true}), streamkey.DiffPending{Cursor: 70000, NeedsPass: true}},
	}
	for _, tc := range cases {
		if got := streamkey.NextDiffPending(tc.existing); got != tc.want {
			t.Errorf("%s: NextDiffPending = %+v, want %+v", tc.name, got, tc.want)
		}
	}
}
