package streamkey_test

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func scheduleStateSeeds() []streamkey.ScheduleState {
	return []streamkey.ScheduleState{
		{},
		{HasLastScheduled: true, LastScheduledMicros: math.MinInt64},
		{
			HasLastScheduled: true, LastScheduledMicros: 1_700_000_000_000_000,
			SkippedMissedCount: 3, SkippedStillRunningCount: 2, LastSkipReason: streamkey.SkipStillRunning,
			BlockedReason:   streamkey.BlockedDiskFull,
			HasLastAutoTick: true, LastAutoTickID: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, LastAutoTickSeq: math.MaxUint64,
		},
		{SkippedMissedCount: 1, LastSkipReason: streamkey.SkipMissed, BlockedReason: streamkey.BlockedBufferFull},
	}
}

func TestScheduleStateRoundTrips(t *testing.T) {
	for _, s := range scheduleStateSeeds() {
		v := streamkey.EncodeScheduleState(s)
		if len(v) != 52 {
			t.Fatalf("EncodeScheduleState(%+v) has %d bytes, want 52", s, len(v))
		}
		got, err := streamkey.DecodeScheduleState(v)
		if err != nil || got != s {
			t.Fatalf("DecodeScheduleState(EncodeScheduleState(%+v)) = %+v, %v", s, got, err)
		}
	}
}

func TestScheduleStateHasItsLayout(t *testing.T) {
	v := streamkey.EncodeScheduleState(scheduleStateSeeds()[2])
	want := []byte{1}
	want = binary.BigEndian.AppendUint64(want, 1_700_000_000_000_000)
	want = binary.BigEndian.AppendUint64(want, 3)
	want = binary.BigEndian.AppendUint64(want, 2)
	want = append(want, 2, 2, 1)
	want = append(want, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)
	want = binary.BigEndian.AppendUint64(want, math.MaxUint64)
	if !bytes.Equal(v, want) {
		t.Fatalf("EncodeScheduleState = %x, want %x", v, want)
	}
}

func TestDecodeScheduleStateRefusesAValueWithTwoMeanings(t *testing.T) {
	valid := streamkey.EncodeScheduleState(scheduleStateSeeds()[2])
	empty := streamkey.EncodeScheduleState(streamkey.ScheduleState{})
	edit := func(base []byte, at int, b ...byte) []byte {
		v := bytes.Clone(base)
		copy(v[at:], b)
		return v
	}
	tests := map[string][]byte{
		"a short value":                          valid[:51],
		"a long value":                           append(bytes.Clone(valid), 0),
		"a flag of the last scheduled time of 2": edit(valid, 0, 2),
		"a last scheduled time with no flag":     edit(empty, 8, 1),
		"an unknown reason of a skip":            edit(valid, 25, 3),
		"a reason of a skip with no count":       edit(empty, 25, 1),
		"a count with no reason of a skip":       edit(empty, 16, 1),
		"a reason of a skip with no count of it": edit(empty, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 2),
		"an unknown reason of a wait":            edit(valid, 26, 3),
		"a flag of the last tick of 2":           edit(valid, 27, 2),
		"a last tick with the seq 0":             edit(valid, 44, 0, 0, 0, 0, 0, 0, 0, 0),
		"an event ID with no last tick":          edit(empty, 28, 1),
		"a seq with no last tick":                edit(empty, 51, 1),
	}
	for name, v := range tests {
		if s, err := streamkey.DecodeScheduleState(v); err == nil {
			t.Errorf("%s: DecodeScheduleState(%x) = %+v, want an error", name, v, s)
		}
	}
}

func TestScheduleStateKey(t *testing.T) {
	k := streamkey.ScheduleStateKey(42)
	if !bytes.HasPrefix(k, keys.ScheduleState.Tag()) || !bytes.Equal(keys.ScheduleState.Tag(), []byte{0x1d}) {
		t.Fatalf("ScheduleStateKey(42) = %x, want the tag 1d", k)
	}
	if id, err := streamkey.DecodeScheduleStateKey(k); err != nil || id != 42 {
		t.Fatalf("DecodeScheduleStateKey(%x) = %d, %v, want 42", k, id, err)
	}
}
