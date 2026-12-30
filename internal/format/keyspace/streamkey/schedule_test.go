package streamkey_test

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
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
			HasResetBase: true, ResetBaseMicros: 1_700_000_000_000_123, ReplacedAnchorMicros: 1_700_000_000_000_456,
			HasReplacedResume: true, ReplacedResumeMicros: 1_700_000_000_000_789,
		},
		{
			SkippedMissedCount: 1, LastSkipReason: streamkey.SkipMissed, BlockedReason: streamkey.BlockedBufferFull,
			HasResetBase: true, ResetBaseMicros: 42, ReplacedAnchorMicros: 99,
		},
	}
}

func TestScheduleStateRoundTrips(t *testing.T) {
	for _, s := range scheduleStateSeeds() {
		v := streamkey.EncodeScheduleState(s)
		if len(v) != 78 {
			t.Fatalf("EncodeScheduleState(%+v) has %d bytes, want 78", s, len(v))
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
	want = append(want, 1)
	want = binary.BigEndian.AppendUint64(want, 1_700_000_000_000_123)
	want = binary.BigEndian.AppendUint64(want, 1_700_000_000_000_456)
	want = append(want, 1)
	want = binary.BigEndian.AppendUint64(want, 1_700_000_000_000_789)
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
		"a short value":                          valid[:77],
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
		"a flag of the reset baseline of 2":      edit(valid, 52, 2),
		"a reset baseline with no flag":          edit(empty, 60, 1),
		"a replaced anchor with no reset flag":   edit(empty, 68, 1),
		"a replaced resume flag with no reset":   edit(empty, 69, 1),
		"a flag of the replaced resume of 2":     edit(valid, 69, 2),
		"a replaced resume time with no flag":    edit(edit(valid, 69, 0), 77, 1),
	}
	for name, v := range tests {
		if s, err := streamkey.DecodeScheduleState(v); err == nil {
			t.Errorf("%s: DecodeScheduleState(%x) = %+v, want an error", name, v, s)
		}
	}
}

func TestScheduleBaseStrictAndResetMatching(t *testing.T) {
	rule, err := cron.Parse("0 9 * * *", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	at0900 := ids.EpochMicros(1_700_038_800_000_000) // 2023-11-15T09:00:00Z
	at085950 := at0900 - 10_000_000
	at0840 := at0900 - 20*60_000_000
	day20 := at0900 + 20*24*3600_000_000

	// Strict inequality: stepping back 10s after 09:00 keeps base at 09:00.
	st := streamkey.ScheduleState{HasLastScheduled: true, LastScheduledMicros: at0900}
	if base, reset := streamkey.ScheduleBase(rule, at0840, opt.None[ids.EpochMicros](), st, at085950); reset || base != at0900 {
		t.Fatalf("ScheduleBase(-10s) = (%d, %t), want (%d, false)", base, reset, at0900)
	}
	// Stepping back over a planned time resets base to now.
	stFuture := streamkey.ScheduleState{HasLastScheduled: true, LastScheduledMicros: day20}
	if base, reset := streamkey.ScheduleBase(rule, at0840, opt.None[ids.EpochMicros](), stFuture, at0840); !reset || base != at0840 {
		t.Fatalf("ScheduleBase(future) = (%d, %t), want (%d, true)", base, reset, at0840)
	}
	// Stored reset suppresses anchor, resume, and LastScheduledMicros
	// independently: changing anchor or resume incorporates only the changed
	// component and never resurrects LastScheduledMicros or the other
	// unchanged component.
	stFuture.SetReset(at0840, day20, opt.Some(day20+1))
	if base, reset := streamkey.ScheduleBase(rule, day20, opt.Some(day20+1), stFuture, at0840); reset || base != at0840 {
		t.Fatalf("matching reset = (%d, %t), want (%d, false)", base, reset, at0840)
	}
	if base, reset := streamkey.ScheduleBase(rule, at085950, opt.Some(day20+1), stFuture, at085950); reset || base != at085950 {
		t.Fatalf("new anchor with old resume = (%d, %t), want (%d, false)", base, reset, at085950)
	}
	if base, reset := streamkey.ScheduleBase(rule, day20, opt.Some(at085950), stFuture, at085950); reset || base != at085950 {
		t.Fatalf("new resume with old anchor = (%d, %t), want (%d, false)", base, reset, at085950)
	}
	if base := streamkey.StoredScheduleBase(at085950, opt.Some(at085950+1), stFuture); base != at085950+1 {
		t.Fatalf("both changed with future LastScheduled = %d, want %d", base, at085950+1)
	}
	// ReconcileReset keeps reset active while any raw component exceeds base
	// and updates replaced fields for changed components at or below base.
	stKeep := stFuture
	stKeep.ReconcileReset(at085950, opt.Some(day20+1), at0900)
	if !stKeep.HasResetBase || stKeep.ReplacedAnchorMicros != at085950 || !stKeep.HasReplacedResume || stKeep.ReplacedResumeMicros != day20+1 {
		t.Fatalf("ReconcileReset(keep) = %+v, want reset kept with updated anchor %d and old resume %d", stKeep, at085950, day20+1)
	}
	// ReconcileReset does not drop ResetBaseMicros when raw base is below it.
	stFloor := streamkey.ScheduleState{}
	stFloor.SetReset(at085950, day20, opt.Some(day20+1))
	stFloor.ReconcileReset(at0840, opt.Some(at0840), at085950)
	if !stFloor.HasResetBase {
		t.Fatalf("ReconcileReset dropped ResetBaseMicros floor: %+v", stFloor)
	}
	// ReconcileReset clears reset once all raw components are at or below base
	// and at least one reaches base.
	stClear := streamkey.ScheduleState{HasLastScheduled: true, LastScheduledMicros: at0900}
	stClear.SetReset(at0840, day20, opt.Some(day20+1))
	stClear.ReconcileReset(at085950, opt.Some(at085950), at0900)
	if stClear.HasResetBase {
		t.Fatalf("ReconcileReset did not clear superseded reset: %+v", stClear)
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
