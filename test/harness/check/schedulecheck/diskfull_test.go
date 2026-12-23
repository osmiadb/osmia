package schedulecheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestCheckFiringAndStatsAcceptBlockedDiskFullAndRejectRepeat(t *testing.T) {
	sc := NewChecker()
	t1 := &scheduleTrack{
		id:                10,
		name:              "s",
		manualWhilePaused: map[[16]byte]bool{},
		states: []streamkey.ScheduleState{
			{BlockedReason: streamkey.BlockedDiskFull},
		},
	}
	sc.tracks[10] = t1
	sc.byName["s"] = []*scheduleTrack{t1}

	var f checkcore.Findings
	env := Env{
		History:   &checkcore.HistoryIndex{Ops: []history.Op{{ID: 0}}},
		Findings:  &f,
		Streams:   &fakeStreamView{},
		Consumers: &fakeConsumerView{},
	}
	blocked := "DISK_FULL"
	row := []history.Value{
		{String: &t1.name},
		{String: ptrStr("ACTIVE")},
		{Null: true},
		{String: ptrStr("2026-06-01T00:00:00Z")},
		{String: &blocked},
		{Null: true},
		{Uint64: new(uint64(0))},
	}
	sc.checkStatsRow(env, env.History.Ops[0], row, nil)
	if vs := f.Violations(); len(vs) != 0 {
		t.Fatalf("valid DISK_FULL stats row produced violations: %v", vs)
	}

	// Repeat write of BlockedDiskFull must flag CR-3.
	put := streamkey.ScheduleState{BlockedReason: streamkey.BlockedDiskFull}
	sc.checkFiring(env, logentry.LSN(1), -1, ids.EpochMicros(1), t1, nil, &put, nil, opt.None[ids.EpochMicros](), opt.None[ids.EpochMicros]())
	if sc.scenes[SceneScheduleBlockedDiskFull] != 1 {
		t.Fatalf("SceneScheduleBlockedDiskFull = %d, want 1", sc.scenes[SceneScheduleBlockedDiskFull])
	}
	sc.checkFiring(env, logentry.LSN(2), -1, ids.EpochMicros(2), t1, nil, &put, nil, opt.None[ids.EpochMicros](), opt.None[ids.EpochMicros]())
	if len(f.Violations()) == 0 {
		t.Fatal("expected CR-3 violation for repeat BlockedDiskFull write")
	}
}

func ptrStr(s string) *string { return &s }
