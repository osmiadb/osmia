package consumercheck

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestCheckDiskFullZeroWindowsAndResumeAndLifeScoping(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// Zero windows must still flag spurious DISK_FULL on Control and Settle.
	t.Run("zero_windows_flags_spurious_disk_full", func(t *testing.T) {
		var f checkcore.Findings
		env := Env{
			Findings: &f,
			Consumes: []history.ConsumeRecord{
				{Kind: history.ConsumeControl, Life: 0, At: 2, Consumer: "c", Control: &history.ControlRecord{Action: "RESUME", Kind: "CONSUMER", Invoked: 1, Outcome: history.Fail, Reason: reasons.DiskFull.Reason()}},
				{Kind: history.ConsumeSettle, Life: 0, At: 3, Consumer: "c", Settle: &history.SettleRecord{Invoked: 2, Outcome: history.Fail, Reason: reasons.DiskFull.Reason()}},
			},
		}
		CheckDiskFull(env, nil)
		if vs := f.Violations(); len(vs) != 2 {
			t.Fatalf("zero-window CheckDiskFull violations = %v, want 2", vs)
		}
	})

	// RESUME returning OK inside DefinitelyFull is flagged; life-0 window must not affect life-1.
	t.Run("resume_ok_inside_definitely_full_and_life_scoped", func(t *testing.T) {
		windows := []history.DiskSpaceWindow{{
			Life:         0,
			SetMark:      opt.Some(history.DiskSpaceMark{At: 1, ServerTime: t0, SpaceGen: 1, StopBytes: 100, AvailBytes: 50}),
			AckMark:      opt.Some(history.DiskSpaceMark{At: 2, ServerTime: t0, SpaceGen: 2, StopBytes: 100, AvailBytes: 50}),
			ClearMark:    opt.Some(history.DiskSpaceMark{At: 8, ServerTime: t0, SpaceGen: 3, StopBytes: 100, AvailBytes: 200}),
			ClearAckMark: opt.Some(history.DiskSpaceMark{At: 9, ServerTime: t0, SpaceGen: 4, StopBytes: 100, AvailBytes: 200}),
		}}
		var f checkcore.Findings
		env := Env{
			Findings: &f,
			Consumes: []history.ConsumeRecord{
				// Life 0, strictly inside [2, 8): RESUME OK must be flagged.
				{Kind: history.ConsumeControl, Life: 0, At: 5, Consumer: "c", Control: &history.ControlRecord{Action: "RESUME", Kind: "CONSUMER", Invoked: 3, Outcome: history.OK}},
				// Life 0, at ClearAckMark boundary (startAt == 9): RESUME DISK_FULL must be flagged.
				{Kind: history.ConsumeControl, Life: 0, At: 10, Consumer: "c", Control: &history.ControlRecord{Action: "RESUME", Kind: "CONSUMER", Invoked: 9, Outcome: history.Fail, Reason: reasons.DiskFull.Reason()}},
				// Life 0, PAUSE rejected with DISK_FULL: must be flagged.
				{Kind: history.ConsumeControl, Life: 0, At: 5, Consumer: "c", Control: &history.ControlRecord{Action: "PAUSE", Kind: "CONSUMER", Invoked: 3, Outcome: history.Fail, Reason: reasons.DiskFull.Reason()}},
				// Life 1, same At range: RESUME OK is valid; RESUME DISK_FULL is spurious.
				{Kind: history.ConsumeControl, Life: 1, At: 5, Consumer: "c", Control: &history.ControlRecord{Action: "RESUME", Kind: "CONSUMER", Invoked: 3, Outcome: history.OK}},
				{Kind: history.ConsumeControl, Life: 1, At: 5, Consumer: "c", Control: &history.ControlRecord{Action: "RESUME", Kind: "CONSUMER", Invoked: 3, Outcome: history.Fail, Reason: reasons.DiskFull.Reason()}},
				// Life 0, valid RESUME DISK_FULL overlapping [SetMark, ClearAckMark).
				{Kind: history.ConsumeControl, Life: 0, At: 5, Consumer: "c", Control: &history.ControlRecord{Action: "RESUME", Kind: "CONSUMER", Invoked: 3, Outcome: history.Fail, Reason: reasons.DiskFull.Reason()}},
			},
		}
		CheckDiskFull(env, windows)
		if vs := f.Violations(); len(vs) != 4 {
			t.Fatalf("CheckDiskFull violations = %v, want 4", vs)
		}
	})
}
