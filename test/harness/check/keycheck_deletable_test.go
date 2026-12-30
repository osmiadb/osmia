package check

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestIdempotencyWallClockMovedAndRanAnewRules(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	shortTTL := time.Duration(workload.ShortTTLSeconds) * time.Second
	execOpKey := func(life, invoked, ended int, key string, ttl int64, o history.Outcome, replayed bool, reason string, steps ...history.Step) history.Op {
		op := history.Op{
			Worker:  0,
			Invoked: invoked,
			Ended:   ended,
			Outcome: o,
			Reason:  reason,
			Request: &history.Request{
				Life:   life,
				Tenant: opt.Some("t1"),
				Body:   history.ExecuteTxRequest{Key: opt.Some(key), TTLSeconds: opt.Some(ttl), Steps: steps},
			},
		}
		if o == history.OK {
			op.Response = &history.Response{Replayed: replayed}
		}
		return op
	}
	execOp := func(life, invoked, ended int, ttl int64, o history.Outcome, replayed bool, reason string, steps ...history.Step) history.Op {
		return execOpKey(life, invoked, ended, "k", ttl, o, replayed, reason, steps...)
	}
	reuseProbe := func(life, invoked, ended int, reason string) history.Op {
		return history.Op{
			Worker:  0,
			Invoked: invoked,
			Ended:   ended,
			Outcome: history.Fail,
			Reason:  reason,
			Request: &history.Request{
				Life:   life,
				Tenant: opt.Some("t1"),
				Body: history.ExecuteTxRequest{
					Key:        opt.Some("k"),
					Probe:      opt.Some(history.KeyReuseExecuteTxProbe()),
					TTLSeconds: opt.Some(int64(workload.LongTTLSeconds)),
					Steps:      []history.Step{workload.MarkerStepIn("t1", 3)},
				},
			},
		}
	}
	checkWith := func(t *testing.T, ops []history.Op, times map[logentry.LSN]time.Time, moved opt.Val[int], backLives map[int]bool) *TxChecker {
		t.Helper()
		var lsns []logentry.LSN
		for l := range times {
			lsns = append(lsns, l)
		}
		if len(lsns) == 2 && lsns[0] > lsns[1] {
			lsns[0], lsns[1] = lsns[1], lsns[0]
		}
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, nil, lsns, times, nil)
		c.wallClockMovedFromLife = moved
		c.wallClockBackLives = backLives
		if err := c.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		c.idem.RecordMarkerCommit(c.ops, 10, 0)
		c.idem.RecordMarkerCommit(c.ops, 11, 1)
		idempotency.CheckKeys(c.historyIndex(), c.idem.Index(), c.purgeIndex(), &c.findings, c.historyIndex().Done())
		return c
	}

	t.Run("normal_life_rejects_replay_after_expiry", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			execOp(0, 4, 5, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		// Op 2 starts after LSN 11 whose LeaderTime is past expiry of LSN 10.
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(shortTTL + time.Second)}
		c := checkWith(t, ops, times, opt.None[int](), nil)
		if len(c.Violations()) == 0 {
			t.Fatal("expected TX-6 violation for replay after expiry in normal life")
		}
	})

	t.Run("wall_clock_moved_allows_replay_after_expiry", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			execOp(0, 4, 5, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(shortTTL + time.Second)}
		c := checkWith(t, ops, times, opt.Some(0), nil)
		if len(c.Violations()) != 0 {
			t.Fatalf("violations = %v, want none when wallClockMovedFromLife covers life 0", c.Violations())
		}
	})

	t.Run("replay_after_ran_anew_in_same_life_fails", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			// Reuse probe fails with CHECK_VIOLATION after LSN 11: proves key k's record from LSN 10 expired.
			reuseProbe(0, 4, 5, reasons.CheckViolation.Reason()),
			// Later request gets LSN 10's old response replayed -> must fail TX-6 even with forward-only wallClockMoved.
			execOp(0, 6, 7, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(shortTTL + time.Second)}
		c := checkWith(t, ops, times, opt.Some(0), nil)
		if len(c.Violations()) == 0 {
			t.Fatal("expected TX-6 violation for replay after an earlier request with the key ran anew")
		}
	})

	t.Run("failed_ran_anew_without_backward_step_normal_life_fails", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			reuseProbe(0, 4, 5, reasons.CheckViolation.Reason()),
			execOp(0, 6, 7, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(shortTTL + time.Second)}
		c := checkWith(t, ops, times, opt.None[int](), nil)
		if len(c.Violations()) == 0 {
			t.Fatal("expected TX-6 violation in normal life after failed ranAnew")
		}
	})

	t.Run("failed_ran_anew_then_backward_w_step_allows_replay", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			reuseProbe(0, 4, 5, reasons.CheckViolation.Reason()),
			execOp(0, 6, 7, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(shortTTL + time.Second)}
		c := checkWith(t, ops, times, opt.Some(0), map[int]bool{0: true})
		if len(c.Violations()) != 0 {
			t.Fatalf("violations = %v, want none when W stepped backward after non-committing ranAnew", c.Violations())
		}
	})

	t.Run("committed_ran_anew_then_backward_w_step_still_rejects_old_replay", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			// New request commits on key k at LSN 12, overwriting LSN 10.
			execOp(0, 4, 5, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 3)),
			execOpKey(0, 6, 7, "k3", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 4)),
			// Later request starts after LSN 12 (Wait: ops[4] sees lower=13 >= nextLSN=12),
			// and replays LSN 10's epoch despite backward W step -> must fail TX-6.
			execOp(0, 8, 9, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		times := map[logentry.LSN]time.Time{
			10: base,
			11: base.Add(shortTTL + time.Second),
			12: base.Add(shortTTL + 2*time.Second),
			13: base.Add(shortTTL + 3*time.Second),
		}
		lsns := []logentry.LSN{10, 11, 12, 13}
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, nil, lsns, times, nil)
		c.wallClockMovedFromLife = opt.Some(0)
		c.wallClockBackLives = map[int]bool{0: true}
		if err := c.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		c.idem.RecordMarkerCommit(c.ops, 10, 0)
		c.idem.RecordMarkerCommit(c.ops, 11, 1)
		c.idem.RecordMarkerCommit(c.ops, 12, 2)
		c.idem.RecordMarkerCommit(c.ops, 13, 3)
		idempotency.CheckKeys(c.historyIndex(), c.idem.Index(), c.purgeIndex(), &c.findings, c.historyIndex().Done())
		if len(c.Violations()) == 0 {
			t.Fatal("expected TX-6 violation when replaying overwritten epoch even after backward W step")
		}
	})

	t.Run("pre_key_error_does_not_mark_expired", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			reuseProbe(0, 4, 5, reasons.TxConflict.Reason()),
			execOp(0, 6, 7, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(shortTTL + time.Second)}
		c := checkWith(t, ops, times, opt.Some(0), nil)
		if len(c.Violations()) != 0 {
			t.Fatalf("TX_CONFLICT falsely triggered ranAnew: %v", c.Violations())
		}
	})

	t.Run("non_committing_ran_anew_does_not_cross_lives", func(t *testing.T) {
		ops := []history.Op{
			execOp(0, 0, 1, workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 1)),
			execOpKey(0, 2, 3, "k2", workload.ShortTTLSeconds, history.OK, false, "", workload.MarkerStepIn("t1", 2)),
			reuseProbe(0, 4, 5, reasons.CheckViolation.Reason()),
			execOp(1, 6, 7, workload.ShortTTLSeconds, history.OK, true, "", workload.MarkerStepIn("t1", 1)),
		}
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(shortTTL + time.Second)}
		c := checkWith(t, ops, times, opt.Some(0), nil)
		if len(c.Violations()) != 0 {
			t.Fatalf("non-committing ranAnew in life 0 falsely rejected replay in life 1: %v", c.Violations())
		}
	})
}
