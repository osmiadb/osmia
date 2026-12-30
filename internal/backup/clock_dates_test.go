package backup

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func forceGC(t *testing.T, l life) {
	t.Helper()
	l.nextGC = clock.Mono{}
	l.gc = &gcPass{}
	for l.gc != nil {
		if err := l.stepGC(t.Context(), l.now()); err != nil {
			t.Fatalf("stepGC: %v", err)
		}
		l.pass(t)
	}
}

func restoreWithResult(t *testing.T, store objstore.Reader, at time.Time) (map[string]string, RestoreResult, error) {
	t.Helper()
	fs := vfs.NewMem()
	res, err := Restore(t.Context(), RestoreOptions{FS: fs, Store: store, DataDir: "/out", ToTime: opt.Some(at)})
	if err != nil {
		return nil, res, err
	}
	return readRestored(t, fs), res, nil
}

// appendEntryWithDate appends a WAL entry whose stamp is strictly above
// lastCut and whose wall-clock date is date.
func (h *fakeHost) appendEntryWithDate(shard ids.ShardID, stamp, date time.Time, k, v string) logentry.LSN {
	h.mu.Lock()
	defer h.mu.Unlock()
	lsn := logentry.LSN(len(h.entries[shard]) + 1)
	if len(h.entries[shard]) > 0 {
		lsn = h.entries[shard][len(h.entries[shard])-1].lsn + 1
	}
	s := ids.StampOf(stamp.UTC())
	d := ids.EpochMicrosOf(date.UTC())
	var optDate opt.Val[ids.EpochMicros]
	if d != s.EpochMicros() {
		optDate = opt.Some(d)
	}
	raw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:           lsn,
		LeaderTime:    s,
		Date:          optDate,
		ShardMapEpoch: h.epoch,
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: []byte(k), Value: []byte(v)}},
	})
	if err != nil {
		panic(err)
	}
	h.entries[shard] = append(h.entries[shard], walEntry{lsn: lsn, data: raw})
	h.unshipped += int64(len(raw))
	return lsn
}

// Scenario 1: 14 days retention. W goes 20 days ahead for 30 minutes (a round
// runs each minute), then W goes back. Each write at most 13d11h old remains
// restorable because closeOld uses DeletableUpTo() (D), not W or the stamp.
func TestRetentionEdgeUsesDeletableNotWallOrStamp(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	retention := 14 * 24 * time.Hour
	l := newLifeWithRetention(t, store, h, retention)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)
	l.pass(t)

	// Write one row per day for 15 days with matching W, M, and D so day 0 ages
	// past retention while days 2..15 remain within 13d11h of day 15.
	var writes []struct {
		at  time.Time
		val string
	}
	for day := range 16 {
		if day > 0 {
			h.clk.Advance(24 * time.Hour)
		}
		h.deletable = opt.Some(ids.EpochMicrosOf(h.clk.WallNow().Time()))
		v := fmt.Sprintf("d%d", day)
		h.put(t, tenant, "x", v)
		writes = append(writes, struct {
			at  time.Time
			val string
		}{at: h.clk.WallNow().Time(), val: v})
		if day%2 == 0 {
			for _, sh := range h.shards {
				h.checkpoint(t, sh)
				l.enqueueBase(sh)
			}
		}
		l.pass(t)
	}
	day15 := h.clk.WallNow().Time()
	dAtStart := ids.EpochMicrosOf(day15)

	// Jump W 20 days ahead (stamp moves with W) while D advances at most 25x
	// per minute (25 * 30m = 12h30m, leaving 13d11h30m >= 13d11h).
	h.clk.AdvanceWall(20 * 24 * time.Hour)
	for m := 1; m <= 30; m++ {
		h.clk.Advance(time.Minute)
		d := dAtStart.Add(ids.DurationMicros(time.Duration(m) * 25 * time.Minute / time.Microsecond))
		h.deletable = opt.Some(d)
		h.put(t, tenant, "x", fmt.Sprintf("ahead-%d", m))
		for _, sh := range h.shards {
			h.checkpoint(t, sh)
			l.enqueueBase(sh)
		}
		l.pass(t)
		forceGC(t, l)
	}
	// Correct W back to day15 + 30m.
	corrected := day15.Add(30 * time.Minute)
	h.clk.SetWall(corrected)
	h.deletable = opt.Some(ids.EpochMicrosOf(corrected))
	forceGC(t, l)

	// Every write that is at most 13d11h old (at >= corrected - 13d11h) must
	// still restore cleanly.
	keepFrom := corrected.Add(-(13*24*time.Hour + 11*time.Hour))
	checked := 0
	for _, w := range writes {
		if w.at.Before(keepFrom) {
			continue
		}
		checked++
		got, err := restoredAt(t, store, w.at)
		if err != nil {
			t.Fatalf("write at %s (%s ago) failed to restore: %v", w.at, corrected.Sub(w.at), err)
		}
		if got["x"] != w.val {
			t.Fatalf("restore at %s = %q, want %q", w.at, got["x"], w.val)
		}
	}
	if checked < 10 {
		t.Fatalf("checked only %d writes", checked)
	}
}

// Scenario 3: Rows are written each second during and after a 20-day forward
// clock error and correction. When the destination stops answering for 10
// minutes, backup_lag reports 10 minutes on M (not 0 from W minus the cut).
func TestLagUsesMonotonicClockAfterClockAheadCorrection(t *testing.T) {
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	h := realHost(t)
	l := newLife(t, rec, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.pass(t)

	// Jump W 20 days ahead, commit once so the cut stamp is 20 days ahead.
	baseWall := h.clk.WallNow().Time()
	h.clk.AdvanceWall(20 * 24 * time.Hour)
	h.put(t, tenant, "x", "ahead")
	l.pass(t)

	// Correct W back and write one row each second for 5 seconds.
	h.clk.SetWall(baseWall.Add(time.Minute))
	for i := range 5 {
		h.clk.Advance(time.Second)
		h.appendEntryWithDate(tenant, baseWall.Add(20*24*time.Hour+time.Duration(i+1)*time.Microsecond), h.clk.WallNow().Time(), "x", strconv.Itoa(i))
		l.pass(t)
	}

	// Destination stops answering for 10 minutes.
	rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
	for range 10 {
		h.clk.Advance(time.Minute)
		l.nextWAL = clock.Mono{}
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	lag, ok := l.Stats().Lag.Get()
	if !ok {
		t.Fatal("backup_lag is unset")
	}
	if lag < 10*time.Minute || lag > 10*time.Minute+5*time.Second {
		t.Fatalf("backup_lag = %s, want ~10m", lag)
	}
}

// Scenario 4: W is ahead from 08:10 to 08:40; one row is written each minute.
// Restoring to 08:50 returns the rows up to 08:50 and no later row.
func TestRestoreFindsDateAfterClockAheadError(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	h.clk.SetWall(t0800)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	// 08:00..08:09 normal.
	for m := 0; m < 10; m++ {
		at := t0800.Add(time.Duration(m) * time.Minute)
		h.clk.SetWall(at)
		h.appendEntryWithDate(tenant, at, at, "x", fmt.Sprintf("08:%02d", m))
		l.pass(t)
	}
	// 08:10..08:39 W runs 20 days ahead.
	aheadBase := t0800.Add(20 * 24 * time.Hour)
	for m := 10; m < 40; m++ {
		stamp := aheadBase.Add(time.Duration(m) * time.Minute)
		h.clk.SetWall(stamp)
		h.appendEntryWithDate(tenant, stamp, stamp, "x", fmt.Sprintf("ahead-%02d", m))
		l.pass(t)
	}
	// 08:40..08:59 W is back to 08:40..08:59; stamp stays ahead by 1us/row.
	stampSeq := aheadBase.Add(40 * time.Minute)
	for m := 40; m < 60; m++ {
		date := t0800.Add(time.Duration(m) * time.Minute)
		stampSeq = stampSeq.Add(time.Microsecond)
		h.clk.SetWall(date)
		h.stampFloor = opt.Some(ids.StampOf(stampSeq))
		h.appendEntryWithDate(tenant, stampSeq, date, "x", fmt.Sprintf("08:%02d", m))
		l.pass(t)
	}

	got, res, err := restoreWithResult(t, store, t0800.Add(50*time.Minute))
	if err != nil {
		t.Fatalf("restore to 08:50: %v", err)
	}
	if got["x"] != "08:50" {
		t.Fatalf("restore to 08:50 returned x=%q, want 08:50", got["x"])
	}
	if !res.ClockWentBack {
		t.Fatal("restore to 08:50 reported ClockWentBack=false, want true")
	}
}

// Scenario 5 & 6: W goes back at 09:00 to 08:00.
//   - Scenario 5: restoring to 08:30 chooses the later 08:30 and sets ClockWentBack.
//   - Scenario 6: when the last write was at 08:55 before W went back (and a
//     keepalive commit ran at 08:00 after W went back), restoring to 08:30
//     includes that 08:55 write.
func TestRestoreAfterBackwardStepTakesLaterStateAndKeepaliveCut(t *testing.T) {
	t.Run("later_08_30", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
		h.clk.SetWall(t0800)
		l := startLife(t, store, h)
		l.nextGC = l.now().mono.Add(100_000 * time.Hour)

		h.clk.SetWall(t0800.Add(30 * time.Minute))
		h.appendEntryWithDate(tenant, h.clk.WallNow().Time(), h.clk.WallNow().Time(), "x", "first-0830")
		l.pass(t)
		h.clk.SetWall(t0800.Add(59 * time.Minute))
		h.appendEntryWithDate(tenant, h.clk.WallNow().Time(), h.clk.WallNow().Time(), "x", "0859")
		l.pass(t)

		// At 09:00, W jumps back to 08:00.
		stampSeq := t0800.Add(60 * time.Minute)
		h.clk.SetWall(t0800)
		h.stampFloor = opt.Some(ids.StampOf(stampSeq))
		h.appendEntryWithDate(tenant, stampSeq, t0800, "x", "back-0800")
		l.pass(t)

		// Write again at the second 08:30 and at the second 08:40.
		stampSeq = stampSeq.Add(time.Microsecond)
		h.clk.SetWall(t0800.Add(30 * time.Minute))
		h.stampFloor = opt.Some(ids.StampOf(stampSeq))
		h.appendEntryWithDate(tenant, stampSeq, h.clk.WallNow().Time(), "x", "later-0830")
		l.pass(t)
		stampSeq = stampSeq.Add(time.Microsecond)
		h.clk.SetWall(t0800.Add(40 * time.Minute))
		h.stampFloor = opt.Some(ids.StampOf(stampSeq))
		h.appendEntryWithDate(tenant, stampSeq, h.clk.WallNow().Time(), "x", "later-0840")
		l.pass(t)

		got, res, err := restoreWithResult(t, store, t0800.Add(30*time.Minute))
		if err != nil {
			t.Fatalf("restore to 08:30: %v", err)
		}
		if got["x"] != "later-0830" {
			t.Fatalf("restore to 08:30 returned x=%q, want later-0830", got["x"])
		}
		if !res.ClockWentBack {
			t.Fatal("restore to 08:30 reported ClockWentBack=false, want true")
		}
	})

	t.Run("keepalive_cut_includes_08_55_write", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
		h.clk.SetWall(t0800)
		l := startLife(t, store, h)
		l.nextGC = l.now().mono.Add(100_000 * time.Hour)

		h.clk.SetWall(t0800.Add(55 * time.Minute))
		h.appendEntryWithDate(tenant, h.clk.WallNow().Time(), h.clk.WallNow().Time(), "x", "w-0855")
		l.pass(t)

		// W jumps back to 08:00; no new write, only a keepalive commit.
		h.clk.SetWall(t0800)
		h.stampFloor = opt.Some(ids.StampOf(t0800.Add(55 * time.Minute)))
		h.clk.AdvanceMono(2 * time.Minute)
		l.pass(t)

		// Advance W to 08:40 with another keepalive commit so 08:30 <= TSafe.
		h.clk.SetWall(t0800.Add(40 * time.Minute))
		h.clk.AdvanceMono(2 * time.Minute)
		l.pass(t)

		got, res, err := restoreWithResult(t, store, t0800.Add(30*time.Minute))
		if err != nil {
			t.Fatalf("restore to 08:30: %v", err)
		}
		if got["x"] != "w-0855" {
			t.Fatalf("restore to 08:30 returned x=%q, want w-0855", got["x"])
		}
		if !res.ClockWentBack {
			t.Fatal("restore to 08:30 reported ClockWentBack=false, want true")
		}
	})

	t.Run("dated_commit_at_search_place", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
		h.clk.SetWall(t0800)
		l := startLife(t, store, h)
		l.nextGC = l.now().mono.Add(100_000 * time.Hour)

		// Commit 2 holds the 08:55 write but closes after W stepped back to
		// 08:00, so CutTime=08:55 and CutDate=08:00 sit on searchPlace itself.
		s0855 := t0800.Add(55 * time.Minute)
		h.appendEntryWithDate(tenant, s0855, s0855, "x", "w-0855")
		h.clk.SetWall(t0800)
		h.stampFloor = opt.Some(ids.StampOf(s0855))
		l.pass(t)

		// Commit 3 advances W to 08:40 via keepalive with LastDated=commit 2.
		h.clk.SetWall(t0800.Add(40 * time.Minute))
		h.clk.AdvanceMono(2 * time.Minute)
		l.pass(t)

		got, res, err := restoreWithResult(t, store, t0800.Add(30*time.Minute))
		if err != nil {
			t.Fatalf("restore to 08:30: %v", err)
		}
		if got["x"] != "w-0855" {
			t.Fatalf("restore to 08:30 returned x=%q, want w-0855", got["x"])
		}
		if !res.ClockWentBack {
			t.Fatal("restore to 08:30 reported ClockWentBack=false, want true")
		}
	})
}

// Scenario 7: Two entries in one commit (08:49:10 and 08:49:50) after a clock
// correction. Restoring to 08:49:30 restores only the first entry.
func TestRestoreStopsWithinCommitAtEntryDate(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	h.clk.SetWall(t0800.Add(20 * 24 * time.Hour))
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	stamp1 := t0800.Add(20*24*time.Hour + time.Second)
	stamp2 := stamp1.Add(time.Microsecond)
	stamp3 := stamp2.Add(time.Microsecond)

	// Commit at 08:49:00 after clock correction.
	d0849 := t0800.Add(49 * time.Minute)
	h.clk.SetWall(d0849)
	h.stampFloor = opt.Some(ids.StampOf(stamp1))
	h.appendEntryWithDate(tenant, stamp1, d0849, "x", "at-084900")
	l.pass(t)

	// Two entries (08:49:10 and 08:49:50) in ONE commit ending at 08:50:00.
	h.appendEntryWithDate(tenant, stamp2, d0849.Add(10*time.Second), "x", "at-084910")
	h.appendEntryWithDate(tenant, stamp3, d0849.Add(50*time.Second), "x", "at-084950")
	h.clk.SetWall(t0800.Add(50 * time.Minute))
	h.stampFloor = opt.Some(ids.StampOf(stamp3))
	l.pass(t)

	got, res, err := restoreWithResult(t, store, d0849.Add(30*time.Second))
	if err != nil {
		t.Fatalf("restore to 08:49:30: %v", err)
	}
	if got["x"] != "at-084910" {
		t.Fatalf("restore to 08:49:30 returned x=%q, want at-084910", got["x"])
	}
	if !res.ClockWentBack {
		t.Fatal("restore to 08:49:30 reported ClockWentBack=false, want true")
	}
}

// Scenario 8: First base goes out while W is 20 days ahead, then W goes back.
// backup_restorable_from equals backup_restorable_to while OldestTime is ahead;
// two hours later, restoring to one hour earlier works even though T < OldestTime.
func TestRestoreBeforeOldestTimeWhenFirstBaseHadClockAhead(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	tReal := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	tAhead := tReal.Add(20 * 24 * time.Hour)
	h.clk.SetWall(tAhead)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	// Correct W back to 08:40 and write initial row.
	stampSeq := tAhead.Add(time.Second)
	t0840 := tReal.Add(40 * time.Minute)
	h.clk.SetWall(t0840)
	h.stampFloor = opt.Some(ids.StampOf(stampSeq))
	h.appendEntryWithDate(tenant, stampSeq, t0840, "x", "at-0840")
	l.pass(t)

	st := l.Stats()
	from, fok := st.RestorableFrom.Get()
	to, tok := st.RestorableTo.Get()
	if !fok || !tok || !from.Equal(to) {
		t.Fatalf("while first base is ahead: restorable_from=%v(%t) restorable_to=%v(%t), want equal", from, fok, to, tok)
	}

	// Write at 09:40 and at 10:40.
	t0940 := t0840.Add(time.Hour)
	stampSeq = stampSeq.Add(time.Microsecond)
	h.clk.SetWall(t0940)
	h.stampFloor = opt.Some(ids.StampOf(stampSeq))
	h.appendEntryWithDate(tenant, stampSeq, t0940, "x", "at-0940")
	l.pass(t)

	t1040 := t0840.Add(2 * time.Hour)
	stampSeq = stampSeq.Add(time.Microsecond)
	h.clk.SetWall(t1040)
	h.stampFloor = opt.Some(ids.StampOf(stampSeq))
	h.appendEntryWithDate(tenant, stampSeq, t1040, "x", "at-1040")
	l.pass(t)

	// Restore to 09:40 (strictly before OldestTime at tAhead!).
	got, res, err := restoreWithResult(t, store, t0940)
	if err != nil {
		t.Fatalf("restore to 09:40 (< OldestTime): %v", err)
	}
	if got["x"] != "at-0940" {
		t.Fatalf("restore to 09:40 returned x=%q, want at-0940", got["x"])
	}
	if !res.ClockWentBack {
		t.Fatal("restore to 09:40 reported ClockWentBack=false, want true")
	}

	// A date before the first post-correction dated commit (08:30) is refused.
	if _, err := restoredAt(t, store, tReal.Add(30*time.Minute)); err == nil {
		t.Fatal("restore to 08:30 succeeded, want *RangeError")
	} else if _, ok := errors.AsType[*RangeError](err); !ok {
		t.Fatalf("restore to 08:30 = %v, want *RangeError", err)
	}
}

// Scenario 9 & 10:
//   - Scenario 9: W is 20 days ahead from 08:10 to 08:40, rows written up to
//     08:50, takeover runs at 08:55; restoring from the newer history to 08:50
//     crosses the takeover via LastDated and returns the rows up to 08:50.
//   - Scenario 10: After such an error, restore to 08:50:30 (between two
//     entries in one commit), run takeover from that directory at 09:10;
//     restoring the newer history to 08:55 must not include the row after
//     08:50:30 that the takeover discarded.
func TestRestoreCrossesTakeoverAndRespectsCutToTime(t *testing.T) {
	runScenario := func(t *testing.T) (store *objstore.Mem, h *fakeHost, l life, t0800 time.Time, stampAfter time.Time) {
		t.Helper()
		store, h = objstore.NewMem(), realHost(t)
		t0800 = time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
		h.clk.SetWall(t0800)
		l = startLife(t, store, h)
		l.nextGC = l.now().mono.Add(100_000 * time.Hour)

		h.appendEntryWithDate(tenant, t0800.Add(5*time.Minute), t0800.Add(5*time.Minute), "x", "08:05")
		h.clk.SetWall(t0800.Add(5 * time.Minute))
		l.pass(t)

		aheadBase := t0800.Add(20 * 24 * time.Hour)
		stamp := aheadBase.Add(10 * time.Minute)
		h.clk.SetWall(stamp)
		h.appendEntryWithDate(tenant, stamp, stamp, "x", "ahead-0810")
		l.pass(t)

		// Corrected at 08:40..08:50.
		for m := 40; m <= 50; m++ {
			stamp = stamp.Add(time.Microsecond)
			d := t0800.Add(time.Duration(m) * time.Minute)
			h.clk.SetWall(d)
			h.stampFloor = opt.Some(ids.StampOf(stamp))
			h.appendEntryWithDate(tenant, stamp, d, "x", fmt.Sprintf("08:%02d", m))
			l.pass(t)
		}
		return store, h, l, t0800, stamp
	}

	t.Run("takeover_preserves_last_dated", func(t *testing.T) {
		store, h, l, t0800, _ := runScenario(t)
		th := fakeTakeoverHost{t: t, h: h}
		tkClk := newFakeClock(t0800.Add(55 * time.Minute))
		if _, err := Takeover(t.Context(), TakeoverOptions{
			Store:           store,
			DestinationName: urlOf(store),
			DestinationURL:  urlOf(store),
			DataDir:         "/data",
			Records:         l.records,
			Host:            th,
			Clock:           tkClk,
			Yes:             true,
		}); err != nil {
			t.Fatalf("Takeover: %v", err)
		}
		got, res, err := restoreWithResult(t, store, t0800.Add(50*time.Minute))
		if err != nil {
			t.Fatalf("restore to 08:50 across takeover: %v", err)
		}
		if got["x"] != "08:50" {
			t.Fatalf("restore to 08:50 returned x=%q, want 08:50", got["x"])
		}
		if !res.ClockWentBack {
			t.Fatal("restore to 08:50 reported ClockWentBack=false, want true")
		}
		lh, err := ledger.ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		head, err := lh.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		wantCutDate := opt.Some(backupfmt.UnixNanos(t0800.Add(55 * time.Minute).UnixNano()))
		if head.Commit.Commit.CutDate != wantCutDate {
			t.Fatalf("takeover commit 1 CutDate = %v, want %v", head.Commit.Commit.CutDate, wantCutDate)
		}
		if head.Commit.Commit.CutTime <= head.Commit.Commit.Date() {
			t.Fatalf("takeover commit 1 CutTime = %d, want > Date() %d", head.Commit.Commit.CutTime, head.Commit.Commit.Date())
		}
	})

	t.Run("takeover_after_mid_commit_restore_drops_discarded_rows", func(t *testing.T) {
		store, h, l, t0800, stamp := runScenario(t)
		// Add two entries in one commit after 08:50: 08:50:20 and 08:50:40,
		// committed at 08:51:00.
		s1 := stamp.Add(time.Microsecond)
		s2 := s1.Add(time.Microsecond)
		d0850 := t0800.Add(50 * time.Minute)
		h.appendEntryWithDate(tenant, s1, d0850.Add(20*time.Second), "x", "keep-085020")
		h.appendEntryWithDate(tenant, s2, d0850.Add(40*time.Second), "x", "drop-085040")
		h.clk.SetWall(t0800.Add(51 * time.Minute))
		h.stampFloor = opt.Some(ids.StampOf(s2))
		l.pass(t)

		tkClk := newFakeClock(t0800.Add(70 * time.Minute)) // 09:10
		restoredHost, _ := restoreIntoFakeHost(t, store, opt.Some(d0850.Add(30*time.Second)), tkClk)
		restoredRec := NewRecordStore(restoredHost)
		th := fakeTakeoverHost{t: t, h: restoredHost}
		if _, err := Takeover(t.Context(), TakeoverOptions{
			Store:           store,
			DestinationName: urlOf(store),
			DestinationURL:  urlOf(store),
			DataDir:         "/restored",
			Records:         restoredRec,
			Host:            th,
			Clock:           tkClk,
			Yes:             true,
		}); err != nil {
			t.Fatalf("Takeover from mid-commit restore: %v", err)
		}

		// Restore newer history to 08:55: must keep 08:50:20 and exclude
		// 08:50:40 (which the takeover discarded via Cut.ToTime).
		got, res, err := restoreWithResult(t, store, t0800.Add(55*time.Minute))
		if err != nil {
			t.Fatalf("restore to 08:55 after takeover: %v", err)
		}
		if got["x"] != "keep-085020" {
			t.Fatalf("restore to 08:55 returned x=%q, want keep-085020", got["x"])
		}
		if !res.ClockWentBack {
			t.Fatal("restore to 08:55 reported ClockWentBack=false, want true")
		}
	})
}

// Scenario 12: Without a clock error, commit bytes have neither CutDate nor
// LastDated, and TestTheWorkOfARestoreFollowsTheWALAfterTheBases style work
// stays constant even with ToTime one second before the head.
func TestNoClockErrorCommitHasNoDateAndBoundedRestoreReads(t *testing.T) {
	run := func(kept int) int {
		store, h := newRecordingStore(objstore.NewMem()), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.pass(t)
		for range kept {
			h.clk.Advance(time.Second)
			s.put(t)
			s.pass(t)
		}
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		for range 10 {
			h.clk.Advance(time.Second)
			s.put(t)
			s.pass(t)
		}
		lh, err := ledger.ReadHistory(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		head, err := lh.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if head.Commit.Commit.CutDate.IsSome() || head.Commit.Commit.LastDated.IsSome() {
			t.Fatalf("normal commit unexpectedly set CutDate=%v LastDated=%v", head.Commit.Commit.CutDate, head.Commit.Commit.LastDated)
		}
		// Verify zero extra bytes: re-encoding without CutDate/LastDated yields identical ID.
		payload, err := backupfmt.EncodeCommit(head.Commit.Commit)
		if err != nil {
			t.Fatal(err)
		}
		if backupfmt.CommitIDOf(payload) != head.Commit.ID {
			t.Fatal("commit payload changed")
		}
		target := time.Unix(0, int64(head.Commit.Commit.CutTime)).UTC().Add(-time.Second)
		store.ops = nil
		if _, err := restoredAt(t, store, target); err != nil {
			t.Fatalf("restore to head-1s: %v", err)
		}
		return len(store.ops)
	}
	small, large := run(50), run(2000)
	if large > small+16 {
		t.Fatalf("restore to head-1s store ops: 50=%d, 2000=%d; want constant difference", small, large)
	}
}

// Scenario 13: W steps 1 hour ahead and back on an idle server; shipper writes
// one keepalive commit per monotonic minute.
func TestWallStepsDoNotAffectIdleKeepaliveCadence(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := newLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	driveUntilIdle(t, l.Shipper, 64)
	startCommits := len(commits(t, store))

	for range 10 {
		h.clk.AdvanceWall(time.Hour)
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		h.clk.AdvanceWall(-time.Hour)
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(commits(t, store)); got != startCommits {
		t.Fatalf("wall steps of ±1h created %d commits, want 0", got-startCommits)
	}
	for range 3 {
		h.clk.AdvanceMono(time.Minute)
		driveUntilIdle(t, l.Shipper, 64)
	}
	if got := len(commits(t, store)); got != startCommits+3 {
		t.Fatalf("after 3 monotonic minutes, got %d new commits, want 3", got-startCommits)
	}
}

// Verify bootCommitInput copies CutDate from the previous commit.
func TestBootCommitCopiesCutDate(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	ahead := h.clk.WallNow().Time().Add(20 * 24 * time.Hour)
	h.clk.SetWall(ahead)
	h.put(t, tenant, "x", "ahead")
	l.pass(t)

	// Clock steps back; monotonic minute advances so keepalive commit records CutDate.
	back := ahead.Add(-20 * 24 * time.Hour).Add(5 * time.Minute)
	h.clk.SetWall(back)
	h.stampFloor = opt.Some(ids.StampOf(ahead))
	h.clk.AdvanceMono(time.Minute)
	l.pass(t)
	prev, ok := l.led.Last().Get()
	if !ok || !prev.Commit.CutDate.IsSome() {
		t.Fatalf("expected CutDate on pre-restart commit, got %+v", prev.Commit)
	}

	// Restart: boot commit copies both CutTime and CutDate.
	l2 := newLife(t, store, h)
	l2.nextGC = l2.now().mono.Add(100_000 * time.Hour)
	if err := l2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	bootCommit, ok := l2.led.Last().Get()
	if !ok {
		t.Fatal("missing boot commit")
	}
	if bootCommit.Commit.CutTime != prev.Commit.CutTime {
		t.Fatalf("boot CutTime = %d, want %d", bootCommit.Commit.CutTime, prev.Commit.CutTime)
	}
	if bootCommit.Commit.CutDate != prev.Commit.CutDate {
		t.Fatalf("boot CutDate = %v, want %v", bootCommit.Commit.CutDate, prev.Commit.CutDate)
	}
	if bootCommit.Commit.LastDated != opt.Some(prev.Commit.Place) {
		t.Fatalf("boot LastDated = %v, want %v", bootCommit.Commit.LastDated, prev.Commit.Place)
	}
}

func TestGapErrorReportsDatesAndBothBoundsRestore(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	tAhead := t0800.Add(20 * 24 * time.Hour)
	t0840 := t0800.Add(40 * time.Minute)
	t0841_30 := t0800.Add(41*time.Minute + 30*time.Second)
	t0842 := t0800.Add(42 * time.Minute)
	t0844 := t0800.Add(44 * time.Minute)

	h.clk.SetWall(tAhead)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	stamp1 := tAhead.Add(time.Second)
	h.clk.SetWall(t0840)
	h.stampFloor = opt.Some(ids.StampOf(stamp1))
	h.appendEntryWithDate(tenant, stamp1, t0840, "x", "at-0840")
	l.pass(t)

	stamp2 := tAhead.Add(2 * time.Second)
	stamp3 := tAhead.Add(3 * time.Second)
	h.appendEntryWithDate(tenant, stamp2, t0800.Add(41*time.Minute), "x", "hole-1")
	hole2LSN := h.appendEntryWithDate(tenant, stamp3, t0842, "x", "hole-2")
	h.reclaimedBelow[tenant] = hole2LSN
	h.clk.SetWall(t0842)
	h.stampFloor = opt.Some(ids.StampOf(stamp3))
	l.pass(t)
	if last, ok := l.led.Last().Get(); !ok || last.Commit.Restorable {
		t.Fatalf("expected unrestorable head during gap, got %+v (ok=%t)", last.Commit, ok)
	}

	// Before healing: RestorableTo is 08:40:00Z and restoring to it succeeds.
	toBefore, ok := l.Stats().RestorableTo.Get()
	if !ok || !toBefore.Equal(t0840) {
		t.Fatalf("RestorableTo before heal = (%v, %t), want %v", toBefore, ok, t0840)
	}
	got, _, err := restoreWithResult(t, store, toBefore)
	if err != nil {
		t.Fatalf("restore to RestorableTo (%v) across gap before heal: %v", toBefore, err)
	}
	if got["x"] != "at-0840" {
		t.Fatalf("restore to RestorableTo returned x=%q, want at-0840", got["x"])
	}
	if _, _, err := restoreWithResult(t, store, t0841_30); err == nil {
		t.Fatal("restore past unhealed RestorableTo succeeded, want *RangeError")
	} else if _, ok := errors.AsType[*RangeError](err); !ok {
		t.Fatalf("restore past unhealed RestorableTo = %v, want *RangeError", err)
	}

	// Heal the gap at 08:44:00Z while stamps remain +20 days ahead.
	h.checkpoint(t, tenant)
	stamp4 := tAhead.Add(4 * time.Second)
	h.clk.SetWall(t0844)
	h.stampFloor = opt.Some(ids.StampOf(stamp4))
	h.appendEntryWithDate(tenant, stamp4, t0844, "x", "at-0844")
	l.pass(t)
	l.enqueueBase(tenant)
	for l.base != nil || len(l.baseQueue) > 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	stamp5 := tAhead.Add(5 * time.Second)
	h.stampFloor = opt.Some(ids.StampOf(stamp5))
	l.pass(t)
	healed, ok := l.led.Last().Get()
	if !ok || !healed.Commit.Restorable || healed.Commit.Date() != backupfmt.UnixNanos(t0844.UnixNano()) {
		t.Fatalf("expected restorable healed commit at %v, got %+v (ok=%t)", t0844, healed.Commit, ok)
	}

	_, _, err = restoreWithResult(t, store, t0841_30)
	ge, ok := errors.AsType[*GapError](err)
	if !ok {
		t.Fatalf("restore to 08:41:30 = %v, want *GapError", err)
	}
	wantAfter := backupfmt.UnixNanos(t0840.UnixNano())
	wantUntil := backupfmt.UnixNanos(t0844.UnixNano())
	if ge.After != opt.Some(wantAfter) || ge.Until != opt.Some(wantUntil) {
		t.Fatalf("GapError = After:%v Until:%v, want After:%d Until:%d", ge.After, ge.Until, wantAfter, wantUntil)
	}
	msg := ge.Error()
	if !strings.Contains(msg, "2026-12-01T08:40:00Z") || !strings.Contains(msg, "2026-12-01T08:44:00Z") {
		t.Fatalf("GapError.Error() = %q, want both 2026-12-01T08:40:00Z and 2026-12-01T08:44:00Z", msg)
	}

	afterTime := time.Unix(0, int64(wantAfter)).UTC()
	gotAfter, _, err := restoreWithResult(t, store, afterTime)
	if err != nil {
		t.Fatalf("restore to GapError.After (%v): %v", afterTime, err)
	}
	if gotAfter["x"] != "at-0840" {
		t.Fatalf("restore to GapError.After returned x=%q, want at-0840", gotAfter["x"])
	}

	untilTime := time.Unix(0, int64(wantUntil)).UTC()
	gotUntil, _, err := restoreWithResult(t, store, untilTime)
	if err != nil {
		t.Fatalf("restore to GapError.Until (%v): %v", untilTime, err)
	}
	if gotUntil["x"] != "at-0844" {
		t.Fatalf("restore to GapError.Until returned x=%q, want at-0844", gotUntil["x"])
	}
}

func TestGapErrorOmitsAfterWhenClockWentBackDuringGap(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	tAhead := t0800.Add(20 * 24 * time.Hour)
	t0840 := t0800.Add(40 * time.Minute)
	t0841 := t0800.Add(41 * time.Minute)
	t0842 := t0800.Add(42 * time.Minute)
	t0844 := t0800.Add(44 * time.Minute)

	h.clk.SetWall(tAhead)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	// A restorable commit while the clock is 20 days ahead.
	stamp1 := tAhead.Add(time.Second)
	h.clk.SetWall(stamp1)
	h.stampFloor = opt.Some(ids.StampOf(stamp1))
	h.appendEntryWithDate(tenant, stamp1, stamp1, "x", "ahead")
	l.pass(t)

	// The clock is corrected, and WAL is lost before it is uploaded.
	stamp2 := tAhead.Add(2 * time.Second)
	stamp3 := tAhead.Add(3 * time.Second)
	h.appendEntryWithDate(tenant, stamp2, t0840, "x", "hole-1")
	hole2LSN := h.appendEntryWithDate(tenant, stamp3, t0840, "x", "hole-2")
	h.reclaimedBelow[tenant] = hole2LSN
	h.clk.SetWall(t0840)
	h.stampFloor = opt.Some(ids.StampOf(stamp3))
	l.pass(t)
	stamp4 := tAhead.Add(4 * time.Second)
	h.appendEntryWithDate(tenant, stamp4, t0842, "x", "hole-3")
	h.clk.SetWall(t0842)
	h.stampFloor = opt.Some(ids.StampOf(stamp4))
	l.pass(t)

	gapAt0841 := func(wantUntil opt.Val[backupfmt.UnixNanos]) {
		t.Helper()
		_, _, err := restoreWithResult(t, store, t0841)
		ge, ok := errors.AsType[*GapError](err)
		if !ok {
			t.Fatalf("restore to 08:41 = %v, want *GapError", err)
		}
		if after, ok := ge.After.Get(); ok {
			t.Fatalf("GapError.After = %s, want unset", formatUnixNanos(after))
		}
		if ge.Until != wantUntil {
			t.Fatalf("GapError.Until = %v, want %v", ge.Until, wantUntil)
		}
	}
	gapAt0841(opt.None[backupfmt.UnixNanos]())

	// Heal the gap at 08:44.
	h.checkpoint(t, tenant)
	stamp5 := tAhead.Add(5 * time.Second)
	h.clk.SetWall(t0844)
	h.stampFloor = opt.Some(ids.StampOf(stamp5))
	h.appendEntryWithDate(tenant, stamp5, t0844, "x", "at-0844")
	l.pass(t)
	l.enqueueBase(tenant)
	for l.base != nil || len(l.baseQueue) > 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	h.stampFloor = opt.Some(ids.StampOf(tAhead.Add(6 * time.Second)))
	l.pass(t)

	gapAt0841(opt.Some(backupfmt.UnixNanos(t0844.UnixNano())))
	got, _, err := restoreWithResult(t, store, t0844)
	if err != nil {
		t.Fatalf("restore to GapError.Until: %v", err)
	}
	if got["x"] != "at-0844" {
		t.Fatalf("restore to GapError.Until returned x=%q, want at-0844", got["x"])
	}
}

// healedGapWithBackwardClock builds a restorable commit at 08:40, a gap in
// which the clock goes back to 08:30 and forward to 08:50, and a heal at 08:55.
func healedGapWithBackwardClock(t *testing.T) (*objstore.Mem, *fakeHost, life) {
	t.Helper()
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	tAhead := t0800.Add(20 * 24 * time.Hour)
	t0830 := t0800.Add(30 * time.Minute)
	t0840 := t0800.Add(40 * time.Minute)
	t0850 := t0800.Add(50 * time.Minute)

	h.clk.SetWall(tAhead)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	stamp1 := tAhead.Add(time.Second)
	h.clk.SetWall(t0840)
	h.stampFloor = opt.Some(ids.StampOf(stamp1))
	h.appendEntryWithDate(tenant, stamp1, t0840, "x", "at-0840")
	l.pass(t)

	stamp2 := tAhead.Add(2 * time.Second)
	stamp3 := tAhead.Add(3 * time.Second)
	h.appendEntryWithDate(tenant, stamp2, t0830, "x", "hole-1")
	hole2LSN := h.appendEntryWithDate(tenant, stamp3, t0830, "x", "hole-2")
	h.reclaimedBelow[tenant] = hole2LSN
	h.clk.SetWall(t0830)
	h.stampFloor = opt.Some(ids.StampOf(stamp3))
	l.pass(t)
	stamp4 := tAhead.Add(4 * time.Second)
	h.appendEntryWithDate(tenant, stamp4, t0850, "x", "hole-3")
	h.clk.SetWall(t0850)
	h.stampFloor = opt.Some(ids.StampOf(stamp4))
	l.pass(t)

	// Heal the gap at 08:55, so that 08:45 is inside the restorable range.
	t0855 := t0800.Add(55 * time.Minute)
	h.checkpoint(t, tenant)
	h.clk.SetWall(t0855)
	h.stampFloor = opt.Some(ids.StampOf(tAhead.Add(5 * time.Second)))
	h.appendEntryWithDate(tenant, tAhead.Add(5*time.Second), t0855, "x", "at-0855")
	l.pass(t)
	l.enqueueBase(tenant)
	for l.base != nil || len(l.baseQueue) > 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	h.stampFloor = opt.Some(ids.StampOf(tAhead.Add(6 * time.Second)))
	l.pass(t)

	return store, h, l
}

// The date of the last restorable commit is before the requested time, but the
// clock went back inside the gap, so no restore accepts that date.
func TestGapErrorOmitsAfterThatNoRestoreAccepts(t *testing.T) {
	store, _, _ := healedGapWithBackwardClock(t)
	t0845 := time.Date(2026, 12, 1, 8, 45, 0, 0, time.UTC)
	_, _, err := restoreWithResult(t, store, t0845)
	ge, ok := errors.AsType[*GapError](err)
	if !ok {
		t.Fatalf("restore to 08:45 = %v, want *GapError", err)
	}
	if after, ok := ge.After.Get(); ok {
		_, _, err := restoreWithResult(t, store, time.Unix(0, int64(after)).UTC())
		t.Fatalf("GapError.After = %s, want unset; restoring to it = %v", formatUnixNanos(after), err)
	}
}

// The clock goes back after the gap heals, so the date of the healing commit is
// after TSafe and no restore accepts it.
func TestGapErrorOmitsUntilAfterTSafe(t *testing.T) {
	store, h, l := healedGapWithBackwardClock(t)
	t0845 := time.Date(2026, 12, 1, 8, 45, 0, 0, time.UTC)
	t0852 := time.Date(2026, 12, 1, 8, 52, 0, 0, time.UTC)
	t0855 := time.Date(2026, 12, 1, 8, 55, 0, 0, time.UTC)
	gapAt0845 := func() *GapError {
		t.Helper()
		_, _, err := restoreWithResult(t, store, t0845)
		ge, ok := errors.AsType[*GapError](err)
		if !ok {
			t.Fatalf("restore to 08:45 = %v, want *GapError", err)
		}
		return ge
	}
	if got, want := gapAt0845().Until, opt.Some(backupfmt.UnixNanos(t0855.UnixNano())); got != want {
		t.Fatalf("GapError.Until before the clock goes back = %v, want %v", got, want)
	}

	stamp := time.Date(2026, 12, 21, 8, 0, 7, 0, time.UTC)
	h.clk.SetWall(t0852)
	h.stampFloor = opt.Some(ids.StampOf(stamp))
	h.appendEntryWithDate(tenant, stamp, t0852, "x", "at-0852")
	l.pass(t)

	_, _, err := restoreWithResult(t, store, t0855)
	re, ok := errors.AsType[*RangeError](err)
	if !ok || re.Window.TSafe != backupfmt.UnixNanos(t0852.UnixNano()) {
		t.Fatalf("restore to 08:55 = %v, want *RangeError with TSafe 08:52", err)
	}
	if until, ok := gapAt0845().Until.Get(); ok {
		t.Fatalf("GapError.Until = %s, want unset", formatUnixNanos(until))
	}
}

func TestRestoreWithoutToTimeAndTSafeUsesDate(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	tAhead := t0800.Add(20 * 24 * time.Hour)
	t0840 := t0800.Add(40 * time.Minute)

	h.clk.SetWall(tAhead)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	stamp := tAhead.Add(time.Second)
	h.clk.SetWall(t0840)
	h.stampFloor = opt.Some(ids.StampOf(stamp))
	h.appendEntryWithDate(tenant, stamp, t0840, "x", "latest")
	l.pass(t)

	// Restore without ToTime ends at the cut stamp (tAhead+1s), not Date() (08:40).
	fs := vfs.NewMem()
	res, err := Restore(t.Context(), RestoreOptions{FS: fs, Store: store, DataDir: "/out"})
	if err != nil {
		t.Fatalf("restore without ToTime: %v", err)
	}
	wantCut := backupfmt.UnixNanos(stamp.UnixNano())
	wantDate := backupfmt.UnixNanos(t0840.UnixNano())
	if res.CutTime != wantCut {
		t.Fatalf("restore without ToTime CutTime = %d, want cut stamp %d (date=%d)", res.CutTime, wantCut, wantDate)
	}
	if res.TSafe != wantDate {
		t.Fatalf("restore without ToTime TSafe = %d, want date %d", res.TSafe, wantDate)
	}
	if got := readRestored(t, fs); got["x"] != "latest" {
		t.Fatalf("restore without ToTime returned x=%q, want latest", got["x"])
	}

	// ToTime between Date() and CutTime is outside [TMin, TSafe] and refused with *RangeError.
	_, _, err = restoreWithResult(t, store, t0840.Add(time.Minute))
	re, ok := errors.AsType[*RangeError](err)
	if !ok {
		t.Fatalf("restore to 08:41 (> Date, <= CutTime) = %v, want *RangeError", err)
	}
	if re.Window.TSafe != wantDate {
		t.Fatalf("RangeError.Window.TSafe = %d, want date %d", re.Window.TSafe, wantDate)
	}
}

func TestUpdateRestorableRangeAfterRestartWithGapAndClockAhead(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	tAhead := t0800.Add(20 * 24 * time.Hour)
	t0840 := t0800.Add(40 * time.Minute)
	t0842 := t0800.Add(42 * time.Minute)

	h.clk.SetWall(tAhead)
	l := startLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)

	stamp1 := tAhead.Add(time.Second)
	h.clk.SetWall(t0840)
	h.stampFloor = opt.Some(ids.StampOf(stamp1))
	h.appendEntryWithDate(tenant, stamp1, t0840, "x", "at-0840")
	l.pass(t)

	stamp2 := tAhead.Add(2 * time.Second)
	stamp3 := tAhead.Add(3 * time.Second)
	h.appendEntryWithDate(tenant, stamp2, t0800.Add(41*time.Minute), "x", "hole-1")
	hole2LSN := h.appendEntryWithDate(tenant, stamp3, t0842, "x", "hole-2")
	h.reclaimedBelow[tenant] = hole2LSN
	h.clk.SetWall(t0842)
	h.stampFloor = opt.Some(ids.StampOf(stamp3))
	l.pass(t)

	// Restart so cachedOldestTime and cachedRestorableTo start empty and
	// updateRestorableRange resolves LastRestorable and OldestTime from the archive.
	l2 := newLife(t, store, h)
	l2.nextGC = l2.now().mono.Add(100_000 * time.Hour)
	if err := l2.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 32 {
		if !l2.resolveRangePending {
			break
		}
		l2.nextRange = clock.Mono{}
		if _, err := l2.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if l2.resolveRangePending {
		t.Fatal("resolveRangePending did not clear after restart")
	}
	st := l2.Stats()
	if from, ok := st.RestorableFrom.Get(); !ok || !from.Equal(t0840) {
		t.Fatalf("after restart RestorableFrom = (%v, %t), want %v", from, ok, t0840)
	}
	if to, ok := st.RestorableTo.Get(); !ok || !to.Equal(t0840) {
		t.Fatalf("after restart RestorableTo = (%v, %t), want %v", to, ok, t0840)
	}
}

func TestRestoreBeforeFirstBaseWithClockAheadReturnsRangeError(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	t0800 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	t0801 := t0800.Add(time.Minute)
	tAhead := t0800.Add(20 * 24 * time.Hour)

	h.diskFull = true
	h.clk.SetWall(tAhead)
	l := newLife(t, store, h)
	l.nextGC = l.now().mono.Add(100_000 * time.Hour)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Commits 2..5 are unrestorable at 08:00 while stamps stay +20 days ahead.
	h.clk.SetWall(t0800)
	for i := 1; i <= 4; i++ {
		st := tAhead.Add(time.Duration(i) * time.Second)
		h.stampFloor = opt.Some(ids.StampOf(st))
		h.appendEntryWithDate(tenant, st, t0800, "x", fmt.Sprintf("u-%d", i))
		l.pass(t)
	}
	// Commit 6 uploads the first bases and becomes restorable at 08:01.
	h.diskFull = false
	h.clk.SetWall(t0801)
	st6 := tAhead.Add(5 * time.Second)
	h.stampFloor = opt.Some(ids.StampOf(st6))
	for _, sh := range h.shards {
		h.checkpoint(t, sh)
		l.enqueueBase(sh)
	}
	for l.base != nil || len(l.baseQueue) > 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	l.pass(t)

	lh, err := ledger.ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	head, err := lh.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if head.Commit.Commit.Place.Seq != 6 || !head.Commit.Commit.Restorable {
		t.Fatalf("head = seq %d restorable=%t, want seq 6 restorable=true", head.Commit.Commit.Place.Seq, head.Commit.Commit.Restorable)
	}

	_, _, err = restoreWithResult(t, store, t0800.Add(10*time.Second))
	if _, ok := errors.AsType[*RangeError](err); !ok {
		t.Fatalf("restore to 08:00:10 before first restorable commit = %v, want *RangeError", err)
	}
}
