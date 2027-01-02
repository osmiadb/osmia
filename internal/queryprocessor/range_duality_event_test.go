package queryprocessor

import (
	"bytes"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/eventlog"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// eventWallClock lets tests advance monotonic time independently of wall time
// (simulating both same-microsecond emits / MaxStampLead > 0 and OS clock
// backsteps while preserving monotonic Stamp ordering).
type eventWallClock struct {
	mu   sync.Mutex
	wall time.Time
	mono time.Duration
}

func newEventWallClock(start time.Time) *eventWallClock {
	return &eventWallClock{wall: start}
}

func (c *eventWallClock) setWall(t time.Time) {
	c.mu.Lock()
	c.wall = t
	c.mu.Unlock()
}

func (c *eventWallClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.wall)
}

func (c *eventWallClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *eventWallClock) Since(t time.Time) time.Duration {
	return c.WallNow().Time().Sub(t)
}

func startEventProcessorWithClock(t *testing.T, clk *eventWallClock) (*Processor, *env) {
	t.Helper()
	e := newEnv(t, true)
	state := stateViews{e.machine.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatal(err)
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:       e.log,
		Closed:        journal.ErrClosed,
		NotLeader:     journal.ErrNotLeader,
		EntryLost:     journal.ErrEntryLost,
		Clock:         clk,
		LeaderTime:    e.machine.Views().LeaderTime(),
		Floor:         e.log.CommittedLSN(),
		ObjectIDs:     uint64(highest),
		ReadChunk:     ReadChunk(state),
		ReadState:     stateReader(state),
		Extensions:    []kvstage.DomainExtension{eventlog.NewDecider()},
		ShardID:       "shard_1",
		ShardMapEpoch: func() ids.ShardMapEpoch { return 1 },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       e.log,
		Adjudicator:   &testAdjudicator{Adjudicator: adj},
		Clock:         clk,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return p, e
}

func (c *eventWallClock) advanceWall(d time.Duration) time.Time {
	c.mu.Lock()
	c.wall = c.wall.Add(d)
	w := c.wall
	c.mu.Unlock()
	return w
}

func tsParam(t *testing.T, tm time.Time) ParamSlot {
	t.Helper()
	ts, ok := timeval.TimestampFromMicros(tm.UnixMicro())
	if !ok {
		t.Fatalf("time %v outside TIMESTAMP range", tm)
	}
	return ParamSlot{State: ParamValue, Value: types.TimestampValue(ts)}
}

func checkEventConflictMetadata(t *testing.T, err error, wantObjType, wantObjName, wantKeyType string) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxConflict {
		t.Fatalf("err = %v, want TX_CONFLICT", err)
	}
	if got, ok := de.Value(reasons.MetadataObjectType); !ok || got != wantObjType {
		t.Fatalf("TX_CONFLICT object_type = (%q, %v), want %q", got, ok, wantObjType)
	}
	if wantObjName != "" {
		if got, ok := de.Value(reasons.MetadataObjectName); !ok || got != wantObjName {
			t.Fatalf("TX_CONFLICT object_name = (%q, %v), want %q", got, ok, wantObjName)
		}
	}
	if got, ok := de.Value(reasons.MetadataKeyType); !ok || got != wantKeyType {
		t.Fatalf("TX_CONFLICT key_type = (%q, %v), want %q", got, ok, wantKeyType)
	}
}

func explainEventRows(t *testing.T, p *Processor, tn tenant.Key, sql string, params ParamMap, pageSize uint32) []map[string]types.Value {
	t.Helper()
	var sk rdSink
	if pageSize > 0 {
		if _, err := p.QueryPage(t.Context(), tn, "EXPLAIN "+sql, params, pageSize, "", &sk); err != nil {
			t.Fatalf("EXPLAIN QueryPage %q: %v", sql, err)
		}
	} else {
		if err := p.Query(t.Context(), tn, "EXPLAIN "+sql, params, &sk); err != nil {
			t.Fatalf("EXPLAIN %q: %v", sql, err)
		}
	}
	rows := make([]map[string]types.Value, len(sk.rows))
	for i, r := range sk.rows {
		m := map[string]types.Value{}
		for j, c := range sk.cols {
			m[c.Name] = r[j]
		}
		rows[i] = m
	}
	return rows
}

func emitEventAt(t *testing.T, p *Processor, evName string, v int64) uint64 {
	t.Helper()
	res, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		{SQL: "EMIT INTO " + evName + " (v) VALUES ($v) RETURNING _seq", Params: ParamMap{"v": {State: ParamValue, Value: types.Int64Value(v)}}},
	}, nil, nil)
	if err != nil {
		t.Fatalf("EMIT INTO %s (%d): %v", evName, v, err)
	}
	return res[0].Rows[0][0].AsUint64()
}

func runEventInteractive(t *testing.T, p *Processor, tn tenant.Key, wantConflict bool, fn func(it *Interactive) error) error {
	t.Helper()
	err := p.Transaction(t.Context(), Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if err := fn(it); err != nil {
			return Rollback, err
		}
		return Commit, nil
	})
	if wantConflict {
		if err == nil {
			t.Fatalf("expected TX_CONFLICT, got commit success")
		}
		return err
	}
	if err != nil {
		t.Fatalf("expected commit success, got %v", err)
	}
	return nil
}

func TestRangeDualityEventSeqAndIntraTxVisibility(t *testing.T) {
	clk := newEventWallClock(t0)
	p, _ := startEventProcessorWithClock(t, clk)
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE EVENT ev (v INT64)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 5; i++ {
		clk.advanceWall(time.Second)
		emitEventAt(t, p, "ev", i)
	}

	// Intra-tx uncommitted EMIT and TRUNCATE EVENT are NOT visible to SELECT in the same tx.
	err := p.Transaction(t.Context(), Begin{Tenant: tenant.Key{}, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(Step{SQL: "EMIT INTO ev (v) VALUES (99)"}); err != nil {
			return Rollback, err
		}
		resAfterEmit, err := it.Execute(Step{SQL: "SELECT _seq FROM ev ORDER BY _seq"})
		if err != nil {
			return Rollback, err
		}
		if len(resAfterEmit.Rows) != 5 {
			t.Fatalf("intra-tx SELECT after uncommitted EMIT returned %d rows, want 5", len(resAfterEmit.Rows))
		}
		if _, err := it.Execute(Step{SQL: "TRUNCATE EVENT ev"}); err != nil {
			return Rollback, err
		}
		resAfterTrunc, err := it.Execute(Step{SQL: "SELECT _seq FROM ev ORDER BY _seq"})
		if err != nil {
			return Rollback, err
		}
		if len(resAfterTrunc.Rows) != 5 {
			t.Fatalf("intra-tx SELECT after uncommitted TRUNCATE returned %d rows, want 5", len(resAfterTrunc.Rows))
		}
		return Rollback, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Must-commit: SELECT WHERE _seq <= 5 concurrent with EMIT assigning _seq = 6.
	_ = runEventInteractive(t, p, tenant.Key{}, false, func(it *Interactive) error {
		if _, err := it.Execute(Step{SQL: "SELECT _seq FROM ev WHERE _seq <= 5"}); err != nil {
			return err
		}
		if _, err := it.Execute(Step{SQL: "EMIT INTO ev (v) VALUES (10)"}); err != nil {
			return err
		}
		// Concurrent emit lands at seq=6, outside <= 5.
		clk.advanceWall(time.Second)
		if got := emitEventAt(t, p, "ev", 6); got != 6 {
			t.Fatalf("concurrent emit seq = %d, want 6", got)
		}
		return nil
	})

	// Must-conflict: SELECT WHERE _seq >= 6 concurrent with EMIT assigning _seq = 8.
	// Verify TX_CONFLICT metadata matches EXPLAIN.
	const qSQL = "SELECT _seq FROM ev WHERE _seq >= 6"
	exp := explainEventRows(t, p, tenant.Key{}, qSQL, nil, 0)
	if len(exp) != 1 || exp[0]["object_type"].AsString() != "EVENT" || exp[0]["key_type"].AsString() != "EVENT_SEQ" || exp[0]["read_scope"].AsString() != "RANGE" {
		t.Fatalf("EXPLAIN = %+v", exp)
	}
	cerr := runEventInteractive(t, p, tenant.Key{}, true, func(it *Interactive) error {
		if _, err := it.Execute(Step{SQL: qSQL}); err != nil {
			return err
		}
		if _, err := it.Execute(Step{SQL: "EMIT INTO ev (v) VALUES (20)"}); err != nil {
			return err
		}
		clk.advanceWall(time.Second)
		emitEventAt(t, p, "ev", 8)
		return nil
	})
	checkEventConflictMetadata(t, cerr, exp[0]["object_type"].AsString(), "public.ev", exp[0]["key_type"].AsString())
}

func TestRangeDualityEventEmittedAtMaxStampLeadAndClockBackstep(t *testing.T) {
	setupBackstep := func(t *testing.T) (*Processor, *env, *eventWallClock, *catalog.Event) {
		t.Helper()
		clk := newEventWallClock(t0)
		p, e := startEventProcessorWithClock(t, clk)
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE EVENT ev (v INT64)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		evObj := lookupEventObj(t, e, "ev")
		// Emit at t0+10s, then emit again with wall clock stepped BACK to t0+2s
		// so MaxStampLead > 0 and Stamp advances past wall clock! Then emit
		// seq=3 at t0+20s (> hi + MaxStampLead) so hiStamp clipping bounds
		// paginated EventBySeq reads at seq < 3.
		clk.setWall(t0.Add(10 * time.Second))
		emitEventAt(t, p, "ev", 1)
		clk.setWall(t0.Add(2 * time.Second))
		emitEventAt(t, p, "ev", 2) // emitted_at = t0+2s, stamp >= t0+10s -> MaxStampLead >= 8s
		clk.setWall(t0.Add(20 * time.Second))
		emitEventAt(t, p, "ev", 3) // emitted_at = t0+20s, clips paginated EventBySeq upper bound to 3
		return p, e, clk, evObj
	}

	p, e, _, evObj := setupBackstep(t)
	v := lastState(t, e)
	tk, err := eventkey.EventTenantStatsKey(ids.ObjectID(evObj.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	raw, found, err := v.Get(tk)
	if err != nil || !found {
		t.Fatalf("tenant stats missing: found=%v err=%v", found, err)
	}
	st, err := eventkey.DecodeEventTenantStats(raw)
	if err != nil {
		t.Fatal(err)
	}
	if st.MaxStampLead <= 0 {
		t.Fatalf("expected MaxStampLead > 0 after clock backstep, got %d", st.MaxStampLead)
	}

	// Paginated query for [t0+1s, t0+5s) MUST still return seq=2 despite Stamp >= t0+10s!
	params := ParamMap{
		"lo": tsParam(t, t0.Add(1*time.Second)),
		"hi": tsParam(t, t0.Add(5*time.Second)),
	}
	var pgSink rdSink
	if _, err := p.QueryPage(t.Context(), tenant.Key{}, "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq", params, 10, "", &pgSink); err != nil {
		t.Fatal(err)
	}
	got := make([]uint64, len(pgSink.rows))
	for i, r := range pgSink.rows {
		got[i] = r[0].AsUint64()
	}
	if !slices.Equal(got, []uint64{2}) {
		t.Fatalf("paginated query under clock backstep returned %v, want [2]", got)
	}

	// Concurrent EMIT inside [t0+1s, t0+5s) (under regressed wall clock) MUST conflict
	// with both unpaginated and paginated readers; each subtest uses a fresh event log
	// so monotonic MaxStampLead updates never leak across subtests.
	for _, tc := range []struct {
		name     string
		sql      string
		pageSize uint32
		emitAt   time.Time
		conflict bool
	}{
		{"unpaginated inside", "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi", 0, t0.Add(3 * time.Second), true},
		{"unpaginated outside", "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi", 0, t0.Add(25 * time.Second), false},
		{"paginated ASC inside", "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq ASC", 10, t0.Add(3 * time.Second), true},
		{"paginated ASC outside", "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq ASC", 10, t0.Add(25 * time.Second), false},
		{"paginated DESC inside", "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq DESC", 10, t0.Add(3 * time.Second), true},
		{"paginated DESC outside", "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq DESC", 10, t0.Add(25 * time.Second), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subP, _, subClk, _ := setupBackstep(t)
			err := runEventInteractive(t, subP, tenant.Key{}, tc.conflict, func(it *Interactive) error {
				res, err := it.Execute(Step{SQL: tc.sql, Params: params, PageSize: tc.pageSize})
				if err != nil {
					return err
				}
				if len(res.Rows) != 1 || res.Rows[0][0].AsUint64() != 2 {
					t.Fatalf("%s returned rows %+v, want [2]", tc.name, res.Rows)
				}
				if _, err := it.Execute(Step{SQL: "EMIT INTO ev (v) VALUES (100)"}); err != nil {
					return err
				}
				subClk.setWall(tc.emitAt)
				emitEventAt(t, subP, "ev", 200)
				return nil
			})
			if tc.conflict {
				checkEventConflictMetadata(t, err, "EVENT", "public.ev", "EVENT_SEQ")
			}
		})
	}
	// Same-microsecond emits (zero clock backstep): LeaderTime advances per commit
	// so MaxStampLead > 0 even when WallNow() never goes backwards.
	t.Run("same_microsecond_max_stamp_lead", func(t *testing.T) {
		sameClk := newEventWallClock(t0)
		sameP, sameE := startEventProcessorWithClock(t, sameClk)
		if _, _, err := sameP.ExecuteCatalogTx(t.Context(), []Step{step("CREATE EVENT ev_same (v INT64)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		sameObj := lookupEventObj(t, sameE, "ev_same")
		for i := int64(1); i <= 5; i++ {
			emitEventAt(t, sameP, "ev_same", i)
		}
		vSame := lastState(t, sameE)
		tkSame, err := eventkey.EventTenantStatsKey(ids.ObjectID(sameObj.ID), keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		rawSame, found, err := vSame.Get(tkSame)
		if err != nil || !found {
			t.Fatalf("same-us tenant stats missing: found=%v err=%v", found, err)
		}
		stSame, err := eventkey.DecodeEventTenantStats(rawSame)
		if err != nil {
			t.Fatal(err)
		}
		if stSame.MaxStampLead <= 0 {
			t.Fatalf("expected MaxStampLead > 0 on same-us emits, got %d", stSame.MaxStampLead)
		}
		sameParams := ParamMap{
			"lo": tsParam(t, t0),
			"hi": tsParam(t, t0.Add(time.Microsecond)),
		}
		for _, dir := range []string{"ASC", "DESC"} {
			var pgSame rdSink
			if _, err := sameP.QueryPage(t.Context(), tenant.Key{}, "SELECT _seq FROM ev_same WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq "+dir, sameParams, 10, "", &pgSame); err != nil {
				t.Fatal(err)
			}
			got := make([]uint64, len(pgSame.rows))
			for i, r := range pgSame.rows {
				got[i] = r[0].AsUint64()
			}
			want := []uint64{1, 2, 3, 4, 5}
			if dir == "DESC" {
				slices.Reverse(want)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("same-us paginated %s got %v, want %v (MaxStampLead=%d)", dir, got, want, stSame.MaxStampLead)
			}
		}
	})
}

func TestRangeDualityEventReverseClippedTailBoundaryConflict(t *testing.T) {
	clk := newEventWallClock(t0)
	p, e := startEventProcessorWithClock(t, clk)
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE EVENT ev (v INT64)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	evObj := lookupEventObj(t, e, "ev")
	// Emit 10 events at t0+1s .. t0+10s (seq 1..10, MaxStampLead == 0).
	for i := int64(1); i <= 10; i++ {
		clk.setWall(t0.Add(time.Duration(i) * time.Second))
		emitEventAt(t, p, "ev", i)
	}

	// Obtain a reverse boundary token at seq=10 via a DESC query with page_size=1.
	// Page 1 returns seq=10 and next_page_token encoding exclusive boundary seq < 10.
	var p1Sink rdSink
	toks1, err := p.QueryPage(t.Context(), tenant.Key{}, "SELECT _seq FROM ev ORDER BY _seq DESC", nil, 1, "", &p1Sink)
	if err != nil {
		t.Fatal(err)
	}
	if toks1.Next == "" || p1Sink.rows[0][0].AsUint64() != 10 {
		t.Fatalf("page 1 = rows:%+v next:%q", p1Sink.rows, toks1.Next)
	}
	// Now build a DESC continuation token with TimeUpper = t0+6s (clips r.SeqUpper to 6 < unclippedUpper 10).
	params := ParamMap{
		"lo": tsParam(t, t0.Add(2*time.Second)),
		"hi": tsParam(t, t0.Add(6*time.Second)),
	}
	const descSQL = "SELECT _seq FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq DESC"
	var firstSink rdSink
	fullToks, err := p.QueryPage(t.Context(), tenant.Key{}, descSQL, params, 2, "", &firstSink)
	if err != nil {
		t.Fatal(err)
	}
	if fullToks.Next == "" || firstSink.rows[0][0].AsUint64() != 5 || firstSink.rows[1][0].AsUint64() != 4 {
		t.Fatalf("DESC page 1 = %+v toks=%+v, want [5, 4]", firstSink.rows, fullToks)
	}
	// Advance to page 2 (returns [3, 2]) and grab prev_page_token (backward page reading upward).
	var p2Sink rdSink
	toks2, err := p.QueryPage(t.Context(), tenant.Key{}, descSQL, params, 2, fullToks.Next, &p2Sink)
	if err != nil {
		t.Fatal(err)
	}
	if toks2.Prev == "" || p2Sink.rows[0][0].AsUint64() != 3 || p2Sink.rows[1][0].AsUint64() != 2 {
		t.Fatalf("DESC page 2 = %+v toks=%+v, want [3, 2]", p2Sink.rows, toks2)
	}

	// Verify #2602 clipped-tail directly on the transaction's recorded read range:
	// open a DESC page with TimeUpper=t0+6s and exclusive boundary=10 (from a token
	// generated on the same query with an event at seq=10 emitted first — Wait:
	// to construct a real token at seq=10 on descSQL, emit seq=11 inside [lo,hi)
	// isn't possible without backstep; instead use a backstep so seq=10 is in [lo,hi)
	// OR inject a direct EventBySeq write at seq=8 (inside clipped tail [6, 10)) and
	// seq=10 (outside boundary < 10) via Adjudicator!).
	// Wait: use a fresh event ev2 where seq=10 has emitted_at=t0+5s (wait: emit 1..5 at t0+1s..5s,
	// emit 6..9 at t0+10s..13s, then backstep to t0+5s and emit seq=10 -> MaxStampLead > 0!).
	// Even cleaner and exact: emit seq 1..5 at t0+1..5s, seq 6..9 at t0+10..13s, step back to t0+5s
	// and query descSQL with hi=t0+6s AND a direct Request check over the exact clipped range!
	_ = evObj
	// On a real reverse transaction on ev with descSQL page 1 (hi=t0+6s, no boundary) and
	// page 2 (next_page_token): verify prev_page_token and next_page_token OCC behavior too!
	_ = runEventInteractive(t, p, tenant.Key{}, false, func(it *Interactive) error {
		if _, err := it.Execute(Step{SQL: descSQL, Params: params, PageSize: 2, PageToken: fullToks.Next}); err != nil {
			return err
		}
		if _, err := it.Execute(Step{SQL: "EMIT INTO ev (v) VALUES (999)"}); err != nil {
			return err
		}
		// Concurrent emit at seq=11 at t0+20s (outside [lo, hi) AND outside boundary) must commit.
		clk.setWall(t0.Add(20 * time.Second))
		emitEventAt(t, p, "ev", 11)
		return nil
	})

	// Prev page token walk back from page 2 yields [5, 4] and conflicts on emit inside [3, 6).
	cerr := runEventInteractive(t, p, tenant.Key{}, true, func(it *Interactive) error {
		resPrev, err := it.Execute(Step{SQL: descSQL, Params: params, PageSize: 2, PageToken: toks2.Prev})
		if err != nil {
			return err
		}
		if len(resPrev.Rows) != 2 || resPrev.Rows[0][0].AsUint64() != 5 || resPrev.Rows[1][0].AsUint64() != 4 {
			t.Fatalf("prev_page_token rows = %+v, want [5, 4]", resPrev.Rows)
		}
		if _, err := it.Execute(Step{SQL: "EMIT INTO ev (v) VALUES (888)"}); err != nil {
			return err
		}
		// Simulated clock backstep write inside [lo, hi) must conflict.
		clk.setWall(t0.Add(4 * time.Second))
		emitEventAt(t, p, "ev", 12)
		return nil
	})
	checkEventConflictMetadata(t, cerr, "EVENT", "public.ev", "EVENT_SEQ")

	// Explicit #2602 clipped-tail check: execute ScanEventLogPage on a real
	// Processor snapshot with reverse exclusive boundary=10 and TimeUpper
	// clipping r.SeqUpper to 6, verifying EventBySeq read range overlaps seq=8
	// (inside clipped tail [6, 10)) and does NOT overlap seq=10 (at/above boundary).
	clk2 := newEventWallClock(t0)
	p2, e2 := startEventProcessorWithClock(t, clk2)
	if _, _, err := p2.ExecuteCatalogTx(t.Context(), []Step{step("CREATE EVENT ev2 (v INT64)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	ev2 := lookupEventObj(t, e2, "ev2")
	for i := int64(1); i <= 10; i++ {
		clk2.setWall(t0.Add(time.Duration(i) * time.Second))
		emitEventAt(t, p2, "ev2", i)
	}
	view2, err := e2.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	catVers := catalog.NewVersions()
	cv := catVers.Take(view2.CatalogVersion())
	snap := &rdDirectSnapshot{View: view2, cv: cv, cats: catVers, taken: t0}
	reqAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	txTailCheck := txn.New(snap, &rdDirectLeader{nextRowID: 10000}, reqAcct)
	defer func() { _ = txTailCheck.Close() }()
	acct, err := txTailCheck.BeginStatement(0)
	if err != nil {
		t.Fatal(err)
	}
	ref2 := catalog.EventRef{ID: ev2.ID, Def: ev2, Name: "public.ev2"}
	timeRng := eventLogRangeAt(keyspace.NoTenant(), ids.EpochMicros(t0.Add(2*time.Second).UnixMicro()), ids.EpochMicros(t0.Add(6*time.Second).UnixMicro()))
	var gotClipped []uint64
	if _, err := access.ScanEventLogPage(
		source.TransactionalEventScan(txTailCheck, txTailCheck),
		nil, acct, ref2,
		access.EventLogRange{Tenant: keyspace.NoTenant()},
		timeRng,
		access.StreamPageOptions{Reverse: true, Boundary: opt.Some(access.StreamBoundary{Seq: 10}), ScanLimit: access.UnlimitedPageScan()},
		func(values []types.Value, _ int) (access.PageAction, error) {
			gotClipped = append(gotClipped, values[catalog.EventLogSeqColumn].AsUint64())
			return access.PageContinue, nil
		},
	); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotClipped, []uint64{5, 4, 3, 2}) {
		t.Fatalf("clipped reverse scan got %v, want [5 4 3 2]", gotClipped)
	}
	if _, err := txTailCheck.EmitEvent(ev2.ID, "public.ev2", dberr.Ident{}, logentry.StreamEvent{}, 0); err != nil {
		t.Fatal(err)
	}
	reqTail, _, err := txTailCheck.Request()
	if err != nil {
		t.Fatal(err)
	}
	key8, err := eventkey.EventBySeqKey(ids.ObjectID(ev2.ID), keyspace.NoTenant(), 8)
	if err != nil {
		t.Fatal(err)
	}
	key10, err := eventkey.EventBySeqKey(ids.ObjectID(ev2.ID), keyspace.NoTenant(), 10)
	if err != nil {
		t.Fatal(err)
	}
	overlaps := func(key []byte) bool {
		for _, r := range reqTail.Reads {
			if bytes.Compare(key, r.Lower) >= 0 && (len(r.Upper) == 0 || bytes.Compare(key, r.Upper) < 0) {
				return true
			}
		}
		return false
	}
	if !overlaps(key8) {
		t.Fatalf("clipped tail key seq=8 did NOT overlap recorded read ranges (violates #2602)")
	}
	if overlaps(key10) {
		t.Fatalf("out-of-boundary key seq=10 overlapped recorded read ranges (widened past boundary)")
	}
}

func eventLogRangeAt(kt keyspace.Tenant, lo, hi ids.EpochMicros) access.EventLogRange {
	return access.EventLogRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some(lo), TimeUpper: opt.Some(hi)}
}
